"""`ForecastingBenchmark`: the forecasting benchmarks, which differ only in their config values."""

import logging
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

import numpy as np
import pandas as pd

from core.benchmark import (
    Benchmark,
    PublicationConfig,
    QuestionSamplingConfig,
)
from core.protocols import Deps
from core.stage import Task
from core.types import (
    Audience,
    Output,
    QuestionSet,
    QuestionType,
    SourceType,
    TaskStatus,
    UnreadableForecastFileError,
    is_retired_forecaster,
)

from ._candidates import prepare_candidates
from ._resolution.explode_question_set import get_resolution_dates
from ._resolution.forecast_files import process_forecast_file
from ._resolution.question_sets import resolve_human_question_set, resolve_llm_question_set
from .shared import is_stale

logger = logging.getLogger(__name__)

# A night is a UTC date, as every datetime in the question bank is UTC: the freeze datetime of the
# question set a night creates is the night's midnight in this time zone.
NIGHT_TIMEZONE = timezone.utc

# The global stages that write the files a question set is drawn from, as the graph names them.
SOURCE_STAGES_SAMPLED_FROM = ("fetch", "update_resolution_series")

# A round is resolved from the night it is this many days old.
DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION = 10


class StaleSources(Exception):
    """A source a benchmark samples is not current on the night, so no question set is drawn.

    The message names each such source and the night it is current through.
    """


class QuestionSetNotResolvedError(Exception):
    """A round's LLM or human question set could not be resolved, or its resolutions released.

    The message is that of the `ValueError` that stopped it, which is its cause.
    """


@dataclass(frozen=True)
class ForecastingBenchmark(Benchmark):
    """A benchmark whose models forecast questions. Its steps read the four configs."""

    question_sampling: QuestionSamplingConfig
    publication: PublicationConfig

    def required_question_types(self) -> dict[str, set[QuestionType]]:
        """Return the question types the benchmark samples from each source, by source name."""
        types: dict[str, set[QuestionType]] = defaultdict(set)
        for source, question_type in self.question_sampling.shares:
            types[source].add(question_type)
        return dict(types)

    def create_question_set(self, task: Task, deps: Deps) -> None:
        """Draw the question set due `freeze_window_days` after `task.night`, and store it.

        The night is the freeze date: the set holds the bank's values as of its midnight. The
        candidates are the eligible questions of each source the shares name, and
        `question_sampling.sampler` draws both sets from them. `RANDOM_SEED`, for testing only,
        seeds one generator for every draw; unset, as in deployment, the draws come from numpy's
        global generator. `RUNNING_LOCALLY` shows the sampling plots.

        Before anything else is read, every source the shares name must be current on the night:
        current through its last scheduled night, by its cadence (`pipeline.shared.is_stale`), and
        with no task of its fetch or its update failed on the night, as the step outcomes of those
        stages record them; with no outcome, as when the task runs alone, the files decide.

        Args:
          task (Task): Its night is the freeze date of the set
          deps (Deps): The storage the bank is read from and the set written to, and the sources

        Raises:
          StaleSources: A sampled source is stale, or the storage knows no night it is current
            through; nothing is drawn or written.
        """
        cfg = self.question_sampling
        sampled = list(self.required_question_types())
        current = deps.benchmark_storage.read_current_through(sampled)
        # A task that failed after it wrote its file leaves the file looking current.
        failed_tonight: dict[str, str] = {}
        for stage in SOURCE_STAGES_SAMPLED_FROM:
            outcome = deps.benchmark_storage.read_step_outcome(task.night, stage)
            for source_task in [] if outcome is None else outcome.tasks:
                if source_task.status is not TaskStatus.SUCCEEDED and source_task.unit:
                    failed_tonight.setdefault(source_task.unit, stage)
        reasons = {}
        for name in sampled:
            if name in failed_tonight:
                reasons[name] = f"{name}'s {failed_tonight[name]} task failed tonight"
            elif name not in current:
                reasons[name] = f"{name} is current through no night"
            elif is_stale(deps.sources[name], current[name], task.night):
                reasons[name] = f"{name} is current through {current[name]}"
        if reasons:
            raise StaleSources(
                f"No question set is drawn on {task.night}: " + "; ".join(reasons.values()) + "."
            )
        freeze_datetime = datetime.combine(task.night, time(), tzinfo=NIGHT_TIMEZONE)
        forecast_datetime = freeze_datetime + timedelta(days=cfg.freeze_window_days)
        dfmeta = deps.benchmark_storage.read_shared_metadata()
        questions = deps.benchmark_storage.read_questions(sampled)
        seed = os.environ.get("RANDOM_SEED")
        random_state = None if not seed else np.random.RandomState(int(seed))
        show_plots = bool(int(os.environ.get("RUNNING_LOCALLY", False)))

        candidates = prepare_candidates(
            questions, dfmeta, deps.sources, cfg, freeze_datetime, forecast_datetime
        )
        # No step builds a benchmark's own metadata, so the sampler is given none.
        question_sets = cfg.sampler(
            candidates, cfg, pd.DataFrame(), random_state, forecast_datetime, show_plots
        )
        deps.benchmark_storage.write_question_set(
            QuestionSet(
                benchmark=self.name,
                forecast_due_date=forecast_datetime.date(),
                llm=question_sets[Audience.LLM],
                human=question_sets[Audience.HUMAN],
            )
        )

    def publish_question_set(self, task: Task, deps: Deps) -> None:
        """Publish the LLM question set due `task.night` to the datasets repository, as stored.

        A no-op when `publication.published_outputs` leaves out question sets.

        Args:
          task (Task): Its night is the forecast due date of the set
          deps (Deps): The storage the set is read from and the repository it is published to

        Raises:
          FileNotFoundError: No question set of the benchmark is due `task.night`.
        """
        if Output.QUESTION_SETS not in self.publication.published_outputs:
            return
        content = deps.benchmark_storage.read_llm_question_set_file(self.name, task.night)
        deps.datasets_repository.write_question_set(self.name, task.night, content)

    def resolve_forecasts(self, task: Task, deps: Deps) -> None:
        """Resolve every forecast file of one round, and release the round's resolutions.

        The round's LLM question set is resolved through each source's `resolve` when the first
        file to resolve is reached, and its resolutions are released as the resolution set when
        `publication.published_outputs` holds resolution sets. The human set takes its
        resolutions from the LLM set's when a file forecasts it. Each file is joined to the
        resolutions of the set it forecasts, its missing forecasts are imputed, and it is stored
        processed. A person is told of each file that cannot be read, which is skipped, and of
        each market a source finds resolved to neither 0 nor 1. A ForecastBench LLM run whose
        prompt carried no context is skipped. A retired forecaster's file (`RETIRED_FORECASTERS`)
        resolves the round's sets as any file does and is then skipped: nothing is processed or
        stored for it, and its processed file stays as it was.

        A round younger than `DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION` days on the night is not
        resolved yet: nothing is read or written.

        Args:
          task (Task): Its key is the round as its folder of forecast files is named, such as
            `2025-03-02`; the resolution dates before its night are resolved, and the bank must
            be current for it
          deps (Deps): The storage, the datasets repository, the notifier, the forecaster
            identities and the sources

        Raises:
          QuestionSetNotResolvedError: A question set could not be resolved or released. The files
            processed before it stay stored.
          ValueError: A forecast file forecasts a dataset question twice on one date.
        """
        assert task.key is not None  # a round's task always carries its due date
        if is_too_young_to_resolve(task.key, task.night):
            logger.info(
                f"Round {task.key} is less than {DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION} days old "
                f"on {task.night}; it is not resolved yet."
            )
            return
        market_sources = sorted(
            name for name, source in deps.sources.items() if source.source_type is SourceType.MARKET
        )
        dataset_sources = sorted(
            name
            for name, source in deps.sources.items()
            if source.source_type is SourceType.DATASET
        )
        question_bank = deps.benchmark_storage.read_question_bank(task.night)
        # The round as its folder is named, which need not be zero-padded.
        forecast_files = deps.benchmark_storage.read_forecast_file_names(self.name, task.key)
        resolved_cache: dict[str, dict[str, pd.DataFrame]] = {}
        question_set_resolution_dates: dict[str, list[str]] = {}

        for f in forecast_files:
            logger.info(f"Resolving {f}")
            try:
                file_data = deps.benchmark_storage.read_forecast_file(self.name, f)
            except UnreadableForecastFileError as error:
                deps.notifier.warn(f"*FORECAST FILE SKIPPED*\n{error}")
                continue
            if deps.forecaster_identities.is_forecastbench_llm_without_prompt_context(
                {
                    "organization": file_data.get("organization"),
                    "model": file_data.get("model"),
                    "model_organization": file_data.get("model_organization"),
                    "model_run_key": file_data.get("model_run_key"),
                    "forecast_variant_key": file_data.get("forecast_variant_key"),
                }
            ):
                logger.info(
                    f"Skipping {f}: ForecastBench LLM forecasts without prompt context are not "
                    "resolved."
                )
                continue

            question_set_filename = file_data["question_set"]
            forecast_due_date = question_set_filename[:10]
            human_llm_key = "human" if "human" in question_set_filename else "llm"

            # Each question set is resolved once per task.
            resolved_cache.setdefault(forecast_due_date, {})
            if "llm" not in resolved_cache[forecast_due_date]:
                logger.info(
                    f"Found new question source: {forecast_due_date}. "
                    "Downloading LLM .json and resolving..."
                )
                try:
                    llm_resolutions = resolve_llm_question_set(
                        self.name,
                        forecast_due_date,
                        question_bank,
                        task.night,
                        deps,
                        market_sources,
                        dataset_sources,
                    )
                    resolved_cache[forecast_due_date]["llm"] = llm_resolutions
                    if Output.RESOLUTION_SETS in self.publication.published_outputs:
                        deps.benchmark_storage.write_resolution_set(
                            self.name,
                            date.fromisoformat(forecast_due_date),
                            f"{forecast_due_date}-llm.json",
                            llm_resolutions.copy(),
                        )
                except ValueError as error:
                    raise QuestionSetNotResolvedError(str(error)) from error

            if human_llm_key == "human" and "human" not in resolved_cache[forecast_due_date]:
                logger.info(
                    f"Found human forecast source for {forecast_due_date}. "
                    "Downloading HUMAN .json and resolving..."
                )
                try:
                    resolved_cache[forecast_due_date]["human"] = resolve_human_question_set(
                        self.name,
                        forecast_due_date,
                        resolved_cache[forecast_due_date]["llm"],
                        deps,
                        market_sources,
                        dataset_sources,
                    )
                except ValueError as error:
                    raise QuestionSetNotResolvedError(str(error)) from error

            question_resolutions = resolved_cache[forecast_due_date][human_llm_key].copy()

            if question_set_filename not in question_set_resolution_dates:
                question_set_resolution_dates[question_set_filename] = get_resolution_dates(
                    deps.datasets_repository.read_question_set(self.name, question_set_filename)
                )

            # A retired forecaster's file still resolves the round's sets, as any file does, so the
            # resolution set and the messages come as before; the file itself is not processed.
            if is_retired_forecaster(
                file_data.get("organization"),
                file_data.get("model_organization"),
                file_data.get("model"),
            ):
                logger.info(
                    f"Skipping {f}: {file_data.get('model')} is retired and its forecasts are no "
                    "longer resolved."
                )
                continue

            processed = process_forecast_file(
                file_data,
                question_resolutions,
                question_set_resolution_dates[question_set_filename],
                market_sources,
                dataset_sources,
            )
            deps.benchmark_storage.write_processed_forecast_file(self.name, f, processed)


def is_too_young_to_resolve(round_name: str, night: date) -> bool:
    """Whether a round is younger than `DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION` days on the night.

    Args:
      round_name (str): The round as its folder of forecast files is named, which need not be
        zero-padded, such as `2025-3-02`
      night (date): The night
    """
    due_date = datetime.strptime(round_name, "%Y-%m-%d").date()
    return night - due_date < timedelta(days=DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION)


def is_publication_day(benchmark: ForecastingBenchmark, night: date) -> bool:
    """Whether the night is one of the benchmark's forecast due dates, when its set is published.

    Args:
      benchmark (ForecastingBenchmark): The benchmark, whose `publication.is_publication_day` says
      night (date): The night
    """
    return benchmark.publication.is_publication_day(night)


def is_curation_window(benchmark: ForecastingBenchmark, night: date) -> bool:
    """Whether the benchmark creates a question set on the night: its curation day.

    The curation day is a publication day less `question_sampling.freeze_window_days`. The window
    is that one night: `create_question_set` draws the set due `freeze_window_days` after its
    night and does not check whether one exists, so on any later night it would draw a set due on
    a day that is not a publication day.

    Args:
      benchmark (ForecastingBenchmark): The benchmark
      night (date): The night
    """
    freeze_window = timedelta(days=benchmark.question_sampling.freeze_window_days)
    return benchmark.publication.is_publication_day(night + freeze_window)
