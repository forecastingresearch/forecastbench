"""`ForecastingBenchmark`: the forecasting benchmarks, which differ only in their config values."""

import logging
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta, timezone
from typing import Self

import numpy as np
import pandas as pd

from core.benchmark import (
    Benchmark,
    ForecasterConfig,
    ForecastLeaderboardSpec,
    ForecastScoringConfig,
    PublicationConfig,
    QuestionSamplingConfig,
)
from core.constants import BENCHMARK_NAME
from core.forecast_variants import active_forecast_variants
from core.protocols import Deps
from core.stage import Pipeline, Stage, Task
from core.types import (
    Audience,
    OnFailure,
    Output,
    QuestionSet,
    QuestionType,
    SourceType,
    TaskStatus,
    UnreadableForecastFileError,
    is_retired_forecaster,
    question_set_filename,
)

from ._baseline_forecasting import forecast_rows
from ._candidates import prepare_candidates
from ._llm_forecasting import output
from ._llm_forecasting.question_set import (
    PublishedQuestionSet,
    limit_question_set_for_test_mode,
)
from ._llm_forecasting.runner import ModelRunCalls, iter_model_forecasts
from ._resolution.explode_question_set import get_resolution_dates
from ._resolution.forecast_files import process_forecast_file
from ._resolution.question_sets import resolve_human_question_set, resolve_llm_question_set
from .shared import is_stale
from .splits import leaderboards, models, rounds

logger = logging.getLogger(__name__)

# A night is a UTC date, as every datetime in the question bank is UTC: the freeze datetime of the
# question set a night creates is the night's midnight in this time zone.
NIGHT_TIMEZONE = timezone.utc

# How many dataset questions, and how many market questions, a test run forecasts.
TEST_QUESTIONS_PER_TYPE = 2

# The global stages that write the files a question set is drawn from, as the graph names them.
SOURCE_STAGES_SAMPLED_FROM = ("fetch", "update_resolution_series")

# A round is resolved from the night it is this many days old.
DELAY_IN_DAYS_BEFORE_FIRST_RESOLUTION = 10


class StaleSources(Exception):
    """A source a benchmark samples is not current on the night, so no question set is drawn.

    The message names each such source and the night it is current through.
    """


class HumanSetNotSubsetError(Exception):
    """The sampler drew a human set with questions its LLM set lacks, so no question set is stored.

    The message says how many such questions there are and names a few, by source and id.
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
    forecasters: ForecasterConfig
    scoring: ForecastScoringConfig

    def required_question_types(self) -> dict[str, set[QuestionType]]:
        """Return the question types the benchmark samples from each source, by source name."""
        types: dict[str, set[QuestionType]] = defaultdict(set)
        for source, question_type in self.question_sampling.shares:
            types[source].add(question_type)
        return dict(types)

    def build_benchmark_metadata(self, task: Task, deps: Deps) -> None:
        """Build the benchmark's own metadata with `question_sampling.metadata_builder`.

        A no-op for a benchmark without a builder: nothing is read or written.

        Args:
          task (Task): The night's task of the benchmark
          deps (Deps): The storage the metadata would be read from and written to

        Raises:
          NotImplementedError: The benchmark names a builder. The questions a builder is given,
            every valid question joined with the shared metadata, are not read by the storage yet,
            so no builder runs and nothing is written.
        """
        if self.question_sampling.metadata_builder is None:
            return
        raise NotImplementedError(
            f"`{self.name}` names a metadata builder, and `build_benchmark_metadata` runs none yet."
        )

    def create_question_set(self, task: Task, deps: Deps) -> None:
        """Draw the question set due `freeze_window_days` after `task.night`, and store it.

        The night is the freeze date: the set holds the bank's values as of its midnight. The
        candidates are the eligible questions of each source the shares name, which
        `question_sampling.filters` narrow in order, each given the benchmark's own metadata, and
        `question_sampling.sampler` draws both sets from what they keep, given that metadata too.
        The run settings' seed (`RANDOM_SEED`), for testing only, seeds one generator for every
        draw; with none, as in deployment, the draws come from numpy's global generator.

        Before anything else is read, every source the shares name must be current on the night:
        current through its last scheduled night, by its cadence (`pipeline.shared.is_stale`), and
        with no task of its fetch or its update failed on the night, as the step outcomes of those
        stages record them; with no outcome, as when the task runs alone, the files decide.

        The human set must be a subset of the LLM set, whichever sampler drew them: every question
        of it, by source and id, must be in the LLM set too, or neither set is stored.

        Args:
          task (Task): Its night is the freeze date of the set
          deps (Deps): The storage the bank is read from and the set written to, and the sources

        Raises:
          StaleSources: A sampled source is stale, or the storage knows no night it is current
            through; nothing is drawn or written.
          HumanSetNotSubsetError: The human set holds a question the LLM set lacks; nothing is
            written.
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
        seed = deps.run_settings.random_seed
        random_state = None if seed is None else np.random.RandomState(seed)

        candidates = prepare_candidates(
            questions, dfmeta, deps.sources, cfg, freeze_datetime, forecast_datetime
        )
        meta = deps.benchmark_storage.read_benchmark_metadata(self.name)
        for question_filter in cfg.filters:
            candidates = question_filter(candidates, meta)
        for by_source in candidates.values():
            for source_name, dfq in by_source.items():
                logger.info(f"Kept {len(dfq):,} questions from {source_name} after the filters.")
        question_sets = cfg.sampler(candidates, cfg, meta, random_state, forecast_datetime)
        question_set = QuestionSet(
            benchmark=self.name,
            forecast_due_date=forecast_datetime.date(),
            llm=question_sets[Audience.LLM],
            human=question_sets[Audience.HUMAN],
        )

        # A combination's pair of ids is compared whole, a list as the tuple it is read back as.
        def identities(frame: pd.DataFrame) -> list[tuple[str, object]]:
            return [
                (source, tuple(question_id) if isinstance(question_id, list) else question_id)
                for source, question_id in zip(frame["source"], frame["id"])
            ]

        in_llm_set = set(identities(question_set.llm))
        not_in_llm_set = [
            f"{source} {question_id}"
            for source, question_id in identities(question_set.human)
            if (source, question_id) not in in_llm_set
        ]
        if not_in_llm_set:
            count, shown = len(not_in_llm_set), not_in_llm_set[:5]
            raise HumanSetNotSubsetError(
                f"The question set drawn on {task.night} is not stored: {count} "
                f"question{'s' if count > 1 else ''} of the human set "
                f"{'are' if count > 1 else 'is'} not in the LLM set: "
                + ", ".join(shown)
                + (f" and {count - len(shown)} more" if count > len(shown) else "")
                + "."
            )
        deps.benchmark_storage.write_question_set(question_set)

    def publish_question_set(self, task: Task, deps: Deps) -> None:
        """Publish the LLM question set due `task.night`, then stage it as released.

        The set is pushed to the datasets repository, and once the push has succeeded, or found
        the repository holding the set already, it is staged in the benchmark's public release:
        the record `is_published` reads, which the forecast steps check. A push that cannot
        happen or fails fails the step, and nothing is staged. A no-op when
        `publication.published_outputs` leaves out question sets.

        Args:
          task (Task): Its night is the forecast due date of the set
          deps (Deps): The storage the set is read from and staged in, and the repository it is
            published to

        Raises:
          FileNotFoundError: The benchmark has no LLM or no human set due `task.night`.
          ValueError: A file of the set is not UTF-8 JSON, holds no list of questions, or names
            another set.
          pandera.errors.SchemaError: The set's questions do not fit `QuestionSetFrame`, an empty
            list of questions among them.
        """
        if Output.QUESTION_SETS not in self.publication.published_outputs:
            return
        question_set = deps.benchmark_storage.read_question_set(self.name, task.night)
        deps.datasets_repository.write_question_set(question_set)
        deps.benchmark_storage.write_published_question_set(question_set)

    def resolve_forecasts(self, task: Task, deps: Deps) -> None:
        """Resolve every forecast file of one round, and release the round's resolutions.

        The question set a file forecasts is read from the benchmark's storage, both audiences at
        once, when the first file on it is reached. Its LLM set is then resolved through each
        source's `resolve`, and its resolutions are released as the resolution set when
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
          deps (Deps): The storage, the notifier, the forecaster identities and the sources

        Raises:
          FileNotFoundError: A question set a file forecasts is missing from the storage. The files
            processed before it stay stored.
          QuestionSetNotResolvedError: A question set could not be read, resolved or released. The
            files processed before it stay stored.
          pandera.errors.SchemaError: A question set's questions do not fit `QuestionSetFrame`, an
            empty list of questions among them. The files processed before it stay stored.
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
        question_sets: dict[str, QuestionSet] = {}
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
                    question_sets[forecast_due_date] = deps.benchmark_storage.read_question_set(
                        self.name, date.fromisoformat(forecast_due_date)
                    )
                    llm_resolutions = resolve_llm_question_set(
                        question_sets[forecast_due_date],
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
                        question_sets[forecast_due_date],
                        resolved_cache[forecast_due_date]["llm"],
                        market_sources,
                        dataset_sources,
                    )
                except ValueError as error:
                    raise QuestionSetNotResolvedError(str(error)) from error

            question_resolutions = resolved_cache[forecast_due_date][human_llm_key].copy()

            if question_set_filename not in question_set_resolution_dates:
                question_set = question_sets[forecast_due_date]
                question_set_resolution_dates[question_set_filename] = get_resolution_dates(
                    question_set.human if human_llm_key == "human" else question_set.llm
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

    def run_llm_forecasts(self, task: Task, deps: Deps) -> None:
        """Forecast the LLM question set due the night with one model run, once it is published.

        A no-op, which logs a warning, when `publish_question_set` did not release the set due the
        night (`is_published`): nothing is read, set up or written. The set is read from the
        benchmark's storage. A test run, any run whose run mode (`TEST_OR_PROD`) is not `PROD`,
        forecasts the set's first dataset and market questions only and names its files for the
        test mode. When every final forecast file of the run is stored already, nothing more is
        done. Otherwise the provider keys are set up, and for each of
        `forecasters.forecast_variants` the dataset questions and then the market questions are
        forecast on as many threads as `deps.llm` allows, each answer that does not parse handed
        to `deps.extraction_llm`, and one final forecast file is stored. A question whose call or
        parse fails is logged and left out. Every call is recorded in the run's transcript, which
        is stored when the run ends, however it ends.

        Args:
          task (Task): Its night is the due date of the set and the date the prompts give as
            today; its key is the model run `deps.llm` is bound to
          deps (Deps): The storage the set is read from and the files go to, the clients bound to
            the task's model run and to the extraction model, each source's type, and the run mode

        Raises:
          FileNotFoundError: The benchmark has no LLM or no human set due the night.
          ValueError: A file of the set is not UTF-8 JSON, holds no list of questions or names
            another set, or a question's source is neither a dataset nor a market source.
          pandera.errors.SchemaError: The set's questions do not fit `QuestionSetFrame`, an empty
            list of questions among them.
          RuntimeError: A variant has no dataset forecast or no market forecast.
        """
        if not deps.benchmark_storage.is_published(self.name, task.night):
            logger.warning(
                f"The {self.name} question set due {task.night} was not published; no LLM "
                "forecasts are made."
            )
            return
        # Only the worker's task of this step builds these.
        assert deps.llm is not None and deps.extraction_llm is not None
        assert deps.source_types is not None
        variants = active_forecast_variants(self.forecasters.forecast_variants)
        forecast_due_date = task.night.isoformat()
        is_test = deps.run_settings.run_mode.is_test
        dataset_sources = [
            name for name, kind in deps.source_types.items() if kind is SourceType.DATASET
        ]
        market_sources = [
            name for name, kind in deps.source_types.items() if kind is SourceType.MARKET
        ]

        logger.info(f"Loading LLM question set for forecast due date {forecast_due_date}.")
        question_set = PublishedQuestionSet.from_question_set(
            deps.benchmark_storage.read_question_set(self.name, task.night)
        )
        logger.info(
            f"Loaded {len(question_set.questions)} questions from "
            f"{question_set.question_set_filename}."
        )
        if is_test:
            logger.info(
                f"Limiting TEST run to {TEST_QUESTIONS_PER_TYPE} dataset questions and "
                f"{TEST_QUESTIONS_PER_TYPE} market questions."
            )
            question_set = limit_question_set_for_test_mode(
                question_set, dataset_sources, market_sources, TEST_QUESTIONS_PER_TYPE
            )
            logger.info(f"TEST run will forecast {len(question_set.questions)} questions.")

        # The file names and the transcript's take the due date the question set holds.
        due_date = question_set.forecast_due_date
        filenames = [
            output.destination_blob_name(due_date, deps.llm, variant, is_test)
            for variant in variants
        ]
        stored_message = output.all_stored_message(deps.benchmark_storage, self.name, filenames)
        if stored_message is not None:
            logger.warning(f"{stored_message}. Exiting LLM forecast run without overwriting.")
            return

        deps.llm.prepare()
        logger.info("Starting LLM forecast runner.")
        calls = ModelRunCalls(
            llm=deps.llm,
            extraction_llm=deps.extraction_llm,
            storage=deps.benchmark_storage,
            benchmark=self.name,
            transcript=output.llm_call_transcript_name(due_date, deps.llm, is_test),
        )
        written_files = []
        try:
            for forecast_result in iter_model_forecasts(
                calls,
                question_set,
                variants,
                task.night.isoformat(),
                dataset_sources,
                market_sources,
            ):
                variant = forecast_result.variant
                rows = output.forecast_rows_to_records(forecast_result.rows)
                local_filename = deps.benchmark_storage.write_forecast_file(
                    self.name,
                    output.destination_blob_name(due_date, deps.llm, variant, is_test),
                    output.forecast_file_data(
                        due_date, question_set.question_set_filename, deps.llm, variant, rows
                    ),
                )
                written_files.append(f"{variant.key} -> {local_filename} ({len(rows)} rows)")
        finally:
            deps.benchmark_storage.write_llm_call_transcript(self.name, calls.transcript)
        logger.info(
            f"Wrote and uploaded {len(written_files)} LLM forecast files: "
            f"{'; '.join(written_files)}"
        )

    def run_baseline_forecasts(self, task: Task, deps: Deps) -> None:
        """Store one forecast file per dummy forecaster on the LLM question set due `task.night`.

        A no-op, which logs a warning, when `publish_question_set` did not release the set
        (`is_published`): nothing is read or written. The set is read from the benchmark's
        storage. Each of `forecasters.dummy_forecasters`, in order, forecasts every row of the set
        at once: one row per market question and one per resolution date of any other question,
        ordered by source and resolution date with the rows of the dataset sources last, in the
        order `deps.source_types` gives them. Its file carries its name as the `model`. A no-op
        when the benchmark names no dummy forecaster.

        Args:
          task (Task): Its night is the forecast due date of the set
          deps (Deps): The storage the set is read from and the files go to, and each source's
            type

        Raises:
          FileNotFoundError: The benchmark has no LLM or no human set due the night.
          ValueError: A file of the set is not UTF-8 JSON, holds no list of questions, or names
            another set; no file is written.
          pandera.errors.SchemaError: The set's questions do not fit `QuestionSetFrame`, an empty
            list of questions among them; no file is written.
        """
        if not deps.benchmark_storage.is_published(self.name, task.night):
            logger.warning(
                f"The {self.name} question set due {task.night} was not published; no baseline "
                "forecasts are made."
            )
            return
        if not self.forecasters.dummy_forecasters:
            return
        # Only the jobs whose step reads the source types build them.
        assert deps.source_types is not None
        dataset_sources = [
            name for name, kind in deps.source_types.items() if kind is SourceType.DATASET
        ]
        market_sources = [
            name for name, kind in deps.source_types.items() if kind is SourceType.MARKET
        ]
        forecast_due_date = task.night.isoformat()
        question_set = question_set_filename(task.night, Audience.LLM)

        logger.info("Creating dummy forecasts.")
        rows = forecast_rows(
            deps.benchmark_storage.read_question_set(self.name, task.night).llm,
            market_sources,
            dataset_sources,
        )
        for model, forecaster in self.forecasters.dummy_forecasters.items():
            forecasts = rows.copy()
            forecasts["forecast"] = forecaster(forecasts)
            deps.benchmark_storage.write_baseline_forecast_file(
                self.name,
                {
                    "organization": BENCHMARK_NAME,
                    "model_organization": BENCHMARK_NAME,
                    "question_set": question_set,
                    "forecast_due_date": forecast_due_date,
                    "model": model,
                    "forecasts": forecasts.reset_index(drop=True).to_dict(orient="records"),
                },
            )

    def compute_leaderboards(self, task: Task, deps: Deps) -> None:
        """Compute the leaderboard `task.key` names, and stage its outputs.

        The leaderboard is the spec of that name in `leaderboards`. Its forecast set filters are
        asked about each round listed, about each round left once its Always 0.5 file is read
        and its resolved questions counted, and about each file of a round kept as it is read.
        The files kept are scored with `scoring.scoring_rules`, `scoring.difficulty_adjustment`
        and the peer score, and bootstrapped `scoring.n_bootstrap_replicates` times, five on a
        local run (`RUNNING_LOCALLY`); as many worker processes as the run settings name
        (`NUM_CPUS`) compute the replicates, which the run settings' seed (`RANDOM_SEED`), for
        testing only, seeds. A leaderboard of every question also yields the question fixed
        effects and the dates when LLMs are projected to match the superforecasters.
        `write_leaderboards` stages those and the leaderboard's document, which
        records the task's night as the night it was computed for and the rounds whose resolve
        task failed that night, as the step outcome of the night's `<benchmark>.resolve_forecasts`
        records them, an empty list when none did; the leaderboard's CSV follows. That outcome is
        read before anything is computed. Without it the step fails, unless the run is local:
        then the missing outcome is logged and the document lists no round as failed. The fixed
        effects, the parity dates and the document are each staged only when
        `publication.published_outputs` holds them, the CSV with the document. The website
        build reads the documents and the parity dates from the public release.
        A person is told of each file that cannot be read, which is skipped, of each round left
        out because its Always 0.5 file is missing or cannot be read, of each round left out
        because too few forecasts estimate the difficulty of some of its dataset questions, and of
        each source type without a parity date. A retired forecaster's processed files
        (`RETIRED_FORECASTERS`) are read and left out of every leaderboard.

        Args:
          task (Task): Its key names the leaderboard; its night dates the files and is the day the
            rounds' age is counted from
          deps (Deps): The storage the processed forecast files are read from and the release
            files written to, the notifier, the forecaster identities, each source's type, and
            the run settings

        Raises:
          ValueError: `task.key` names no leaderboard of the benchmark; no outcome of the night's
            resolve is stored and the run is not local, and nothing is staged; or a ForecastBench
            model is neither an external submission, a comparison model nor an LLM run with
            prompt context, which the notifier is told first.
          TypeError: A forecaster has no score of the ranking column, or no interval of a subset
            because no bootstrap replicate holds it; nothing is staged.
        """
        # Imported when the step runs: the computation imports SciPy, which is slow to import, and
        # every task of every step imports this module. The metadata jobs, deployed from their own
        # Makefiles, import it through `benchmarks.binary` and install neither SciPy nor joblib.
        from ._leaderboard import (
            LeaderboardRun,
            compute_leaderboard,
            leaderboard_csv,
            log_leaderboard_made,
        )

        specs = {
            spec.name: spec
            for spec in self.leaderboards
            if isinstance(spec, ForecastLeaderboardSpec)
        }
        if task.key not in specs:
            raise ValueError(
                f"`{self.name}` has no leaderboard {task.key!r}: it computes {list(specs)}."
            )
        # Only the jobs whose step reads the source types build them.
        assert deps.source_types is not None
        settings = deps.run_settings
        running_locally = settings.running_locally
        run = LeaderboardRun(
            benchmark=self.name,
            storage=deps.benchmark_storage,
            notifier=deps.notifier,
            identities=deps.forecaster_identities,
            night=task.night,
            # A local run bootstraps few replicates, to finish quickly.
            n_replicates=5 if running_locally else self.scoring.n_bootstrap_replicates,
            random_seed=settings.random_seed,
            num_cpus=settings.num_cpus,
            market_sources=[
                name for name, kind in deps.source_types.items() if kind is SourceType.MARKET
            ],
            dataset_sources=[
                name for name, kind in deps.source_types.items() if kind is SourceType.DATASET
            ],
            source_types=deps.source_types,
            scoring=self.scoring,
        )
        spec = specs[task.key]
        # Read before the computation, which takes hours, so a night without it fails at once.
        resolve = f"{self.name}.resolve_forecasts"
        resolved = deps.benchmark_storage.read_step_outcome(task.night, resolve)
        if resolved is None and not running_locally:
            raise ValueError(
                f"`{self.name}.compute_leaderboards` computes no leaderboard for {task.night}: "
                f"no outcome of `{resolve}` is stored for that night, so which of its rounds "
                "failed to resolve is not known. The published leaderboards stay as they are "
                "until a night whose outcome is stored computes them again, as the next night "
                "does; a rerun of this night through the orchestrator stores it. A local run "
                "(`RUNNING_LOCALLY=1`), which publishes nothing, goes on without it."
            )
        if resolved is None:
            logger.warning(
                f"No outcome of `{resolve}` is stored for {task.night}; on a local run the "
                "documents list no round as failed."
            )
        outputs, rounds = compute_leaderboard(run, spec)
        failed_rounds = [] if resolved is None else resolved.failed_keys
        published = self.publication.published_outputs
        publishes_leaderboards = Output.LEADERBOARDS in published
        self.write_leaderboards(
            deps,
            replace(
                outputs,
                leaderboards=outputs.leaderboards if publishes_leaderboards else {},
                question_fixed_effects=(
                    outputs.question_fixed_effects
                    if Output.QUESTION_FIXED_EFFECTS in published
                    else None
                ),
                parity_dates=outputs.parity_dates if Output.PARITY_DATES in published else None,
                failed_rounds=failed_rounds,
            ),
        )
        if publishes_leaderboards:
            document = outputs.leaderboards[spec.name]
            storage = deps.benchmark_storage
            storage.write_leaderboard_csv(self.name, spec.name, leaderboard_csv(document))
        log_leaderboard_made(spec.name, rounds)

    @property
    def pipeline(self) -> Pipeline[Self]:
        """The benchmark's steps by name, with what each needs, when it runs and how it splits.

        `shared_metadata` and `update_resolution_series` are the global stages of the source
        side. The two forecast steps run on, and fail on their own, once the set is published.
        """
        return {
            "build_benchmark_metadata": Stage(
                self.build_benchmark_metadata, needs=["shared_metadata"]
            ),
            "create_question_set": Stage(
                self.create_question_set,
                needs=["build_benchmark_metadata", "update_resolution_series"],
                runs_when=is_curation_window,
            ),
            "publish_question_set": Stage(
                self.publish_question_set, needs=[], runs_when=is_publication_day
            ),
            "run_llm_forecasts": Stage(
                self.run_llm_forecasts,
                needs=["publish_question_set"],
                runs_when=is_publication_day,
                split=models,
                on_failure=OnFailure.CONTINUE,
            ),
            "run_baseline_forecasts": Stage(
                self.run_baseline_forecasts,
                needs=["publish_question_set"],
                runs_when=is_publication_day,
                on_failure=OnFailure.CONTINUE,
            ),
            "resolve_forecasts": Stage(
                self.resolve_forecasts, needs=["update_resolution_series"], split=rounds
            ),
            "compute_leaderboards": Stage(
                self.compute_leaderboards, needs=["resolve_forecasts"], split=leaderboards
            ),
        }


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
