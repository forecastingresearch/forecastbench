"""`ForecastingBenchmark`: the forecasting benchmarks, which differ only in their config values."""

import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone

import numpy as np
import pandas as pd

from core.benchmark import Benchmark, PublicationConfig, QuestionSamplingConfig
from core.protocols import Deps
from core.stage import Task
from core.types import Audience, Output, QuestionSet, QuestionType, TaskStatus

from ._candidates import prepare_candidates
from .shared import is_stale

# A night is a UTC date, as every datetime in the question bank is UTC: the freeze datetime of the
# question set a night creates is the night's midnight in this time zone.
NIGHT_TIMEZONE = timezone.utc

# The global stages that write the files a question set is drawn from, as the graph names them.
SOURCE_STAGES_SAMPLED_FROM = ("fetch", "update_resolution_series")


class StaleSources(Exception):
    """A source a benchmark samples is not current on the night, so no question set is drawn.

    The message names each such source and the night it is current through.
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
