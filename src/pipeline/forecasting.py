"""`ForecastingBenchmark`: the forecasting benchmarks, which differ only in their config values."""

from dataclasses import dataclass
from datetime import date

from core.benchmark import Benchmark, PublicationConfig
from core.protocols import Deps
from core.stage import Task
from core.types import Output


@dataclass(frozen=True)
class ForecastingBenchmark(Benchmark):
    """A benchmark whose models forecast questions. Its steps read the four configs."""

    publication: PublicationConfig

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
