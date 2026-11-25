"""The global stages, which run once a night for no benchmark, and their tables."""

from datetime import date

from core.protocols import Deps, Source
from core.stage import EVERY_BENCHMARK, Pipeline, Stage, Task


def source_cadence(source: Source, night: date) -> bool:
    """Whether the source's cadence says the night: every night for a source without one.

    Args:
      source (Source): The source
      night (date): The night
    """
    return source.cadence is None or source.cadence(night)


def push_datasets(task: Task, deps: Deps) -> None:
    """Publish everything the benchmarks' steps staged for the datasets repository, in one commit.

    It runs once a night, after every benchmark's steps, so the night's results go out together.

    Args:
      task (Task): Its unit is None
      deps (Deps): The storage the staged files are read from and the repository they go to
    """
    deps.datasets_repository.write_release(deps.benchmark_storage.read_release_files())


# The closing stages, which run once each after every step of every benchmark.
CLOSING_STAGES: Pipeline[None] = {
    "push_datasets": Stage(push_datasets, needs=[EVERY_BENCHMARK]),
}
