"""What the orchestrator and the worker run: a `Task` of a `Stage`, for a `Unit`."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date

from .benchmark import Benchmark
from .protocols import Deps, Source
from .types import OnFailure

# What a stage runs for. None: a global step that runs once.
type Unit = Benchmark | Source | None

# In a global stage's needs: every benchmark step that is not detached. No step can take its name.
EVERY_BENCHMARK = "<every benchmark>"


@dataclass(frozen=True)
class Task:
    """One run of one stage."""

    night: date  # set by the orchestrator; no step reads the clock
    stage: str
    unit: Unit
    key: str | None  # a model run, a round, or None


@dataclass(frozen=True)
class Stage[U: Unit]:
    """One step of a pipeline: the function that does the work, and its schedule.

    A stage is typed by the unit it runs for, so its predicate and its split take that unit: a
    benchmark's own stages take the benchmark, a source stage takes a source, and a closing stage
    takes None.
    """

    run: Callable[[Task, Deps], None]
    needs: list[str]  # steps of the same pipeline, or global stages
    runs_when: Callable[[U, date], bool] | None = None  # None: every night
    # The task keys of a unit. None: one task.
    split: Callable[[U, Deps], list[str]] | None = None
    on_failure: OnFailure = OnFailure.BLOCK


type Pipeline[U: Unit] = Mapping[str, Stage[U]]
