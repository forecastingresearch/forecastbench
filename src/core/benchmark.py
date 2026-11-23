"""`Benchmark`, the leaderboard specs, and the configs of the forecasting benchmarks."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Self

from .plugins import Cadence
from .types import Output

if TYPE_CHECKING:
    from .stage import Pipeline


@dataclass(frozen=True)
class Benchmark(ABC):
    """What every benchmark has. A subclass defines the steps and builds `pipeline` from them."""

    name: str
    models: list[str]  # model run keys from the fri-utils model_runs registry
    leaderboards: list[LeaderboardSpec]

    @property
    @abstractmethod
    def pipeline(self) -> Pipeline[Self]:
        """The benchmark's steps by name, each `Stage.run` a bound step method."""


@dataclass(frozen=True)
class PublicationConfig:
    """What a forecasting benchmark releases, and when."""

    published_outputs: set[Output]
    is_publication_day: Cadence
