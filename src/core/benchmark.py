"""`Benchmark`, the leaderboard specs, and the configs of the forecasting benchmarks."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Self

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
