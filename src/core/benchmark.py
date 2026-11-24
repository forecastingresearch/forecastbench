"""`Benchmark`, the leaderboard specs, and the configs of the forecasting benchmarks."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Self

from .plugins import (
    Cadence,
    DummyForecaster,
    Sampler,
)
from .types import (
    Audience,
    Output,
    QuestionType,
    SourceType,
)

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
class QuestionSamplingConfig:
    """How a forecasting benchmark draws its question sets.

    Construction checks what needs no source catalog; `validate` checks the rest.
    """

    # Share of its source type's questions that each (source, question type) supplies.
    shares: dict[tuple[str, QuestionType], float]
    question_set_sizes: dict[Audience, dict[SourceType, int]]
    horizons: list[int]  # days after the forecast due date, for dataset questions
    freeze_window_days: int  # days between question set creation and the forecast due date
    # Market questions resolving outside this window after the due date are not sampled.
    market_resolution_window_days: dict[str, int]
    market_value_bins: list[dict[str, float]]  # the weight of each crowd-forecast bin
    time_horizon_bins: list[dict[str, float]]  # the weight of each days-to-resolution bin
    category_weights: dict[str, float]  # the probability each category is kept before binning
    unknown_bin_weight: float  # for questions whose bin cannot be determined
    sampler: Sampler  # draws the question sets from the candidates

    def __post_init__(self) -> None:
        """Check that each audience has sizes for the same source types, the human ones smaller."""
        llm = self.question_set_sizes[Audience.LLM]
        human = self.question_set_sizes[Audience.HUMAN]
        if llm.keys() != human.keys():
            raise ValueError(
                "question_set_sizes must name the same source types for the LLM and the human set"
            )
        if any(human[source_type] >= llm[source_type] for source_type in llm):
            raise ValueError(
                "The human question set is drawn from the LLM set, so each human size in "
                "question_set_sizes must be smaller than the LLM size"
            )


@dataclass(frozen=True)
class PublicationConfig:
    """What a forecasting benchmark releases, and when."""

    published_outputs: set[Output]
    is_publication_day: Cadence


@dataclass(frozen=True)
class ForecasterConfig:
    """What forecasts on a forecasting benchmark's question sets, beside its `models`."""

    forecast_variants: list[str]  # the prompt and output variants to run
    # Functions that forecast without looking at the question, by the name of the forecaster, which
    # its forecast file carries as its `model`.
    dummy_forecasters: dict[str, DummyForecaster] = field(default_factory=dict)
