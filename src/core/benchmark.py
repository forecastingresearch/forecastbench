"""`Benchmark`, the leaderboard specs, and the configs of the forecasting benchmarks."""

import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Self, final

from .plugins import (
    Cadence,
    DifficultyAdjustment,
    DummyForecaster,
    ForecastSetFilter,
    Sampler,
    ScoringRule,
)
from .protocols import Deps
from .types import (
    Audience,
    Column,
    LeaderboardOutputs,
    Output,
    QuestionSubset,
    QuestionType,
    SourceType,
)

if TYPE_CHECKING:
    from .stage import Pipeline


@dataclass(frozen=True)
class LeaderboardSpec:
    """The shape of one leaderboard a benchmark publishes."""

    name: str
    ranking_column: str  # the column that orders the rows
    columns: list[Column]  # copied into the leaderboard document


@dataclass(frozen=True)
class ForecastLeaderboardSpec(LeaderboardSpec):
    """A leaderboard of a forecasting benchmark: which forecast sets and which questions count."""

    forecast_set_filters: list[ForecastSetFilter]  # a forecast set that fails any of them is out
    question_subset: QuestionSubset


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

    @final
    def write_leaderboards(self, deps: Deps, outputs: LeaderboardOutputs) -> None:
        """Stage the benchmark's leaderboard outputs in its public release.

        The question fixed effects and the parity dates go first, when the outputs hold them,
        then one document per leaderboard, each in the standard shape, with the outputs' failed
        rounds. Nothing is staged when a
        document does not fit its spec.

        Args:
          deps (Deps): The storage the outputs are staged in
          outputs (LeaderboardOutputs): Some or all of the benchmark's leaderboards, computed once

        Raises:
          ValueError: A document is not one of the benchmark's leaderboards, or its column keys or
            its ranking column are not its spec's.
        """
        specs = {spec.name: spec for spec in self.leaderboards}
        for name, document in outputs.leaderboards.items():
            spec = specs.get(name)
            if (
                spec is None
                or document.name != name
                or document.benchmark != self.name
                or [column.key for column in document.columns]
                != [column.key for column in spec.columns]
                or document.ranking_column != spec.ranking_column
            ):
                raise ValueError(
                    f"The document {name!r} is not one of `{self.name}`'s leaderboards as its "
                    f"spec describes them: {list(specs)}."
                )
        storage = deps.benchmark_storage
        if outputs.question_fixed_effects is not None:
            storage.write_question_fixed_effects(
                self.name, outputs.question_fixed_effects.to_json(orient="records")
            )
        if outputs.parity_dates is not None:
            storage.write_parity_dates(
                self.name,
                json.dumps(
                    outputs.parity_dates, default=str, ensure_ascii=False, indent=2, sort_keys=True
                ),
            )
        for name, document in outputs.leaderboards.items():
            storage.write_leaderboard(self.name, name, document.to_json(outputs.failed_rounds))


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


@dataclass(frozen=True)
class ForecastScoringConfig:
    """The computation every leaderboard of a forecasting benchmark shares."""

    scoring_rules: list[ScoringRule]
    difficulty_adjustment: DifficultyAdjustment | None  # applied to the scores after the rules
    comparison_forecasters: list[str]  # reference rows that are always included
    human_baselines: list[str]
    n_bootstrap_replicates: int  # for the confidence intervals
