"""FB Binary: probability forecasts on binary questions."""

from datetime import date

from core.benchmark import (
    ForecasterConfig,
    ForecastScoringConfig,
    PublicationConfig,
    QuestionSamplingConfig,
)
from core.constants import IMPUTED_FORECASTER
from core.types import Audience, Output, QuestionType, SourceType
from pipeline.forecasting import ForecastingBenchmark
from rules import adjustments, cadences, question_filters, samplers, scoring

from ._forecasters import DUMMY_FORECASTERS
from ._leaderboards import COMPARISON_FORECASTERS, HUMAN_BASELINES, PRELIMINARY, TOURNAMENT
from ._model_runs import FB_MODEL_RUN_KEYS

binary = ForecastingBenchmark(
    name="binary",
    models=FB_MODEL_RUN_KEYS,
    leaderboards=[TOURNAMENT, PRELIMINARY],
    question_sampling=QuestionSamplingConfig(
        # Dropping a source here stops sampling it. Its published questions keep resolving.
        shares={
            ("metaculus", QuestionType.BINARY): 1 / 6,
            ("kalshi", QuestionType.BINARY): 5 / 12,
            ("polymarket", QuestionType.BINARY): 5 / 12,
            ("acled", QuestionType.BINARY): 0.2,
            ("dbnomics", QuestionType.BINARY): 0.1,
            ("fred", QuestionType.BINARY): 0.2,
            ("serpapi", QuestionType.BINARY): 0.3,
            ("yfinance", QuestionType.BINARY): 0.2,
        },
        # Dataset questions resolve at several horizons, so the human set leans toward market
        # questions to gain power (issue #310).
        question_set_sizes={
            Audience.LLM: {SourceType.MARKET: 250, SourceType.DATASET: 250},
            Audience.HUMAN: {SourceType.MARKET: 130, SourceType.DATASET: 70},
        },
        freeze_window_days=10,
        # A bin holds min <= value < max, or min <= value <= max with `inclusive_max`.
        market_value_bins=[
            {"min": 0.00, "max": 0.01, "weight": 0},
            {"min": 0.01, "max": 0.10, "weight": 0},
            {"min": 0.10, "max": 0.20, "weight": 0.125},
            {"min": 0.20, "max": 0.30, "weight": 0.125},
            {"min": 0.30, "max": 0.40, "weight": 0.125},
            {"min": 0.40, "max": 0.50, "weight": 0.125},
            {"min": 0.50, "max": 0.60, "weight": 0.125},
            {"min": 0.60, "max": 0.70, "weight": 0.125},
            {"min": 0.70, "max": 0.80, "weight": 0.125},
            {"min": 0.80, "max": 0.90, "weight": 0.125, "inclusive_max": True},
            {"min": 0.90, "max": 0.99, "weight": 0},
            {"min": 0.99, "max": 1.00, "weight": 0},
        ],
        # Days from the forecast due date to the market's close, both ends included.
        time_horizon_bins=[
            {"min": 0, "max": 7, "weight": 0},
            {"min": 8, "max": 25, "weight": 0.20},
            {"min": 26, "max": 50, "weight": 0.35},
            {"min": 51, "max": 70, "weight": 0.20},
            {"min": 71, "max": 90, "weight": 0.1},
            {"min": 91, "max": 120, "weight": 0.08},
            {"min": 121, "max": 180, "weight": 0.05},
            {"min": 181, "max": 365, "weight": 0.02},
            {"min": 366, "max": float("inf"), "weight": 0},
        ],
        # Every question category is listed, with a weight in (0, 1]. Thinning happens before
        # the bins are built, so a bin that would hold only Sports questions comes out nearly
        # empty and its quota moves to other bins instead of being filled with Sports.
        category_weights={
            "Science & Tech": 1.0,
            "Healthcare & Biology": 1.0,
            "Economics & Business": 1.0,
            "Environment & Energy": 1.0,
            "Politics & Governance": 1.0,
            "Arts & Recreation": 1.0,
            "Security & Defense": 1.0,
            "Sports": 0.03,
            "Other": 1.0,
        },
        unknown_bin_weight=0.0,
        sampler=samplers.stratified,
        # English and the category first, so a question either drops never reaches the rules that
        # fail on a row they cannot read: the horizons, the market window, the source's retirement.
        filters=[
            question_filters.in_english,
            question_filters.not_in_category("Other"),
            question_filters.at_horizons([7, 30, 90, 180, 365]),
            question_filters.market_resolves_within(min_days=7, max_days=365),
        ],
    ),
    publication=PublicationConfig(
        published_outputs={
            Output.QUESTION_SETS,
            Output.RESOLUTION_SETS,
            Output.LEADERBOARDS,
            Output.QUESTION_FIXED_EFFECTS,
            Output.PARITY_DATES,
        },
        # Every 14 days from the first forecast due date of the tournament.
        is_publication_day=cadences.every_n_days(14, start=date(2024, 7, 21)),
    ),
    forecasters=ForecasterConfig(
        forecast_variants=["zero-shot-with-freeze-values"],
        dummy_forecasters=DUMMY_FORECASTERS,
    ),
    scoring=ForecastScoringConfig(
        scoring_rules=[scoring.brier],
        difficulty_adjustment=adjustments.two_way_fixed_effects(
            estimated_without=COMPARISON_FORECASTERS,
            market_effects_from=IMPUTED_FORECASTER,
            max_model_age_days=365,
        ),
        comparison_forecasters=COMPARISON_FORECASTERS,
        human_baselines=HUMAN_BASELINES,
        n_bootstrap_replicates=1999,
    ),
)
