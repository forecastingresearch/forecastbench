"""`binary` holds the values of today's benchmark."""

from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest
from utils.llm import model_runs as shared_model_runs
from utils.llm.provider_registry import PROVIDERS

from benchmarks.binary import binary
from core import constants
from core.constants import BENCHMARK_NAME, PUBLICATION_LEAD_DAYS
from core.types import (
    Audience,
    Candidates,
    QuestionsWithoutEffectError,
    QuestionType,
    SourceType,
)
from pipeline._resolution._impute import impute_missing_forecasts
from rules.scoring import brier
from sources import MARKET_SOURCE_NAMES
from tests.factories import make_leaderboard_entries

SAMPLING = binary.question_sampling
# The due date of the question sets the filters are run for.
DUE = date(2026, 10, 13)


def test_binary_samples_binary_questions_from_three_markets_and_five_datasets():
    assert binary.required_question_types() == {
        source: {QuestionType.BINARY}
        for source in (
            "metaculus",
            "kalshi",
            "polymarket",
            "acled",
            "dbnomics",
            "fred",
            "serpapi",
            "yfinance",
        )
    }


def test_each_source_supplies_its_share_of_its_source_type():
    assert list(SAMPLING.shares.items()) == [
        (("metaculus", QuestionType.BINARY), 1 / 6),
        (("kalshi", QuestionType.BINARY), 5 / 12),
        (("polymarket", QuestionType.BINARY), 5 / 12),
        (("acled", QuestionType.BINARY), 0.2),
        (("dbnomics", QuestionType.BINARY), 0.1),
        (("fred", QuestionType.BINARY), 0.2),
        (("serpapi", QuestionType.BINARY), 0.3),
        (("yfinance", QuestionType.BINARY), 0.2),
    ]


def test_the_llm_set_has_500_questions_and_the_human_set_200():
    assert SAMPLING.question_set_sizes == {
        Audience.LLM: {SourceType.MARKET: 250, SourceType.DATASET: 250},
        Audience.HUMAN: {SourceType.MARKET: 130, SourceType.DATASET: 70},
    }


def kept_by_binary_s_filters(candidates: Candidates) -> Candidates:
    """The candidates `binary`'s own filters keep, on a question set due on DUE."""
    for question_filter in SAMPLING.filters:
        candidates = question_filter(candidates, pd.DataFrame(), DUE)
    return candidates


def test_a_market_is_sampled_when_it_resolves_between_a_week_and_a_year_after_the_due_date():
    """From just after the end of the due date plus 7 days to its midnight plus 365 days."""
    midnight = datetime(2026, 10, 13, tzinfo=timezone.utc)
    end_of_week = midnight + timedelta(days=8) - timedelta(microseconds=1)
    closes = {
        "end_of_the_week": end_of_week,
        "just_after_the_week": end_of_week + timedelta(microseconds=1),
        "a_year_on": midnight + timedelta(days=365),
        "just_after_a_year": midnight + timedelta(days=365, microseconds=1),
    }
    markets = pd.DataFrame(
        {
            "id": list(closes),
            "market_info_close_datetime": [close.isoformat() for close in closes.values()],
            "market_info_resolution_datetime": "N/A",
            "english": True,
            "category": "Sports",
        }
    )

    kept = kept_by_binary_s_filters({SourceType.MARKET: {"kalshi": markets}})

    assert kept[SourceType.MARKET]["kalshi"]["id"].tolist() == [
        "just_after_the_week",
        "a_year_on",
    ]


def test_the_question_set_is_created_ten_days_before_its_forecast_due_date():
    assert SAMPLING.freeze_window_days == 10


def test_the_market_sources_skip_what_the_freeze_window_makes_unpublishable():
    """A source cannot read a benchmark's config, so `core` holds its copy of the window."""
    assert PUBLICATION_LEAD_DAYS == SAMPLING.freeze_window_days


def test_english_and_the_category_drop_a_question_before_a_rule_that_cannot_read_it():
    """A market whose close is unreadable and a dataset question whose horizons are null are
    dropped, not fatal, when they are not English or in "Other"; the questions beside them stay."""
    close = (datetime(2026, 10, 13, tzinfo=timezone.utc) + timedelta(days=30)).isoformat()
    markets = pd.DataFrame(
        {
            "id": ["kept", "not_english_unreadable_close"],
            "market_info_close_datetime": [close, "not a datetime"],
            "market_info_resolution_datetime": "N/A",
            "english": [True, False],
            "category": "Sports",
        }
    )
    datasets = pd.DataFrame(
        {
            "id": ["kept", "other_null_horizons"],
            "forecast_horizons": [[7, 30], None],
            "english": True,
            "category": ["Economics & Business", "Other"],
        }
    )

    kept = kept_by_binary_s_filters(
        {SourceType.MARKET: {"kalshi": markets}, SourceType.DATASET: {"fred": datasets}}
    )

    assert kept[SourceType.MARKET]["kalshi"]["id"].tolist() == ["kept"]
    assert kept[SourceType.DATASET]["fred"]["id"].tolist() == ["kept"]


def test_dataset_questions_are_asked_at_the_horizons_the_sources_mint():
    """Every horizon the sources mint, and no other."""
    minted = list(constants.FORECAST_HORIZONS_IN_DAYS)
    questions = pd.DataFrame(
        {
            "id": ["minted", "one_more"],
            "forecast_horizons": [minted, minted + [1095]],
            "english": True,
            "category": "Economics & Business",
        }
    )

    kept = kept_by_binary_s_filters({SourceType.DATASET: {"fred": questions}})

    assert kept[SourceType.DATASET]["fred"]["forecast_horizons"].tolist() == [minted, minted]
    assert minted == [7, 30, 90, 180, 365]


def test_market_questions_between_10_and_90_percent_are_weighted_evenly():
    assert SAMPLING.market_value_bins == [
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
    ]
    assert SAMPLING.unknown_bin_weight == 0.0


def test_market_questions_are_weighted_toward_one_to_two_months_to_resolution():
    assert SAMPLING.time_horizon_bins == [
        {"min": 0, "max": 7, "weight": 0},
        {"min": 8, "max": 25, "weight": 0.20},
        {"min": 26, "max": 50, "weight": 0.35},
        {"min": 51, "max": 70, "weight": 0.20},
        {"min": 71, "max": 90, "weight": 0.1},
        {"min": 91, "max": 120, "weight": 0.08},
        {"min": 121, "max": 180, "weight": 0.05},
        {"min": 181, "max": 365, "weight": 0.02},
        {"min": 366, "max": float("inf"), "weight": 0},
    ]


def test_sports_markets_are_thinned_and_every_other_category_is_kept():
    assert SAMPLING.category_weights == {
        category: 0.03 if category == "Sports" else 1.0
        for category in constants.QUESTION_CATEGORIES
    }


def test_the_llms_forecast_zero_shot_with_freeze_values():
    assert binary.forecasters.forecast_variants == ["zero-shot-with-freeze-values"]


def test_the_dummy_forecasters_are_the_five_the_leaderboard_and_resolve_know_in_order():
    rows = pd.DataFrame({"id": ["q1", "q2"], "forecast": None})
    state = np.random.get_state()
    try:
        np.random.seed(3)
        forecasts = {
            name: forecaster(rows)
            for name, forecaster in binary.forecasters.dummy_forecasters.items()
        }
    finally:
        np.random.set_state(state)

    assert list(forecasts) == [
        "Always 0.5",
        "Always 1",
        "Always 0",
        "Random Uniform",
        "Imputed Forecaster",
    ]
    assert forecasts["Always 0.5"] == 0.5
    assert forecasts["Always 1"] == 1.0
    assert forecasts["Always 0"] == 0.0
    assert forecasts["Random Uniform"].tolist() == np.random.RandomState(3).rand(2).tolist()
    assert forecasts["Imputed Forecaster"] is None


def test_the_market_effects_come_from_the_dummy_resolve_imputes_from_the_market():
    """Resolve and `binary` must agree on the name, or the market effects come from 0.5."""
    missing = pd.DataFrame(
        {
            "id": ["q1"],
            "source": ["metaculus"],
            "forecast": [np.nan],
            "market_value_on_due_date": [0.8],
        }
    )
    from_market = [
        name
        for name in binary.forecasters.dummy_forecasters
        if impute_missing_forecasts(
            missing.copy(), BENCHMARK_NAME, BENCHMARK_NAME, name, MARKET_SOURCE_NAMES
        )["forecast"].tolist()
        == [0.8]
    ]
    assert len(from_market) == 1

    adjust = binary.scoring.difficulty_adjustment
    assert adjust is not None
    entries = brier(make_leaderboard_entries(n_dataset=0, n_market=5))
    one_forecaster = entries[entries["model"] == entries["model"].iloc[0]]

    def market_effects(model: str) -> list[float]:
        scores = one_forecaster.assign(model=model)
        return adjust(scores, SourceType.MARKET)["question_fixed_effect"].tolist()

    assert market_effects(from_market[0]) == one_forecaster["brier_score"].tolist()
    for other in binary.forecasters.dummy_forecasters.keys() - set(from_market):
        with pytest.raises(QuestionsWithoutEffectError):
            market_effects(other)


def test_confidence_intervals_come_from_1999_bootstrap_replicates():
    assert binary.scoring.n_bootstrap_replicates == 1999


def test_every_model_run_is_listed_once_and_known_to_the_shared_registry():
    assert len(set(binary.models)) == len(binary.models)
    assert [run.model_run_key for run in shared_model_runs.select_model_runs(binary.models)] == (
        binary.models
    )


def test_binary_forecasts_with_claude_sonnet_5_with_adaptive_thinking():
    assert "claude-sonnet-5-run-variant-01" in binary.models
    [run] = [
        run
        for run in shared_model_runs.select_model_runs(binary.models)
        if run.model_run_key == "claude-sonnet-5-run-variant-01"
    ]

    assert run.slug == "claude-sonnet-5-adaptive-thinking-16000"
    assert run.provider == PROVIDERS["Anthropic"]
    assert run.options == {
        "max_tokens": 16000,
        "thinking": {"type": "adaptive"},
    }


def test_every_model_run_is_of_an_active_model():
    for run in shared_model_runs.select_model_runs(binary.models):
        assert run.model.active


def test_model_run_slugs_are_unique_and_file_safe():
    slugs = [run.slug for run in shared_model_runs.select_model_runs(binary.models)]

    assert slugs
    assert len(slugs) == len(set(slugs))
    assert all(slug == slug.lower() for slug in slugs)
    assert all(" " not in slug and "/" not in slug and "_" not in slug for slug in slugs)
