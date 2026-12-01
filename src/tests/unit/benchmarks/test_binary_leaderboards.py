"""`binary`'s two leaderboards and the scoring they share hold today's thresholds and names."""

from datetime import date, datetime

import pandas as pd
import pytest

from benchmarks.binary import binary
from core.benchmark import ForecastLeaderboardSpec
from core.types import ProcessedForecastSet, QuestionSubset, SourceType
from pipeline import _leaderboard
from rules.scoring import brier
from tests.factories import make_leaderboard_entries

SPECS = {spec.name: spec for spec in binary.leaderboards}
NIGHT = date(2026, 6, 1)
SOURCE_TYPES = {"fred": SourceType.DATASET, "metaculus": SourceType.MARKET}
TEAM = {
    "organization": "Anthral Labs",
    "model_organization": "Anthral Labs",
    "model": "a-1",
    "leaderboard_eligible": True,
}


def kept(leaderboard: str, round_name: str = "2026-03-01", **parts) -> bool:
    """Whether the leaderboard's filters keep a forecast set of a round with enough of all else."""
    resolved = {SourceType.MARKET: 50, SourceType.DATASET: 225}
    forecast_set = ProcessedForecastSet(
        round_name=round_name,
        forecast_due_date=datetime.strptime(round_name, "%Y-%m-%d").date(),
        night=NIGHT,
        source_types=SOURCE_TYPES,
        **({"resolved_in_round": resolved, "fields": TEAM} | parts),
    )
    spec = SPECS[leaderboard]
    assert isinstance(spec, ForecastLeaderboardSpec)
    return all(drop(forecast_set) is None for drop in spec.forecast_set_filters)


def forecasts(market: int, imputed_market: int) -> pd.DataFrame:
    rows = [
        {"source": "metaculus", "resolved": True, "imputed": i < imputed_market}
        for i in range(market)
    ]
    return pd.DataFrame(rows)


def test_binary_publishes_the_tournament_and_the_preliminary_leaderboards():
    assert list(SPECS) == ["tournament", "preliminary"]
    assert SPECS["tournament"].ranking_column == "brier_index_overall"
    assert SPECS["preliminary"].ranking_column == "brier_index_dataset"
    assert [spec.question_subset for spec in SPECS.values()] == [
        QuestionSubset.ALL,
        QuestionSubset.DATASET_ONLY,
    ]


def test_each_leaderboard_shows_today_s_columns_and_ranks_by_one_of_them():
    identity = ["rank", "team", "model_organization", "model"]
    comparisons = ["supers_beat_forecaster", "forecaster_beats_public"]
    scores = [
        key
        for subset in ("dataset", "market", "overall")
        for key in (f"brier_index_{subset}", f"brier_index_{subset}_ci")
    ]

    assert [c.key for c in SPECS["tournament"].columns] == [*identity, *scores, *comparisons]
    assert [c.key for c in SPECS["preliminary"].columns] == [*identity, *scores[:2], *comparisons]
    for spec in SPECS.values():
        assert spec.ranking_column in [column.key for column in spec.columns]


def test_the_tournament_keeps_rounds_at_least_50_days_old_and_the_preliminary_every_round():
    assert kept("tournament", "2026-04-12")
    assert not kept("tournament", "2026-04-13")
    assert kept("preliminary", "2026-05-31")


@pytest.mark.parametrize(
    "market, dataset, tournament, preliminary",
    [(50, 225, True, True), (49, 225, False, True), (50, 224, False, False), (0, 225, False, True)],
)
def test_each_leaderboard_keeps_rounds_with_enough_resolved_questions(
    market, dataset, tournament, preliminary
):
    resolved = {SourceType.MARKET: market, SourceType.DATASET: dataset}

    assert kept("tournament", resolved_in_round=resolved) is tournament
    assert kept("preliminary", resolved_in_round=resolved) is preliminary


@pytest.mark.parametrize("leaderboard", ["tournament", "preliminary"])
def test_each_leaderboard_keeps_eligible_forecast_sets_with_at_most_5_percent_imputed(leaderboard):
    assert kept(leaderboard, forecasts=forecasts(market=60, imputed_market=3))
    assert not kept(leaderboard, forecasts=forecasts(market=60, imputed_market=4))
    assert not kept(leaderboard, fields={**TEAM, "leaderboard_eligible": False})


def test_the_dataset_question_effects_leave_out_llm_runs_a_year_old():
    adjust = binary.scoring.difficulty_adjustment
    assert adjust is not None
    rows = brier(make_leaderboard_entries(n_dataset=60, n_market=20))
    rows = rows[rows["source"] == "fred"].reset_index(drop=True)
    questions = rows.drop_duplicates("question_pk")

    def effects(llm_age: int | None) -> pd.Series:
        llm = questions.assign(
            model="llm",
            model_organization="Anthropic",
            model_pk="ForecastBench_Anthropic_llm",
            model_age_at_due_date=llm_age,
            brier_score=[(i % 9) / 10 for i in range(len(questions))],
        )
        scores = rows if llm_age is None else pd.concat([rows, llm], ignore_index=True)
        adjusted = adjust(scores, SourceType.DATASET)
        return adjusted.groupby("question_pk")["question_fixed_effect"].first()

    assert effects(365).equals(effects(None))
    assert not effects(364).equals(effects(None))


def test_the_comparison_forecasters_are_the_dummies_and_the_llm_crowds():
    assert binary.scoring.comparison_forecasters == [
        *binary.forecasters.dummy_forecasters,
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean log odds with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) median with news",
    ]
    assert list(binary.forecasters.dummy_forecasters) == [
        "Always 0.5",
        "Always 1",
        "Always 0",
        "Random Uniform",
        "Imputed Forecaster",
    ]


def test_the_human_baselines_are_the_two_the_leaderboard_computation_knows():
    assert binary.scoring.human_baselines == [
        _leaderboard.HUMAN_SUPERFORECASTER["model"],
        _leaderboard.HUMAN_PUBLIC["model"],
    ]


def test_binary_scores_with_brier_and_bootstraps_1999_replicates():
    assert binary.scoring.scoring_rules == [brier]
    assert binary.scoring.n_bootstrap_replicates == 1999
