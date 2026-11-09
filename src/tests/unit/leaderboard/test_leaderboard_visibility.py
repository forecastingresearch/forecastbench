"""Unit tests for removing inactive external teams and hiding older external models."""

from datetime import date, timedelta

import pandas as pd

from helpers import constants
from leaderboard.main import mark_hidden_models, remove_inactive_external_teams

TODAY = date(2027, 6, 1)
SCORE_COL = "brier_index_overall"


def _days_ago(days: int) -> date:
    return TODAY - timedelta(days=days)


def _entry(
    organization: str, model: str, days_ago: int, public_team_hash: str | None = None
) -> pd.DataFrame:
    """One processed forecast file, the way `get_df_info` leaves it.

    Without a `public_team_hash` the team name identifies the team.
    """
    return pd.DataFrame(
        {
            "id": ["q1", "q2"],
            "organization": organization,
            "public_team_hash": public_team_hash,
            "team_id": public_team_hash or organization,
            "model": model,
            "model_pk": f"{organization}_{model}",
            "forecast_due_date": _days_ago(days_ago),
        }
    )


def _entry_keys(entries: list) -> list:
    return [(e["organization"].iloc[0], e["model"].iloc[0]) for e in entries]


def test_team_without_a_submission_in_365_days_is_removed():
    entries = [
        _entry("Stale", "old", 400),
        _entry("Stale", "older", 366),
        _entry("Active", "old", 700),
        _entry("Active", "new", 365),
        _entry(constants.BENCHMARK_NAME, "gpt", 900),
    ]

    kept = remove_inactive_external_teams(entries, today=TODAY)

    assert _entry_keys(kept) == [
        ("Active", "old"),
        ("Active", "new"),
        (constants.BENCHMARK_NAME, "gpt"),
    ]


def test_team_that_changed_its_name_is_one_team_for_the_365_day_rule():
    entries = [
        _entry("Old Name", "old", 400, public_team_hash="aaaa1111"),
        _entry("New Name", "new", 30, public_team_hash="aaaa1111"),
    ]

    kept = remove_inactive_external_teams(entries, today=TODAY)

    assert _entry_keys(kept) == [("Old Name", "old"), ("New Name", "new")]


def test_teams_with_the_same_name_are_different_teams_for_the_365_day_rule():
    entries = [
        _entry("Shared Name", "stale", 400, public_team_hash="aaaa1111"),
        _entry("Shared Name", "active", 30, public_team_hash="bbbb2222"),
    ]

    kept = remove_inactive_external_teams(entries, today=TODAY)

    assert _entry_keys(kept) == [("Shared Name", "active")]


def _hidden_by_model(entries: list, scores: dict = None) -> dict:
    """Score each model, mark hidden models, and return {(team, model): hidden}."""
    df_forecasts = pd.concat(entries, ignore_index=True)
    df_leaderboard = df_forecasts[["organization", "model", "model_pk"]].drop_duplicates()
    scores = scores or {}
    df_leaderboard[SCORE_COL] = [
        scores.get(model, 50.0) for model in df_leaderboard["model"].tolist()
    ]
    df_marked = mark_hidden_models(
        df_leaderboard=df_leaderboard,
        df_forecasts=df_forecasts,
        today=TODAY,
        score_col=SCORE_COL,
    )
    return {(row.organization, row.model): row.hidden for row in df_marked.itertuples(index=False)}


def test_team_without_a_submission_in_180_days_is_hidden():
    hidden = _hidden_by_model([_entry("Quiet", "a", 181), _entry("Quiet", "b", 200)])

    assert hidden == {("Quiet", "a"): True, ("Quiet", "b"): True}


def test_team_with_a_submission_180_days_ago_is_visible():
    hidden = _hidden_by_model([_entry("Edge", "a", 180)])

    assert hidden == {("Edge", "a"): False}


def test_active_team_shows_its_three_most_recently_submitted_models():
    hidden = _hidden_by_model(
        [
            _entry("Team", "m1", 100),
            _entry("Team", "m2", 80),
            _entry("Team", "m3", 60),
            _entry("Team", "m4", 40),
            _entry("Team", "m5", 180),
        ]
    )

    assert hidden == {
        ("Team", "m1"): True,
        ("Team", "m2"): False,
        ("Team", "m3"): False,
        ("Team", "m4"): False,
        ("Team", "m5"): True,
    }


def test_resubmitted_model_counts_once_with_its_latest_round():
    hidden = _hidden_by_model(
        [
            _entry("Team", "repeat", 90),
            _entry("Team", "repeat", 10),
            _entry("Team", "m2", 70),
            _entry("Team", "m3", 50),
            _entry("Team", "m4", 30),
        ]
    )

    assert hidden == {
        ("Team", "repeat"): False,
        ("Team", "m2"): True,
        ("Team", "m3"): False,
        ("Team", "m4"): False,
    }


def test_models_from_the_same_round_keep_the_better_scores_visible():
    hidden = _hidden_by_model(
        [
            _entry("Team", "weak", 20),
            _entry("Team", "strong", 20),
            _entry("Team", "middle", 20),
            _entry("Team", "best", 20),
        ],
        scores={"weak": 10.0, "strong": 70.0, "middle": 50.0, "best": 90.0},
    )

    assert hidden == {
        ("Team", "weak"): True,
        ("Team", "strong"): False,
        ("Team", "middle"): False,
        ("Team", "best"): False,
    }


def test_team_that_changed_its_name_shows_three_models_in_total():
    hidden = _hidden_by_model(
        [
            _entry("Old Name", "m1", 100, public_team_hash="aaaa1111"),
            _entry("Old Name", "m2", 80, public_team_hash="aaaa1111"),
            _entry("New Name", "m3", 60, public_team_hash="aaaa1111"),
            _entry("New Name", "m4", 40, public_team_hash="aaaa1111"),
        ]
    )

    assert hidden == {
        ("Old Name", "m1"): True,
        ("Old Name", "m2"): False,
        ("New Name", "m3"): False,
        ("New Name", "m4"): False,
    }


def test_teams_with_the_same_name_each_show_their_own_three_models():
    entries = [
        _entry("Shared Name", f"a{i}", 10 * i, public_team_hash="aaaa1111") for i in range(1, 5)
    ]
    entries += [
        _entry("Shared Name", f"b{i}", 10 * i, public_team_hash="bbbb2222") for i in range(1, 5)
    ]

    hidden = _hidden_by_model(entries)

    assert hidden == {
        ("Shared Name", "a1"): False,
        ("Shared Name", "a2"): False,
        ("Shared Name", "a3"): False,
        ("Shared Name", "a4"): True,
        ("Shared Name", "b1"): False,
        ("Shared Name", "b2"): False,
        ("Shared Name", "b3"): False,
        ("Shared Name", "b4"): True,
    }


def test_teams_with_the_same_name_are_different_teams_for_the_180_day_rule():
    hidden = _hidden_by_model(
        [
            _entry("Shared Name", "quiet", 181, public_team_hash="aaaa1111"),
            _entry("Shared Name", "active", 30, public_team_hash="bbbb2222"),
        ]
    )

    assert hidden == {("Shared Name", "quiet"): True, ("Shared Name", "active"): False}


def test_anonymous_teams_are_hidden_and_forecastbench_is_never_hidden():
    hidden = _hidden_by_model(
        [
            _entry("Anonymous 900007", "a", 10),
            _entry("Anonymous900002", "no-space", 10),
            _entry(constants.BENCHMARK_NAME, "m1", 400),
            _entry(constants.BENCHMARK_NAME, "m2", 30),
            _entry(constants.BENCHMARK_NAME, "m3", 20),
            _entry(constants.BENCHMARK_NAME, "m4", 10),
        ]
    )

    assert hidden == {
        ("Anonymous 900007", "a"): True,
        ("Anonymous900002", "no-space"): True,
        (constants.BENCHMARK_NAME, "m1"): False,
        (constants.BENCHMARK_NAME, "m2"): False,
        (constants.BENCHMARK_NAME, "m3"): False,
        (constants.BENCHMARK_NAME, "m4"): False,
    }


def test_team_with_a_hash_is_not_hidden_when_its_name_starts_with_anonymous():
    hidden = _hidden_by_model([_entry("Anonymous Research", "a", 10, public_team_hash="aaaa1111")])

    assert hidden == {("Anonymous Research", "a"): False}
