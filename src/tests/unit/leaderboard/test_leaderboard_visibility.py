"""Unit tests for hiding external models."""

import pandas as pd

from helpers import constants
from leaderboard.main import mark_hidden_models


def _entry(organization: str, model: str, public_team_hash: str | None = None) -> pd.DataFrame:
    """One processed forecast file, the way `get_df_info` leaves it.

    Without a `public_team_hash` the team name identifies the team.
    """
    return pd.DataFrame(
        {
            "id": ["q1", "q2"],
            "organization": organization,
            "public_team_hash": public_team_hash,
            "model": model,
            "model_pk": f"{organization}_{model}",
        }
    )


def _hidden_by_model(entries: list) -> dict:
    """Mark hidden models and return {(team, model): hidden}."""
    df_forecasts = pd.concat(entries, ignore_index=True)
    df_leaderboard = df_forecasts[["organization", "model", "model_pk"]].drop_duplicates()
    df_marked = mark_hidden_models(df_leaderboard=df_leaderboard, df_forecasts=df_forecasts)
    return {(row.organization, row.model): row.hidden for row in df_marked.itertuples(index=False)}


def test_anonymous_teams_are_hidden_and_other_teams_are_not():
    hidden = _hidden_by_model(
        [
            _entry("Anonymous 900007", "a"),
            _entry("Anonymous900002", "no-space"),
            _entry("Fabricated Team A", "b", public_team_hash="aaaa1111"),
            _entry(constants.BENCHMARK_NAME, "m1"),
        ]
    )

    assert hidden == {
        ("Anonymous 900007", "a"): True,
        ("Anonymous900002", "no-space"): True,
        ("Fabricated Team A", "b"): False,
        (constants.BENCHMARK_NAME, "m1"): False,
    }


def test_team_with_a_hash_is_not_hidden_when_its_name_starts_with_anonymous():
    hidden = _hidden_by_model([_entry("Anonymous Research", "a", public_team_hash="aaaa1111")])

    assert hidden == {("Anonymous Research", "a"): False}
