"""Unit tests for the one-public-submission-per-team rule on leaderboard entries."""

from datetime import date

import pandas as pd
import pytest

from helpers import constants
from leaderboard import main as leaderboard_main
from leaderboard.main import drop_teams_with_multiple_public_submissions


def _entry(
    forecast_due_date: str, organization: str, model: str, public_team_hash: str | None = None
) -> pd.DataFrame:
    """Build a leaderboard entry the way `get_df_info` leaves it.

    Without a `public_team_hash` the team name identifies the team.
    """
    return pd.DataFrame(
        {
            "id": ["q1", "q2"],
            "organization": organization,
            "public_team_hash": public_team_hash,
            "team_id": public_team_hash or organization,
            "model": model,
            "forecast_due_date": date.fromisoformat(forecast_due_date),
        }
    )


def _keys(entries: list) -> list:
    return [
        (e["forecast_due_date"].iloc[0].isoformat(), e["organization"].iloc[0], e["model"].iloc[0])
        for e in entries
    ]


@pytest.fixture
def slack_messages(monkeypatch):
    """Capture Slack messages instead of sending them."""
    messages = []
    monkeypatch.setattr(leaderboard_main.slack, "send_message", messages.append, raising=False)
    return messages


def test_public_team_with_multiple_submissions_in_a_round_is_removed(slack_messages):
    entries = [
        _entry("2026-11-22", "Fabricated Team A", "model-a"),
        _entry("2026-11-22", "Fabricated Team A", "model-b"),
        _entry("2026-11-22", "Fabricated Team B", "model-c"),
        _entry("2026-12-06", "Fabricated Team A", "model-a"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert _keys(kept) == [
        ("2026-11-22", "Fabricated Team B", "model-c"),
        ("2026-12-06", "Fabricated Team A", "model-a"),
    ]
    assert len(slack_messages) == 1
    assert "Fabricated Team A" in slack_messages[0]
    assert "2026-11-22" in slack_messages[0]
    assert "Fabricated Team B" not in slack_messages[0]


def test_teams_with_the_same_name_and_different_hashes_are_different_teams(slack_messages):
    entries = [
        _entry("2026-11-22", "Shared Name", "a", public_team_hash="aaaa1111"),
        _entry("2026-11-22", "Shared Name", "b", public_team_hash="bbbb2222"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert _keys(kept) == _keys(entries)
    assert slack_messages == []


def test_one_team_that_submits_under_two_names_in_a_round_is_removed(slack_messages):
    entries = [
        _entry("2026-11-22", "Old Name", "a", public_team_hash="aaaa1111"),
        _entry("2026-11-22", "New Name", "b", public_team_hash="aaaa1111"),
        _entry("2026-11-22", "Fabricated Team B", "model-c", public_team_hash="cccc3333"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert _keys(kept) == [("2026-11-22", "Fabricated Team B", "model-c")]
    assert len(slack_messages) == 1
    assert "Old Name" in slack_messages[0]
    assert "New Name" in slack_messages[0]
    assert "Fabricated Team B" not in slack_messages[0]


def test_anonymous_and_forecastbench_entries_are_not_limited(slack_messages):
    entries = [
        _entry("2026-11-22", "Anonymous 900001", "a"),
        _entry("2026-11-22", "Anonymous 900001", "b"),
        _entry("2026-11-22", "anonymous 900001", "c"),
        _entry("2026-11-22", "Anonymous900002", "d"),
        _entry("2026-11-22", "Anonymous900002", "e"),
        _entry("2026-11-22", constants.BENCHMARK_NAME, "gpt"),
        _entry("2026-11-22", constants.BENCHMARK_NAME, "claude"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert _keys(kept) == _keys(entries)
    assert slack_messages == []


@pytest.mark.parametrize("forecast_due_date", ["2026-10-25", "2026-11-08", "2026-11-20"])
def test_rounds_on_or_before_cutoff_are_not_limited(slack_messages, forecast_due_date):
    entries = [
        _entry(forecast_due_date, "Fabricated Team A", "model-a"),
        _entry(forecast_due_date, "Fabricated Team A", "model-b"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert _keys(kept) == _keys(entries)
    assert slack_messages == []


def test_team_with_a_hash_is_limited_when_its_name_starts_with_anonymous(slack_messages):
    entries = [
        _entry("2026-11-22", "Anonymous Research", "a", public_team_hash="aaaa1111"),
        _entry("2026-11-22", "Anonymous Research", "b", public_team_hash="aaaa1111"),
    ]

    kept = drop_teams_with_multiple_public_submissions(entries)

    assert kept == []
    assert len(slack_messages) == 1
    assert "Anonymous Research" in slack_messages[0]
