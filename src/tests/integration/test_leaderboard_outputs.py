"""Integration: the leaderboard files written for git and for the website, in a ``local_bucket``.

The git files (HTML and CSV for the datasets repo) list every scored model. The website files (JS
tables and the Explore graph CSV) list only the models that are not hidden. Only those models get a
rank number; a hidden model keeps its place in score order with an empty rank.
"""

import ast
import re
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from leaderboard import main as lb

_SUPERS = lb.HUMAN_SUPERFORECASTER["model"]
_PUBLIC = lb.HUMAN_PUBLIC["model"]

_MODELS = [
    ("Anonymous 900001", "anon-top", 90.0, True),
    (lb.constants.BENCHMARK_NAME, _SUPERS, 80.0, False),
    ("NamedTeam", "older-model", 70.0, True),
    ("NamedTeam", "newest-model", 60.0, False),
    ("Anonymous 900002", "anon-mid", 50.0, True),
    (lb.constants.BENCHMARK_NAME, _PUBLIC, 40.0, False),
]

_ALL_RANKED = [
    ("", "anon-top"),
    (1, _SUPERS),
    ("", "older-model"),
    (2, "newest-model"),
    ("", "anon-mid"),
    (3, _PUBLIC),
]
_VISIBLE_RANKED = [(1, _SUPERS), (2, "newest-model"), (3, _PUBLIC)]


def _scored_leaderboard(models: list) -> pd.DataFrame:
    """Return a scored leaderboard frame with the columns the leaderboard writers read.

    Args:
        models (list): One (team, model, score, hidden) tuple per model.
    """
    rows = []
    for team, model, score, hidden in models:
        row = {
            "organization": team,
            "model_organization": team,
            "model": model,
            "pct_times_best_performer": 0.0,
            "pct_times_top_5_percentile": 0.0,
            "model_release_date": date(2025, 1, 1),
            "hidden": hidden,
        }
        for question_type in ["dataset", "market", "overall"]:
            row[f"{lb.BRIER_INDEX_COL_PREFIX}_{question_type}"] = score
            row[f"{lb.BRIER_INDEX_COL_PREFIX}_{question_type}_ci_lower"] = score - 1
            row[f"{lb.BRIER_INDEX_COL_PREFIX}_{question_type}_ci_upper"] = score + 1
            row[f"n_{question_type}"] = 300
            row[f"peer_score_{question_type}"] = 0.0
            row[f"brier_skill_score_{question_type}"] = 0.0
            row[f"{lb.two_way_fixed_effects.__name__}_{question_type}"] = 0.2
        for comparison in lb.HUMAN_MODELS:
            row[lb.get_comparison_p_val_col(comparison)] = 0.5
        rows.append(row)
    return pd.DataFrame(rows)


@pytest.fixture
def public_release(local_bucket, monkeypatch) -> Path:
    """Return the directory that stands in for the public release bucket."""
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    return local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"] / "leaderboards"


def _embedded_ranks(path: Path) -> list:
    """Return (rank, model) for each row embedded in a leaderboard HTML or JS file."""
    embedded = re.search(r"const (?:data|rawData) = (\[.*\]);", path.read_text(encoding="utf-8"))
    return [(row["Rank"], row["Model"]) for row in ast.literal_eval(embedded.group(1))]


def _csv_ranks(path: Path) -> list:
    """Return (rank, model) for each row of a leaderboard CSV file; an empty rank is ""."""
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    return [(int(rank) if rank else "", model) for rank, model in zip(df["Rank"], df["Model"])]


def _write_tournament_leaderboard(models: list = _MODELS) -> None:
    lb.write_leaderboard(
        df=_scored_leaderboard(models),
        primary_scoring_func=lb.two_way_fixed_effects,
        leaderboard_type=lb.LeaderboardType.TOURNAMENT,
    )


def _write_preliminary_leaderboard() -> None:
    lb.write_preliminary_leaderboard(
        df=_scored_leaderboard(_MODELS),
        primary_scoring_func=lb.two_way_fixed_effects,
    )


def test_git_leaderboard_lists_every_model_and_ranks_only_visible_models(public_release):
    _write_tournament_leaderboard()

    assert _csv_ranks(public_release / "csv/leaderboard_tournament.csv") == _ALL_RANKED
    assert _embedded_ranks(public_release / "html/leaderboard_tournament.html") == _ALL_RANKED


def test_tied_visible_models_share_the_lowest_rank_and_hidden_models_do_not_count(
    public_release,
):
    _write_tournament_leaderboard(
        [
            (lb.constants.BENCHMARK_NAME, _SUPERS, 80.0, False),
            ("NamedTeam", "tied-a", 60.0, False),
            ("OtherTeam", "tied-b", 60.0, False),
            ("Anonymous 900001", "anon-tied", 60.0, True),
            (lb.constants.BENCHMARK_NAME, _PUBLIC, 40.0, False),
        ]
    )

    ranks = {
        model: rank for rank, model in _csv_ranks(public_release / "csv/leaderboard_tournament.csv")
    }
    assert ranks == {_SUPERS: 1, "tied-a": 2, "tied-b": 2, "anon-tied": "", _PUBLIC: 4}


def test_website_leaderboards_list_only_visible_models(public_release):
    _write_tournament_leaderboard()

    assert _embedded_ranks(public_release / "js/leaderboard_tournament_full.js") == _VISIBLE_RANKED
    assert (
        _embedded_ranks(public_release / "js/leaderboard_tournament_compact.js") == _VISIBLE_RANKED
    )


def test_explore_graph_data_lists_only_visible_models(public_release):
    _write_tournament_leaderboard()

    df_graph = pd.read_csv(public_release / "csv/sota_graph_tournament.csv")
    assert df_graph["Model"].tolist() == [model for _, model in _VISIBLE_RANKED]


def test_preliminary_git_leaderboard_lists_every_model_and_ranks_only_visible_models(
    public_release,
):
    _write_preliminary_leaderboard()

    assert _csv_ranks(public_release / "csv/leaderboard_preliminary.csv") == _ALL_RANKED
    assert _embedded_ranks(public_release / "html/leaderboard_preliminary.html") == _ALL_RANKED


def test_preliminary_website_leaderboard_lists_only_visible_models(public_release):
    _write_preliminary_leaderboard()

    assert _embedded_ranks(public_release / "js/leaderboard_preliminary_full.js") == _VISIBLE_RANKED
