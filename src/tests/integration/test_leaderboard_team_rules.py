"""Integration: the team rules, from processed forecast files to the leaderboard files.

Runs the real compile, scoring, and writers of the preliminary leaderboard in a ``local_bucket``.
A removed team is in no file. A hidden model is in the git CSV with an empty rank and is not in the
website JS. A visible model is in both, with a rank.
"""

import ast
import re
from datetime import date
from unittest.mock import patch

import pandas as pd

from helpers import data_utils, env
from leaderboard import main as lb
from tests.factories import make_processed_forecast_set

_FORECASTBENCH = lb.constants.BENCHMARK_NAME
_TODAY = date(2027, 1, 1)
_OVER_365_DAYS_AGO = "2025-11-01"
_OVER_180_DAYS_AGO = "2026-05-01"
_ROUND_1 = "2026-10-01"
_ROUND_2 = "2026-10-15"
_ROUND_3 = "2026-11-01"

_N_DATASET_QUESTIONS = 30
_N_MARKET_QUESTIONS = 10


def _forecasts(error: float, seed: int) -> list[dict]:
    """Return forecasts with about the given error, different for each seed."""
    rows = []
    for i in range(_N_DATASET_QUESTIONS + _N_MARKET_QUESTIONS):
        resolved_to = float(i % 2)
        row_error = min(max(error + ((i * 7 + seed * 3) % 11) * 0.02, 0.02), 0.95)
        rows.append(
            {
                "id": f"q{i}",
                "source": "fred" if i < _N_DATASET_QUESTIONS else "metaculus",
                "forecast": (1.0 - row_error) if resolved_to == 1.0 else row_error,
                "resolved_to": resolved_to,
            }
        )
    return rows


def _seed(local_bucket, due: str, team: str, model: str, seed: int, **fields: object) -> None:
    payload = make_processed_forecast_set(
        _forecasts(error=0.2, seed=seed),
        organization=team,
        model=model,
        model_organization=team,
        forecast_due_date=due,
        **fields,
    )
    local_bucket.seed_processed_forecast_set(due, f"{due}.external.{model}.json", payload)


def _seed_forecastbench_models(local_bucket, due: str) -> None:
    """Seed the ForecastBench models that the leaderboard needs in each round."""
    models = {
        lb.BASELINE_ORG_NAIVE_MODEL["model"]: 0.40,
        lb.ALWAYS_05_MODEL["model"]: 0.50,
        "Imputed Forecaster": 0.45,
        lb.HUMAN_SUPERFORECASTER["model"]: 0.15,
        lb.HUMAN_PUBLIC["model"]: 0.30,
    }
    for seed, (model, error) in enumerate(models.items()):
        forecasts = _forecasts(error=error, seed=seed)
        if model == lb.ALWAYS_05_MODEL["model"]:
            forecasts = [{**row, "forecast": 0.5} for row in forecasts]
        payload = make_processed_forecast_set(
            forecasts,
            organization=_FORECASTBENCH,
            model=model,
            model_organization=_FORECASTBENCH,
            forecast_due_date=due,
        )
        filename = data_utils.get_forecast_filename(due, model)
        local_bucket.seed_processed_forecast_set(due, filename, payload)


def _embedded_models(path) -> set:
    """Return the model names embedded in a leaderboard JS file."""
    embedded = re.search(r"const data = (\[.*\]);", path.read_text(encoding="utf-8"))
    return {row["Model"] for row in ast.literal_eval(embedded.group(1))}


def test_team_rules_decide_what_the_git_and_website_leaderboards_list(
    local_bucket, freeze_today, monkeypatch
):
    freeze_today(_TODAY)
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    monkeypatch.setattr(lb.slack, "send_message", lambda message: None)
    for due in [_OVER_365_DAYS_AGO, _OVER_180_DAYS_AGO, _ROUND_1, _ROUND_2, _ROUND_3]:
        _seed_forecastbench_models(local_bucket, due)

    _seed(local_bucket, _ROUND_1, "Old Name", "renamed-oldest", 11, public_team_hash="aaaa1111")
    _seed(local_bucket, _ROUND_2, "Old Name", "renamed-second", 12, public_team_hash="aaaa1111")
    _seed(local_bucket, _ROUND_3, "New Name", "renamed-third", 13, public_team_hash="aaaa1111")
    _seed(local_bucket, _ROUND_3, "New Name", "renamed-fourth", 14, public_team_hash="aaaa1111")
    _seed(local_bucket, _ROUND_2, "Shared Name", "first-team-a", 21, public_team_hash="bbbb2222")
    _seed(local_bucket, _ROUND_3, "Shared Name", "first-team-b", 22, public_team_hash="bbbb2222")
    _seed(local_bucket, _ROUND_2, "Shared Name", "second-team-a", 23, public_team_hash="cccc3333")
    _seed(local_bucket, _ROUND_3, "Shared Name", "second-team-b", 24, public_team_hash="cccc3333")
    _seed(local_bucket, _ROUND_3, "Anonymous900002", "anonymous-model", 31)
    _seed(local_bucket, _OVER_365_DAYS_AGO, "Stale", "stale-model", 41, public_team_hash="dddd4444")
    _seed(local_bucket, _OVER_180_DAYS_AGO, "Quiet", "quiet-model", 51, public_team_hash="eeee5555")

    with patch.object(lb, "MIN_NUM_DATASET_QUESTIONS", 5), patch.object(lb, "N_REPLICATES", 3):
        entries, _ = lb.download_and_compile_processed_forecast_files(
            bucket=env.PROCESSED_FORECAST_SETS_BUCKET,
            min_days=0,
            min_num_market_questions=0,
        )
        lb.make_preliminary_leaderboard(leaderboard_entries=entries)

    leaderboards = (
        local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"] / "leaderboards"
    )
    df_git = pd.read_csv(
        leaderboards / "csv/leaderboard_preliminary.csv", dtype=str, keep_default_na=False
    )
    on_website = _embedded_models(leaderboards / "js/leaderboard_preliminary_full.js")

    def status(model: str, rank: str) -> str:
        if rank and model in on_website:
            return "visible"
        if not rank and model not in on_website:
            return "hidden"
        return "git and website disagree"

    df_external = df_git[df_git["Team"] != _FORECASTBENCH]
    statuses = {
        model: status(model, rank) for model, rank in zip(df_external["Model"], df_external["Rank"])
    }
    assert statuses == {
        "renamed-oldest": "hidden",
        "renamed-second": "visible",
        "renamed-third": "visible",
        "renamed-fourth": "visible",
        "first-team-a": "visible",
        "first-team-b": "visible",
        "second-team-a": "visible",
        "second-team-b": "visible",
        "anonymous-model": "hidden",
        "quiet-model": "hidden",
    }
