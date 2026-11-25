"""Integration: the resolve step, run by the worker, from raw forecast set to processed one.

The worker runs the task the orchestrator sets for one round against a ``local_bucket``. Patched:
the storage adapter's ``load_question_bank`` (a GCS freshness check in production), the worker's
``load_hash_mapping`` (leaves a stale ``/tmp`` copy on a miss), the datasets repository adapter's
``read_question_set_json`` (a GitHub fetch) and ``slack.send_message``.
"""

import contextlib
from datetime import date
from unittest.mock import patch

import pytest

from adapters import gcs_storage, git_datasets_repository, slack
from core.types import SourceQuestionBank
from main import worker
from pipeline.forecasting import QuestionSetNotResolvedError
from tests.factories import make_question_df, make_raw_forecast_set, make_resolution_df

_DUE = "2025-01-01"
_FILENAME = f"{_DUE}.OrgA.modela.json"


def _question_bank() -> dict:
    """A metaculus market resolved to 1.0 and a fred series that rises, then falls."""
    metaculus = SourceQuestionBank(
        dfq=make_question_df(
            [
                {
                    "id": "metaculus1",
                    "source": "metaculus",
                    "resolved": True,
                    "market_info_resolution_datetime": "2025-01-31T00:00:00Z",
                }
            ]
        ),
        dfr=make_resolution_df(
            [
                {"id": "metaculus1", "date": "2025-01-01", "value": 0.6},
                {
                    "id": "metaculus1",
                    "date": "2025-01-31",
                    "value": 1.0,
                },
            ]
        ),
    )
    fred = SourceQuestionBank(
        dfq=make_question_df([{"id": "fred1", "source": "fred"}]),
        dfr=make_resolution_df(
            [
                {"id": "fred1", "date": "2025-01-01", "value": 100},  # baseline at due date
                {"id": "fred1", "date": "2025-01-08", "value": 110},  # +7 days: rose
                {"id": "fred1", "date": "2025-01-31", "value": 90},  # +30 days: fell
            ]
        ),
    )
    return {"metaculus": metaculus, "fred": fred}


_LLM_QSET = {
    "questions": [
        {"id": "metaculus1", "source": "metaculus", "resolution_dates": "N/A"},
        {"id": "fred1", "source": "fred", "resolution_dates": ["2025-01-08", "2025-01-31"]},
    ]
}
_HUMAN_QSET = {
    "questions": [{"id": "metaculus1", "source": "metaculus", "resolution_dates": "N/A"}]
}


def _drive(monkeypatch, freeze_today, question_bank: dict, posts: list[str] | None = None) -> None:
    """Run the worker on the round with the GCP and git seams patched; keep what it posts."""
    for name, value in {
        "NIGHT": "2025-02-01",  # ten days or more after the round, so its dates are resolved
        "STAGE": "binary.resolve_forecasts",
        "UNITS": "binary",
        "KEYS": _DUE,
        "CLOUD_RUN_TASK_INDEX": "0",
    }.items():
        monkeypatch.setenv(name, value)
    freeze_today(date(2025, 2, 1))  # a market resolves to the clock's yesterday at most
    posts = [] if posts is None else posts

    with contextlib.ExitStack() as stack:
        stack.enter_context(
            patch.object(gcs_storage, "load_question_bank", return_value=question_bank)
        )
        stack.enter_context(patch.object(worker, "load_hash_mapping", return_value=""))
        stack.enter_context(
            patch.object(
                slack, "send_message", side_effect=lambda message="": posts.append(message)
            )
        )
        stack.enter_context(
            patch.object(
                git_datasets_repository,
                "read_question_set_json",
                side_effect=lambda filename, run_locally=False: (
                    _LLM_QSET if "llm" in filename else _HUMAN_QSET
                ),
            )
        )
        worker.main()


def _run_driver(
    local_bucket,
    monkeypatch,
    freeze_today,
    forecasts: list[dict],
    *,
    eligible: bool = True,
    organization: str = "OrgA",
    model: str = "ModelA",
    model_organization: str = "OrgA",
) -> dict:
    """Seed inputs, patch the GCP/git seams, run the worker, return the processed file."""
    raw = make_raw_forecast_set(
        forecasts,
        organization=organization,
        model=model,
        model_organization=model_organization,
        question_set=f"{_DUE}-llm.json",
        leaderboard_eligible=eligible,
    )
    local_bucket.seed_forecast_set(_DUE, _FILENAME, raw)

    _drive(monkeypatch, freeze_today, _question_bank())

    return local_bucket.read_processed_forecast_set(_DUE, _FILENAME)


def _full_forecasts() -> list[dict]:
    return [
        {
            "id": "metaculus1",
            "source": "metaculus",
            "forecast": 0.9,
            "resolution_date": "2025-01-31",
        },
        {"id": "fred1", "source": "fred", "forecast": 0.7, "resolution_date": "2025-01-08"},
        {"id": "fred1", "source": "fred", "forecast": 0.3, "resolution_date": "2025-01-31"},
    ]


def test_resolves_and_writes_processed_file(local_bucket, monkeypatch, freeze_today):
    processed = _run_driver(local_bucket, monkeypatch, freeze_today, _full_forecasts())

    # The processed-file schema the leaderboard later reads.
    assert set(processed) >= {
        "organization",
        "model",
        "model_organization",
        "forecast_due_date",
        "question_set",
        "leaderboard_eligible",
        "forecasts",
    }
    assert processed["organization"] == "OrgA"
    assert processed["forecast_due_date"] == _DUE

    rows = processed["forecasts"]
    (metaculus,) = [r for r in rows if r["id"] == "metaculus1"]
    assert metaculus["resolved"] is True and metaculus["resolved_to"] == 1.0
    assert metaculus["imputed"] is False and metaculus["forecast"] == 0.9
    fred = {r["resolution_date"][:10]: r for r in rows if r["id"] == "fred1"}
    assert fred["2025-01-08"]["resolved_to"] == 1.0
    assert fred["2025-01-31"]["resolved_to"] == 0.0
    assert all(r["imputed"] is False for r in fred.values())

    published = local_bucket.read_json(
        "PUBLIC_RELEASE_BUCKET", f"datasets/resolution_sets/{_DUE}_resolution_set.json"
    )
    assert published["forecast_due_date"] == _DUE
    assert {r["id"] for r in published["resolutions"]} == {"metaculus1", "fred1"}


def test_imputes_missing_forecast(local_bucket, monkeypatch, freeze_today):
    partial = [
        {
            "id": "metaculus1",
            "source": "metaculus",
            "forecast": 0.9,
            "resolution_date": "2025-01-31",
        },
        {"id": "fred1", "source": "fred", "forecast": 0.7, "resolution_date": "2025-01-08"},
    ]
    processed = _run_driver(local_bucket, monkeypatch, freeze_today, partial)

    fred = {r["resolution_date"][:10]: r for r in processed["forecasts"] if r["id"] == "fred1"}
    assert fred["2025-01-08"]["imputed"] is False and fred["2025-01-08"]["forecast"] == 0.7
    assert fred["2025-01-31"]["imputed"] is True and fred["2025-01-31"]["forecast"] == 0.5


def test_imputed_forecaster_fills_market_value_not_default(local_bucket, monkeypatch, freeze_today):
    # The Imputed Forecaster's missing market forecast takes the market value on the due date
    # (0.6 here), not the 0.5 default.
    partial = [
        {"id": "fred1", "source": "fred", "forecast": 0.7, "resolution_date": "2025-01-08"},
    ]
    processed = _run_driver(
        local_bucket,
        monkeypatch,
        freeze_today,
        partial,
        organization="ForecastBench",
        model="Imputed Forecaster",
        model_organization="ForecastBench",
    )
    (metaculus,) = [r for r in processed["forecasts"] if r["id"] == "metaculus1"]
    assert metaculus["imputed"] is True
    assert metaculus["forecast"] == 0.6
    # A dataset gap still imputes to the 0.5 default, even for the Imputed Forecaster.
    fred = {r["resolution_date"][:10]: r for r in processed["forecasts"] if r["id"] == "fred1"}
    assert fred["2025-01-31"]["imputed"] is True and fred["2025-01-31"]["forecast"] == 0.5


def test_leaderboard_eligible_false_is_preserved(local_bucket, monkeypatch, freeze_today):
    # Eligibility is consumed downstream (by the leaderboard), not here: the file still resolves.
    processed = _run_driver(
        local_bucket, monkeypatch, freeze_today, _full_forecasts(), eligible=False
    )
    assert processed["leaderboard_eligible"] is False
    assert {r["id"] for r in processed["forecasts"]} == {"metaculus1", "fred1"}


def test_a_question_set_that_cannot_be_resolved_fails_the_task_before_it_writes(
    local_bucket, monkeypatch, freeze_today
):
    local_bucket.seed_forecast_set(_DUE, _FILENAME, make_raw_forecast_set(_full_forecasts()))
    bank = {"metaculus": _question_bank()["metaculus"]}

    posts: list[str] = []

    with pytest.raises(QuestionSetNotResolvedError) as stopped:
        _drive(monkeypatch, freeze_today, bank, posts)

    message = "Error in `resolve_all()`: fred: question bank not found."
    assert str(stopped.value) == message
    assert posts == [
        f"Task failed: `binary.resolve_forecasts` for binary, key {_DUE}, on the night of "
        f"2025-02-01 (execution None, task 0).\nQuestionSetNotResolvedError: {message}"
    ]
    # The `ValueError` that stopped the question set.
    assert isinstance(stopped.value.__cause__, ValueError)
    assert local_bucket.list_processed_forecast_files() == set()
