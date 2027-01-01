"""Integration: the ``func_resolve`` driver from raw forecast set to processed forecast set.

The real driver runs against a ``local_bucket``. Patched: ``_io.load_question_bank`` (a GCS
freshness check in production), ``_io.load_hash_mapping`` (leaves a stale ``/tmp`` copy on a miss),
``_io.read_question_set_json`` (a GitHub fetch) and ``slack.send_message``.
"""

import contextlib
from datetime import date
from unittest.mock import patch

from _fb_types import SourceQuestionBank
from helpers import data_utils, env
from leaderboard import main as leaderboard
from orchestration.func_resolve import main as func_resolve
from tests.factories import (
    make_processed_forecast_set,
    make_question_df,
    make_raw_forecast_set,
    make_resolution_df,
)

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
    **raw_fields: object,
) -> dict:
    """Seed inputs, patch the GCP/git seams, run the real driver, return the processed file."""
    raw = make_raw_forecast_set(
        forecasts,
        organization=organization,
        model=model,
        model_organization=model_organization,
        question_set=f"{_DUE}-llm.json",
        leaderboard_eligible=eligible,
        **raw_fields,
    )
    local_bucket.seed_forecast_set(_DUE, _FILENAME, raw)

    monkeypatch.setenv("CLOUD_RUN_TASK_INDEX", "0")
    freeze_today(date(2025, 2, 1))  # cutoff = today − 10 ≥ due, so the date is resolved

    with contextlib.ExitStack() as stack:
        stack.enter_context(
            patch.object(func_resolve._io, "load_question_bank", return_value=_question_bank())
        )
        stack.enter_context(patch.object(func_resolve._io, "load_hash_mapping", return_value=""))
        stack.enter_context(patch.object(func_resolve.slack, "send_message"))
        stack.enter_context(
            patch.object(
                func_resolve._io,
                "read_question_set_json",
                side_effect=lambda filename, run_locally=False: (
                    _LLM_QSET if "llm" in filename else _HUMAN_QSET
                ),
            )
        )
        func_resolve.driver(None)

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


def test_forecast_file_metadata_fields_are_preserved(local_bucket, monkeypatch, freeze_today):
    metadata = {field: f"{field} value" for field in func_resolve.FORECAST_FILE_METADATA_FIELDS}

    processed = _run_driver(local_bucket, monkeypatch, freeze_today, _full_forecasts(), **metadata)

    assert {field: processed.get(field) for field in metadata} == metadata


def test_external_runs_keep_their_registered_identity(local_bucket, monkeypatch, freeze_today):
    """Resolve externally generated runs without relabeling them as automated baselines."""
    from utils.llm import model_runs

    from leaderboard.llm_identities import normalize_llm_identity
    from llm_forecaster.forecast_variants import AGENTIC_WITH_FREEZE_VALUES
    from llm_forecaster.output import forecast_file_data

    imported = [run for run in model_runs.MODEL_RUNS if run.harness is not None]
    assert imported
    for run in imported:
        raw = forecast_file_data(
            _DUE, f"{_DUE}-llm.json", run, AGENTIC_WITH_FREEZE_VALUES, _full_forecasts()
        )
        raw.pop("question_set")
        processed = _run_driver(local_bucket, monkeypatch, freeze_today, **raw)
        normalized = normalize_llm_identity(processed)
        for field in ("model_run_key", "model_run_slug", "forecast_variant_key", "harness"):
            assert normalized[field] == raw[field]
        assert normalized["model_organization"] == run.lab.name
        assert normalized["uses_freeze_values"]
        assert len(processed["forecasts"]) == 3


def test_leaderboard_eligible_false_is_preserved(local_bucket, monkeypatch, freeze_today):
    # Eligibility is consumed downstream (by the leaderboard), not here: the file still resolves.
    processed = _run_driver(
        local_bucket, monkeypatch, freeze_today, _full_forecasts(), eligible=False
    )
    assert processed["leaderboard_eligible"] is False
    assert {r["id"] for r in processed["forecasts"]} == {"metaculus1", "fred1"}


def test_leaderboard_identifies_the_team_of_a_resolved_public_forecast_set(
    local_bucket, monkeypatch, freeze_today
):
    _run_driver(
        local_bucket, monkeypatch, freeze_today, _full_forecasts(), public_team_hash="aaaa1111"
    )
    naive = leaderboard.BASELINE_ORG_NAIVE_MODEL
    local_bucket.seed_processed_forecast_set(
        _DUE,
        data_utils.get_forecast_filename(_DUE, naive["model"]),
        make_processed_forecast_set(
            [
                {"id": "metaculus1", "source": "metaculus", "resolution_date": "2025-01-31"},
                {"id": "fred1", "source": "fred", "resolution_date": "2025-01-08"},
                {"id": "fred1", "source": "fred", "resolution_date": "2025-01-31"},
            ],
            organization=naive["organization"],
            model=naive["model"],
            model_organization=naive["model_organization"],
            forecast_due_date=_DUE,
        ),
    )

    with patch.object(leaderboard, "MIN_NUM_DATASET_QUESTIONS", 2):
        entries, _ = leaderboard.download_and_compile_processed_forecast_files(
            bucket=env.PROCESSED_FORECAST_SETS_BUCKET,
            min_days=0,
            min_num_market_questions=0,
        )

    team_ids = {e["model"].iloc[0]: set(e["team_id"]) for e in entries}
    assert team_ids == {naive["model"]: {naive["organization"]}, "ModelA": {"aaaa1111"}}
