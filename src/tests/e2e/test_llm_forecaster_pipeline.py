"""End-to-end: question set, ``binary.run_llm_forecasts`` and the written forecast file, offline.

The model boundary is the fake client, which answers from a script. The question set uses the real
published record shape (14 keys, captured from a live ``*-llm.json``); the ``@live`` companion
reads a real set from the question sets bucket to catch upstream shape drift.
"""

import ast
import json
import re
from datetime import date

import pandas as pd
import pytest

from benchmarks.binary import binary
from core.forecast_variants import ZERO_SHOT, ZERO_SHOT_WITH_FREEZE_VALUES
from core.protocols import Deps
from core.run_mode import RunMode
from core.stage import Task
from core.types import Audience
from pipeline._llm_forecasting import output
from sources import DATASET_SOURCE_NAMES, SOURCE_METADATA
from tests._golden import check_golden
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLLMClient,
    FakeNotifier,
)

_FORECAST_DUE_DATE = "2026-05-10"
_QUESTION_SET_FILENAME = "2026-05-10-llm.json"


class FixedRun(FakeLLMClient):
    """A stable model-run identity so the golden's model columns never drift."""

    calls: list[str] = []

    def __init__(self) -> None:
        super().__init__(
            self.get_response,
            model_run="test-model-run-variant-01",
            slug="test-model",
            lab="TestLab",
            provider="OpenAI",
            provider_model_id="test-provider-model-id",
        )

    def get_response(self, prompt: str) -> str:
        """Return deterministic, cleanly-parseable forecasts (no extraction-model fallback)."""
        FixedRun.calls.append(prompt)
        match = re.search(r"^Question resolution dates: (.+)$", prompt, flags=re.MULTILINE)
        if match is not None:
            resolution_dates = ast.literal_eval(match.group(1))
            return " ".join(f"*0.{index + 1:02d}*" for index, _ in enumerate(resolution_dates))
        return "*0.42*"


def _no_extraction(prompt: str) -> str:
    raise AssertionError("the forecasts parse, so nothing is extracted")


def _run_step(question_set: dict) -> tuple[FakeBenchmarkStorage, FixedRun]:
    """Run binary's step in test mode on the question set, stored as its LLM and human set."""
    due = question_set["forecast_due_date"]
    storage = FakeBenchmarkStorage()
    for audience in ("llm", "human"):
        storage.question_set_files[("binary", f"{due}-{audience}.json")] = json.dumps(
            {**question_set, "question_set": f"{due}-{audience}.json"}
        ).encode()
    storage.write_published_question_set(
        storage.read_question_set("binary", date.fromisoformat(due))
    )
    model_run = FixedRun()
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        llm=model_run,
        extraction_llm=FakeLLMClient(_no_extraction),
        source_types={name: meta["source_type"] for name, meta in SOURCE_METADATA.items()},
        run_settings=make_run_settings(run_mode=RunMode.TEST),
    )
    task = Task(
        night=date.fromisoformat(due), stage="binary.run_llm_forecasts", unit=binary, key="test"
    )
    binary.run_llm_forecasts(task, deps)
    return storage, model_run


def _dataset_question(question_id: str) -> dict:
    """A dataset question carrying the full published-record key set (14 keys)."""
    return {
        "id": question_id,
        "source": "fred",
        "url": f"https://example.com/{question_id}",
        "question": "Will value rise after {forecast_due_date} by {resolution_date}?",
        "background": "Dataset background.",
        "resolution_criteria": "Dataset resolution criteria.",
        "market_info_resolution_criteria": "N/A",
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "freeze_datetime": "2026-05-05",
        "freeze_datetime_value": "100",
        "freeze_datetime_value_explanation": "Latest observed value.",
        "source_intro": "This dataset tracks a published series.",
        "resolution_dates": ["2026-06-01", "2026-07-01"],
    }


def _market_question(question_id: str, source: str) -> dict:
    """A market question carrying the full published-record key set (14 keys)."""
    return {
        "id": question_id,
        "source": source,
        "url": f"https://example.com/{question_id}",
        "question": "Will the market question resolve true?",
        "background": "Market background.",
        "resolution_criteria": "Market resolution criteria.",
        "market_info_resolution_criteria": "N/A",
        "market_info_open_datetime": "2026-05-01",
        "market_info_close_datetime": "2026-06-15",
        "freeze_datetime": "2026-05-05",
        "freeze_datetime_value": "0.33",
        "freeze_datetime_value_explanation": "Latest market price.",
        "source_intro": "This market trades on a public platform.",
        "resolution_dates": ["2026-06-15"],
    }


def _question_set() -> dict:
    return {
        "forecast_due_date": _FORECAST_DUE_DATE,
        "question_set": _QUESTION_SET_FILENAME,
        "questions": [
            _dataset_question("fred-1"),
            _dataset_question("fred-2"),
            _market_question("metaculus-1", "metaculus"),
            _market_question("manifold-1", "manifold"),
        ],
    }


def _combined_forecast_frame(written_files: list[dict]) -> pd.DataFrame:
    """One frame across the written variants for the golden, keyed by variant/source/id/date."""
    rows = []
    for data in written_files:
        for forecast_row in data["forecasts"]:
            rows.append(
                {
                    "variant": data["forecast_variant_key"],
                    "source": forecast_row["source"],
                    "id": forecast_row["id"],
                    "resolution_date": forecast_row["resolution_date"] or "",
                    "forecast": forecast_row["forecast"],
                }
            )
    return pd.DataFrame(rows)


def test_llm_forecaster_pipeline_offline_writes_forecast_set():
    FixedRun.calls.clear()

    storage, model_run = _run_step(_question_set())
    written_files = list(storage.forecast_files.values())

    assert [data["forecast_variant_key"] for data in written_files] == [
        ZERO_SHOT_WITH_FREEZE_VALUES.key,
    ]
    assert (
        f"{_FORECAST_DUE_DATE}/"
        f"{output.final_filename(_FORECAST_DUE_DATE, model_run, ZERO_SHOT, is_test=True)}"
        not in storage.forecast_files
    )

    freeze_data = written_files[0]

    assert set(freeze_data) == {
        "organization",
        "model",
        "model_organization",
        "model_run_key",
        "model_run_slug",
        "forecast_variant_key",
        "question_set",
        "forecast_due_date",
        "forecasts",
    }
    assert freeze_data["organization"] == "ForecastBench"
    assert freeze_data["forecast_due_date"] == _FORECAST_DUE_DATE
    assert freeze_data["question_set"] == _QUESTION_SET_FILENAME
    assert freeze_data["forecast_variant_key"] == ZERO_SHOT_WITH_FREEZE_VALUES.key

    # No display-only footnote marker leaks into the persisted JSON.
    for data in written_files:
        raw = json.dumps(data, indent=4)
        assert "†" not in raw
        assert "\\u2020" not in raw

    dataset_source_names = set(DATASET_SOURCE_NAMES)

    def _row_key(row: dict) -> tuple:
        return row["source"], row["id"], row["resolution_date"]

    freeze_dataset_rows = [
        row for row in freeze_data["forecasts"] if row["source"] in dataset_source_names
    ]
    # One provider call per question: a dataset question's resolution dates share one prompt, and
    # the freeze-values file reuses the zero-shot dataset forecast.
    n_dataset_questions = len({(row["source"], row["id"]) for row in freeze_dataset_rows})
    n_market_rows = len(freeze_data["forecasts"]) - len(freeze_dataset_rows)
    assert len(FixedRun.calls) == n_dataset_questions + n_market_rows

    assert {_row_key(row) for row in freeze_dataset_rows} == {
        ("fred", "fred-1", "2026-06-01"),
        ("fred", "fred-1", "2026-07-01"),
        ("fred", "fred-2", "2026-06-01"),
        ("fred", "fred-2", "2026-07-01"),
    }
    market_row_keys = {
        _row_key(row)
        for row in freeze_data["forecasts"]
        if row["source"] not in dataset_source_names
    }
    assert market_row_keys == {("metaculus", "metaculus-1", None), ("manifold", "manifold-1", None)}

    check_golden(
        "e2e_llm_forecaster_forecast_set",
        _combined_forecast_frame(written_files),
        key=["variant", "source", "id", "resolution_date"],
        rtol=0,
    )


@pytest.mark.live  # reads a question set from the question sets bucket
def test_llm_forecaster_pipeline_accepts_real_published_question_set(tmp_path):
    from adapters.gcs_storage import GcsStorage

    stored = GcsStorage(local_dir=tmp_path).read_question_set(binary.name, date(2026, 5, 24))
    published = json.loads(stored.serialize(Audience.LLM))
    FixedRun.calls.clear()

    storage, model_run = _run_step(published)
    written_files = list(storage.forecast_files.items())

    assert [data["forecast_variant_key"] for _name, data in written_files] == [
        ZERO_SHOT_WITH_FREEZE_VALUES.key,
    ]
    dataset = [q for q in published["questions"] if q["source"] in set(DATASET_SOURCE_NAMES)][:2]
    market = [q for q in published["questions"] if q["source"] not in set(DATASET_SOURCE_NAMES)][:2]
    for filename, data in written_files:
        expected_row_count = sum(len(question["resolution_dates"]) for question in dataset) + len(
            market
        )
        assert len(data["forecasts"]) == expected_row_count
        assert filename == output.destination_blob_name(
            published["forecast_due_date"],
            model_run,
            ZERO_SHOT_WITH_FREEZE_VALUES,
            is_test=True,
        )
