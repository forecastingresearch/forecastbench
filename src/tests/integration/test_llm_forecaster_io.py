"""The LLM forecast step's files on `GcsStorage`: the final forecast file and the transcript."""

import json
import logging

import pandera.pandas as pa
import pytest

from adapters import env
from adapters.gcs_storage import GcsStorage
from benchmarks.binary import binary
from core.forecast_variants import ZERO_SHOT, active_forecast_variants
from pipeline._llm_forecasting import output, runner


class FakeRun:
    model_run = "test-model-run-variant-01"
    slug = "test-model"
    provider_model_id = "test-provider-model-id"
    lab = "Test Lab"
    provider = "OpenAI"


def _forecast_frame(rows):
    return runner._validated_forecast_frame_from_rows(rows)


def _write_final_forecast_file(output_dir, rows, variant=ZERO_SHOT):
    """Write the file of a test run on the set due 2026-05-10 as the step does; return its path."""
    records = output.forecast_rows_to_records(rows)
    local_filename = GcsStorage(local_dir=output_dir).write_forecast_file(
        "binary",
        output.destination_blob_name("2026-05-10", FakeRun(), variant, is_test=True),
        output.forecast_file_data("2026-05-10", "2026-05-10-llm.json", FakeRun(), variant, records),
    )
    return local_filename, records


def test_write_final_forecast_file_converts_forecast_frame_to_json_records(local_bucket, tmp_path):
    rows = _forecast_frame(
        [
            {
                "id": "dataset-1",
                "source": "fred",
                "forecast": 0.2,
                "resolution_date": "2026-06-01",
                "reasoning": "",
            },
            {
                "id": "market-1",
                "source": "metaculus",
                "forecast": 0.4,
                "resolution_date": None,
                "reasoning": "",
            },
        ]
    )

    local_filename, records = _write_final_forecast_file(tmp_path, rows)
    with open(local_filename, encoding="utf-8") as f:
        written_data = json.load(f)

    assert records == [
        {
            "id": "dataset-1",
            "source": "fred",
            "forecast": 0.2,
            "resolution_date": "2026-06-01",
            "reasoning": "",
        },
        {
            "id": "market-1",
            "source": "metaculus",
            "forecast": 0.4,
            "resolution_date": None,
            "reasoning": "",
        },
    ]
    assert written_data["forecasts"] == records


def test_write_final_forecast_file_rejects_raw_forecast_records():
    rows = [
        {
            "id": "dataset-1",
            "source": "fred",
            "forecast": 0.2,
            "resolution_date": "2026-06-01",
            "reasoning": "",
        }
    ]

    # Pandera 0.34+ raises TypeError; older versions raise BackendNotFoundError.
    with pytest.raises(
        (TypeError, pa.errors.BackendNotFoundError),
        match=r"expected pd\.DataFrame|Backend not found",
    ):
        output.forecast_rows_to_records(rows)


def test_final_forecast_set_destination_blob_names_match_output_variants():
    variants = active_forecast_variants(binary.name, binary.forecasters.forecast_variants)
    destination_blob_names = [
        output.destination_blob_name("2026-05-10", FakeRun(), variant, is_test=True)
        for variant in variants
    ]

    assert destination_blob_names == [
        (
            "2026-05-10/"
            "TEST.2026-05-10.ForecastBench.OpenAI.Test Lab."
            "test-model-run-variant-01-zero-shot-with-freeze-values.json"
        ),
    ]


def test_write_final_forecast_file_overwrites_existing_local_file(local_bucket, tmp_path):
    rows = _forecast_frame(
        [
            {
                "id": "market-1",
                "source": "metaculus",
                "forecast": 0.4,
                "resolution_date": None,
                "reasoning": "",
            }
        ]
    )
    existing_path = tmp_path / (
        "TEST.2026-05-10.ForecastBench.OpenAI.Test Lab.test-model-run-variant-01-zero-shot.json"
    )
    existing_path.write_text("existing", encoding="utf-8")

    local_filename, _records = _write_final_forecast_file(tmp_path, rows)

    assert local_filename == str(existing_path)
    assert existing_path.read_text(encoding="utf-8") != "existing"


def test_transcript_storage_helper_uses_transcripts_bucket(monkeypatch, tmp_path):
    calls = []
    storage = GcsStorage(local_dir=tmp_path)
    storage.write_empty_llm_call_transcript("binary", "2026-05-10/prod/transcript")

    def fake_upload(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr("adapters.gcs_storage.gcp.storage.upload", fake_upload)

    storage.write_llm_call_transcript("binary", "2026-05-10/prod/transcript")

    assert calls == [
        {
            "bucket_name": env.FORECAST_SETS_TRANSCRIPTS_BUCKET,
            "local_filename": str(tmp_path / f"transcript{suffix}"),
            "filename": f"2026-05-10/prod/transcript{suffix}",
        }
        for suffix in (".llm-calls.md", ".llm-calls.jsonl")
    ]


def test_llm_call_transcript_writes_local_markdown_and_jsonl_files(tmp_path):
    storage = GcsStorage(local_dir=tmp_path)
    storage.write_empty_llm_call_transcript("binary", "2026-05-10/prod/calls")

    storage.upsert_llm_call(
        "binary",
        "2026-05-10/prod/calls",
        {
            "role": "forecast",
            "variant": "zero-shot-with-freeze-values",
            "provider": "OpenAI",
            "lab": "Test Lab",
            "model_run_key": "test-model-run-variant-01",
            "model_run_slug": "test-model",
            "provider_model_id": "test-provider-model-id",
            "question_source": "fred",
            "question_id": "q1",
            "question_url": "https://example.com/q1",
            "expected_forecasts": 1,
            "prompt": "Prompt",
            "response": "*0.4*",
            "error": None,
        },
    )

    markdown_path = tmp_path / "calls.llm-calls.md"
    jsonl_path = tmp_path / "calls.llm-calls.jsonl"
    markdown = markdown_path.read_text(encoding="utf-8")
    jsonl = jsonl_path.read_text(encoding="utf-8")
    assert markdown.startswith("# LLM Call Transcript\n")
    assert "## Call 1: forecast (zero-shot-with-freeze-values)" in markdown
    assert "- Question URL: https://example.com/q1" in markdown
    assert "- Expected forecasts: 1" in markdown
    assert json.loads(jsonl)["response"] == "*0.4*"
    assert json.loads(jsonl)["question_url"] == "https://example.com/q1"
    assert json.loads(jsonl)["expected_forecasts"] == 1


def test_a_final_file_whose_upload_fails_is_logged_as_written_and_the_transcript_stored(
    local_bucket, monkeypatch, tmp_path, caplog
):
    """As on `main`: the file is written, logged, then uploaded; the upload's error stops the run."""
    from datetime import date

    from adapters import gcs_storage
    from core.protocols import Deps
    from core.stage import Task
    from core.types import SourceType
    from tests.fakes import (
        FakeDatasetsRepository,
        FakeForecasterIdentities,
        FakeLLMClient,
        FakeNotifier,
    )

    transcripts = local_bucket.root / "forecast-sets-transcripts"
    transcripts.mkdir()
    monkeypatch.setenv("FORECAST_SETS_TRANSCRIPTS_BUCKET", transcripts.name)
    monkeypatch.setenv("TEST_OR_PROD", "PROD")
    real_upload = gcs_storage.gcp.storage.upload

    def upload(bucket_name, local_filename, destination_folder="", *, filename=None):
        if bucket_name == env.FORECAST_SETS_BUCKET:
            raise RuntimeError(f"cannot upload {filename}")
        return real_upload(bucket_name, local_filename, destination_folder, filename=filename)

    monkeypatch.setattr(gcs_storage.gcp.storage, "upload", upload)
    repository = FakeDatasetsRepository()
    question = {
        "id": "m1",
        "source": "metaculus",
        "question": "Will it?",
        "resolution_criteria": "Criteria.",
        "background": "Background.",
        "market_info_close_datetime": "2026-07-01",
        "market_info_resolution_criteria": "N/A",
        "url": "https://example.com/m1",
        "freeze_datetime": "2026-04-30",
        "freeze_datetime_value": "0.5",
        "freeze_datetime_value_explanation": "The price.",
        "resolution_dates": "N/A",
    }
    dataset_question = {
        **question,
        "id": "d1",
        "source": "fred",
        "resolution_dates": ["2026-06-01"],
    }
    repository.question_set_files[("binary", "2026-05-10-llm.json")] = json.dumps(
        {"forecast_due_date": "2026-05-10", "questions": [dataset_question, question]}
    ).encode()
    deps = Deps(
        benchmark_storage=GcsStorage(local_dir=tmp_path),
        datasets_repository=repository,
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        llm=FakeLLMClient(lambda prompt: "*0.4*"),
        extraction_llm=FakeLLMClient(lambda prompt: "[0.4]"),
        source_types={"fred": SourceType.DATASET, "metaculus": SourceType.MARKET},
    )
    task = Task(night=date(2026, 5, 10), stage="binary.run_llm_forecasts", unit=binary, key="k")
    stem = "2026-05-10.ForecastBench.FakeProvider.FakeLab.fake-model-run-variant-01"
    final = f"{stem}-zero-shot-with-freeze-values.json"
    caplog.set_level(logging.INFO)

    with pytest.raises(RuntimeError, match=f"cannot upload 2026-05-10/{final}"):
        binary.run_llm_forecasts(task, deps)

    wrote = [r for r in caplog.records if r.getMessage().startswith("Wrote LLM forecast file ")]
    assert [(r.levelname, r.getMessage()) for r in wrote] == [
        (
            "INFO",
            "Wrote LLM forecast file variant=zero-shot-with-freeze-values rows=2 "
            f"forecast_file={tmp_path / final}",
        )
    ]
    assert (tmp_path / final).exists()
    assert sorted(p.name for p in (transcripts / "2026-05-10" / "prod").iterdir()) == [
        f"{stem}.llm-calls.jsonl",
        f"{stem}.llm-calls.md",
    ]


def test_calls_that_finish_together_are_numbered_without_a_gap_and_in_one_order_in_both_files(
    tmp_path,
):
    """Eight completions held until all have started, then recorded at once on `GcsStorage`."""
    import re
    import threading

    from core.forecast_variants import ZERO_SHOT_WITH_FREEZE_VALUES
    from sources import DATASET_SOURCE_NAMES
    from tests.fakes import FakeLLMClient

    started = threading.Barrier(8)

    def answer(prompt):
        started.wait(timeout=5)
        return "*0.4*"

    llm = FakeLLMClient(answer, max_workers=8)
    calls = runner.ModelRunCalls(
        llm=llm,
        extraction_llm=FakeLLMClient(lambda prompt: "[0.4]"),
        storage=GcsStorage(local_dir=tmp_path),
        benchmark="binary",
        transcript="2026-05-10/test/calls",
    )
    calls.storage.write_empty_llm_call_transcript(calls.benchmark, calls.transcript)
    questions = [
        {
            "id": f"m{i}",
            "source": "metaculus",
            "question": f"Will m{i} resolve Yes?",
            "resolution_criteria": "Criteria.",
            "background": "Background.",
            "market_info_close_datetime": "2026-07-01",
            "market_info_resolution_criteria": "N/A",
            "url": f"https://example.com/m{i}",
            "freeze_datetime": "2026-04-30",
            "freeze_datetime_value": "0.5",
        }
        for i in range(8)
    ]

    rows = runner._forecast_market_questions(
        calls=calls,
        market_questions=questions,
        forecast_due_date="2026-05-10",
        today_date="2026-05-10",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    assert len(rows) == 8
    markdown = (tmp_path / "calls.llm-calls.md").read_text(encoding="utf-8")
    jsonl = [
        json.loads(line)
        for line in (tmp_path / "calls.llm-calls.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    markdown_calls = [int(n) for n in re.findall(r"^## Call (\d+): ", markdown, re.MULTILINE)]
    markdown_ids = re.findall(r"^- Question ID: (\S+)$", markdown, re.MULTILINE)
    assert markdown_calls == list(range(1, 9))
    assert [record["call_index"] for record in jsonl] == list(range(1, 9))
    assert markdown_ids == [record["question_id"] for record in jsonl]
    assert sorted(markdown_ids) == [f"m{i}" for i in range(8)]
