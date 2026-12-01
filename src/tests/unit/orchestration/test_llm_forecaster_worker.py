"""The LLM forecasts step, run by the worker on the adapters it builds, here fakes."""

import dataclasses
import logging
from datetime import date

import pytest

from adapters import fri_utils_llm, slack
from adapters.gcs_storage import GcsStorage
from benchmarks.binary import binary
from core.types import SourceType
from main import worker
from pipeline.forecasting import TEST_QUESTIONS_PER_TYPE
from sources import SOURCE_METADATA
from tests.factories import make_question_set_file
from tests.fakes import FakeBenchmarkStorage, FakeDatasetsRepository, FakeLLMClient

DUE = "2026-05-10"
STEM = f"{DUE}.ForecastBench.FakeProvider.FakeLab.fake-model-run-variant-01"


def _question(qid: str, source: str) -> dict:
    return {
        "id": qid,
        "source": source,
        "question": f"Will {qid} rise?",
        "resolution_criteria": "Criteria.",
        "background": "Background.",
        "market_info_open_datetime": "2026-01-01",
        "market_info_close_datetime": "2026-07-01",
        "market_info_resolution_criteria": "N/A",
        "url": f"https://example.com/{qid}",
        "freeze_datetime": "2026-04-30",
        "freeze_datetime_value": "1.5",
        "freeze_datetime_value_explanation": "The value.",
        "source_intro": "Intro.",
        "resolution_dates": ["2026-05-17"] if source == "fred" else "N/A",
    }


def _question_set(dataset_count=3, market_count=3) -> dict:
    return {
        "forecast_due_date": DUE,
        "question_set": f"{DUE}-llm.json",
        "questions": [
            *[_question(f"d{i}", "fred") for i in range(1, dataset_count + 1)],
            *[_question(f"m{i}", "metaculus") for i in range(1, market_count + 1)],
        ],
    }


@pytest.fixture()
def run_worker(monkeypatch):
    """Return a function that runs the worker on fakes, and returns them.

    The worker builds the fakes in place of its adapters, and runs the task the orchestrator sets
    for `binary`'s first model run on the due date; the model answers 0.4.
    """
    built = {}

    def _run(test_or_prod, question_set=None, stored=()):
        storage = FakeBenchmarkStorage()
        storage.forecast_files.update({name: {} for name in stored})
        repository = FakeDatasetsRepository()
        questions = (question_set or _question_set())["questions"]
        for audience in ("llm", "human"):
            storage.question_set_files[("binary", f"{DUE}-{audience}.json")] = (
                make_question_set_file(DUE, audience, questions)
            )
        storage.write_published_question_set(
            storage.read_question_set("binary", date.fromisoformat(DUE))
        )
        clients = []

        def client(model_run):
            clients.append(FakeLLMClient(lambda prompt: "*0.4*"))
            return clients[-1]

        monkeypatch.setattr(worker, "GcsStorage", lambda local_dir: storage)
        monkeypatch.setattr(worker, "GitDatasetsRepository", lambda local_dir: repository)
        monkeypatch.setattr(fri_utils_llm, "FriUtilsLLMClient", client)
        monkeypatch.setattr(slack, "send_message", lambda message="": None)
        for name, value in {
            "NIGHT": DUE,
            "STAGE": "binary.run_llm_forecasts",
            "UNITS": "binary",
            "KEYS": worker.BENCHMARKS["binary"].models[0],
            "CLOUD_RUN_TASK_INDEX": "0",
            "TEST_OR_PROD": test_or_prod,
        }.items():
            monkeypatch.setenv(name, value)
        built["storage"] = storage
        built["clients"] = clients
        worker.main()
        return built

    _run.built = built
    return _run


def test_worker_limits_questions_to_default_dataset_then_market_count_when_not_prod(run_worker):
    test_question_limit = TEST_QUESTIONS_PER_TYPE
    question_set = _question_set(
        dataset_count=test_question_limit + 1, market_count=test_question_limit + 1
    )

    built = run_worker("TEST", question_set)

    forecasts = built["storage"].forecast_files[
        f"{DUE}/TEST.{STEM}-zero-shot-with-freeze-values.json"
    ]["forecasts"]
    assert [row["id"] for row in forecasts] == [
        *[f"d{i}" for i in range(1, test_question_limit + 1)],
        *[f"m{i}" for i in range(1, test_question_limit + 1)],
    ]
    assert built["clients"][0].prepared == 1
    assert all("Today's Date: 2026-05-10" in prompt for prompt in built["clients"][0].prompts)


def test_worker_logs_written_forecast_files(run_worker, caplog):
    with caplog.at_level(logging.INFO):
        run_worker("PROD")

    assert (
        "Wrote and uploaded 1 LLM forecast files: "
        f"zero-shot-with-freeze-values -> <memory>/{STEM}-zero-shot-with-freeze-values.json "
        "(6 rows)"
    ) in caplog.text


def test_worker_prod_does_not_limit_questions_and_uploads_prod(run_worker):
    built = run_worker("PROD")

    forecasts = built["storage"].forecast_files[f"{DUE}/{STEM}-zero-shot-with-freeze-values.json"][
        "forecasts"
    ]
    assert [row["id"] for row in forecasts] == ["d1", "d2", "d3", "m1", "m2", "m3"]
    assert list(built["storage"].stored_llm_call_transcripts) == [f"{DUE}/prod/{STEM}"]
    assert all("Today's Date: 2026-05-10" in prompt for prompt in built["clients"][0].prompts)


def test_worker_uploads_each_written_file_before_later_variant_failure(run_worker, monkeypatch):
    # The second variant has no prompt, so none of its questions is forecast and it fails.
    forecasters = dataclasses.replace(
        binary.forecasters,
        forecast_variants=["zero-shot-with-freeze-values", "zero-shot"],
    )
    monkeypatch.setattr(
        worker, "BENCHMARKS", {"binary": dataclasses.replace(binary, forecasters=forecasters)}
    )

    with pytest.raises(RuntimeError, match="No dataset forecasts were produced"):
        run_worker("TEST")

    storage = run_worker.built["storage"]
    assert list(storage.forecast_files) == [f"{DUE}/TEST.{STEM}-zero-shot-with-freeze-values.json"]
    assert list(storage.stored_llm_call_transcripts) == [f"{DUE}/test/TEST.{STEM}"]


def test_worker_remote_existing_message_checks_all_final_forecast_files(run_worker, caplog):
    stored = f"{DUE}/{STEM}-zero-shot-with-freeze-values.json"

    with caplog.at_level(logging.WARNING):
        built = run_worker("PROD", stored=[stored])

    assert caplog.messages[-1] == (
        f"All final forecast files already exist: Remote forecast file already exists: {stored}. "
        "Exiting LLM forecast run without overwriting."
    )
    assert built["clients"][0].prepared == 0
    assert built["clients"][0].prompts == []


def test_worker_logs_transcript_upload_failure_without_contents(monkeypatch, tmp_path, caplog):
    storage = GcsStorage(local_dir=tmp_path)
    storage.write_empty_llm_call_transcript("binary", "2026-05-10/test/calls")
    (tmp_path / "calls.llm-calls.md").write_text(
        "Market background\nquestion_id: market-1", encoding="utf-8"
    )

    def fail_upload(bucket_name, local_filename, filename):
        raise RuntimeError(f"cannot upload transcript {filename}")

    monkeypatch.setattr("adapters.gcs_storage.gcp.storage.upload", fail_upload)
    caplog.set_level(logging.ERROR)

    storage.write_llm_call_transcript("binary", "2026-05-10/test/calls")

    assert "Failed to upload LLM call transcript" in caplog.text
    assert "cannot upload transcript" in caplog.text
    assert "Market background" not in caplog.text
    assert "question_id: market-1" not in caplog.text


def test_worker_forecasts_a_question_of_every_source_as_its_source_type(run_worker):
    """The job cannot load every source; it still knows each source's type, as the sources say."""
    questions = []
    for name, metadata in SOURCE_METADATA.items():
        question = _question(f"q-{name}", name)
        if metadata["source_type"] is SourceType.DATASET:
            question["resolution_dates"] = ["2026-05-17"]
        else:
            question["resolution_dates"] = "N/A"
        questions.append(question)
    question_set = {**_question_set(), "questions": questions}

    built = run_worker("PROD", question_set)

    forecasts = built["storage"].forecast_files[f"{DUE}/{STEM}-zero-shot-with-freeze-values.json"][
        "forecasts"
    ]
    rows = {}
    for row in forecasts:
        rows.setdefault(row["source"], []).append(row["resolution_date"])
    assert rows == {
        name: ["2026-05-17"] if metadata["source_type"] is SourceType.DATASET else [None]
        for name, metadata in SOURCE_METADATA.items()
    }
