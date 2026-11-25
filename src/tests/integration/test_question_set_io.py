import io
import json
from datetime import date

import pandas as pd
import pytest

from adapters import gcs_storage, git_datasets_repository
from adapters.gcs_storage import GcsStorage
from adapters.git_datasets_repository import GitDatasetsRepository
from core.types import QuestionSet
from orchestration import _io


def test_read_question_set_json_from_local_file(tmp_path):
    path = tmp_path / "2026-05-10-llm.json"
    path.write_text(
        json.dumps(
            {
                "forecast_due_date": "2026-05-10",
                "question_set": "2026-05-10-llm.json",
                "questions": [{"id": "q1", "source": "fred"}],
            }
        )
    )

    data = _io.read_question_set_json(str(path), run_locally=True)

    assert data["forecast_due_date"] == "2026-05-10"
    assert data["question_set"] == "2026-05-10-llm.json"
    assert data["questions"] == [{"id": "q1", "source": "fred"}]


def _json_response(data):
    return io.BytesIO(json.dumps(data).encode("utf-8"))


def test_read_question_set_json_reads_published_raw_file(monkeypatch):
    calls = []

    def fake_urlopen(url, timeout):
        calls.append((url, timeout))
        return _json_response(
            {
                "forecast_due_date": "2026-05-10",
                "question_set": "2026-05-10-llm.json",
                "questions": [{"id": "q1", "source": "fred"}],
            }
        )

    monkeypatch.setattr(git_datasets_repository, "urlopen", fake_urlopen)

    data = _io.read_question_set_json("2026-05-10-llm.json", run_locally=False)

    assert data["forecast_due_date"] == "2026-05-10"
    assert calls == [
        (
            (f"{git_datasets_repository.DATASETS_QUESTION_SETS_RAW_BASE_URL}/2026-05-10-llm.json"),
            git_datasets_repository.QUESTION_SET_READ_TIMEOUT_SECONDS,
        )
    ]


def test_latest_metadata_follows_raw_symlink_pointer(monkeypatch):
    latest_url = f"{git_datasets_repository.DATASETS_QUESTION_SETS_RAW_BASE_URL}/latest-llm.json"
    question_set_url = (
        f"{git_datasets_repository.DATASETS_QUESTION_SETS_RAW_BASE_URL}/2026-05-10-llm.json"
    )
    responses = {
        latest_url: b"2026-05-10-llm.json",
        question_set_url: {
            "forecast_due_date": "2026-05-10",
            "question_set": "2026-05-10-llm.json",
            "questions": [{"id": "q1", "source": "fred"}],
        },
    }
    calls = []

    def fake_urlopen(url, timeout):
        calls.append((url, timeout))
        response = responses[url]
        if isinstance(response, bytes):
            return io.BytesIO(response)
        return _json_response(response)

    monkeypatch.setattr(git_datasets_repository, "urlopen", fake_urlopen)

    metadata = _io.get_latest_llm_question_set_metadata()

    assert metadata == {
        "forecast_due_date": "2026-05-10",
        "question_set": "2026-05-10-llm.json",
    }
    assert calls == [
        (latest_url, git_datasets_repository.QUESTION_SET_READ_TIMEOUT_SECONDS),
        (question_set_url, git_datasets_repository.QUESTION_SET_READ_TIMEOUT_SECONDS),
    ]


def test_read_question_set_json_rejects_paths_that_escape_question_sets():
    with pytest.raises(ValueError, match="must be relative"):
        _io.read_question_set_json("../2026-05-10-llm.json", run_locally=False)

    with pytest.raises(ValueError, match="must be relative"):
        _io.read_question_set_json("/tmp/2026-05-10-llm.json", run_locally=False)


def test_read_question_set_json_preserves_json_error_from_raw_file(monkeypatch):
    def fake_urlopen(url, timeout):
        return io.BytesIO(b"{")

    monkeypatch.setattr(git_datasets_repository, "urlopen", fake_urlopen)

    with pytest.raises(json.JSONDecodeError):
        _io.read_question_set_json("2026-05-10-llm.json", run_locally=False)


def test_read_question_set_returns_the_published_questions_as_a_dataframe(monkeypatch):
    def fake_urlopen(url, timeout):
        return _json_response(
            {
                "forecast_due_date": "2026-05-10",
                "question_set": "2026-05-10-llm.json",
                "questions": [{"id": "q1", "source": "fred"}],
            }
        )

    monkeypatch.setattr(git_datasets_repository, "urlopen", fake_urlopen)

    df = GitDatasetsRepository(local_dir="/tmp").read_question_set("binary", "2026-05-10-llm.json")

    assert isinstance(df, pd.DataFrame)
    assert df.to_dict(orient="records") == [{"id": "q1", "source": "fred"}]


def test_get_latest_llm_question_set_metadata_uses_latest_file(monkeypatch):
    observed = {}

    def fake_read(filename, run_locally=False):
        observed["filename"] = filename
        observed["run_locally"] = run_locally
        return {
            "forecast_due_date": "2026-05-10",
            "question_set": "2026-05-10-llm.json",
            "questions": [],
        }

    monkeypatch.setattr(_io, "read_question_set_json", fake_read)

    assert _io.get_latest_llm_question_set_metadata(run_locally=True) == {
        "forecast_due_date": "2026-05-10",
        "question_set": "2026-05-10-llm.json",
    }
    assert observed == {"filename": "latest-llm.json", "run_locally": True}


def _question_set_rows(ids: list[str]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "id": question_id,
                "source": "dbnomics",
                "question": "Will the “Südmo – décor” index rise?",
                "resolution_criteria": "Resolves to the value at the source's page.",
                "background": "N/A",
                "market_info_open_datetime": "N/A",
                "market_info_close_datetime": "N/A",
                "market_info_resolution_criteria": "N/A",
                "url": "https://example.org/series",
                "freeze_datetime": "2026-10-15T00:00:00+00:00",
                "freeze_datetime_value": "4.1",
                "freeze_datetime_value_explanation": "The latest value of the series.",
                "source_intro": "The question comes from a data series.",
                "resolution_dates": ["2026-11-01", "2026-11-24"],
            }
            for question_id in ids
        ]
    )


def test_a_local_run_writes_the_question_set_files_and_uploads_nothing(
    local_bucket, monkeypatch, tmp_path
):
    """Each file is the set as indented, raw UTF-8 JSON with no final newline."""
    monkeypatch.setenv("RUNNING_LOCALLY", "1")
    llm, human = _question_set_rows(["q1", "q2"]), _question_set_rows(["q2"])

    GcsStorage(local_dir=tmp_path).write_question_set(
        QuestionSet("binary", date(2026, 10, 25), llm, human)
    )

    for target, questions in (("llm", llm), ("human", human)):
        filename = f"2026-10-25-{target}.json"
        expected = {
            "forecast_due_date": "2026-10-25",
            "question_set": filename,
            "questions": questions.to_dict(orient="records"),
        }
        written = (tmp_path / filename).read_text(encoding="utf-8")
        assert written == json.dumps(expected, indent=4, ensure_ascii=False)
    assert (
        list((local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]).iterdir())
        == []
    )


def test_question_set_is_uploaded_under_its_name_and_as_the_latest_of_its_kind(
    local_bucket, monkeypatch, tmp_path
):
    """Both copies land at the root of the question sets bucket, where publish looks."""
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    uploads = []
    monkeypatch.setattr(gcs_storage.gcp.storage, "upload", lambda **kwargs: uploads.append(kwargs))
    llm, human = _question_set_rows(["q1", "q2"]), _question_set_rows(["q2"])

    GcsStorage(local_dir=tmp_path).write_question_set(
        QuestionSet("binary", date(2026, 10, 25), llm, human)
    )

    bucket = local_bucket.bucket_names["QUESTION_SETS_BUCKET"]
    assert [
        (u["bucket_name"], u["local_filename"], u.get("destination_folder", ""), u["filename"])
        for u in uploads
    ] == [
        (bucket, str(tmp_path / "2026-10-25-llm.json"), "", "2026-10-25-llm.json"),
        (bucket, str(tmp_path / "2026-10-25-llm.json"), "", "latest-llm.json"),
        (bucket, str(tmp_path / "2026-10-25-human.json"), "", "2026-10-25-human.json"),
        (bucket, str(tmp_path / "2026-10-25-human.json"), "", "latest-human.json"),
    ]
