import json
from datetime import date

import pandas as pd

from adapters import gcs_storage
from adapters.gcs_storage import GcsStorage
from core.types import QuestionSet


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


def test_storage_reads_the_due_dates_of_the_question_sets_it_holds(
    local_bucket, monkeypatch, tmp_path
):
    """A due date counts when both files of its set are in the bucket."""
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    storage = GcsStorage(local_dir=tmp_path)
    for due in (date(2026, 10, 25), date(2026, 10, 11)):
        storage.write_question_set(
            QuestionSet("binary", due, _question_set_rows(["q1"]), _question_set_rows(["q1"]))
        )
    local_bucket.seed_question_set("2026-11-08-llm.json", {"questions": []})

    assert storage.read_question_set_due_dates("binary") == [date(2026, 10, 11), date(2026, 10, 25)]
