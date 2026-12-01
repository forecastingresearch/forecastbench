"""Tests for processed forecast file IO."""

import json

from adapters import env, gcs_storage
from adapters.gcs_storage import GcsStorage


def test_valid_forecast_files_excludes_nested_test_files(monkeypatch):
    """Do not include date-folder test forecast files in leaderboard inputs."""
    monkeypatch.setattr(
        gcs_storage.gcp.storage,
        "list",
        lambda bucket_name, mnt: [
            "2026-05-24/2026-05-24.ForecastBench.model.json",
            "2026-05-24/TEST.2026-05-24.ForecastBench.model.json",
            "TEST.2026-05-24.ForecastBench.root-model.json",
            "2026-05-24/notes.txt",
            "2026-05-25/2026-05-25.ForecastBench.model.json",
        ],
    )

    files, dates = gcs_storage.get_valid_forecast_files_and_dates(
        "forecastbench-processed-forecast-sets"
    )

    assert files == [
        "2026-05-24/2026-05-24.ForecastBench.model.json",
        "2026-05-25/2026-05-25.ForecastBench.model.json",
    ]
    assert dates == ["2026-05-24", "2026-05-25"]


def test_write_forecast_file_writes_json_through_io_layer(monkeypatch, tmp_path):
    data = {
        "organization": "ForecastBench",
        "forecast_variant_key": "zero-shot-with-freeze-values",
        "forecasts": [{"id": "q1"}],
    }
    monkeypatch.setattr("adapters.gcs_storage.gcp.storage.upload", lambda **kwargs: None)

    path = GcsStorage(local_dir=tmp_path / "nested").write_forecast_file(
        "binary", "2026-05-10/forecast.json", data
    )

    with open(path, encoding="utf-8") as f:
        text = f.read()
    assert json.loads(text) == data
    assert text.endswith("\n")


BASELINE_FORECAST_FILE = {
    "organization": "ForecastBench",
    "model_organization": "ForecastBench",
    "question_set": "2026-05-10-llm.json",
    "forecast_due_date": "2026-05-10",
    "model": "Random Uniform",
    "forecasts": [{"id": "Südmo “Ü”", "source": "fred", "forecast": 0.25, "reasoning": ""}],
}
BASELINE_FORECAST_FILENAME = "2026-05-10.ForecastBench.random-uniform.json"


def test_a_baseline_forecast_file_is_written_as_indented_ascii_json_without_a_final_newline(
    local_bucket, monkeypatch, tmp_path
):
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)

    GcsStorage(local_dir=tmp_path).write_baseline_forecast_file("binary", BASELINE_FORECAST_FILE)

    expected = json.dumps(BASELINE_FORECAST_FILE, indent=4).encode("ascii")
    uploaded = local_bucket.root / local_bucket.bucket_names["FORECAST_SETS_BUCKET"] / "2026-05-10"
    assert (tmp_path / BASELINE_FORECAST_FILENAME).read_bytes() == expected
    assert (uploaded / BASELINE_FORECAST_FILENAME).read_bytes() == expected
    assert not expected.endswith(b"\n")


def test_a_local_run_writes_the_baseline_forecast_file_and_uploads_nothing(
    local_bucket, monkeypatch, tmp_path
):
    monkeypatch.setenv("RUNNING_LOCALLY", "1")

    GcsStorage(local_dir=tmp_path).write_baseline_forecast_file("binary", BASELINE_FORECAST_FILE)

    forecast_sets = local_bucket.root / local_bucket.bucket_names["FORECAST_SETS_BUCKET"]
    assert (tmp_path / BASELINE_FORECAST_FILENAME).read_bytes() == json.dumps(
        BASELINE_FORECAST_FILE, indent=4
    ).encode("ascii")
    assert list(forecast_sets.rglob("*")) == []


def test_forecast_file_storage_helpers_use_forecast_sets_bucket(monkeypatch, tmp_path):
    calls = {}
    storage = GcsStorage(local_dir=tmp_path)

    def fake_file_exists(**kwargs):
        calls["exists"] = kwargs
        return True

    def fake_upload(**kwargs):
        calls["upload"] = kwargs

    monkeypatch.setattr(
        "adapters.gcs_storage.gcp.storage.file_exists",
        fake_file_exists,
    )
    monkeypatch.setattr("adapters.gcs_storage.gcp.storage.upload", fake_upload)

    assert storage.forecast_file_exists("binary", "2026-05-10/file.json") is True
    storage.write_forecast_file(
        "binary", "2026-05-10/file.json", {"forecast_variant_key": "v", "forecasts": []}
    )

    assert calls["exists"] == {
        "bucket_name": env.FORECAST_SETS_BUCKET,
        "filename": "2026-05-10/file.json",
    }
    assert calls["upload"] == {
        "bucket_name": env.FORECAST_SETS_BUCKET,
        "local_filename": str(tmp_path / "file.json"),
        "filename": "2026-05-10/file.json",
    }
