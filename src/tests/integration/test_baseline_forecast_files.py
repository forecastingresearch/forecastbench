"""The forecast files the baseline forecasters step writes, pinned byte for byte.

The worker runs the step on the task the orchestrator sets for the due date of
`tests._baseline_forecast_run`: the step reads the LLM question set due its night and writes one
forecast file per dummy forecaster on that set, each to `/tmp` and, unless the run is local, to the
forecast sets bucket. Each file is pinned by its SHA-256, so a change to a row, its order, a
forecast, a key, the indent, the encoding or a final newline fails here. Numpy's global generator
is seeded before the run, and Random Uniform draws from it, so its draws are pinned too. The step
reads no question bank: the fixture seeds none. A Naive Forecaster file an earlier run stored
stays in the bucket as it was. The digests are those the job's own driver wrote before the worker
replaced it.

What stands in for the outside world: the clock (`freeze_today`), the buckets (`local_bucket`),
where the question set is seeded, an opener installed for `urllib.request.urlopen` that serves no
file of the datasets repository on GitHub and records each read, and Slack, which records what the
worker posts. `utils.gcp.storage.upload` is wrapped to record the order of
the uploads, and still uploads, or raises for the one a case names.
"""

import fcntl
import hashlib
import json
import logging
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pytest
from utils.gcp import storage

from adapters import slack
from main import worker
from tests._baseline_forecast_run import DUE, QUESTIONS, TODAY, question_set_files
from tests._resolve_round import serve_question_sets

SEED = 2026

# What numpy's global generator draws next after the run: a draw the job adds anywhere moves it.
NEXT_DRAW = 0.6944930799492877

# In the order the job writes them.
FILES = {
    f"{DUE}.ForecastBench.always-0.5.json": (
        "fcba3c3d44c385fe3ff7b8aa59af303277e824e6e47697339eb6467230fad50a"
    ),
    f"{DUE}.ForecastBench.always-1.json": (
        "e24e038acc043e08bf638050ded75895c4e541487ac7940ddd7926a7ec5f19e5"
    ),
    f"{DUE}.ForecastBench.always-0.json": (
        "58ee8bcdad50d06eece379ccf39b498e2fc336044701a6d52c59c5dea5db0018"
    ),
    f"{DUE}.ForecastBench.random-uniform.json": (
        "a737a374aec26da723daac8874025ace6555071b86f214f6a3d02321b2917f21"
    ),
    f"{DUE}.ForecastBench.imputed-forecaster.json": (
        "78a2edc06bff6ab7a6dbbbfb1ac029ecd55e8fe4a97d30668c41308cf5463fa7"
    ),
}

# What a run reads from GitHub: nothing, the set is read from the bucket; and the step's record.
DOWNLOADS: list[str] = []
LOG_RECORDS = [("INFO", "Creating dummy forecasts.")]


# The job writes each file to a fixed path under `/tmp`, so two runs of the suite at once on one
# machine would remove and read each other's files; each run of the job holds this lock.
LOCK = Path("/tmp/forecastbench-baseline-forecast-files.lock")


def digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


class JobRun(NamedTuple):
    """What one run of the job did."""

    in_bucket: dict[str, bytes]  # each file in the forecast sets bucket
    in_tmp: dict[str, bytes]  # each of the job's files under `/tmp`
    uploads: list[str]  # the files uploaded, in order
    records: list[tuple[str, str]]  # the log records by level and message
    next_draw: float  # numpy's global generator's next draw after the run
    error: tuple[str, str] | None  # the type and message of the error the run raised, if any
    downloads: list[str]  # the files read from the datasets repository on GitHub, in order


def _remove_local_files() -> None:
    for name in FILES:
        Path("/tmp", name).unlink(missing_ok=True)


@contextmanager
def the_job_s_local_files() -> Iterator[None]:
    """Hold the lock, with no file of the job under `/tmp` before or after."""
    with open(LOCK, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        _remove_local_files()
        try:
            yield
        finally:
            _remove_local_files()


@pytest.fixture()
def run_job(local_bucket, monkeypatch, freeze_today, caplog):
    """Return a function that runs the worker on a seeded generator and reports what it did.

    It runs on the fixture's question set, or on the questions given, or on the question set files
    given, and the upload named by `failing_upload` raises. It returns a `JobRun`.
    """
    downloads = []

    opener = serve_question_sets({})
    real_open = opener.open

    def recording_open(url, *args, **kwargs):
        downloads.append(url.rsplit("/", 1)[-1] if isinstance(url, str) else url.full_url)
        return real_open(url, *args, **kwargs)

    monkeypatch.setattr(opener, "open", recording_open)
    monkeypatch.setattr(urllib.request, "_opener", opener)
    question_sets = local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]

    def serve(questions: list | None = None, files: dict | None = None) -> None:
        for name, content in (question_set_files(questions) if files is None else files).items():
            (question_sets / name).write_bytes(content)
        local_bucket.seed_published_question_set(DUE)

    serve()
    freeze_today(TODAY)
    # What the worker posts when its task fails.
    posts: list[str] = []
    monkeypatch.setattr(slack, "send_message", lambda message="": posts.append(message))
    uploads = []
    failing_uploads = []
    real_upload = storage.upload

    def recording_upload(bucket_name, local_filename, destination_folder="", *, filename=None):
        uploads.append(filename)
        if filename in failing_uploads:
            raise RuntimeError(f"cannot upload {filename}")
        return real_upload(bucket_name, local_filename, destination_folder, filename=filename)

    monkeypatch.setattr(storage, "upload", recording_upload)
    forecast_sets = local_bucket.root / local_bucket.bucket_names["FORECAST_SETS_BUCKET"]

    def run(
        questions: list | None = None,
        failing_upload: str | None = None,
        files: dict | None = None,
    ) -> JobRun:
        if questions is not None or files is not None:
            serve(questions, files)
        if failing_upload is not None:
            failing_uploads.append(failing_upload)
        error = None
        with the_job_s_local_files():
            state = np.random.get_state()
            np.random.seed(SEED)
            caplog.clear()
            try:
                with caplog.at_level(logging.INFO):
                    for name, value in {
                        "NIGHT": DUE,
                        "STAGE": "binary.run_baseline_forecasts",
                        "UNITS": "binary",
                        "KEYS": "",
                        "CLOUD_RUN_TASK_INDEX": "0",
                    }.items():
                        monkeypatch.setenv(name, value)
                    worker.main()
            except Exception as e:
                error = (type(e).__name__, str(e))
            finally:
                next_draw = np.random.rand()
                np.random.set_state(state)
            in_bucket = {
                path.relative_to(forecast_sets).as_posix(): path.read_bytes()
                for path in sorted(forecast_sets.rglob("*"))
                if path.is_file()
            }
            in_tmp = {
                name: Path("/tmp", name).read_bytes()
                for name in FILES
                if Path("/tmp", name).exists()
            }
        records = [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if record.name != worker.__name__
        ]
        return JobRun(in_bucket, in_tmp, list(uploads), records, next_draw, error, list(downloads))

    run.posts = posts
    return run


def test_the_worker_writes_and_uploads_the_five_forecast_files_as_the_job_does(
    run_job, monkeypatch
):
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)

    in_bucket, in_tmp, uploads, records, next_draw, error, downloads = run_job()

    assert error is None
    assert downloads == DOWNLOADS
    assert uploads == [f"{DUE}/{name}" for name in FILES]
    assert {name: digest(content) for name, content in in_bucket.items()} == {
        f"{DUE}/{name}": sha256 for name, sha256 in FILES.items()
    }
    assert {name: digest(content) for name, content in in_tmp.items()} == FILES
    assert records == LOG_RECORDS
    assert next_draw == NEXT_DRAW


def test_the_worker_on_a_local_run_writes_the_same_five_files_under_tmp_and_uploads_none(
    run_job, monkeypatch
):
    monkeypatch.setenv("RUNNING_LOCALLY", "1")

    in_bucket, in_tmp, uploads, records, next_draw, error, downloads = run_job()

    assert error is None
    assert downloads == DOWNLOADS
    assert (uploads, in_bucket) == ([], {})
    assert {name: digest(content) for name, content in in_tmp.items()} == FILES
    assert records == LOG_RECORDS
    assert next_draw == NEXT_DRAW


def test_the_job_leaves_the_retired_naive_forecaster_s_file_as_it_was(
    run_job, local_bucket, monkeypatch
):
    """A Naive Forecaster file an earlier run stored stays in the bucket as it was written."""
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    naive = f"{DUE}.ForecastBench.naive-forecaster.json"
    stored = local_bucket.seed_forecast_set(
        DUE, naive, {"model": "Naive Forecaster", "forecasts": []}
    )
    as_stored = stored.read_bytes()

    job = run_job()

    assert job.error is None
    assert stored.read_bytes() == as_stored
    assert {name: digest(content) for name, content in job.in_bucket.items()} == {
        f"{DUE}/{name}": sha256 for name, sha256 in FILES.items()
    } | {f"{DUE}/{naive}": digest(as_stored)}


def test_an_upload_that_fails_stops_the_job_with_the_files_before_it_stored(run_job, monkeypatch):
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    # The market questions and one dbnomics question.
    questions = [q for q in QUESTIONS if q[2] == "N/A" or q[1] == "dbnomics"]
    names = list(FILES)

    job = run_job(questions=questions, failing_upload=f"{DUE}/{names[2]}")

    assert job.error == ("RuntimeError", f"cannot upload {DUE}/{names[2]}")
    assert job.downloads == DOWNLOADS
    assert job.uploads == [f"{DUE}/{name}" for name in names[:3]]
    assert list(job.in_bucket) == [f"{DUE}/{name}" for name in sorted(names[:2])]
    assert sorted(job.in_tmp) == sorted(names[:3])
    assert run_job.posts == [
        f"Task failed: `binary.run_baseline_forecasts` for binary, key None, on the night of {DUE} "
        f"(execution None, task 0).\nRuntimeError: cannot upload {DUE}/{names[2]}"
    ]


def test_the_worker_stops_a_set_named_for_another_file_than_its_due_date_s_before_any_file(
    run_job, monkeypatch
):
    """The worker reads the set due its night; the read stops it when it names itself otherwise."""
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    files = question_set_files()
    content = json.loads(files[f"{DUE}-llm.json"])
    files[f"{DUE}-llm.json"] = json.dumps(
        {**content, "question_set": "2026-05-03-llm.json"}
    ).encode()
    files["2026-05-03-llm.json"] = files[f"{DUE}-llm.json"]

    job = run_job(files=files)

    assert job.error == (
        "ValueError",
        f"Question set {DUE}-llm.json names itself 2026-05-03-llm.json, due {DUE}.",
    )
    assert job.downloads == DOWNLOADS
    assert job.uploads == []
    assert job.in_bucket == {}
    assert job.in_tmp == {}
    assert run_job.posts == [
        f"Task failed: `binary.run_baseline_forecasts` for binary, key None, on the night of {DUE} "
        f"(execution None, task 0).\nValueError: {job.error[1]}"
    ]
