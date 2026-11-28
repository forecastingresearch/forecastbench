"""What the nightly push sends to the datasets repository, pinned byte for byte.

The push job runs on a public release bucket that holds files of each kind it publishes, files in
the same folders that it leaves out, and files in folders it does not read. What is pinned: the
repository it pushes to, each file's path in the repository and the SHA-256 of what it holds when
the push reads it, in order, the commit message, the mirrors, and the log records by level and
text. The git push is recorded in place of `adapters.git.clone_and_push_files`, and the secrets
are stubbed; the bucket is the local bucket fixture.

Each case runs twice: as the `push_datasets` stage on the adapters the worker builds, and through
the worker on the task the orchestrator sets; both stage under a temporary folder. The pins of the
resolution sets, the CSVs, the question fixed effects and the parity dates are those the job's own
entry point pushed before the worker replaced it; the leaderboard documents are new to the push.
"""

import hashlib
import logging
import os
from datetime import date
from pathlib import Path

import pytest

from adapters import git, keys, slack
from adapters.gcs_storage import GcsStorage
from adapters.git_datasets_repository import GitDatasetsRepository
from adapters.llm_identities import LlmIdentities
from adapters.slack_notifier import SlackNotifier
from core.protocols import Deps
from core.stage import Task
from main import worker
from pipeline.global_stages import push_datasets
from tests.factories import make_run_settings

REPO_URL = "git@github.com:org/datasets.git"
MIRROR = "git@hf.co:datasets/org/forecastbench.git"

# Non-ASCII text, CRLF and no final newline: a parse or a text-mode copy would change the bytes.
CONTENT = "Südmo – décor ✓\r\n{}".encode()

# Each file in the public release bucket, by its path there, and what it holds.
BUCKET = {
    "datasets/resolution_sets/2026-10-11_resolution_set.json": b'{"round": "2026-10-11"}',
    "datasets/resolution_sets/2026-10-25_resolution_set.json": CONTENT,
    # A file in a folder under the resolution sets is pushed beside them.
    "datasets/resolution_sets/archive/2024-07-21_resolution_set.json": b"[]\n",
    # Not a resolution set.
    "datasets/resolution_sets/README.md": b"# Resolution sets\n",
    "leaderboards/csv/leaderboard_tournament.csv": b"Rank,Model\r\n1,A\r\n",
    "leaderboards/csv/leaderboard_preliminary.csv": CONTENT,
    # A CSV of the same folder that is not a leaderboard.
    "leaderboards/csv/sota_graph.csv": b"x,y\n",
    "leaderboards/json/leaderboard_tournament.json": b'{"rows": []}',
    "leaderboards/json/leaderboard_preliminary.json": CONTENT,
    # A JSON file of the same folder that is not a leaderboard document.
    "leaderboards/json/sota_graph.json": b"{}",
    # An HTML leaderboard, which is not published.
    "leaderboards/html/leaderboard_tournament.html": b"<table/>",
    "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": CONTENT,
    # A dated file from before one file per leaderboard.
    "question-fixed-effects/question_fixed_effects.2026-08-27.tournament_leaderboard.json": b"{}",
    "simulated_llm_parity/parity_dates.tournament_leaderboard.json": b'{"overall": "2027-01-01"}',
    "simulated_llm_parity/sota.csv": b"a\n",
    "anonymous_logos/anonymous_1.svg": b"<svg/>",
    # A released question set, which its publish step pushes on its own.
    "datasets/question_sets/2026-11-22-llm.json": b'{"questions": []}',
}


class PushRecorder:
    """`adapters.git.clone_and_push_files`, recording what each push would send."""

    def __init__(self, committed: bool) -> None:
        self.committed = committed
        self.pushes: list[dict] = []

    def __call__(self, repo_url, files, commit_message, mirrors=None):
        self.pushes.append(
            {
                "repo_url": repo_url,
                "files": [
                    (destination, hashlib.sha256(Path(local).read_bytes()).hexdigest())
                    for local, destination in files.items()
                    if os.path.isfile(local) and not os.path.islink(local)
                ],
                "file_count": len(files),
                "commit_message": commit_message,
                "mirrors": mirrors,
            }
        )
        return self.committed


def run_the_stage(local_dir: Path) -> None:
    """Run `push_datasets` on the adapters the worker builds, staging under the folder."""
    task = Task(night=date(2026, 11, 22), stage="push_datasets", unit=None, key=None)
    deps = Deps(
        benchmark_storage=GcsStorage(local_dir=local_dir),
        datasets_repository=GitDatasetsRepository(local_dir=local_dir),
        notifier=SlackNotifier(),
        forecaster_identities=LlmIdentities(),
        sources={},
        run_settings=make_run_settings(),
    )
    push_datasets(task, deps)


def run_the_worker(monkeypatch: pytest.MonkeyPatch, staging: Path) -> None:
    """Run the worker on the push's task, its adapters staging under the folder."""
    monkeypatch.setattr(worker, "GcsStorage", lambda local_dir: GcsStorage(staging))
    monkeypatch.setattr(
        worker, "GitDatasetsRepository", lambda local_dir: GitDatasetsRepository(staging)
    )
    for name, value in {
        "NIGHT": "2026-11-22",
        "STAGE": "push_datasets",
        "UNITS": "",
        "KEYS": "",
        "CLOUD_RUN_TASK_INDEX": "0",
    }.items():
        monkeypatch.setenv(name, value)
    worker.main()


@pytest.fixture(params=["stage", "worker"])
def push(request, local_bucket, monkeypatch, caplog, tmp_path):
    """Return a function that runs the push on the bucket and reports what it did.

    It takes the mirror the secret holds, whether the push makes a commit, and which files the
    bucket holds, and returns the pushes and the log records by level and text. With
    `with_git_push`, the push is `adapters.git`'s own, which needs the SSH key the secrets lack.
    The names of the secrets read are in its `secrets_read`.
    """
    monkeypatch.setitem(vars(keys), "API_GITHUB_DATASET_REPO_URL", REPO_URL)
    folder = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    secrets_read: list[str] = []

    def run(
        mirror: str | None = None,
        committed: bool = True,
        files: dict[str, bytes] | None = None,
        with_git_push: bool = False,
    ) -> tuple[list[dict], list[tuple[str, str]]]:
        for name, content in (BUCKET if files is None else files).items():
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).write_bytes(content)

        def secret_that_may_not_exist(name: str) -> str | None:
            secrets_read.append(name)
            return mirror if name == "HUGGING_FACE_REPO_URL" else None

        monkeypatch.setattr(keys, "get_secret_that_may_not_exist", secret_that_may_not_exist)
        recorder = PushRecorder(committed)
        if not with_git_push:
            monkeypatch.setattr(git, "clone_and_push_files", recorder)
        caplog.clear()
        with caplog.at_level(logging.INFO):
            if request.param == "stage":
                run_the_stage(tmp_path / "staging")
            else:
                run_the_worker(monkeypatch, tmp_path / "staging")
        records = [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if record.name not in ("core.decorator", "main.worker")
        ]
        return recorder.pushes, records

    run.secrets_read = secrets_read
    return run


def digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


# Each file pushed: its path in the repository and what it holds, in the order pushed.
PUSHED_FILES = [
    ("datasets/resolution_sets/2026-10-11_resolution_set.json", b'{"round": "2026-10-11"}'),
    ("datasets/resolution_sets/2026-10-25_resolution_set.json", CONTENT),
    ("datasets/resolution_sets/2024-07-21_resolution_set.json", b"[]\n"),
    ("leaderboards/csv/leaderboard_preliminary.csv", CONTENT),
    ("leaderboards/csv/leaderboard_tournament.csv", b"Rank,Model\r\n1,A\r\n"),
    ("leaderboards/json/leaderboard_preliminary.json", CONTENT),
    ("leaderboards/json/leaderboard_tournament.json", b'{"rows": []}'),
    (
        "datasets/question_fixed_effects/question_fixed_effects.tournament_leaderboard.json",
        CONTENT,
    ),
    (
        "datasets/parity_dates/parity_dates.tournament_leaderboard.json",
        b'{"overall": "2027-01-01"}',
    ),
]


def test_the_push_sends_every_file_of_the_four_kinds_in_one_commit_to_the_repo_and_mirror(
    push, monkeypatch
):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")

    pushes, records = push(mirror=MIRROR)

    assert pushes == [
        {
            "repo_url": REPO_URL,
            "files": [(path, digest(content)) for path, content in PUSHED_FILES],
            "file_count": len(PUSHED_FILES),
            "commit_message": "datasets: automatic nightly update.",
            "mirrors": [MIRROR],
        }
    ]
    assert records == [("INFO", "Pushed 9 dataset files to git in a single commit.")]


def test_without_a_mirror_the_push_goes_to_the_repo_alone(push, monkeypatch):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")

    pushes, records = push()

    (sent,) = pushes
    assert sent["mirrors"] == []
    assert sent["files"] == [(path, digest(content)) for path, content in PUSHED_FILES]
    assert records == [("INFO", "Pushed 9 dataset files to git in a single commit.")]


def test_a_push_that_makes_no_commit_logs_nothing(push, monkeypatch):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")

    pushes, records = push(mirror=MIRROR, committed=False)

    assert [sent["files"] for sent in pushes] == [
        [(path, digest(content)) for path, content in PUSHED_FILES]
    ]
    assert records == []


def test_a_bucket_without_a_file_to_publish_pushes_nothing(push, monkeypatch):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    left_out = {
        name: content
        for name, content in BUCKET.items()
        if name.startswith(("anonymous_logos/", "leaderboards/html/", "datasets/question_sets/"))
        or name.endswith(
            (
                "README.md",
                "sota_graph.csv",
                "sota_graph.json",
                "sota.csv",
                "2026-08-27.tournament_leaderboard.json",
            )
        )
    }

    pushes, records = push(files=left_out)

    assert pushes == []
    assert records == [("WARNING", "No dataset files found in the bucket; nothing to push.")]


def test_an_empty_bucket_pushes_nothing(push, monkeypatch):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")

    pushes, records = push(files={})

    assert pushes == []
    assert records == [("WARNING", "No dataset files found in the bucket; nothing to push.")]


@pytest.mark.parametrize("files", [None, {}], ids=["files to publish", "empty bucket"])
def test_a_local_run_pushes_nothing(push, monkeypatch, files):
    monkeypatch.setenv("RUNNING_LOCALLY", "1")

    pushes, records = push(mirror=MIRROR, files=files)

    assert pushes == []
    assert records == [("INFO", "Running locally; not pushing datasets to git.")]


def test_a_push_without_the_ssh_key_fails_and_the_worker_posts_why(push, monkeypatch, request):
    """A deployment that has no key and does not say it must not push fails, and says why."""
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    monkeypatch.delenv("SKIP_DATASETS_PUSH", raising=False)
    posts = []
    monkeypatch.setattr(slack, "send_message", lambda message="": posts.append(message))
    missing_key = (
        f"Cannot push to {REPO_URL}: the secret API_GITHUB_SSH_ID_RSA is not set. A deployment "
        "that must not push to the datasets repository sets SKIP_DATASETS_PUSH=1."
    )

    with pytest.raises(git.MissingSshKeyError) as error:
        push(mirror=MIRROR, with_git_push=True)

    assert str(error.value) == missing_key
    through_the_worker = request.node.callspec.params["push"] == "worker"
    assert posts == (
        [
            "Task failed: `push_datasets` for no unit, key None, on the night of 2026-11-22 "
            f"(execution None, task 0).\nMissingSshKeyError: {missing_key}"
        ]
        if through_the_worker
        else []
    )


@pytest.mark.parametrize("files", [None, {}], ids=["files to publish", "empty bucket"])
def test_a_deployment_told_not_to_push_pushes_nothing_and_reads_no_secret(push, monkeypatch, files):
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    monkeypatch.setenv("SKIP_DATASETS_PUSH", "1")
    monkeypatch.delitem(vars(keys), "API_GITHUB_DATASET_REPO_URL")
    monkeypatch.setattr(keys, "get_secret", lambda name, *args: push.secrets_read.append(name))

    pushes, records = push(mirror=MIRROR, files=files)

    assert pushes == []
    assert push.secrets_read == []
    assert records == [("WARNING", "SKIP_DATASETS_PUSH is 1; not pushing datasets to git.")]
