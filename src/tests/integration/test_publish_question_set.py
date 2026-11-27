"""Publishing a question set: `binary`'s publish step on the adapters the job builds.

The question sets bucket and the git push are stubbed; what is checked is what would be pushed,
and where, and what is staged as released in the public release bucket, the local bucket fixture.
Each case runs through the worker on the task the orchestrator sets for the night, its adapters
staging under a folder of the test's.
"""

import json
import os
from pathlib import Path

import pytest
from utils import gcp

from adapters import git, keys, slack
from adapters.gcs_storage import GcsStorage
from adapters.git_datasets_repository import GitDatasetsRepository
from main import worker
from tests._harness.git_repos import bare_origin, head_files

# Non-ASCII text, an escaped quote and a line break: the push must hold the bucket's bytes.
QUESTION = 'Will the “Südmo – décor” index say "yes"?\nIt rises ✓'


def recorded(filename):
    """Return the bytes the stubbed bucket holds for a question set file, as the writer wrote it."""
    question = {
        "id": "q1",
        "source": "fred",
        "question": QUESTION,
        "resolution_criteria": "Resolves to the value at the source's page.",
        "background": "N/A",
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "market_info_resolution_criteria": "N/A",
        "url": "https://example.org/series",
        "freeze_datetime": "2026-10-01T00:00:00+00:00",
        "freeze_datetime_value": "4.1",
        "freeze_datetime_value_explanation": "The latest value, in €.",
        "source_intro": "The question comes from a data series.",
        "resolution_dates": ["2026-10-18", "2026-11-10"],
    }
    payload = {
        "forecast_due_date": filename[:10],
        "question_set": filename,
        "questions": [question],
    }
    return json.dumps(payload, indent=4, ensure_ascii=False).encode("utf-8")


@pytest.fixture()
def publish(monkeypatch):
    """Return a function that publishes the set due on a date, staging under a folder."""

    def publish_through_the_worker(forecast_due_date, local_dir):
        staging = local_dir
        monkeypatch.setattr(worker, "GcsStorage", lambda local_dir: GcsStorage(staging))
        monkeypatch.setattr(
            worker,
            "GitDatasetsRepository",
            lambda local_dir: GitDatasetsRepository(local_dir=staging),
        )
        environ = {
            "NIGHT": forecast_due_date,
            "STAGE": "binary.publish_question_set",
            "UNITS": "binary",
            "KEYS": "",
            "CLOUD_RUN_TASK_INDEX": "0",
        }
        for name, value in environ.items():
            monkeypatch.setenv(name, value)
        worker.main()

    return publish_through_the_worker


@pytest.fixture()
def publish_stubs(monkeypatch, local_bucket):
    """Stub the bucket and the git push around `publish_question_set` and record what it did.

    `staged` returns each file of the public release bucket, by its path there. `committed` is
    what the push reports: whether it made a commit.
    """
    monkeypatch.setenv("QUESTION_SETS_BUCKET", "question-sets")
    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    release = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    seen = {
        "staged": lambda: {
            path.relative_to(release).as_posix(): path.read_bytes()
            for path in sorted(release.rglob("*"))
            if path.is_file()
        },
        "committed": True,
        "bucket": [
            "2026-09-27-human.json",
            "2026-09-27-llm.json",
            "2026-10-11-human.json",
            "2026-10-11-llm.json",
            "latest-human.json",
            "latest-llm.json",
        ],
        "mirror": None,
        "pushes": [],
        "pushed_bytes": [],
        "posts": [],
    }

    def fake_list(bucket_name, mnt=""):
        assert bucket_name == "question-sets"
        return seen["bucket"]

    def fake_download(bucket_name, filename, local_filename=None):
        assert bucket_name == "question-sets"
        Path(local_filename).write_bytes(recorded(filename))
        return local_filename

    def fake_push(**kwargs):
        seen["pushes"].append(kwargs)
        # What each pushed file holds when the push reads it, by its path in the repo.
        seen["pushed_bytes"].append(
            {
                destination: Path(local).read_bytes()
                for local, destination in kwargs["files"].items()
                if not os.path.islink(local)
            }
        )
        return seen["committed"]

    monkeypatch.setattr(gcp.storage, "list", fake_list)
    monkeypatch.setattr(gcp.storage, "download", fake_download)
    monkeypatch.setattr(git, "clone_and_push_files", fake_push)
    monkeypatch.setattr(slack, "send_message", lambda message="": seen["posts"].append(message))
    # setattr would read the old value first, which fetches the secret; patch the dict instead.
    monkeypatch.setitem(
        vars(keys), "API_GITHUB_DATASET_REPO_URL", "git@github.com:org/datasets.git"
    )
    monkeypatch.setattr(
        keys,
        "get_secret_that_may_not_exist",
        lambda name: seen["mirror"] if name == "HUGGING_FACE_REPO_URL" else None,
    )
    return seen


def test_publish_question_set_pushes_the_set_and_a_latest_symlink_to_the_dataset_repo(
    publish, publish_stubs, tmp_path
):
    """The dated set and `latest-llm.json` land in `datasets/question_sets/` in one commit.

    The symlink is committed as one, so its target is the bare name of the dated file next to it.
    """
    publish_stubs["mirror"] = "git@hf.co:datasets/org/forecastbench.git"

    publish("2026-10-11", local_dir=tmp_path)

    local_folder = tmp_path / "datasets" / "question_sets"
    latest = local_folder / "latest-llm.json"
    assert latest.is_symlink() and os.readlink(latest) == "2026-10-11-llm.json"
    assert latest.read_bytes() == recorded("2026-10-11-llm.json")
    assert publish_stubs["pushes"] == [
        {
            "repo_url": "git@github.com:org/datasets.git",
            "files": {
                str(local_folder / "2026-10-11-llm.json"): (
                    "datasets/question_sets/2026-10-11-llm.json"
                ),
                str(latest): "datasets/question_sets/latest-llm.json",
            },
            "commit_message": "publish 2026-10-11-llm.json.",
            "mirrors": ["git@hf.co:datasets/org/forecastbench.git"],
        }
    ]
    assert publish_stubs["pushed_bytes"] == [
        {"datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")}
    ]
    # Staged as released once pushed, with the bytes pushed, and nothing else in the release.
    assert publish_stubs["staged"]() == {
        "datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")
    }


def test_publish_question_set_stages_the_set_when_the_repository_holds_it_already(
    publish, publish_stubs, tmp_path
):
    """A rerun pushes no new commit, and the set is released all the same."""
    publish_stubs["committed"] = False

    publish("2026-10-11", local_dir=tmp_path)

    assert len(publish_stubs["pushes"]) == 1
    assert publish_stubs["staged"]() == {
        "datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")
    }


def test_publish_question_set_stages_nothing_when_the_push_fails(
    publish, publish_stubs, tmp_path, monkeypatch
):
    """A rejected push exits, as `adapters.git` does; the set is not marked released."""

    def rejected_push(**kwargs):
        raise SystemExit(1)

    monkeypatch.setattr(git, "clone_and_push_files", rejected_push)

    with pytest.raises(SystemExit):
        publish("2026-10-11", local_dir=tmp_path)

    assert publish_stubs["staged"]() == {}
    assert publish_stubs["posts"] == [
        "Task failed: `binary.publish_question_set` for binary, key None, on the night of "
        "2026-10-11 (execution None, task 0).\nSystemExit: 1"
    ]


def test_publish_question_set_replaces_the_symlink_left_by_the_previous_round(
    publish, publish_stubs, tmp_path
):
    """`/tmp` persists across warm Cloud Run runs, so the last round's symlink may still be there."""
    local_folder = tmp_path / "datasets" / "question_sets"
    local_folder.mkdir(parents=True)
    (local_folder / "2026-09-27-llm.json").write_text("{}")
    (local_folder / "latest-llm.json").symlink_to("2026-09-27-llm.json")

    publish("2026-10-11", local_dir=tmp_path)

    assert os.readlink(local_folder / "latest-llm.json") == "2026-10-11-llm.json"


def test_publish_question_set_without_a_mirror_pushes_only_to_the_dataset_repo(
    publish, publish_stubs, tmp_path
):
    publish("2026-10-11", local_dir=tmp_path)

    (push,) = publish_stubs["pushes"]
    assert push["mirrors"] == []
    assert publish_stubs["pushed_bytes"] == [
        {"datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")}
    ]


def test_publish_question_set_stages_but_does_not_push_when_running_locally(
    publish, publish_stubs, tmp_path, monkeypatch
):
    """A local run checks the set is in the bucket and shows what it would push, without pushing."""
    monkeypatch.setenv("RUNNING_LOCALLY", "1")

    publish("2026-10-11", local_dir=tmp_path)

    local_folder = tmp_path / "datasets" / "question_sets"
    assert os.readlink(local_folder / "latest-llm.json") == "2026-10-11-llm.json"
    assert publish_stubs["pushes"] == []
    # Released in the local run's own staging, so its forecast steps can run.
    assert publish_stubs["staged"]() == {
        "datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")
    }


def test_publish_question_set_fails_when_the_set_is_not_in_the_bucket(
    publish, publish_stubs, tmp_path
):
    """No set under today's name means creation did not run; nothing is pushed.

    The task posts its failure.
    """
    with pytest.raises(FileNotFoundError, match="2026-10-25-llm.json") as error:
        publish("2026-10-25", local_dir=tmp_path)

    assert str(error.value) == (
        "Question set 2026-10-25-llm.json not found in bucket question-sets."
    )
    assert publish_stubs["pushes"] == []
    assert publish_stubs["staged"]() == {}
    assert publish_stubs["posts"] == [
        "Task failed: `binary.publish_question_set` for binary, key None, on the night of "
        "2026-10-25 (execution None, task 0).\nFileNotFoundError: Question set "
        "2026-10-25-llm.json not found in bucket question-sets."
    ]


def test_publish_question_set_fails_when_the_human_set_is_not_in_the_bucket(
    publish, publish_stubs, tmp_path
):
    """The set is read whole: a set without its human file is published nowhere."""
    publish_stubs["bucket"].remove("2026-10-11-human.json")

    with pytest.raises(FileNotFoundError) as error:
        publish("2026-10-11", local_dir=tmp_path)

    assert str(error.value) == (
        "Question set 2026-10-11-human.json not found in bucket question-sets."
    )
    assert publish_stubs["pushes"] == []
    assert publish_stubs["staged"]() == {}


# The push itself, for the cases that let it run to where it reads the SSH key.
REAL_CLONE_AND_PUSH_FILES = git.clone_and_push_files

MISSING_KEY = (
    "Cannot push to git@github.com:org/datasets.git: the secret API_GITHUB_SSH_ID_RSA is not set. "
    "A deployment that must not push to the datasets repository sets SKIP_DATASETS_PUSH=1."
)


def test_publish_question_set_fails_without_the_ssh_key_and_posts_the_failure(
    publish, publish_stubs, tmp_path, monkeypatch
):
    """A deployment that has no key and does not say it must not push fails, and says why."""
    monkeypatch.delenv("SKIP_DATASETS_PUSH", raising=False)
    monkeypatch.setattr(git, "clone_and_push_files", REAL_CLONE_AND_PUSH_FILES)

    with pytest.raises(git.MissingSshKeyError) as error:
        publish("2026-10-11", local_dir=tmp_path)

    assert str(error.value) == MISSING_KEY
    assert publish_stubs["staged"]() == {}
    assert publish_stubs["posts"] == [
        "Task failed: `binary.publish_question_set` for binary, key None, on the night of "
        f"2026-10-11 (execution None, task 0).\nMissingSshKeyError: {MISSING_KEY}"
    ]


def test_publish_question_set_pushes_nothing_reads_no_secret_and_stages_when_told_not_to_push(
    publish, publish_stubs, tmp_path, monkeypatch
):
    monkeypatch.setenv("SKIP_DATASETS_PUSH", "1")
    secrets_read = []
    monkeypatch.delitem(vars(keys), "API_GITHUB_DATASET_REPO_URL")
    monkeypatch.setattr(keys, "get_secret", lambda name, *args: secrets_read.append(name))
    monkeypatch.setattr(
        keys, "get_secret_that_may_not_exist", lambda name, *args: secrets_read.append(name)
    )

    publish("2026-10-11", local_dir=tmp_path)

    assert publish_stubs["pushes"] == []
    assert secrets_read == []
    assert publish_stubs["posts"] == []
    # A deployment that never pushes releases the set in its own staging, for its forecast steps.
    assert publish_stubs["staged"]() == {
        "datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")
    }


def test_publish_question_set_stages_the_set_when_only_the_mirror_and_its_post_fail(
    publish, publish_stubs, tmp_path, monkeypatch
):
    """The repository holds the set, so it is released, whatever became of the mirror."""
    origin = bare_origin(tmp_path / "remotes")
    monkeypatch.setitem(vars(keys), "API_GITHUB_DATASET_REPO_URL", str(origin))
    secrets = {
        "API_GITHUB_SSH_ID_RSA": "fake key",
        "HUGGING_FACE_REPO_URL": str(tmp_path / "remotes" / "no-such-mirror.git"),
    }
    monkeypatch.setattr(keys, "get_secret_that_may_not_exist", lambda name: secrets.get(name))
    monkeypatch.setattr(git, "clone_and_push_files", REAL_CLONE_AND_PUSH_FILES)

    def failing_post(message=""):
        raise RuntimeError("Slack is down")

    monkeypatch.setattr(slack, "send_message", failing_post)

    publish("2026-10-11", local_dir=tmp_path / "staging")

    assert "datasets/question_sets/2026-10-11-llm.json" in head_files(origin)
    assert publish_stubs["staged"]() == {
        "datasets/question_sets/2026-10-11-llm.json": recorded("2026-10-11-llm.json")
    }
