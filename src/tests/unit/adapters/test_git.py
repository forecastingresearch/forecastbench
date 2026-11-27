"""`adapters.git.clone_and_push_files` on local repositories: no SSH, no network.

The origin is a bare repository on disk with a `main` branch; a mirror that cannot be pushed to
is a path where no repository is. The SSH key is a stub, since a local clone does not use it.
"""

import subprocess
from pathlib import Path

import pytest

from adapters import git, keys, slack
from tests._harness.git_repos import bare_origin, head_files


@pytest.fixture()
def secrets_read(monkeypatch):
    """Serve the SSH key and no mirror; return the names of the secrets read, in order."""
    read: list[str] = []

    def secret_that_may_not_exist(name, version_id="latest"):
        read.append(name)
        return "fake key" if name == "API_GITHUB_SSH_ID_RSA" else None

    monkeypatch.setattr(keys, "get_secret_that_may_not_exist", secret_that_may_not_exist)
    return read


def a_file(tmp_path: Path) -> dict[str, str]:
    local = tmp_path / "local.json"
    local.write_text("{}\n")
    return {str(local): "datasets/question_sets/2026-10-11-llm.json"}


def test_a_failed_mirror_push_whose_post_fails_does_not_fail_the_push_to_origin(
    tmp_path, monkeypatch, secrets_read
):
    origin = bare_origin(tmp_path)

    def failing_post(message=""):
        raise RuntimeError("Slack is down")

    monkeypatch.setattr(slack, "send_message", failing_post)

    committed = git.clone_and_push_files(
        repo_url=str(origin),
        files=a_file(tmp_path),
        commit_message="publish 2026-10-11-llm.json.",
        mirrors=[str(tmp_path / "no-such-mirror.git")],
    )

    assert committed is True
    assert "datasets/question_sets/2026-10-11-llm.json" in head_files(origin)


def test_a_push_given_no_mirror_reads_no_mirror_secret(tmp_path, secrets_read):
    origin = bare_origin(tmp_path)

    git.clone_and_push_files(
        repo_url=str(origin), files=a_file(tmp_path), commit_message="publish.", mirrors=[]
    )

    assert secrets_read == ["API_GITHUB_SSH_ID_RSA"]


def test_a_push_given_no_mirror_list_pushes_to_the_mirror_its_secret_names(tmp_path, monkeypatch):
    origin = bare_origin(tmp_path)
    mirror = tmp_path / "mirror.git"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(mirror)], check=True)
    secrets = {"API_GITHUB_SSH_ID_RSA": "fake key", "HUGGING_FACE_REPO_URL": str(mirror)}
    monkeypatch.setattr(
        keys, "get_secret_that_may_not_exist", lambda name, version_id="latest": secrets.get(name)
    )

    git.clone_and_push_files(
        repo_url=str(origin), files=a_file(tmp_path), commit_message="publish."
    )

    assert "datasets/question_sets/2026-10-11-llm.json" in head_files(mirror)
