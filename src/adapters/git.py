"""Functions to interact with git."""

import logging
import os
import shutil
import sys
import tempfile
from typing import Dict, List, Optional, Tuple

from git import Actor, Repo

from adapters import keys, slack
from core import constants

logger = logging.getLogger(__name__)


class MissingSshKeyError(RuntimeError):
    """The SSH key the push needs, the secret `API_GITHUB_SSH_ID_RSA`, is not set.

    The message names the secret, the repository and `SKIP_DATASETS_PUSH`, which a deployment that
    must not push sets instead.
    """


def clone(repo_url: str) -> Tuple[Repo, str, str]:
    """Clone a Git repository into a temporary directory with a temporary SSH key.

    Args:
        repo_url (str): The SSH URL of the repository to clone.

    Returns:
        Tuple[Repo, str, str]:
            - repo (Repo): The cloned GitPython Repo object.
            - local_repo_dir (str): The temporary directory where the repository was cloned.
            - tmp_key_file_path (str): Path to the temporary SSH private key used for cloning.

    Raises:
        MissingSshKeyError: The SSH key secret is not set, or is empty; nothing is cloned.
    """
    github_ssh_id_rsa = keys.get_secret_that_may_not_exist("API_GITHUB_SSH_ID_RSA")
    if not github_ssh_id_rsa:
        raise MissingSshKeyError(
            f"Cannot push to {repo_url}: the secret API_GITHUB_SSH_ID_RSA is not set. A "
            "deployment that must not push to the datasets repository sets SKIP_DATASETS_PUSH=1."
        )

    with tempfile.NamedTemporaryFile(delete=False, dir="/tmp") as tmp_key_file:
        tmp_key_file.write(github_ssh_id_rsa.encode())
        tmp_key_file_path = tmp_key_file.name
    os.chmod(tmp_key_file_path, 0o600)

    local_repo_dir = tempfile.mkdtemp(prefix="forecastbench-git-repo-", dir="/tmp")
    if os.path.exists(local_repo_dir):
        shutil.rmtree(local_repo_dir)

    logger.info(f"Cloning {repo_url}...")
    repo = Repo.clone_from(
        repo_url,
        local_repo_dir,
        branch="main",
        env={"GIT_SSH_COMMAND": f"ssh -i {tmp_key_file_path} -o StrictHostKeyChecking=no"},
    )
    return repo, local_repo_dir, tmp_key_file_path


def clone_and_push_files(
    repo_url: str,
    files: Dict[str, str],
    commit_message: str,
    mirrors: Optional[List[str]] = None,
) -> bool:
    """Clone a Git repository, add/update files, commit, and push to origin and optional mirrors.

    Args:
        repo_url (str): SSH URL of the repository to clone (e.g., "git@github.com:org/repo.git").
        files (Dict[str, str]): Mapping of local file paths to destination paths inside the repo.
        commit_message (str): Commit message to use when pushing changes.
        mirrors (Optional[List[str]]): List of additional repository URLs to push to as mirrors.
                                       If None, attempts to load from secrets.

    Returns:
        bool: True if a new commit was created, False if HEAD was unchanged. Origin and mirrors
              are pushed either way. Exits with status 1 if the push to origin fails; a failed
              mirror push is logged and sent to Slack as a warning, and a failed post is logged.

    Raises:
        MissingSshKeyError: The SSH key secret is not set; nothing is cloned or pushed.
    """
    if mirrors is None:
        hugging_face_repo_url = keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL")
        mirrors = [hugging_face_repo_url] if hugging_face_repo_url else []

    repo, local_repo_dir, tmp_key_file_path = clone(repo_url=repo_url)

    for source, destination in files.items():
        full_destination_path = f"{local_repo_dir}/{destination}"
        os.makedirs(os.path.dirname(full_destination_path), exist_ok=True)
        if os.path.exists(full_destination_path):
            os.remove(full_destination_path)
        shutil.copy(source, full_destination_path, follow_symlinks=False)
        repo.index.add([destination])

    # Skip empty commits, but always push so a lagging mirror catches up.
    has_changes = bool(repo.index.diff(repo.head.commit))
    if not has_changes:
        logger.info(f"No new commit for {repo_url}; syncing remotes to HEAD.")

    error_encountered = False
    author = Actor("ForecastBench bot", constants.BENCHMARK_EMAIL)
    committer = Actor("ForecastBench bot", constants.BENCHMARK_EMAIL)
    ssh_env = {"GIT_SSH_COMMAND": f"ssh -i {tmp_key_file_path} -o StrictHostKeyChecking=no"}
    try:
        if has_changes:
            repo.index.commit(commit_message, author=author, committer=committer)
        origin = repo.remote(name="origin")
        # A rejected push does not raise in GitPython; surface it explicitly.
        origin.push(env=ssh_env).raise_if_error()
    except Exception as e:
        error_encountered = True
        message = e.message if hasattr(e, "message") else str(e)
        logger.error(f"encountered error when pushing to git: {message}")

    # Mirrors are convenience copies; the repo at `repo_url` is the source of truth. A mirror
    # that's down or has diverged must not fail the nightly run, so warn on Slack and carry on.
    if not error_encountered:
        for index, mirror_url in enumerate(mirrors):
            try:
                mirror = repo.create_remote(f"mirror_{index}", url=mirror_url)
                mirror.push(env=ssh_env).raise_if_error()
                repo.delete_remote(mirror.name)
                logger.info(f"Pushed to {mirror_url} (mirror)")
            except Exception as e:
                error = e.message if hasattr(e, "message") else str(e)
                message = f"Could not push to {mirror_url} (mirror): {error}"
                logger.warning(message)
                try:
                    slack.send_message(message=f"*MIRROR PUSH FAILED*\n{message}")
                except Exception:
                    logger.exception("The failed mirror push could not be posted to Slack.")

    os.remove(tmp_key_file_path)
    shutil.rmtree(local_repo_dir, ignore_errors=True)

    if error_encountered:
        sys.exit(1)

    if has_changes:
        logger.info(f"Pushed to {repo_url} with commit message: {commit_message}")
    return has_changes
