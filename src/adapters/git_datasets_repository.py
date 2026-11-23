"""The `forecastbench-datasets` repository: read over its raw URLs, pushed to with `adapters.git`."""

import logging
import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from . import env

logger = logging.getLogger(__name__)

DATASETS_QUESTION_SETS_GIT_FOLDER = "datasets/question_sets"


def latest_question_set_filename(target: str) -> str:
    """Return the name of the copy that always points at the latest question set of a kind.

    Args:
        target (str): The question set target, ``"llm"`` or ``"human"``
    """
    return f"latest-{target}.json"


@dataclass(frozen=True)
class GitDatasetsRepository:
    """`DatasetsRepository` through `adapters.git`, with the Hugging Face mirror when it is set.

    `binary` is the only benchmark, and its folders are the repository's. Under `RUNNING_LOCALLY`
    a release is staged and not pushed.
    """

    local_dir: str | os.PathLike  # a release is staged under it, in the repository's layout

    def write_question_set(self, name: str, due_date: date, content: bytes) -> None:
        """Push the LLM question set to `datasets/question_sets/`, also as `latest-llm.json`.

        The latest set is a symlink to the dated file, the pointer
        `_io.get_latest_llm_question_set_metadata` follows. Both are staged under
        `<local_dir>/datasets/question_sets/` and go out in one commit.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set
          content (bytes): The question set file, published as given
        """
        # `adapters.git` imports GitPython, which not every job that stages this module installs.
        from . import git, keys

        question_set = f"{due_date.isoformat()}-llm.json"
        local_folder = f"{self.local_dir}/{DATASETS_QUESTION_SETS_GIT_FOLDER}"
        local_filename = f"{local_folder}/{question_set}"
        os.makedirs(local_folder, exist_ok=True)
        Path(local_filename).write_bytes(content)

        # The symlink is committed as one, so it must point at the bare name of its sibling.
        latest_question_set = latest_question_set_filename("llm")
        latest_filename = f"{local_folder}/{latest_question_set}"
        if os.path.exists(latest_filename):
            os.remove(latest_filename)
        os.symlink(question_set, latest_filename)

        if env.RUNNING_LOCALLY:
            logger.info(f"Running locally; not pushing {question_set} to git.")
            return

        mirrors = keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL")
        mirrors = [mirrors] if mirrors else []
        git.clone_and_push_files(
            repo_url=keys.API_GITHUB_DATASET_REPO_URL,
            files={
                local_filename: f"{DATASETS_QUESTION_SETS_GIT_FOLDER}/{question_set}",
                latest_filename: f"{DATASETS_QUESTION_SETS_GIT_FOLDER}/{latest_question_set}",
            },
            commit_message=f"publish {question_set}.",
            mirrors=mirrors,
        )
