"""The `forecastbench-datasets` repository, pushed to with `adapters.git`."""

import logging
import os
import posixpath
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from core.types import Audience, Output, QuestionSet, question_set_filename

from . import env

logger = logging.getLogger(__name__)

DATASETS_QUESTION_SETS_GIT_FOLDER = "datasets/question_sets"

# Where each kind of release goes in the repository, by the folder a file's key names it under;
# the file goes in that folder under its name. The resolution sets, the leaderboard CSVs, the
# question fixed effects and the parity dates keep the folders they have always had, and each
# leaderboard's document goes beside its CSV, as `leaderboards/json/leaderboard_<name>.json`.
RELEASE_GIT_FOLDERS = {
    Output.RESOLUTION_SETS: {"": "datasets/resolution_sets"},
    Output.LEADERBOARDS: {
        "csv": "leaderboards/csv",
        "json": "leaderboards/json",
        "question_fixed_effects": "datasets/question_fixed_effects",
        "parity_dates": "datasets/parity_dates",
    },
}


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
    a release is staged and not pushed. Under `SKIP_DATASETS_PUSH=1`, for a deployment that must
    not push, such as one without the SSH key, nothing is pushed either and no secret is read.
    Otherwise a push that cannot happen fails: a missing SSH key raises
    `adapters.git.MissingSshKeyError`.
    """

    local_dir: str | os.PathLike  # a release is staged under it, in the repository's layout

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Push the LLM question set to `datasets/question_sets/`, also as `latest-llm.json`.

        The file is the one `QuestionSet.serialize` writes. The latest set is a symlink to the
        dated file, the pointer a reader of the repository follows to the latest set. Both are
        staged under `<local_dir>/datasets/question_sets/` and go out in one commit. Under
        `RUNNING_LOCALLY` or `SKIP_DATASETS_PUSH=1` they are staged and not pushed.

        Args:
          question_set (QuestionSet): The question set

        Raises:
          adapters.git.MissingSshKeyError: The SSH key is not set; nothing is pushed.
          SystemExit: The push to the repository failed, as `adapters.git` exits.
        """
        # `adapters.git` imports GitPython, which not every job that stages this module installs.
        from . import git, keys

        filename = question_set_filename(question_set.forecast_due_date, Audience.LLM)
        local_folder = f"{self.local_dir}/{DATASETS_QUESTION_SETS_GIT_FOLDER}"
        local_filename = f"{local_folder}/{filename}"
        os.makedirs(local_folder, exist_ok=True)
        Path(local_filename).write_bytes(question_set.serialize(Audience.LLM))

        # The symlink is committed as one, so it must point at the bare name of its sibling.
        latest_question_set = latest_question_set_filename("llm")
        latest_filename = f"{local_folder}/{latest_question_set}"
        if os.path.exists(latest_filename):
            os.remove(latest_filename)
        os.symlink(filename, latest_filename)

        if env.RUNNING_LOCALLY:
            logger.info(f"Running locally; not pushing {filename} to git.")
            return
        if env.SKIP_DATASETS_PUSH:
            logger.warning(f"SKIP_DATASETS_PUSH is 1; not pushing {filename} to git.")
            return

        mirrors = keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL")
        mirrors = [mirrors] if mirrors else []
        git.clone_and_push_files(
            repo_url=keys.API_GITHUB_DATASET_REPO_URL,
            files={
                local_filename: f"{DATASETS_QUESTION_SETS_GIT_FOLDER}/{filename}",
                latest_filename: f"{DATASETS_QUESTION_SETS_GIT_FOLDER}/{latest_question_set}",
            },
            commit_message=f"publish {filename}.",
            mirrors=mirrors,
        )

    def write_release(self, files: Mapping[Output, Mapping[str, bytes]]) -> None:
        """Push the night's release in one commit, each file where `RELEASE_GIT_FOLDERS` puts it.

        The night's release files go out in one commit, from one job at the end of the run, so no
        two jobs push to the repository at once; a question set is pushed on its own by its
        publish step, hours earlier. The files are staged under
        `<local_dir>/<folder>/`. Under `RUNNING_LOCALLY` or `SKIP_DATASETS_PUSH=1` nothing is
        staged or pushed.

        Args:
          files (Mapping[Output, Mapping[str, bytes]]): Each kind's files by their keys, such as
            `json/leaderboard_tournament.json` for a leaderboard's document, published as given,
            in the order given

        Raises:
          adapters.git.MissingSshKeyError: The SSH key is not set and a file is given; nothing is
            pushed.
          SystemExit: The push to the repository failed, as `adapters.git` exits.
        """
        # `adapters.git` imports GitPython, which not every job that stages this module installs.
        from . import git, keys

        if env.RUNNING_LOCALLY:
            logger.info("Running locally; not pushing datasets to git.")
            return
        if env.SKIP_DATASETS_PUSH:
            logger.warning("SKIP_DATASETS_PUSH is 1; not pushing datasets to git.")
            return

        staged = {}
        for kind, named_files in files.items():
            for key, content in named_files.items():
                key_folder, filename = posixpath.split(key)
                folder = RELEASE_GIT_FOLDERS[kind][key_folder]
                local_filename = f"{self.local_dir}/{folder}/{filename}"
                os.makedirs(os.path.dirname(local_filename), exist_ok=True)
                Path(local_filename).write_bytes(content)
                staged[local_filename] = f"{folder}/{filename}"

        if not staged:
            logger.warning("No dataset files found in the bucket; nothing to push.")
            return

        mirrors = keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL")
        mirrors = [mirrors] if mirrors else []
        committed = git.clone_and_push_files(
            repo_url=keys.API_GITHUB_DATASET_REPO_URL,
            files=staged,
            commit_message="datasets: automatic nightly update.",
            mirrors=mirrors,
        )
        if committed:
            logger.info(f"Pushed {len(staged)} dataset files to git in a single commit.")
