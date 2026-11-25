"""The `forecastbench-datasets` repository: read over its raw URLs, pushed to with `adapters.git`."""

import json
import logging
import os
import posixpath
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from urllib.parse import quote
from urllib.request import urlopen

import pandas as pd

from core.types import Output, make_columns_hashable

from . import env

logger = logging.getLogger(__name__)

DATASETS_QUESTION_SETS_GIT_FOLDER = "datasets/question_sets"
DATASETS_QUESTION_SETS_RAW_BASE_URL = (
    "https://raw.githubusercontent.com/forecastingresearch/forecastbench-datasets"
    f"/refs/heads/main/{DATASETS_QUESTION_SETS_GIT_FOLDER}"
)
QUESTION_SET_READ_TIMEOUT_SECONDS = 30

# Where each kind of release goes in the repository. The resolution sets and the leaderboard CSVs
# keep the folders they have always had.
RELEASE_GIT_FOLDERS = {
    Output.RESOLUTION_SETS: "datasets/resolution_sets",
    Output.LEADERBOARDS: "leaderboards/csv",
    Output.QUESTION_FIXED_EFFECTS: "datasets/question_fixed_effects",
    Output.PARITY_DATES: "datasets/parity_dates",
}


def latest_question_set_filename(target: str) -> str:
    """Return the name of the copy that always points at the latest question set of a kind.

    Args:
        target (str): The question set target, ``"llm"`` or ``"human"``
    """
    return f"latest-{target}.json"


def _normalize_question_set_filename(filename: str) -> str:
    """Return a safe relative question-set filename for the datasets repo raw URL."""
    normalized_filename = posixpath.normpath(filename)
    if (
        filename.startswith("/")
        or normalized_filename in {".", ".."}
        or normalized_filename.startswith("../")
    ):
        raise ValueError(f"Question set filename must be relative: {filename}")

    return normalized_filename


def _question_set_raw_url(filename: str) -> str:
    """Return the raw GitHub URL for a published question-set file."""
    normalized_filename = _normalize_question_set_filename(filename)
    return f"{DATASETS_QUESTION_SETS_RAW_BASE_URL}/{quote(normalized_filename, safe='/')}"


def _read_published_question_set_json(filename: str) -> dict:
    """Read a question-set JSON object from the published datasets repo."""
    with urlopen(
        _question_set_raw_url(filename),
        timeout=QUESTION_SET_READ_TIMEOUT_SECONDS,
    ) as f:
        content = f.read()

    try:
        return json.loads(content)
    except json.JSONDecodeError:
        pointer = content.decode("utf-8").strip()
        if filename == latest_question_set_filename("llm") and pointer.endswith(".json"):
            return _read_published_question_set_json(pointer)
        raise


def read_question_set_json(filename: str, run_locally: bool = False) -> dict:
    """Download/read question set JSON and return the raw parsed object.

    A function, not a method of `GitDatasetsRepository`: the smoke test reads a set through it
    too, a local file with `run_locally`.

    Args:
        filename: Published dataset repo question-set filename or local path to the JSON.
        run_locally: If True, read from local path instead of downloading.
    """
    if run_locally:
        with open(filename, "r", encoding="utf-8") as f:
            data = json.load(f)
    else:
        data = _read_published_question_set_json(filename)

    if not isinstance(data, dict) or data.get("questions") is None:
        raise ValueError(f"Could not download/load question set {filename}")

    return data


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

    def write_release(self, files: Mapping[Output, Mapping[str, bytes]]) -> None:
        """Push the night's release in one commit, each file in its kind's folder.

        Everything the nightly run publishes goes out in a single commit, from one job at the end
        of the run, so no two jobs push to the repository at once. The files are staged under
        `<local_dir>/<folder>/`. Under `RUNNING_LOCALLY` nothing is staged or pushed.

        Args:
          files (Mapping[Output, Mapping[str, bytes]]): Each kind's files by name, published as
            given, in the order given
        """
        # `adapters.git` imports GitPython, which not every job that stages this module installs.
        from . import git, keys

        if env.RUNNING_LOCALLY:
            logger.info("Running locally; not pushing datasets to git.")
            return

        staged = {}
        for kind, named_files in files.items():
            folder = RELEASE_GIT_FOLDERS[kind]
            for filename, content in named_files.items():
                os.makedirs(f"{self.local_dir}/{folder}", exist_ok=True)
                local_filename = f"{self.local_dir}/{folder}/{filename}"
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

    def read_question_set_json(self, name: str, question_set: str) -> dict:
        """Return a question set as its raw file on GitHub holds it.

        Args:
          name (str): The benchmark's name
          question_set (str): The question set file's name, such as `2026-10-25-llm.json`
        """
        return read_question_set_json(question_set)

    def read_question_set(self, name: str, question_set: str) -> pd.DataFrame:
        """Return the questions of a question set from the repository's raw files on GitHub.

        Args:
          name (str): The benchmark's name
          question_set (str): The question set file's name, such as `2026-10-25-llm.json`
        """
        data = read_question_set_json(question_set)
        return make_columns_hashable(pd.DataFrame(data.get("questions")))
