"""IO layer for the resolve orchestration.

All GCS, filesystem, git, and Slack interactions live here.
"""

from __future__ import annotations

import fnmatch
import json
import logging
import os
from pathlib import Path
from typing import Any

import pandera.pandas as pa
from _schemas import MetadataFrame
from pandera.typing import DataFrame
from utils import gcp

from adapters.gcs_storage import (
    get_valid_forecast_files_and_dates as get_valid_forecast_files_and_dates,
)
from adapters.gcs_storage import load_question_bank as load_question_bank
from adapters.gcs_storage import load_question_metadata as load_question_metadata

# The question set readers live with the repository they read; the jobs read them through `_io`.
from adapters.git_datasets_repository import (
    download_and_read_question_set_file as download_and_read_question_set_file,
)
from adapters.git_datasets_repository import (
    latest_question_set_filename,
    read_question_set_json,
)
from helpers import constants, env

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Hash mapping IO
# ---------------------------------------------------------------------------


def load_hash_mapping(source_name: str) -> str:
    """Download hash mapping JSON for a source. Returns raw JSON string."""
    remote_filename = f"{source_name}/hash_mapping.json"
    local_filename = f"/tmp/hash_mapping_{source_name}.json"
    gcp.storage.download_no_error_message_on_404(
        bucket_name=env.QUESTION_BANK_BUCKET,
        filename=remote_filename,
        local_filename=local_filename,
    )
    if os.path.exists(local_filename) and os.path.getsize(local_filename) > 0:
        with open(local_filename, "r") as f:
            return f.read()
    return ""


def upload_hash_mapping(raw_json: str, source_name: str) -> None:
    """Upload hash mapping JSON for a source."""
    local_filename = f"/tmp/hash_mapping_{source_name}.json"
    with open(local_filename, "w") as f:
        f.write(raw_json)
    gcp.storage.upload(
        bucket_name=env.QUESTION_BANK_BUCKET,
        local_filename=local_filename,
        destination_folder=source_name,
        filename="hash_mapping.json",
    )


# ---------------------------------------------------------------------------
# Question metadata IO
# ---------------------------------------------------------------------------


@pa.check_types
def upload_question_metadata(
    dfmeta: DataFrame[MetadataFrame], local_filename: str | None = None
) -> None:
    """Write `question_metadata.jsonl` and upload it to the question bank bucket.

    The frame is validated against `MetadataFrame` first, so a malformed file is never written.

    Args:
      dfmeta (DataFrame[MetadataFrame]): The question metadata.
      local_filename (str | None): Where to write the file; the job's `/tmp` path by default.
    """
    if local_filename is None:
        local_filename = f"/tmp/{constants.META_DATA_FILENAME}"
    dfmeta.to_json(local_filename, lines=True, orient="records")
    gcp.storage.upload(
        bucket_name=env.QUESTION_BANK_BUCKET,
        local_filename=local_filename,
    )


# ---------------------------------------------------------------------------
# Upload functions
# ---------------------------------------------------------------------------


# Bucket folder -> (git folder, basename pattern) for everything the nightly run publishes to
# the dataset repo. The resolution sets and the leaderboard html & csv keep the locations they
# already have in the repo; the parity dates and the question fixed effects are new to it. The
# patterns keep files that live in the same bucket folder but are not published (e.g. the SOTA
# graph csv files) out of the repo.
DATASET_PUSH_FOLDERS = (
    ("datasets/resolution_sets", "datasets/resolution_sets", "*_resolution_set.json"),
    ("leaderboards/html", "leaderboards/html", "leaderboard_*.html"),
    ("leaderboards/csv", "leaderboards/csv", "leaderboard_*.csv"),
    # `[!0-9]` skips the dated files that predate the switch to one file per leaderboard
    # (question_fixed_effects.2026-08-27.tournament_leaderboard.json) if any are left in the bucket.
    (
        "question-fixed-effects",
        "datasets/question_fixed_effects",
        "question_fixed_effects.[!0-9]*.json",
    ),
    ("simulated_llm_parity", "datasets/parity_dates", "parity_dates.*.json"),
)


def push_datasets_to_git() -> None:
    """Push resolution sets, leaderboards, parity dates & question fixed effects to git.

    Everything the nightly run publishes goes out in a single commit. Run as one job at the
    end of the run rather than having each of the parallel resolve and leaderboard jobs push
    its own files, which avoids the race condition of concurrent pushes to the repository.
    """
    from helpers import git, keys

    if env.RUNNING_LOCALLY:
        logger.info("Running locally; not pushing datasets to git.")
        return

    files = {}
    for bucket_folder, git_folder, pattern in DATASET_PUSH_FOLDERS:
        blob_names = [
            blob_name
            for blob_name in gcp.storage.list_with_prefix(
                bucket_name=env.PUBLIC_RELEASE_BUCKET,
                prefix=f"{bucket_folder}/",
            )
            if fnmatch.fnmatch(os.path.basename(blob_name), pattern)
        ]
        for blob_name in blob_names:
            basename = os.path.basename(blob_name)
            local_filename = f"/tmp/{basename}"
            gcp.storage.download(
                bucket_name=env.PUBLIC_RELEASE_BUCKET,
                filename=blob_name,
                local_filename=local_filename,
            )
            files[local_filename] = f"{git_folder}/{basename}"

    if not files:
        logger.warning("No dataset files found in the bucket; nothing to push.")
        return

    mirrors = keys.get_secret_that_may_not_exist("HUGGING_FACE_REPO_URL")
    mirrors = [mirrors] if mirrors else []
    committed = git.clone_and_push_files(
        repo_url=keys.API_GITHUB_DATASET_REPO_URL,
        files=files,
        commit_message="datasets: automatic nightly update.",
        mirrors=mirrors,
    )
    if committed:
        logger.info(f"Pushed {len(files)} dataset files to git in a single commit.")


def write_json_file(local_filename: str | os.PathLike, data: Any) -> None:
    """Write JSON data to a local file."""
    path = Path(local_filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{json.dumps(data, indent=4)}\n", encoding="utf-8")


def write_text_file(local_filename: str | os.PathLike, text: str) -> None:
    """Write text to a local file."""
    path = Path(local_filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def append_text_file(local_filename: str | os.PathLike, text: str) -> None:
    """Append text to a local file."""
    path = Path(local_filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(text)


def write_forecast_file(local_filename: str | os.PathLike, data: dict) -> None:
    """Write a forecast JSON file."""
    write_json_file(local_filename, data)


def forecast_file_exists(filename: str) -> bool:
    """Return whether a forecast file already exists in the forecast-sets bucket."""
    return gcp.storage.file_exists(
        bucket_name=env.FORECAST_SETS_BUCKET,
        filename=filename,
    )


def upload_forecast_file(local_filename: str | os.PathLike, filename: str) -> None:
    """Upload a local forecast file to the forecast-sets bucket."""
    gcp.storage.upload(
        bucket_name=env.FORECAST_SETS_BUCKET,
        local_filename=str(local_filename),
        filename=filename,
    )


# ---------------------------------------------------------------------------
# Question set download
# ---------------------------------------------------------------------------


def get_latest_llm_question_set_metadata(run_locally: bool = False) -> dict[str, str]:
    """Return forecast due date and question set filename for the latest LLM set."""
    data = read_question_set_json(latest_question_set_filename("llm"), run_locally=run_locally)
    forecast_due_date = data.get("forecast_due_date")
    question_set = data.get("question_set")
    if not forecast_due_date or not question_set:
        raise ValueError("Latest LLM question set metadata is missing required fields")
    return {
        "forecast_due_date": forecast_due_date,
        "question_set": question_set,
    }
