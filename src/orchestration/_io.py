"""Question bank and question set IO that some of today's jobs and the smoke test call.

The hash mappings of the ACLED and Wikipedia update jobs, the question metadata of the metadata
jobs, and the published LLM question sets the smoke test reads.
"""

from __future__ import annotations

import logging

import pandera.pandas as pa
from pandera.typing import DataFrame
from utils import gcp

from adapters import env

# The ACLED and Wikipedia update jobs load the hash mappings through `_io`, and the metadata jobs
# the question metadata.
from adapters.gcs_storage import load_hash_mapping as load_hash_mapping
from adapters.gcs_storage import load_question_metadata as load_question_metadata

# The question set reader lives with the repository it reads; the smoke test reads it through `_io`.
from adapters.git_datasets_repository import (
    latest_question_set_filename,
    read_question_set_json,
)
from core import constants
from core.types import MetadataFrame

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Hash mapping IO
# ---------------------------------------------------------------------------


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
