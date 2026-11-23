"""`GcsStorage`: the benchmark stages' storage, in the GCS buckets `adapters.env` names."""

import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from utils import gcp

from . import env

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class GcsStorage:
    """`BenchmarkStorage` on today's buckets.

    `binary` is the only benchmark, and its folder in each bucket is the bucket's root.
    """

    # A question set, a forecast file or a transcript is written under it before its upload.
    local_dir: str | os.PathLike

    def read_llm_question_set_file(self, name: str, due_date: date) -> bytes:
        """Return the benchmark's LLM question set for a forecast due date, as stored.

        The set is at the root of the question sets bucket, where `write_question_set` put it.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set

        Raises:
          FileNotFoundError: The bucket holds no `<due_date>-llm.json`.
        """
        question_set = f"{due_date.isoformat()}-llm.json"
        question_sets = gcp.storage.list(bucket_name=env.QUESTION_SETS_BUCKET)
        if question_set not in question_sets:
            raise FileNotFoundError(
                f"Question set {question_set} not found in bucket {env.QUESTION_SETS_BUCKET}."
            )

        logger.info(f"Found {question_set}. Downloading.")
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = gcp.storage.download(
                bucket_name=env.QUESTION_SETS_BUCKET,
                filename=question_set,
                local_filename=f"{local_dir}/{question_set}",
            )
            return Path(local_filename).read_bytes()
