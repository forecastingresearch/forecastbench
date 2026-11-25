"""FRED update entry point."""

from __future__ import annotations

import logging
from typing import Any

from adapters import data_utils
from core import decorator
from orchestration import _source_io
from sources.fred import FredSource

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SOURCE = "fred"


@decorator.log_runtime
def driver(_: Any) -> None:
    """Update FRED questions and resolution files."""
    source = FredSource()

    dfq, dff = data_utils.get_data_from_cloud_storage(
        SOURCE, return_question_data=True, return_fetch_data=True
    )

    result = source.update(dfq, dff)

    logger.info("Uploading to GCP...")
    data_utils.upload_questions(result.dfq, SOURCE)
    if result.resolution_files:
        _source_io.upload_resolution_files(SOURCE, result.resolution_files)
    logger.info("Done.")


if __name__ == "__main__":
    driver(None)
