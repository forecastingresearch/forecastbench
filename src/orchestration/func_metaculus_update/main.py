"""Metaculus update entry point."""

from __future__ import annotations

import logging
from typing import Any

from adapters import data_utils, keys
from core import decorator
from orchestration import _source_io
from sources.metaculus import MetaculusSource

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SOURCE = "metaculus"


@decorator.log_runtime
def driver(_: Any) -> None:
    """Update Metaculus questions and resolution files."""
    source = MetaculusSource()
    source.api_key = keys.API_KEY_METACULUS

    dfq, dff = data_utils.get_data_from_cloud_storage(
        SOURCE, return_question_data=True, return_fetch_data=True
    )

    existing_resolution_ids = _source_io.list_existing_resolution_ids(SOURCE)

    result = source.update(
        dfq,
        dff,
        existing_resolution_ids=existing_resolution_ids,
    )

    logger.info("Uploading to GCP...")
    data_utils.upload_questions(result.dfq, SOURCE)
    if result.resolution_files:
        _source_io.upload_resolution_files(SOURCE, result.resolution_files)

    logger.info("Done.")


if __name__ == "__main__":
    driver(None)
