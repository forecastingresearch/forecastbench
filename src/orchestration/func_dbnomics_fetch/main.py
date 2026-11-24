"""DBnomics fetch entry point."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from helpers import decorator
from orchestration import _dbnomics_io
from sources.dbnomics import DbnomicsSource

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


@decorator.log_runtime
def driver(_: Any) -> None:
    """Fetch DBnomics data and upload to the question bank."""
    started = datetime.now(UTC).isoformat(timespec="microseconds")
    current = DbnomicsSource().fetch()
    with _dbnomics_io.publication():
        _dbnomics_io.publish_fetch(current, _dbnomics_io.FetchState.load(), started)
    logger.info("Done.")


if __name__ == "__main__":
    driver(None)
