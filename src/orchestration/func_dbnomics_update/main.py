"""DBnomics update entry point."""

from __future__ import annotations

import logging
from importlib import import_module
from typing import Any

import pandas as pd
from google.api_core.exceptions import GoogleAPIError, NotFound
from utils import gcp

from helpers import data_utils, decorator, env
from orchestration import _dbnomics_io, _source_io
from sources.dbnomics import MAX_OBSERVATION_AGE_DAYS, DbnomicsSource

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SOURCE = "dbnomics"


def _alert_stale_series(warnings: list[str]) -> None:
    """Notify operators about excluded series without risking the saved update."""
    if not warnings:
        return
    message = (
        f":warning: DBnomics: {len(warnings)} series excluded from new question sets. "
        f"No fetched data or no non-missing observation within {MAX_OBSERVATION_AGE_DAYS} days.\n"
        + "\n".join(warnings[:20])
    )
    if len(warnings) > 20:
        message += f"\n...and {len(warnings) - 20} more; see the update job logs for all IDs."
    try:
        slack = import_module("helpers.slack")
        slack.send_message(message=message)
    except Exception:
        logger.exception("Failed to send the DBnomics freshness Slack alert.")


@decorator.log_runtime
def driver(_: Any) -> None:
    """Update the latest fetched data, deferring only series whose history is unavailable."""
    with _dbnomics_io.publication():
        state = _dbnomics_io.FetchState.load()
        if state.retry_ids == []:
            return
        retry = set(state.retry_ids) if state.retry_ids is not None else None
        complete = _dbnomics_io.finish_current_fetch(state)
        dfq = data_utils.get_data_from_cloud_storage(SOURCE, return_question_data=True)
        if complete:
            dff = data_utils.get_data_from_cloud_storage(SOURCE, return_fetch_data=True)
        else:
            dff = data_utils.download_and_read(
                state.pending[-1], "/tmp/dbnomics_current.jsonl.gz", pd.DataFrame(), {"id": str}
            )
        bounds = _dbnomics_io.marked_series(dff)
        if retry is not None:
            bounds = bounds.loc[bounds.index.isin(retry)]

        deferred = set()
        saved = {}
        for series_id in bounds.index:
            if not complete:
                deferred.add(series_id)
                continue
            try:
                path = gcp.storage.download(
                    bucket_name=env.QUESTION_BANK_BUCKET, filename=f"{SOURCE}/{series_id}.jsonl"
                )
            except NotFound:
                continue
            except GoogleAPIError:
                logger.exception(
                    f"Deferring {series_id} because its resolution history is unreadable"
                )
                deferred.add(series_id)
                continue
            history = pd.read_json(path, lines=True, convert_dates=False, dtype=str)
            if not history.empty:
                saved[series_id] = history

        if retry is not None and not retry - deferred:
            return
        if deferred:
            dff = dff.loc[~dff["id"].isin(deferred)]

        source = DbnomicsSource()
        result = source.update(dfq, dff, saved_ecb=saved, only_ids=retry)
        data_utils.upload_questions(result.dfq, SOURCE)
        if result.resolution_files:
            _source_io.upload_resolution_files(SOURCE, result.resolution_files)
        if deferred or retry is not None:
            state.retry_ids = sorted(deferred)
            state.save()
    _alert_stale_series(source.freshness_warnings)
    logger.info("Done.")


if __name__ == "__main__":
    driver(None)
