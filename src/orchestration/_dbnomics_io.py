"""Publication and history recovery shared by the two DBnomics jobs."""

import gzip
import json
import logging
import math
import os
import sqlite3
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

import pandas as pd
from google.api_core.exceptions import GoogleAPIError, NotFound, PreconditionFailed
from google.cloud import storage
from utils import gcp

from helpers import constants, env
from orchestration import _source_io

logger = logging.getLogger(__name__)
SOURCE = "dbnomics"
_STATE = "dbnomics-recovery/current.json"
_LOCK = "dbnomics-recovery/publish.lock"
_RAW = "dbnomics_fetch.jsonl"


@contextmanager
def publication() -> Iterator[None]:
    """Serialize the read/modify/write of the shared raw snapshot and question file."""
    if root := os.getenv("GCP_STORAGE_LOCAL_ROOT"):
        connection = sqlite3.connect(Path(root) / "dbnomics-publication.sqlite", timeout=1000)
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield
        finally:
            connection.close()
        return

    bucket = storage.Client().bucket(env.QUESTION_BANK_BUCKET)
    owner = uuid4().hex
    while True:
        blob = bucket.blob(_LOCK)
        blob.metadata = {"owner": owner}
        try:
            blob.upload_from_string(b"", if_generation_match=0)
            break
        except PreconditionFailed:
            try:
                blob.reload()
                if (blob.metadata or {}).get("owner") == owner:
                    # GCS created this lease but the upload acknowledgement was lost.
                    break
                # Neither deployed job can live past its two-hour Cloud Run limit.
                if datetime.now(UTC) - blob.time_created > timedelta(hours=2, minutes=1):
                    blob.delete(if_generation_match=blob.generation)
                    continue
            except NotFound, PreconditionFailed:
                continue
            time.sleep(2)
    try:
        yield
    finally:
        try:
            blob.delete(if_generation_match=blob.generation)
        except NotFound:
            pass


@dataclass
class FetchState:
    """The current fetch and any series still waiting for history, under the publication lock."""

    started: str = ""
    pending: list[str] = field(default_factory=list)
    retry_ids: list[str] | None = None
    replacing: str | None = None

    @classmethod
    def load(cls) -> "FetchState":
        """Older installations have only the canonical raw file."""
        try:
            path = gcp.storage.download(bucket_name=env.QUESTION_BANK_BUCKET, filename=_STATE)
        except NotFound:
            return cls()
        state = cls(**json.loads(Path(path).read_text(encoding="utf-8")))
        if state.replacing is not None and state.replacing != _raw_version():
            # The raw upload completed but the job stopped before retiring the old captures.
            state.retire_pending()
        return state

    def save(self) -> None:
        """Commit the handoff between independently deployed jobs."""
        with NamedTemporaryFile(mode="w", encoding="utf-8", delete_on_close=False) as f:
            json.dump(asdict(self), f)
            f.close()
            gcp.storage.upload(
                bucket_name=env.QUESTION_BANK_BUCKET, local_filename=f.name, filename=_STATE
            )

    def publish_raw(self, frame: pd.DataFrame) -> None:
        """Record the intended replacement before updating the canonical object atomically."""
        if self.pending:
            self.replacing = _raw_version()
        self.save()
        _source_io.write_fetch_output(SOURCE, frame)
        if self.pending:
            self.retire_pending()

    def retire_pending(self) -> None:
        """Commit the canonical raw snapshot before removing temporary captures."""
        old, self.pending = self.pending, []
        self.replacing = None
        self.save()
        _discard_pending(old)


def _raw_version() -> str:
    """Identify a completed raw replacement after an interruption between two object writes."""
    if root := os.getenv("GCP_STORAGE_LOCAL_ROOT"):
        try:
            stat = (Path(root) / env.QUESTION_BANK_BUCKET / _RAW).stat()
        except FileNotFoundError:
            return ""
        return f"{stat.st_ino}:{stat.st_mtime_ns}"
    blob = storage.Client().bucket(env.QUESTION_BANK_BUCKET).get_blob(_RAW)
    return str(blob.generation) if blob else ""


def _discard_pending(names: list[str]) -> None:
    """Remove superseded temporary captures after committing the canonical snapshot."""
    for filename in names:
        if Path(filename).parent.as_posix() != "dbnomics-recovery" or not filename.endswith(
            ".jsonl.gz"
        ):
            raise ValueError(f"Invalid DBnomics capture name: {filename!r}")
        if root := os.getenv("GCP_STORAGE_LOCAL_ROOT"):
            (Path(root) / env.QUESTION_BANK_BUCKET / filename).unlink(missing_ok=True)
        else:
            try:
                storage.Client().bucket(env.QUESTION_BANK_BUCKET).blob(filename).delete()
            except NotFound:
                pass
            except GoogleAPIError:
                logger.exception(f"Could not remove superseded DBnomics capture {filename}")


def marked_series(frame: pd.DataFrame) -> pd.Series:
    """Return the raw history boundary for each ECB-only series."""
    if "ecb_history_before" not in frame:
        return pd.Series(dtype=str)
    marked = frame.loc[frame["ecb_history_before"].fillna("").ne("")]
    return marked.drop_duplicates("id").set_index("id")["ecb_history_before"]


def _restore_raw(current: pd.DataFrame, captures: list[str]) -> pd.DataFrame:
    """Fill omitted ECB dates, preferring tonight, then the newest earlier capture."""
    bounds = marked_series(current)
    if bounds.empty:
        return current
    current = current.copy()
    current["ecb_history_before"] = current["ecb_history_before"].fillna("")
    ecb = current.loc[current["id"].isin(bounds.index)]
    reported = {
        key: set(rows.loc[rows["value"].ne("NA"), "period"]) for key, rows in ecb.groupby("id")
    }
    start = constants.QUESTION_BANK_DATA_STORAGE_START_DATE.isoformat()
    end = bounds.iloc[0]
    before = dict.fromkeys(reported, end)
    saved_bounds = {}
    missing = []
    for filename in [*reversed(captures), _RAW]:
        try:
            path = gcp.storage.download(bucket_name=env.QUESTION_BANK_BUCKET, filename=filename)
        except NotFound:
            if filename == _RAW:
                continue
            raise
        reader = open if filename == _RAW else gzip.open
        with reader(path, "rt", encoding="utf-8") as previous:
            for line in previous:
                row = json.loads(line)
                key, period = row["id"], row["period"]
                if key not in reported or not start <= period < end:
                    continue
                try:
                    value = float(row["value"])
                except TypeError, ValueError:
                    continue
                if not math.isfinite(value):
                    continue
                if filename == _RAW:
                    before[key] = min(before[key], period)
                    if bound := row.get("ecb_history_before"):
                        saved_bounds[key] = min(bound, end)
                if period not in reported[key]:
                    missing.append((key, period, row["value"]))
                    reported[key].add(period)
    marked = current["ecb_history_before"].ne("")
    current.loc[marked, "ecb_history_before"] = current.loc[marked, "id"].map(before | saved_bounds)
    if not missing:
        return current
    history = pd.DataFrame(missing, columns=["id", "period", "value"], dtype=object)
    metadata = ecb.drop_duplicates("id").drop(columns=["period", "value", "ecb_history_before"])
    history = history.merge(metadata, on="id").assign(ecb_history_before="")
    selected = current["id"].isin(bounds.index)
    combined = pd.concat([history, current.loc[selected]]).drop_duplicates(["id", "period"])
    return pd.concat([current.loc[~selected], combined], ignore_index=True)


def publish_fetch(current: pd.DataFrame, state: FetchState, started: str) -> None:
    """Publish today's fetch without replacing an unreadable historical snapshot."""
    if started <= state.started:
        return
    try:
        merged = _restore_raw(current, state.pending)
    except GoogleAPIError:
        logger.exception("Deferring ECB history recovery and saving the current fetch separately")
        # The nightly question-bank tarball already excludes gzip files.
        name = "dbnomics-recovery/" + started.replace(":", "") + ".jsonl.gz"
        current = current.fillna({"ecb_history_before": ""})
        with NamedTemporaryFile(delete_on_close=False) as capture:
            capture.close()
            with gzip.open(capture.name, "wt", encoding="utf-8", compresslevel=1) as out:
                for row in current.itertuples(index=False, name=None):
                    out.write(json.dumps(dict(zip(current.columns, row, strict=True))) + "\n")
            gcp.storage.upload(
                bucket_name=env.QUESTION_BANK_BUCKET, local_filename=capture.name, filename=name
            )
        FetchState(started, [*state.pending, name]).save()
    else:
        state.started = started
        state.retry_ids = None
        state.publish_raw(merged)


def finish_current_fetch(state: FetchState) -> bool:
    """Reconcile only the current capture. Earlier captures supply missing ECB observations."""
    if not state.pending:
        return True
    latest = state.pending[-1]
    path = gcp.storage.download(bucket_name=env.QUESTION_BANK_BUCKET, filename=latest)
    with gzip.open(path, "rt", encoding="utf-8") as captured:
        # Preserve the raw JSON numbers until publication. Both update routes use the normal reader.
        current = pd.DataFrame((json.loads(line) for line in captured), dtype=object)
    try:
        merged = _restore_raw(current, state.pending[:-1])
    except GoogleAPIError:
        logger.exception("Previous raw history is unavailable. Updating independent series")
        return False
    state.publish_raw(merged)
    return True
