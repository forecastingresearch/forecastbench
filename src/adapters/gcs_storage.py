"""`GcsStorage`: the benchmark stages' storage, in the GCS buckets `adapters.env` names."""

import json
import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import date, timezone
from pathlib import Path

import pandas as pd
from pandera.typing import DataFrame
from utils import gcp

from core import constants
from core.types import Audience, MetadataFrame, QuestionSet, StepOutcome, TaskOutcome, TaskStatus

from . import data_utils, env
from .git_datasets_repository import latest_question_set_filename

logger = logging.getLogger(__name__)

# Where the workspace bucket holds the outcome of each step of each night, one JSON file per step.
STEP_OUTCOMES_FOLDER = "step_outcomes"


def load_question_metadata(local_filename: str | None = None) -> DataFrame[MetadataFrame]:
    """Download `question_metadata.jsonl` from the question bank bucket.

    Columns are read as the file stores them, with no dtype inference, so `id` stays a string
    and the "" placeholders in `valid_question` / `english` survive. A column an older file
    lacks (`category`, `english`) is added with "", so every row counts as not yet tagged
    there. An empty stored file gives the empty frame; a missing one raises, because the
    download leaves no local file behind on a 404.

    A function, not a method of `GcsStorage`: the metadata jobs call it too.

    Args:
      local_filename (str | None): Where to download the file; the job's `/tmp` path by default.
    """
    if local_filename is None:
        local_filename = f"/tmp/{constants.META_DATA_FILENAME}"
    dfmeta = data_utils.download_and_read(
        filename=constants.META_DATA_FILENAME,
        local_filename=local_filename,
        df_tmp=MetadataFrame.empty(),
        dtype={},
    )
    dfmeta = dfmeta.reindex(columns=list(MetadataFrame.to_schema().columns), fill_value="")
    return MetadataFrame.validate(dfmeta)


@dataclass(frozen=True)
class GcsStorage:
    """`BenchmarkStorage` on today's buckets.

    `binary` is the only benchmark, and its folder in each bucket is the bucket's root.
    """

    # A question set, a forecast file or a transcript is written under it before its upload.
    local_dir: str | os.PathLike

    def read_shared_metadata(self) -> DataFrame[MetadataFrame]:
        """Return the question bank's `question_metadata.jsonl`, through `/tmp`."""
        return load_question_metadata()

    def read_questions(self, sources: list[str]) -> dict[str, pd.DataFrame]:
        """Return each named source's `<source>_questions.jsonl`, through `/tmp`.

        A source whose bank is empty gets an empty frame with the question file's columns.

        Args:
          sources (list[str]): The source names, in the order of the returned mapping
        """
        return {
            name: data_utils.get_data_from_cloud_storage(source=name, return_question_data=True)
            for name in sources
        }

    def read_current_through(self, sources: list[str]) -> dict[str, date]:
        """Return the night each named source is current through, from its files' last updates.

        Until the source stages record it, a source is current through the UTC date of the
        earlier of the last updates of its question file, `<source>_questions.jsonl`, and its
        fetch file, `<source>_fetch.jsonl`, in the question bank: a failed fetch and a failed
        update each leave one of them behind. A source missing either file is left out.

        Args:
          sources (list[str]): The source names, in the order of the returned mapping
        """
        current = {}
        for name in sources:
            filenames = data_utils.generate_filenames(name)
            question, fetch = (
                gcp.storage.get_last_modified_time(
                    bucket_name=env.QUESTION_BANK_BUCKET, filename=filenames[file]
                )
                for file in ("jsonl_question", "jsonl_fetch")
            )
            if question is not None and fetch is not None:
                current[name] = min(question, fetch).astimezone(timezone.utc).date()
        return current

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Write each set to `<local_dir>/<due_date>-<audience>.json` and upload it.

        Each file is uploaded to the root of the question sets bucket under its own name and as
        `latest-<audience>.json`. Under `RUNNING_LOCALLY` the files are written and not uploaded.

        Args:
          question_set (QuestionSet): The question set
        """
        forecast_due_date = question_set.forecast_due_date.isoformat()
        for audience, questions in (
            (Audience.LLM, question_set.llm),
            (Audience.HUMAN, question_set.human),
        ):
            filename = f"{forecast_due_date}-{audience.value}.json"
            local_filename = Path(self.local_dir) / filename
            local_filename.parent.mkdir(parents=True, exist_ok=True)
            with local_filename.open("w", encoding="utf-8") as f:
                # Raw UTF-8, not ASCII escapes.
                json.dump(
                    {
                        "forecast_due_date": forecast_due_date,
                        "question_set": filename,
                        "questions": questions.to_dict(orient="records"),
                    },
                    f,
                    indent=4,
                    ensure_ascii=False,
                )
            if env.RUNNING_LOCALLY:
                continue
            for destination in (filename, latest_question_set_filename(audience.value)):
                gcp.storage.upload(
                    bucket_name=env.QUESTION_SETS_BUCKET,
                    local_filename=str(local_filename),
                    filename=destination,
                )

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

    def read_step_outcome(self, night: date, step: str) -> StepOutcome | None:
        """Return the outcome stored at `step_outcomes/<night>/<step>.json` in the workspace bucket.

        Nothing is logged or printed when none is stored.

        Args:
          night (date): The night
          step (str): The step's graph name
        """
        filename = f"{STEP_OUTCOMES_FOLDER}/{night.isoformat()}/{step}.json"
        if not gcp.storage.file_exists(bucket_name=env.WORKSPACE_BUCKET, filename=filename):
            return None
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = gcp.storage.download(
                bucket_name=env.WORKSPACE_BUCKET,
                filename=filename,
                local_filename=f"{local_dir}/outcome.json",
            )
            stored = json.loads(Path(local_filename).read_text())
        return StepOutcome(
            night=date.fromisoformat(stored["night"]),
            step=stored["step"],
            tasks=[
                TaskOutcome(
                    unit=task["unit"],
                    key=task["key"],
                    status=TaskStatus[task["status"]],
                    log_uri=task["log_uri"],
                )
                for task in stored["tasks"]
            ],
        )
