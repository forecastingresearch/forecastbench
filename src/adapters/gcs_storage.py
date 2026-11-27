"""`GcsStorage`: the benchmark stages' storage, in the GCS buckets `adapters.env` names."""

import fnmatch
import json
import logging
import os
import posixpath
import re
import tempfile
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any, TextIO, cast

import pandas as pd
import pandera.pandas as pa
from pandera.typing import DataFrame
from termcolor import colored
from utils import gcp

from core import constants
from core.run_mode import RunMode
from core.types import (
    Audience,
    MetadataFrame,
    Output,
    QuestionBank,
    QuestionFrame,
    QuestionSet,
    ResolutionFrame,
    SourceQuestionBank,
    StepOutcome,
    TaskOutcome,
    TaskStatus,
    UnreadableForecastFileError,
    question_set_due_dates,
    question_set_filename,
)
from sources import ALL_SOURCE_NAMES, MARKET_SOURCE_NAMES, SOURCE_METADATA

from . import data_utils, env
from .git_datasets_repository import latest_question_set_filename

logger = logging.getLogger(__name__)

# Where the public release holds a benchmark's question fixed effects and parity dates. The names
# are those the files had when each leaderboard had a job of its own.
QUESTION_FIXED_EFFECTS_PATH = (
    "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json"
)
PARITY_DATES_PATH = "simulated_llm_parity/parity_dates.tournament_leaderboard.json"

# Where the question bank holds `binary`'s own metadata table, as JSON lines.
BENCHMARK_METADATA_FILENAME = "benchmark_metadata.jsonl"

# Where the workspace bucket holds the outcome of each step of each night, one JSON file per step.
STEP_OUTCOMES_FOLDER = "step_outcomes"

# Where the public release holds each LLM question set released, as the datasets repository does.
PUBLISHED_QUESTION_SETS_FOLDER = "datasets/question_sets"

# Where the public release holds each kind of file the datasets repository publishes, and the
# patterns of their names. A pattern may start with a folder under the kind's folder, as each
# leaderboard's CSV and document do. The patterns keep out the files of the same folder that are
# not published, such as the dated question fixed effects files from before one file per
# leaderboard (`question_fixed_effects.2026-08-27.tournament_leaderboard.json`).
RELEASE_FOLDERS = {
    Output.RESOLUTION_SETS: ("datasets/resolution_sets", ("*_resolution_set.json",)),
    Output.LEADERBOARDS: ("leaderboards", ("csv/leaderboard_*.csv", "json/leaderboard_*.json")),
    Output.QUESTION_FIXED_EFFECTS: (
        "question-fixed-effects",
        ("question_fixed_effects.[!0-9]*.json",),
    ),
    Output.PARITY_DATES: ("simulated_llm_parity", ("parity_dates.*.json",)),
}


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


def _read_acled_dfr(local_question_bank_dir: str) -> pd.DataFrame:
    """Read the ACLED fetch file and build the resolution DataFrame.

    The dff -> dfr transform (year-prefix fix, one-hot encode, aggregate) is owned by the
    domain layer; this is just the IO wrapper that reads the fetch file off the unzipped
    question bank and delegates to it, so the transform lives in exactly one place.
    """
    from sources.acled import FETCH_COLUMN_DTYPE, AcledSource

    filenames = data_utils.generate_filenames("acled")
    local_filename = f"{local_question_bank_dir}/{filenames['jsonl_fetch']}"
    dff = pd.read_json(
        local_filename,
        lines=True,
        dtype=FETCH_COLUMN_DTYPE,
        convert_dates=False,
    )
    dfr, _, _ = AcledSource._prepare_resolution_data(dff)
    return dfr


def load_question_bank(night: date, sources_to_get: list[str] | None = None) -> QuestionBank:
    """Load the question bank from GCS/local.

    Args:
        night (date): The night each market question file must have been written on or after
        sources_to_get (list[str] | None): Source names. Defaults to ALL_SOURCE_NAMES.

    Returns:
        QuestionBank: {source_name: SourceQuestionBank}.
    """
    if sources_to_get is None:
        sources_to_get = ALL_SOURCE_NAMES

    logger.info("Getting resolution values...")

    # Check market dfq files are up-to-date
    any_out_of_date_dfq = False
    for source in MARKET_SOURCE_NAMES:
        if SOURCE_METADATA[source]["dfq_is_frozen"]:
            # Nothing writes these question files any more, so they are out of date by design.
            # A source we no longer fetch but still update is not frozen: its dfq is rewritten
            # every night, and a stale one means the update job stopped running.
            continue
        last_updated_dfq = data_utils.get_last_modified_time_of_dfq_from_cloud_storage(source)
        any_out_of_date_dfq |= last_updated_dfq is None or last_updated_dfq.date() < night
        if last_updated_dfq is None or last_updated_dfq.date() < night:
            last_updated = last_updated_dfq.date() if last_updated_dfq else "(does not exist)"
            logger.error(
                colored(
                    f"ERROR: dfq for `{source}` is out of date. "
                    f"dfq was last updated {last_updated} but the night is {night}. "
                    "Run fetch/update.",
                    "red",
                )
            )

    last_updated_tarball = gcp.storage.get_last_modified_time(
        bucket_name=env.QUESTION_BANK_BUCKET,
        filename=f"{env.QUESTION_BANK_BUCKET}.tar.gz",
    )
    if last_updated_tarball is None or last_updated_tarball.date() < night:
        last_updated = last_updated_tarball.date() if last_updated_tarball else "(does not exist)"
        logger.warning(
            colored(
                f"WARNING: Question Bank tarball is out of date."
                f"dfq was last updated {last_updated} but the night is {night}. "
                "Run fetch/update.",
                "yellow",
            )
        )

    if any_out_of_date_dfq:
        raise ValueError("Market-based dfq files need updating.")

    question_bank = _build_question_bank(sources_to_get)
    return question_bank


def _build_question_bank(sources_to_get: list[str]) -> QuestionBank:
    """Read question and resolution DataFrames from disk."""
    local_question_bank_dir = data_utils.get_local_file_dir(bucket=env.QUESTION_BANK_BUCKET)
    question_bank: QuestionBank = {}

    # Load question DataFrames
    for source in sources_to_get:
        filenames = data_utils.generate_filenames(source)
        source_question_file = filenames.get("jsonl_question")
        local_filename = f"{local_question_bank_dir}/{source_question_file}"
        dfq = pd.read_json(local_filename, lines=True, convert_dates=False)
        if dfq.empty:
            raise ValueError(f"Could not read {local_filename}")
        dfq = QuestionFrame.validate(dfq)
        question_bank[source] = SourceQuestionBank(dfq=dfq, dfr=pd.DataFrame())

    # Load resolution DataFrames
    for source in sources_to_get:
        if source == "acled":
            dfr = _read_acled_dfr(local_question_bank_dir)
            question_bank[source].dfr = dfr
        else:
            files = [
                os.path.join(root, filename)
                for root, _, filenames_list in os.walk(f"{local_question_bank_dir}/{source}")
                for filename in filenames_list
                if "hash_mapping.json" not in filename
            ]
            validated = []
            for f in files:
                try:
                    raw = pd.read_json(f, lines=True, convert_dates=False)
                    validated.append(ResolutionFrame.validate(raw))
                except (ValueError, pa.errors.SchemaError) as e:
                    logger.warning(
                        f"Skipped {source} resolution file as it could not be read or does not "
                        f"match the ResolutionFrame schema: {os.path.basename(f)}: {e}"
                    )
                    continue
            if len(validated) == 0:
                raise ValueError(f"Could not find a resolution file for {source}.")
            dfr = pd.concat(validated, ignore_index=True)
            dfr["date"] = pd.to_datetime(dfr["date"], format="mixed")
            question_bank[source].dfr = dfr

    logger.info("Done!")
    return question_bank


def get_valid_forecast_files_and_dates(
    bucket: str,
    only_keep_date: str = "",
) -> tuple[list[str], list[str]] | list[str]:
    """Return valid processed forecast filenames from bucket, and the date folders they are in.

    Args:
        bucket: The GCP bucket to pull forecast files from.
        only_keep_date: If provided, only include files starting with this date, and return the
            files alone.
    """
    files = gcp.storage.list(bucket_name=bucket, mnt=env.BUCKET_MOUNT_POINT)
    files = [
        f
        for f in files
        if f.endswith(".json")
        and not posixpath.basename(f).startswith(RunMode.TEST.output_file_prefix)
    ]
    if only_keep_date:
        return [f for f in files if f.startswith(only_keep_date)]

    # Get unique, valid, date-named folders
    date_folders = set()
    for f in files:
        if "/" not in f:
            continue
        try:
            folder = f.split("/", 1)[0]
            datetime.strptime(folder, "%Y-%m-%d")
            date_folders.add(folder)
        except ValueError:
            raise ValueError(f"Problem with file organization on {bucket}")

    files = [f for f in files if f.split("/")[0] in date_folders]
    return files, sorted(date_folders)


def _unreadable_forecast_file(filename: str, reason: str) -> UnreadableForecastFileError:
    """Log that a forecast file is skipped and return the error that says why.

    Args:
        filename (str): Path to the forecast JSON file.
        reason (str): Why the file is skipped.
    """
    message = f"Problem processing {filename}. {reason}"
    logger.error(colored(message, "yellow"))
    return UnreadableForecastFileError(message)


def read_forecast_file(filename: str, f: TextIO | None = None) -> dict:
    """Read a forecast JSON file and validate its content.

    Args:
        filename: Path to the forecast JSON file.
        f: Open file handle. If None, filename will be opened.

    Raises:
        UnreadableForecastFileError: The file cannot be resolved; the error is logged first.
    """
    logger.info(f"Reading forecast file {filename}")

    try:
        if f:
            data = json.load(f)
        else:
            with open(filename, "r", encoding="utf-8") as f:
                data = json.load(f)
    except json.JSONDecodeError as e:
        raise _unreadable_forecast_file(filename, f"Invalid JSON: {e}")

    if not data or not isinstance(data, dict):
        raise _unreadable_forecast_file(filename, "Can't load JSON.")

    organization = data.get("organization")
    model = data.get("model")
    model_organization = data.get("model_organization")
    question_set = data.get("question_set")
    forecasts = data.get("forecasts")
    if not organization or not model or not model_organization or not question_set or not forecasts:
        raise _unreadable_forecast_file(filename, "Missing required fields.")

    if not isinstance(question_set, str):
        raise _unreadable_forecast_file(filename, "`question_set` is not a string.")
    question_set_match = re.fullmatch(r"(\d{4}-\d{2}-\d{2})-(llm|human)\.json", question_set)
    if not question_set_match:
        raise _unreadable_forecast_file(
            filename, f"Issue with question set filename: {question_set}"
        )
    forecast_due_date = question_set_match.group(1)
    if Path(filename).name[:10] != forecast_due_date:
        raise _unreadable_forecast_file(
            filename, f"Forecast filename date does not match `question_set`: {question_set}"
        )

    df = pd.DataFrame(forecasts)
    if df.empty:
        raise _unreadable_forecast_file(filename, "Couldn't load forecasts as df.")

    df = df.drop(labels="reasoning", axis=1, errors="ignore")
    data["df"] = df

    return data


def write_json_file(local_filename: str | os.PathLike, data: Any) -> None:
    """Write JSON data to a local file."""
    path = Path(local_filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{json.dumps(data, indent=4)}\n", encoding="utf-8")


class LLMCallTranscript:
    """Write LLM prompts and responses to a Markdown and a JSON Lines transcript file."""

    def __init__(self, local_filename: str | Path) -> None:
        """Create a fresh transcript file for this runner invocation."""
        self.base_filename = Path(local_filename)
        self.markdown_filename = Path(f"{self.base_filename}.llm-calls.md")
        self.jsonl_filename = Path(f"{self.base_filename}.llm-calls.jsonl")
        self._write_text_file(self.markdown_filename, "# LLM Call Transcript\n")
        self._write_text_file(self.jsonl_filename, "")
        self._lock = Lock()
        self._next_call_index = 1

    @staticmethod
    def _write_text_file(local_filename: str | Path, text: str) -> None:
        path = Path(local_filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    @staticmethod
    def _append_text_file(local_filename: str | Path, text: str) -> None:
        path = Path(local_filename)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(text)

    @staticmethod
    def _fenced_text(value: str | None) -> str:
        """Return text in a Markdown fence without escaping prompt newlines."""
        if value is None:
            value = ""
        fence = "```"
        while fence in value:
            fence += "`"
        return f"{fence}text\n{value}\n{fence}"

    def record(self, call: Mapping[str, Any]) -> None:
        """Append one completed LLM call to the transcript."""
        with self._lock:
            call_index = self._next_call_index
            self._next_call_index += 1
            section = [
                "",
                f"## Call {call_index}: {call['role']} ({call['variant']})",
                "",
                f"- Provider: {call['provider']}",
                f"- Model run key: {call['model_run_key']}",
                f"- Model run slug: {call['model_run_slug']}",
                f"- Provider model ID: {call['provider_model_id']}",
                f"- Question Source: {call['question_source']}",
                f"- Question ID: {call['question_id']}",
                f"- Question URL: {call['question_url']}",
                f"- Variant: {call['variant']}",
                f"- Expected forecasts: {call['expected_forecasts']}",
                "",
                "### Prompt",
                "",
                self._fenced_text(call["prompt"]),
                "",
                "### Response",
                "",
                self._fenced_text(call["response"]),
            ]
            if call["error"] is not None:
                section.extend(
                    [
                        "",
                        "### Error",
                        "",
                        self._fenced_text(call["error"]),
                    ]
                )

            record = {"call_index": call_index, **call}

            self._append_text_file(self.markdown_filename, "\n".join(section) + "\n")
            self._append_text_file(
                self.jsonl_filename,
                f"{json.dumps(record, ensure_ascii=False)}\n",
            )


@dataclass(frozen=True)
class LocalProcessedForecastFiles:
    """`ProcessedForecastFiles` in a local folder: the bucket's mount, or its unpacked tarball."""

    local_dir: str

    def read_processed_forecast_file(self, filename: str) -> dict:
        """Read `<local_dir>/<filename>` as `read_forecast_file` reads a forecast file.

        Args:
          filename (str): The file's name in the bucket, `<round>/<file>`

        Raises:
          FileNotFoundError: The folder holds no such file.
          UnreadableForecastFileError: The file cannot be read; the message says why.
        """
        return read_forecast_file(filename=f"{self.local_dir}/{filename}")

    def read_processed_baseline_forecast_file(self, round_name: str, model: str) -> dict:
        """Read `<round>/<round>.ForecastBench.<model, lowercase, dashes for spaces>.json`.

        Args:
          round_name (str): The round's folder name
          model (str): The forecaster, such as `Always 0.5`
        """
        basename = data_utils.get_forecast_filename(round_name, model)
        return self.read_processed_forecast_file(f"{round_name}/{basename}")


@dataclass(frozen=True)
class GcsStorage:
    """`BenchmarkStorage` on today's buckets.

    `binary` is the only benchmark, and its folder in each bucket is the bucket's root.
    """

    # A question set, a forecast file or a transcript is written under it before its upload.
    local_dir: str | os.PathLike
    # Where each bucket's files are read, by bucket name: its mount, or its unpacked tarball.
    _local_dirs: dict[str, str] = field(default_factory=dict, init=False, repr=False)
    # The transcripts started, by name.
    _transcripts: dict[str, LLMCallTranscript] = field(default_factory=dict, init=False, repr=False)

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

    def read_benchmark_metadata(self, name: str) -> pd.DataFrame:
        """Return `benchmark_metadata.jsonl` from the question bank, or the empty frame without it.

        Columns are read as the file stores them, with no dtype inference.

        Args:
          name (str): The benchmark's name
        """
        if not gcp.storage.file_exists(
            bucket_name=env.QUESTION_BANK_BUCKET, filename=BENCHMARK_METADATA_FILENAME
        ):
            return pd.DataFrame()
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = gcp.storage.download(
                bucket_name=env.QUESTION_BANK_BUCKET,
                filename=BENCHMARK_METADATA_FILENAME,
                local_filename=f"{local_dir}/{BENCHMARK_METADATA_FILENAME}",
            )
            return pd.read_json(local_filename, lines=True, dtype=False, convert_dates=False)

    def write_benchmark_metadata(self, name: str, table: pd.DataFrame) -> None:
        """Store the table as `benchmark_metadata.jsonl` in the question bank, one record a line.

        Args:
          name (str): The benchmark's name
          table (pd.DataFrame): The table
        """
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = f"{local_dir}/{BENCHMARK_METADATA_FILENAME}"
            table.to_json(local_filename, orient="records", lines=True, force_ascii=False)
            gcp.storage.upload(bucket_name=env.QUESTION_BANK_BUCKET, local_filename=local_filename)

    def read_question_set_due_dates(self, name: str) -> list[date]:
        """Return the due dates of the benchmark's question sets, in order.

        A set counts when both of its files are at the root of the question sets bucket. Not in
        `BenchmarkStorage`: no step reads it.

        Args:
          name (str): The benchmark's name
        """
        return question_set_due_dates(gcp.storage.list(bucket_name=env.QUESTION_SETS_BUCKET))

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Write each set to `<local_dir>/<due_date>-<audience>.json` and upload it.

        Each file is uploaded to the root of the question sets bucket under its own name and as
        `latest-<audience>.json`. Under `RUNNING_LOCALLY` the files are written and not uploaded.

        Args:
          question_set (QuestionSet): The question set
        """
        for audience in (Audience.LLM, Audience.HUMAN):
            filename = question_set_filename(question_set.forecast_due_date, audience)
            local_filename = Path(self.local_dir) / filename
            local_filename.parent.mkdir(parents=True, exist_ok=True)
            local_filename.write_bytes(question_set.serialize(audience))
            if env.RUNNING_LOCALLY:
                continue
            for destination in (filename, latest_question_set_filename(audience.value)):
                gcp.storage.upload(
                    bucket_name=env.QUESTION_SETS_BUCKET,
                    local_filename=str(local_filename),
                    filename=destination,
                )

    def read_question_set(self, name: str, due_date: date) -> QuestionSet:
        """Return the benchmark's question set for one forecast due date, both audiences.

        The two files are at the root of the question sets bucket, where `write_question_set`
        put them.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set

        Raises:
          FileNotFoundError: The bucket holds no `<due_date>-llm.json`, or no
            `<due_date>-human.json`; the LLM file is named first.
          ValueError: A file is not UTF-8 JSON, holds no list of questions, or names another due
            date or file.
          pandera.errors.SchemaError: A set's questions do not fit `QuestionSetFrame`, an empty
            list of questions among them.
        """
        filenames = {audience: question_set_filename(due_date, audience) for audience in Audience}
        question_sets = gcp.storage.list(bucket_name=env.QUESTION_SETS_BUCKET)
        for filename in filenames.values():
            if filename not in question_sets:
                raise FileNotFoundError(
                    f"Question set {filename} not found in bucket {env.QUESTION_SETS_BUCKET}."
                )

        files = {}
        with tempfile.TemporaryDirectory() as local_dir:
            for audience, filename in filenames.items():
                local_filename = gcp.storage.download(
                    bucket_name=env.QUESTION_SETS_BUCKET,
                    filename=filename,
                    local_filename=f"{local_dir}/{filename}",
                )
                files[audience] = Path(local_filename).read_bytes()
        return QuestionSet.parse(
            name, due_date, llm=files[Audience.LLM], human=files[Audience.HUMAN]
        )

    def write_published_question_set(self, question_set: QuestionSet) -> None:
        """Upload the LLM set to `datasets/question_sets/<due_date>-llm.json` in the public release.

        The file goes through a temporary folder and is uploaded under `RUNNING_LOCALLY` too.

        Args:
          question_set (QuestionSet): The question set
        """
        filename = question_set_filename(question_set.forecast_due_date, Audience.LLM)
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = Path(local_dir) / filename
            local_filename.write_bytes(question_set.serialize(Audience.LLM))
            gcp.storage.upload(
                bucket_name=env.PUBLIC_RELEASE_BUCKET,
                local_filename=str(local_filename),
                filename=f"{PUBLISHED_QUESTION_SETS_FOLDER}/{filename}",
            )

    def is_published(self, name: str, due_date: date) -> bool:
        """Whether the public release holds `datasets/question_sets/<due_date>-llm.json`.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set
        """
        filename = question_set_filename(due_date, Audience.LLM)
        return gcp.storage.file_exists(
            bucket_name=env.PUBLIC_RELEASE_BUCKET,
            filename=f"{PUBLISHED_QUESTION_SETS_FOLDER}/{filename}",
        )

    def read_question_bank(self, night: date) -> QuestionBank:
        """Return every source's questions and resolution values, from the question bank's mount.

        Raises when the question file of a market source the job still updates was last written
        before the night.

        Args:
          night (date): The night the bank must be current for
        """
        return load_question_bank(night)

    def read_forecast_rounds(self, name: str) -> list[str]:
        """Return the date-named folders of the forecast sets bucket that hold a forecast file.

        The bucket is read from its mount when it has one.

        Args:
          name (str): The benchmark's name
        """
        _, rounds = get_valid_forecast_files_and_dates(bucket=env.FORECAST_SETS_BUCKET)
        return list(rounds)

    def read_forecast_file_names(self, name: str, round_name: str) -> list[str]:
        """Return the files in the forecast sets bucket whose name starts with the round's, sorted.

        The bucket is read from its mount, or from its tarball, fetched now, when it has none.

        Args:
          name (str): The benchmark's name
          round_name (str): The round's folder name in the bucket, such as `2025-03-02`
        """
        files, _ = get_valid_forecast_files_and_dates(bucket=env.FORECAST_SETS_BUCKET)
        names = [f for f in files if f.startswith(round_name)]
        self._local_dirs[env.FORECAST_SETS_BUCKET] = data_utils.get_local_file_dir(
            bucket=env.FORECAST_SETS_BUCKET
        )
        return names

    def read_forecast_file(self, name: str, filename: str) -> dict:
        """Return one forecast file of the round `read_forecast_file_names` listed last.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name in the forecast sets bucket

        Raises:
          UnreadableForecastFileError: The file cannot be resolved; the message says why.
        """
        return read_forecast_file(
            filename=f"{self._local_dirs[env.FORECAST_SETS_BUCKET]}/{filename}"
        )

    def write_resolution_set(
        self, name: str, due_date: date, question_set: str, resolutions: pd.DataFrame
    ) -> None:
        """Write `<due_date>_resolution_set.json` and upload it to the public release bucket.

        It lands in `datasets/resolution_sets/`, where `push_datasets` finds it. The
        file goes through `/tmp`.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the round
          question_set (str): The name of the question set file the resolutions are for
          resolutions (pd.DataFrame): One row per question, direction and resolution date
        """
        forecast_due_date = due_date.isoformat()
        basename = f"{forecast_due_date}_resolution_set.json"
        local_filename = f"/tmp/{basename}"
        df = resolutions[
            ["id", "source", "direction", "resolution_date", "resolved_to", "resolved"]
        ]
        df["direction"] = df["direction"].apply(lambda x: None if len(x) == 0 else x)
        df["resolution_date"] = df["resolution_date"].dt.strftime("%Y-%m-%d").astype(str)
        json_data = {
            "forecast_due_date": forecast_due_date,
            "question_set": question_set,
            "resolutions": df.to_dict(orient="records"),
        }
        with open(local_filename, "w") as json_file:
            json.dump(json_data, json_file, indent=4)
        logger.info(f"Wrote Resolution File {local_filename}.")

        upload_folder = "datasets/resolution_sets"
        gcp.storage.upload(
            bucket_name=env.PUBLIC_RELEASE_BUCKET,
            local_filename=local_filename,
            destination_folder=upload_folder,
        )
        logger.info(f"Uploaded Resolution File {local_filename} to {upload_folder}.")

    def write_processed_forecast_file(self, name: str, filename: str, processed: dict) -> None:
        """Upload the processed file to the processed forecast sets bucket, through `/tmp/tmp.json`.

        Args:
          name (str): The benchmark's name
          filename (str): The forecast file's name, which the processed file takes
          processed (dict): The processed forecast file, written as JSON in the key order given
        """
        local_filename = "/tmp/tmp.json"
        with open(local_filename, "w") as f:
            f.write(json.dumps(processed, indent=4))

        gcp.storage.upload(
            bucket_name=env.PROCESSED_FORECAST_SETS_BUCKET,
            local_filename=local_filename,
            filename=filename,
        )

    def read_processed_forecast_file_names(self, name: str) -> tuple[list[str], list[str]]:
        """List the processed forecast sets bucket, from its mount when it has one.

        Args:
          name (str): The benchmark's name
        """
        files_and_rounds = get_valid_forecast_files_and_dates(
            bucket=env.PROCESSED_FORECAST_SETS_BUCKET
        )
        return cast(tuple[list[str], list[str]], files_and_rounds)

    def read_processed_forecast_files(self, name: str) -> LocalProcessedForecastFiles:
        """Return the processed forecast sets bucket's mount, or its tarball fetched and unpacked now.

        Under `RUNNING_LOCALLY` without a mount, the files are read from `/tmp/<bucket>`.

        Args:
          name (str): The benchmark's name
        """
        return LocalProcessedForecastFiles(
            data_utils.get_local_file_dir(bucket=env.PROCESSED_FORECAST_SETS_BUCKET)
        )

    def _write_release(self, path: str, content: str) -> None:
        """Write one file of the public release at its path in the bucket's mount.

        Under `RUNNING_LOCALLY`, or when the bucket is not mounted, the path is under the working
        directory.

        Args:
          path (str): The file's path in the bucket
          content (str): The file, written as UTF-8 text as given
        """
        data_utils.write_file_to_bucket(
            bucket=env.PUBLIC_RELEASE_BUCKET,
            basename=posixpath.basename(path),
            destination_folder=posixpath.dirname(path),
            data=content,
        )

    def write_leaderboard(self, name: str, leaderboard: str, document: str) -> None:
        """Write `leaderboards/json/leaderboard_<leaderboard>.json` in the public release.

        The website reads it there, and the push sends it to the datasets repository.

        Args:
          name (str): The benchmark's name
          leaderboard (str): The leaderboard, as its spec names it
          document (str): The document as JSON, written as UTF-8 text as given
        """
        self._write_release(f"leaderboards/json/leaderboard_{leaderboard}.json", document)

    def write_leaderboard_csv(self, name: str, leaderboard: str, table: str) -> None:
        """Write `leaderboards/csv/leaderboard_<leaderboard>.csv` in the public release.

        Args:
          name (str): The benchmark's name
          leaderboard (str): The leaderboard, as its spec names it
          table (str): The CSV, written as UTF-8 text as given
        """
        self._write_release(f"leaderboards/csv/leaderboard_{leaderboard}.csv", table)

    def write_question_fixed_effects(self, name: str, fixed_effects: str) -> None:
        """Write the question fixed effects at their path in the public release.

        Args:
          name (str): The benchmark's name
          fixed_effects (str): One record per question, written as UTF-8 text as given
        """
        self._write_release(QUESTION_FIXED_EFFECTS_PATH, fixed_effects)

    def write_parity_dates(self, name: str, parity_dates: str) -> None:
        """Write the parity dates at their path in the public release.

        Args:
          name (str): The benchmark's name
          parity_dates (str): The dates, written as UTF-8 text as given
        """
        self._write_release(PARITY_DATES_PATH, parity_dates)

    def read_release_files(self) -> dict[Output, dict[str, bytes]]:
        """Return the files of the public release bucket the datasets repository publishes.

        For each of a kind's patterns, the folder it names is listed, a file in a folder below it
        included, and the files whose names fit the pattern are downloaded, in the order listed.
        Each is keyed by its name, under the folder its pattern starts with: the leaderboards are
        `csv/leaderboard_<name>.csv` and `json/leaderboard_<name>.json`. Two files of one key in a
        kind's folders are one file: the last one listed. The question sets in
        `PUBLISHED_QUESTION_SETS_FOLDER` are not read: `publish_question_set` pushes each one itself.
        """
        files: dict[Output, dict[str, bytes]] = {}
        with tempfile.TemporaryDirectory() as local_dir:
            for kind, (folder, patterns) in RELEASE_FOLDERS.items():
                files[kind] = {}
                for pattern in patterns:
                    subfolder, name_pattern = posixpath.split(pattern)
                    for blob_name in gcp.storage.list_with_prefix(
                        bucket_name=env.PUBLIC_RELEASE_BUCKET,
                        prefix=posixpath.join(folder, subfolder, ""),
                    ):
                        basename = posixpath.basename(blob_name)
                        if not fnmatch.fnmatch(basename, name_pattern):
                            continue
                        local_filename = gcp.storage.download(
                            bucket_name=env.PUBLIC_RELEASE_BUCKET,
                            filename=blob_name,
                            local_filename=f"{local_dir}/{basename}",
                        )
                        key = posixpath.join(subfolder, basename)
                        files[kind][key] = Path(local_filename).read_bytes()
        return files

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

    def write_step_outcome(self, outcome: StepOutcome) -> None:
        """Store the outcome in the workspace bucket at `step_outcomes/<night>/<step>.json`.

        One JSON object: the night, the step, and each task's unit, key, status by name and log URI.

        Args:
          outcome (StepOutcome): The outcome
        """
        stored = {
            "night": outcome.night.isoformat(),
            "step": outcome.step,
            "tasks": [
                {
                    "unit": task.unit,
                    "key": task.key,
                    "status": task.status.name,
                    "log_uri": task.log_uri,
                }
                for task in outcome.tasks
            ],
        }
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = f"{local_dir}/{outcome.step}.json"
            Path(local_filename).write_text(json.dumps(stored, indent=2))
            gcp.storage.upload(
                bucket_name=env.WORKSPACE_BUCKET,
                local_filename=local_filename,
                destination_folder=f"{STEP_OUTCOMES_FOLDER}/{outcome.night.isoformat()}",
            )

    def forecast_file_exists(self, name: str, filename: str) -> bool:
        """Whether the forecast sets bucket holds the file.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name in the bucket, `<due date>/<file>`
        """
        return gcp.storage.file_exists(bucket_name=env.FORECAST_SETS_BUCKET, filename=filename)

    def write_forecast_file(self, name: str, filename: str, forecast_file: dict) -> str:
        """Write the file to `<local_dir>/<file>`, log it, and upload it to the forecast sets bucket.

        The record names the variant, the rows and the local file, and comes before the upload,
        so a run whose upload fails has logged the file it wrote.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name in the bucket, `<due date>/<file>`
          forecast_file (dict): The forecast file, written as JSON with an indent of four

        Returns:
          str: The local file
        """
        local_filename = Path(self.local_dir) / posixpath.basename(filename)
        write_json_file(local_filename, forecast_file)
        logger.info(
            f"Wrote LLM forecast file variant={forecast_file['forecast_variant_key']} "
            f"rows={len(forecast_file['forecasts'])} forecast_file={local_filename}"
        )
        gcp.storage.upload(
            bucket_name=env.FORECAST_SETS_BUCKET,
            local_filename=str(local_filename),
            filename=filename,
        )
        return str(local_filename)

    def write_baseline_forecast_file(self, name: str, forecast_file: dict) -> None:
        """Write the file to `<local_dir>/<file>` and upload it to the forecast sets bucket.

        The file is written as JSON with an indent of four, ASCII, with no final newline. Under
        `RUNNING_LOCALLY` it is written and not uploaded.

        Args:
          name (str): The benchmark's name
          forecast_file (dict): The forecast file, with its `forecast_due_date`, its `model` and
            its `forecasts`
        """
        forecast_due_date = forecast_file["forecast_due_date"]
        forecast_filename = data_utils.get_forecast_filename(
            forecast_due_date, forecast_file["model"]
        )
        local_filename = f"{self.local_dir}/{forecast_filename}"
        with open(local_filename, "w") as f:
            f.write(json.dumps(forecast_file, indent=4))

        if not env.RUNNING_LOCALLY:
            gcp.storage.upload(
                bucket_name=env.FORECAST_SETS_BUCKET,
                local_filename=local_filename,
                filename=f"{forecast_due_date}/{forecast_filename}",
            )

    def write_empty_llm_call_transcript(self, name: str, transcript: str) -> str:
        """Start `<local_dir>/<file stem>.llm-calls.md` and `.llm-calls.jsonl`, with no call.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name, `<due date>/<run mode>/<file stem>`

        Returns:
          str: The local Markdown file
        """
        local_filename = Path(self.local_dir) / posixpath.basename(transcript)
        self._transcripts[transcript] = LLMCallTranscript(local_filename)
        return str(self._transcripts[transcript].markdown_filename)

    def upsert_llm_call(self, name: str, transcript: str, call: Mapping[str, Any]) -> None:
        """Append the call to both local files of the transcript.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name
          call (Mapping[str, Any]): The call, as `BenchmarkStorage.upsert_llm_call` lists it
        """
        self._transcripts[transcript].record(call)

    def write_llm_call_transcript(self, name: str, transcript: str) -> None:
        """Upload each local file of the transcript to the transcripts bucket, under its name.

        A local file that does not exist is skipped. An upload that fails is logged, without the
        transcript's contents, and the next file is uploaded all the same.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name, `<due date>/<run mode>/<file stem>`
        """
        local_base = Path(self.local_dir) / posixpath.basename(transcript)
        for suffix in (".llm-calls.md", ".llm-calls.jsonl"):
            local_filename = Path(f"{local_base}{suffix}")
            destination = f"{transcript}{suffix}"
            if not local_filename.exists():
                continue
            try:
                gcp.storage.upload(
                    bucket_name=env.FORECAST_SETS_TRANSCRIPTS_BUCKET,
                    local_filename=str(local_filename),
                    filename=destination,
                )
            except Exception:
                logger.exception(
                    f"Failed to upload LLM call transcript file={local_filename} "
                    f"destination={destination}. "
                    "Transcript contents were not logged."
                )
                continue

            logger.info(f"Uploaded LLM call transcript file={destination}")
