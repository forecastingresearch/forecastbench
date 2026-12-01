"""The files the two leaderboards write, pinned by their digests, with their order.

Each case runs the worker on the task the orchestrator sets for one leaderboard, the leaderboard in
the task's key, on the processed forecast files of `tests._leaderboard_run` in the mounted
processed forecast sets bucket. The tournament scores the two passing rounds and the preliminary
those and the recent one; both drop the sparse round and the round whose Always 0.5 file cannot be
read. Every file a run writes is pinned by its SHA-256, in the order it is first written, so a
changed byte, a missing file, a new file or a swapped write fails here; a JSON file is hashed as its
values, each float to nine significant digits, as `tests._leaderboard_run.file_digest` says. The
Slack messages and the log records, by level and message, are pinned in order too. The bytes are the
same with one worker process or two, and the same without the retired Naive Forecaster's processed
files, which the fixture keeps and the step reads and leaves out. An ordinary file that cannot be
read is skipped and a source type without a parity date is told to Slack. A round whose Always 0.5 file is
missing or cannot be read is left out and told to Slack: the files are those of a run without the
round. An unclassified ForecastBench model stops the step before it writes anything, as do a
tournament with no round old enough, a run whose every round is filtered out, a tournament whose
parity trend never rises and a forecaster that no bootstrap replicate holds; the task then posts
its failure. A file over the imputed cutoff on all its forecasts is skipped before its rows are
read for whether their questions resolved. Each threshold the leaderboards apply is pinned on both
sides of its boundary. The JSON document of each leaderboard holds the numbers of the CSV the same
run wrote, and the website's stand-in documents are the ones the two runs write. The digests,
messages and records are those the two leaderboard jobs wrote, sent and logged before the worker
replaced them, but for their entry point's runtime record, the message of each round left out
for its Always 0.5 file, which the step words anew and also posts to Slack, and the warning of a
local run with no outcome of resolve, below. A run of a past night, with the clock a month later,
writes the same bytes, and each document records the task's night. Each run but a local one finds
the night's outcome of `binary.resolve_forecasts` stored, as the orchestrator stores it; without
it, with `RUNNING_LOCALLY` unset or `0` as in a deployed job, the step fails before it reads a
forecast file or writes one, and the local run, run by hand with no outcome, logs that and goes
on.

What stands in for the outside world: the clock (`freeze_today` and `datetime.datetime.now`), the
buckets (`local_bucket`), the Slack client, which records each message, and the number of bootstrap
replicates `binary` asks for, cut to `REPLICATES` so a run takes seconds. `RANDOM_SEED` seeds the
replicates. The release dates of the ForecastBench LLM runs come from the fri-utils model run
registry, as in production.
"""

import csv
import dataclasses
import datetime as datetime_module
import hashlib
import json
import logging
import os
import re
import shutil
import sys
from pathlib import Path
from typing import NamedTuple

import pytest

import benchmarks.binary
import pipeline
from adapters.gcs_storage import GcsStorage
from core.types import StepOutcome, TaskOutcome, TaskStatus
from main import worker
from tests._leaderboard_run import (
    DATASET_SOURCES,
    NIGHT,
    PASSING,
    RECENT,
    ROUNDS,
    SPARSE,
    UNREADABLE,
    _forecaster,
    file_digest,
    filename,
    forecasters,
    processed_file,
    questions,
    remove_forecaster_file,
    seed_processed_forecast_sets,
)

NOW = datetime_module.datetime(2026, 6, 1, 9, 30)
REPLICATES = 7
SEED = 1


class JobRun(NamedTuple):
    """What one run of a job did."""

    files: dict[str, str]  # each file it wrote, in the order first written, with its SHA-256
    writes: list[str]  # each open of one of its files for writing, in order
    slack: list[str]  # the Slack messages, in order
    records: list[tuple[str, str]]  # the log records by level and message
    error: tuple[str, str] | None  # the type and message of the error that stopped it, if any


# The files opened for writing while a run records them. An audit hook cannot be removed, so it
# stays installed for the session and records only while a run sets the list.
_writes: list[str] | None = None
_audit_installed = False


def _audit(event: str, args: tuple) -> None:
    if _writes is None or event != "open":
        return
    path, mode = args[0], args[1]
    if isinstance(path, (str, bytes, os.PathLike)) and mode and any(m in mode for m in "wax+"):
        _writes.append(os.path.normpath(os.path.abspath(os.fsdecode(path))))


class _RecordingWebClient:
    """The Slack client, recording each message it is asked to post."""

    messages: list[str] = []

    def __init__(self, token: str | None = None, **kwargs) -> None:
        assert token == "fake-API_SLACK_BOT_NOTIFICATION"

    def chat_postMessage(self, channel: str, text: str) -> None:
        assert channel == "fake-API_SLACK_BOT_CHANNEL"
        self.messages.append(text)


_REAL_DATETIME = datetime_module.datetime


class _FrozenDatetime(datetime_module.datetime):
    @classmethod
    def now(cls, tz=None):
        assert tz is None
        return NOW


@pytest.fixture()
def run_job(local_bucket, monkeypatch, freeze_today, caplog, tmp_path):
    """Return a function that runs one leaderboard job and reports what it did.

    The function takes the leaderboard type, the number of CPUs, the night and whether to store
    first, as the orchestrator does, the night's outcome of `binary.resolve_forecasts` with every
    round resolved; without it, it stores none and leaves any stored before. It returns a
    `JobRun`. The working directory is an empty folder, where a local run writes its
    files.
    """
    global _audit_installed
    import slack_sdk

    from adapters import slack

    if not _audit_installed:
        sys.addaudithook(_audit)
        _audit_installed = True
    seed_processed_forecast_sets(local_bucket)
    freeze_today(NIGHT)
    binary = benchmarks.binary.binary
    monkeypatch.setattr(
        benchmarks.binary,
        "binary",
        dataclasses.replace(
            binary,
            scoring=dataclasses.replace(binary.scoring, n_bootstrap_replicates=REPLICATES),
        ),
    )
    monkeypatch.setattr(slack_sdk, "WebClient", _RecordingWebClient)
    monkeypatch.setattr(slack, "WebClient", _RecordingWebClient)
    monkeypatch.setattr(_RecordingWebClient, "messages", [])
    monkeypatch.setenv("RANDOM_SEED", str(SEED))
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    roots = [
        (str(local_bucket.root / "processed-forecast-sets"), "<processed>"),
        (str(local_bucket.root / "public-release"), "<release>"),
        (str(cwd), "<cwd>"),
    ]

    def normal(text: str) -> str:
        for root, name in roots:
            text = text.replace(root, name)
        return re.sub(r"^(Runtime of \w+): \S+$", r"\1: <runtime>", text)

    def run(
        leaderboard_type: str,
        cpus: int = 1,
        night: datetime_module.date = NIGHT,
        resolved: bool = True,
    ) -> JobRun:
        global _writes
        if resolved:
            tasks = [
                TaskOutcome("binary", round_name, TaskStatus.SUCCEEDED, "") for round_name in ROUNDS
            ]
            outcome = StepOutcome(night, "binary.resolve_forecasts", tasks)
            GcsStorage(local_dir=tmp_path / "outcome").write_step_outcome(outcome)
        # The orchestrator names the leaderboard in the task's key.
        for name, value in {
            "NIGHT": night.isoformat(),
            "STAGE": "binary.compute_leaderboards",
            "UNITS": "binary",
            "KEYS": leaderboard_type,
            "CLOUD_RUN_TASK_INDEX": "0",
        }.items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(worker, "BENCHMARKS", {"binary": benchmarks.binary.binary})
        monkeypatch.setenv("NUM_CPUS", str(cpus))
        # A task's process imports the leaderboard code afresh, with the clock.
        monkeypatch.delitem(sys.modules, "pipeline._leaderboard", raising=False)
        monkeypatch.delattr(pipeline, "_leaderboard", raising=False)
        caplog.clear()
        _RecordingWebClient.messages.clear()
        error = None
        _writes = []
        datetime_module.datetime = _FrozenDatetime
        try:
            with caplog.at_level(logging.INFO):
                worker.main()
        except Exception as e:
            error = (type(e).__name__, normal(str(e)))
        finally:
            writes, _writes = _writes, None
            datetime_module.datetime = _REAL_DATETIME
        # The job's own files: the buckets and the working directory are under `tmp_path`.
        writes = [normal(path) for path in writes if path.startswith(f"{tmp_path}{os.sep}")]
        files = {}
        for path in writes:
            if path not in files:
                real = path
                for root, name in roots:
                    real = real.replace(name, root)
                files[path] = file_digest(path, Path(real).read_bytes())
        records = [
            (r.levelname, normal(r.getMessage()))
            for r in caplog.records
            if r.name != worker.__name__
        ]
        slack_messages = [normal(message) for message in _RecordingWebClient.messages]
        return JobRun(files, writes, slack_messages, records, error)

    return run


TOURNAMENT_FILES = {
    "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
        "df2c97fb97ecfde2ade9c1e9235e7296b6cf72242ba1acfe6f4badb6dfeb44ce"
    ),
    "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
        "7690aa9fddb8002d3ea04e81e57eef1aab26b27066a816b3f5a6e03e554ccc67"
    ),
    "leaderboards/json/leaderboard_tournament.json": (
        "301e52886ddd44fdb64acc7ed039db112e26d2e8ac9125dc56275a1333efff65"
    ),
    "leaderboards/csv/leaderboard_tournament.csv": (
        "4c8f466f2f1019ab1b1f99c700f05935ff5550b13e98df4b86859c2fe2603b03"
    ),
}

PRELIMINARY_FILES = {
    "leaderboards/json/leaderboard_preliminary.json": (
        "9642dfad4f1265bf7576e064c3616a7a43ae0b9f22a160dc6aaad52faed78e36"
    ),
    "leaderboards/csv/leaderboard_preliminary.csv": (
        "b2b7713cc51cb82fac796b47c07a7766cb71c5f59bddc9fbd1b0d2d618be915e"
    ),
}

# A local run bootstraps five replicates, which the tooltips name, and writes under the working
# directory.
LOCAL_TOURNAMENT_FILES = {
    **TOURNAMENT_FILES,
    "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
        "30c7255bd4849be37c329fb162a366031382b449691eed597bc6865729552a1a"
    ),
    "leaderboards/json/leaderboard_tournament.json": (
        "c08aa8c40d341012d5d403514e14d41cf4ee2fbbd12402d306f7ddf3fc27edac"
    ),
    "leaderboards/csv/leaderboard_tournament.csv": (
        "1196ef987df7b83469af55b7de2b46380c77e1b495b94a37adc74695fadd00bc"
    ),
}

UNREADABLE_ALWAYS_05 = (
    "Problem processing <processed>/2026-02-01/2026-02-01.ForecastBench.always-0.5.json. "
    "Invalid JSON: Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
)


def left_out(due: str) -> str:
    """The message of a round left out because its Always 0.5 file is missing or unreadable."""
    return (
        f"Leaderboard: could not read the Always 0.5 file of the {due} round. "
        "Dropping the round from evaluation."
    )


SLACK = [f"*FORECAST FILE SKIPPED*\n{UNREADABLE_ALWAYS_05}", left_out(UNREADABLE)]

# Each round's files, in the order the listing gives them.
ROUND_FILES = {
    PASSING[0]: [
        "Anthropic.claude-haiku-4-5.scratchpad-with-news",
        "Anthropic.claude-sonnet-4-5-zero-shot.zero-shot",
        "Anthropic.claude-sonnet-4-5.scratchpad-with-news",
        "ForecastBench.always-0.5",
        "ForecastBench.always-0",
        "ForecastBench.always-1",
        "ForecastBench.imputed-forecaster",
        "ForecastBench.naive-forecaster",
        "ForecastBench.public-median-forecast",
        "ForecastBench.random-uniform",
        "ForecastBench.superforecaster-median-forecast",
        "OpenAI.gpt-5-mini.scratchpad-with-news",
    ],
    PASSING[1]: [
        "Anthral-Labs.Anthral-1",
        "Anthropic.claude-haiku-4-5.scratchpad-with-news",
        "Anthropic.claude-sonnet-4-5-zero-shot.zero-shot",
        "Anthropic.claude-sonnet-4-5.scratchpad-with-news",
        "ForecastBench.always-0.5",
        "ForecastBench.always-0",
        "ForecastBench.always-1",
        "ForecastBench.imputed-forecaster",
        "ForecastBench.naive-forecaster",
        "ForecastBench.public-median-forecast",
        "ForecastBench.random-uniform",
        "ForecastBench.superforecaster-median-forecast",
        "Google-DeepMind.gemini-3.1-pro-preview.scratchpad-with-news",
        "Hunchfox.hunch-2",
        "Late-Labs.late-1",
        "OpenAI.gpt-5-mini.scratchpad-with-news",
        "Qwen.ghost-7b",
    ],
    RECENT: [
        "Anthral-Labs.Anthral-1",
        "Anthropic.claude-haiku-4-5.scratchpad-with-news",
        "Anthropic.claude-opus-4-7.scratchpad-with-news",
        "Anthropic.claude-sonnet-4-5-zero-shot.zero-shot",
        "Anthropic.claude-sonnet-4-5.scratchpad-with-news",
        "ForecastBench.always-0.5",
        "ForecastBench.always-0",
        "ForecastBench.always-1",
        "ForecastBench.imputed-forecaster",
        "ForecastBench.naive-forecaster",
        "ForecastBench.public-median-forecast",
        "ForecastBench.random-uniform",
        "ForecastBench.superforecaster-median-forecast",
        "Google-DeepMind.gemini-3.1-pro-preview.scratchpad-with-news",
        "Hunchfox.hunch-2",
        "Late-Labs.late-1",
        "OpenAI.gpt-5-mini.scratchpad-with-news",
        "Qwen.ghost-7b",
    ],
}


def reading(due: str, name: str) -> tuple[str, str]:
    return ("INFO", f"Reading forecast file <processed>/{due}/{due}.{name}.json")


def compiling(due: str) -> list[tuple[str, str]]:
    """The records of reading one round's files, the Hunchfox file ignored."""
    records = []
    for name in ROUND_FILES[due]:
        records.append(reading(due, name))
        if name.startswith("Hunchfox"):
            records.append(("WARNING", "Ignoring Hunchfox hunch-2—imputed cutoff exceeded."))
    return records


def bootstrapping(cpus: int, n: int) -> list[tuple[str, str]]:
    """The records of the bootstrap; a worker process logs its replicates in its own process."""
    return [
        ("INFO", f"Generate {n} simulated leaderboards"),
        ("INFO", f"Simulating using {cpus} CPU(s)."),
        *(
            [("INFO", f"[replicate {i}/{n}] starting...") for i in range(1, n + 1)]
            if cpus == 1
            else []
        ),
        ("INFO", "Done creating df_simulated_scores!"),
        ("INFO", f"Simulated {n} / {n}."),
        ("INFO", "Runtime of generate_simulated_leaderboards: <runtime>"),
    ]


def filtering(minimum: str) -> list[tuple[str, str]]:
    """The records of the per-round filter, which reads each round's Always 0.5 file."""
    always_05 = "ForecastBench.always-0.5"
    return [
        reading(PASSING[0], always_05),
        reading(SPARSE, always_05),
        ("INFO", f"Excluding forecast due date {SPARSE}: {minimum}."),
        reading(UNREADABLE, always_05),
        ("ERROR", UNREADABLE_ALWAYS_05),
        ("INFO", "Slack message sent successfully!"),
        ("WARNING", left_out(UNREADABLE)),
        ("INFO", "Slack message sent successfully!"),
        reading(PASSING[1], always_05),
    ]


def tournament_records(cpus: int, n: int = REPLICATES) -> list[tuple[str, str]]:
    return [
        ("INFO", "Making tournament leaderboard."),
        ("INFO", f"Processing forecast due dates: {[PASSING[0], SPARSE, UNREADABLE, PASSING[1]]}."),
        ("INFO", "Mount dir found: <processed>."),
        *filtering("40 resolved market_resolved questions (minimum required: 50)"),
        ("INFO", f"Processing forecast due dates: {list(PASSING)}."),
        *compiling(PASSING[0]),
        *compiling(PASSING[1]),
        ("INFO", "Making tournament leaderboard"),
        *bootstrapping(cpus, n),
        ("INFO", "Calculating CIs"),
        ("INFO", "Calculating CIs"),
        ("INFO", "Calculating CIs"),
        ("INFO", "Get SOTA LLM Super parity dates."),
        ("INFO", "Done getting SOTA LLM Super parity dates."),
        ("INFO", f"Summarizing parity date dataset tournament {n}"),
        ("INFO", f"Summarizing parity date market tournament {n}"),
        ("INFO", f"Summarizing parity date overall tournament {n}"),
        ("INFO", "Comparing to Superforecaster median forecast"),
        ("INFO", "Comparing to Public median forecast"),
        ("INFO", "Writing question fixed effects."),
        ("INFO", "Making HTML and CSV leaderboard file."),
        ("INFO", f"Made tournament leaderboard for forecast due dates: {list(PASSING)}."),
        ("INFO", "Done."),
    ]


def preliminary_records(cpus: int, n: int = REPLICATES) -> list[tuple[str, str]]:
    scored = [PASSING[0], PASSING[1], RECENT]
    return [
        ("INFO", "Making preliminary leaderboard."),
        ("INFO", f"Processing forecast due dates: {[*ROUNDS]}."),
        ("INFO", "Mount dir found: <processed>."),
        *filtering("198 resolved dataset questions (minimum required: 225)"),
        reading(RECENT, "ForecastBench.always-0.5"),
        ("INFO", f"Processing forecast due dates: {scored}."),
        *compiling(PASSING[0]),
        *compiling(PASSING[1]),
        *compiling(RECENT),
        ("INFO", "Making preliminary leaderboard"),
        *bootstrapping(cpus, n),
        ("INFO", "Calculating CIs"),
        ("INFO", "Comparing to Superforecaster median forecast"),
        ("INFO", "Comparing to Public median forecast"),
        ("INFO", "Making preliminary leaderboard files."),
        ("INFO", f"Made preliminary leaderboard for forecast due dates: {scored}."),
        ("INFO", "Done."),
    ]


def without_the_failure_post(
    job: JobRun, leaderboard_type: str, night: datetime_module.date = NIGHT
) -> JobRun:
    """The run as its job ran it: the worker's post of the task's failure, and its record, off.

    The worker posts a failed task's error after the step's own messages.
    """
    assert job.error is not None
    assert job.slack[-1] == (
        f"Task failed: `binary.compute_leaderboards` for binary, key {leaderboard_type}, on the "
        f"night of {night} (execution None, task 0).\n{job.error[0]}: {job.error[1]}"
    )
    assert job.records[-1] == ("INFO", "Slack message sent successfully!")
    return job._replace(slack=job.slack[:-1], records=job.records[:-1])


def in_release(files: dict[str, str]) -> list[tuple[str, str]]:
    """The files in the public release bucket, in the order the job writes them."""
    return [(f"<release>/{name}", sha256) for name, sha256 in files.items()]


def test_the_tournament_job_writes_its_files_byte_for_byte_in_order(run_job):
    job = run_job("tournament")

    assert job.error is None
    assert list(job.files.items()) == in_release(TOURNAMENT_FILES)
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    assert job.records == tournament_records(cpus=1)


def test_the_preliminary_job_writes_its_files_byte_for_byte_in_order(run_job):
    job = run_job("preliminary")

    assert job.error is None
    assert list(job.files.items()) == in_release(PRELIMINARY_FILES)
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    assert job.records == preliminary_records(cpus=1)


@pytest.mark.parametrize(
    "leaderboard_type,files", [("tournament", TOURNAMENT_FILES), ("preliminary", PRELIMINARY_FILES)]
)
def test_a_rerun_of_a_past_night_records_that_night_not_the_clock_s_day(
    run_job, local_bucket, freeze_today, monkeypatch, leaderboard_type, files
):
    later = NIGHT + datetime_module.timedelta(days=30)
    freeze_today(later)
    monkeypatch.setattr(sys.modules[__name__], "NOW", NOW + datetime_module.timedelta(days=30))

    job = run_job(leaderboard_type)

    assert job.error is None
    release = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    document = json.loads(
        (release / f"leaderboards/json/leaderboard_{leaderboard_type}.json").read_text()
    )
    assert document["computed_for"] == NIGHT.isoformat()
    assert list(job.files.items()) == in_release(files)


@pytest.mark.parametrize("leaderboard_type", ["tournament", "preliminary"])
def test_a_round_without_its_always_0_5_file_is_left_out_with_a_slack_message(
    run_job, local_bucket, leaderboard_type
):
    remove_forecaster_file(local_bucket, PASSING[1], "Always 0.5")

    job = run_job(leaderboard_type)
    shutil.rmtree(processed(local_bucket, PASSING[1]))
    without_the_round = run_job(leaderboard_type)

    assert job.error is None
    assert without_the_round.error is None
    assert job.files == without_the_round.files != {}
    assert job.slack == [*SLACK, left_out(PASSING[1])]


# The stand-in documents a local build of the website draws its tables from. To refresh them, run
# the tournament and the preliminary job tests above, the ones that pin each job's files, with
# `--basetemp=<dir>` and copy each job's
# `buckets/public-release/leaderboards/json/leaderboard_<type>.json` here.
SITE_DATA = Path(__file__).resolve().parents[2] / "www.forecastbench.org" / "assets" / "data"


@pytest.mark.parametrize(
    "leaderboard_type,files", [("tournament", TOURNAMENT_FILES), ("preliminary", PRELIMINARY_FILES)]
)
def test_the_website_s_stand_in_document_is_the_one_the_job_writes(leaderboard_type, files):
    """A local build of the website shows its tables from documents in the format the jobs write."""
    name = f"leaderboard_{leaderboard_type}.json"
    stand_in = file_digest(name, (SITE_DATA / name).read_bytes())
    assert stand_in == files[f"leaderboards/json/{name}"]


@pytest.mark.parametrize(
    "leaderboard_type,files,records",
    [
        ("tournament", TOURNAMENT_FILES, tournament_records),
        ("preliminary", PRELIMINARY_FILES, preliminary_records),
    ],
)
def test_the_files_do_not_depend_on_the_retired_naive_forecaster_s_files(
    run_job, local_bucket, leaderboard_type, files, records
):
    for path in processed(local_bucket).rglob("*.ForecastBench.naive-forecaster.json"):
        path.unlink()

    job = run_job(leaderboard_type)

    assert job.error is None
    assert list(job.files.items()) == in_release(files)
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    assert job.records == [
        record for record in records(cpus=1) if "naive-forecaster" not in record[1]
    ]


@pytest.mark.parametrize(
    "leaderboard_type,files,records",
    [
        ("tournament", TOURNAMENT_FILES, tournament_records),
        ("preliminary", PRELIMINARY_FILES, preliminary_records),
    ],
)
def test_the_files_do_not_depend_on_the_number_of_worker_processes(
    run_job, leaderboard_type, files, records
):
    job = run_job(leaderboard_type, cpus=2)

    assert job.error is None
    assert list(job.files.items()) == in_release(files)
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    assert job.records == records(cpus=2)


def test_a_local_run_bootstraps_five_replicates_and_writes_under_the_working_directory(
    run_job, monkeypatch
):
    monkeypatch.setenv("RUNNING_LOCALLY", "1")

    # Run by hand, as no orchestrator stored the night's outcome of resolve.
    job = run_job("tournament", resolved=False)

    assert job.error is None
    assert list(job.files.items()) == [
        (f"<cwd>/{name}", sha256) for name, sha256 in LOCAL_TOURNAMENT_FILES.items()
    ]
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    assert job.records == [("WARNING", NO_OUTCOME_LOCALLY), *tournament_records(cpus=1, n=5)]


NO_OUTCOME = (
    f"`binary.compute_leaderboards` computes no leaderboard for {NIGHT}: no outcome of "
    "`binary.resolve_forecasts` is stored for that night, so which of its rounds failed to "
    "resolve is not known. The published leaderboards stay as they are until a night whose "
    "outcome is stored computes them again, as the next night does; a rerun of this night "
    "through the orchestrator stores it. A local run (`RUNNING_LOCALLY=1`), which publishes "
    "nothing, goes on without it."
)
NO_OUTCOME_LOCALLY = (
    f"No outcome of `binary.resolve_forecasts` is stored for {NIGHT}; on a local run the "
    "documents list no round as failed."
)


@pytest.mark.parametrize("running_locally", [None, "0"])
@pytest.mark.parametrize("leaderboard_type", ["tournament", "preliminary"])
def test_a_night_without_the_outcome_of_resolve_fails_before_it_reads_a_forecast_file(
    run_job, monkeypatch, leaderboard_type, running_locally
):
    if running_locally is not None:
        monkeypatch.setenv("RUNNING_LOCALLY", running_locally)  # as every deployed job sets it

    job = without_the_failure_post(run_job(leaderboard_type, resolved=False), leaderboard_type)

    assert job.error == ("ValueError", NO_OUTCOME)
    assert job.files == {}
    assert job.slack == []
    assert job.records == []


def test_an_unclassified_forecastbench_model_posts_to_slack_and_stops_the_job(
    run_job, local_bucket
):
    due = PASSING[0]
    mystery = {**forecasters()[0], "model": "Mystery Forecaster"}
    local_bucket.seed_processed_forecast_set(
        due,
        f"{due}.ForecastBench.mystery-forecaster.json",
        processed_file(mystery, due, questions(due)),
    )
    unclassified = (
        "ForecastBench model is not classified as an external submission, comparison model, or "
        "ForecastBench LLM with context:\nMystery Forecaster"
    )

    job = without_the_failure_post(run_job("preliminary"), "preliminary")

    assert job.error == ("ValueError", unclassified)
    assert job.files == {}
    assert job.slack == [*SLACK, unclassified]
    imputed = ROUND_FILES[due].index("ForecastBench.imputed-forecaster")
    assert job.records == [
        *preliminary_records(cpus=1)[:14],
        *compiling(due)[: imputed + 1],
        reading(due, "ForecastBench.mystery-forecaster"),
        ("INFO", "Slack message sent successfully!"),
    ]


def processed(local_bucket, name: str = "") -> Path:
    """The path of a processed forecast file, or of the bucket's folder."""
    return local_bucket.root / local_bucket.bucket_names["PROCESSED_FORECAST_SETS_BUCKET"] / name


def not_json(name: str) -> str:
    return (
        f"Problem processing <processed>/{name}. "
        "Invalid JSON: Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
    )


def test_an_ordinary_file_that_cannot_be_read_is_skipped_with_a_slack_message(
    run_job, local_bucket
):
    due = PASSING[1]
    ghost = f"{due}/{due}.Qwen.ghost-7b.json"
    processed(local_bucket, ghost).write_text("{not json")

    job = run_job("tournament")

    assert job.error is None
    assert list(job.files.items()) == in_release(
        {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "df2c97fb97ecfde2ade9c1e9235e7296b6cf72242ba1acfe6f4badb6dfeb44ce"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "7690aa9fddb8002d3ea04e81e57eef1aab26b27066a816b3f5a6e03e554ccc67"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "28c20dc2a871ee0c197aa7b459cae3f60c654c4fba67462fe33abe7dc71b60a3"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "e2b9d731aa3879ce02ea8f2f89aa6439bc4286019951020a62c74bdc6ccc5084"
            ),
        }
    )
    assert job.writes == list(job.files)
    assert job.slack == [*SLACK, f"*FORECAST FILE SKIPPED*\n{not_json(ghost)}"]
    expected = tournament_records(cpus=1)
    after = expected.index(reading(due, "Qwen.ghost-7b")) + 1
    expected[after:after] = [
        ("ERROR", not_json(ghost)),
        ("INFO", "Slack message sent successfully!"),
    ]
    assert job.records == expected


def test_a_source_type_without_a_parity_date_posts_to_slack(run_job, local_bucket):
    # One ForecastBench LLM run with prompt context is left: no trend to project.
    removed = []
    for path in sorted(processed(local_bucket).rglob("*.json")):
        if ".Anthropic." in path.name or ".Google-DeepMind." in path.name:
            removed.append(path.name.removesuffix(".json"))
            path.unlink()

    job = run_job("tournament")

    assert job.error is None
    assert list(job.files.items()) == in_release(
        {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "d9229f0007f3158342ba45b64e2d41ab22d3f1844df8a2e3f60e38e5791fbc4d"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "1104cff8a1040ed7e94943f238fe1fa2e4b62b6f9b1e7c199d7d65177b3ef205"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "372419043da4d2f9e2d3e80a6a329fec6b915d3e4f74d4f463ef28169c00c760"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "3e5674edc80a5d4969ca07e121f3cf538bcf2d93673c4d843d947945e22715c1"
            ),
        }
    )
    assert job.writes == list(job.files)
    no_parity_date = "*PROBLEM CALCULATING LLM PARITY DATES*"
    assert job.slack == [*SLACK, no_parity_date, no_parity_date, no_parity_date]
    no_date = [
        ("WARNING", f"Skipping invalid intersection_date_ordinal (pd.NaT) for bootstrap_{i}")
        for i in range(REPLICATES)
    ]
    expected = [
        record
        for record in tournament_records(cpus=1)
        if not any(record == reading(name[:10], name[11:]) for name in removed)
    ]
    start = expected.index(("INFO", "Get SOTA LLM Super parity dates."))
    end = expected.index(("INFO", "Comparing to Superforecaster median forecast"))
    expected[start + 1 : end] = [
        *(no_date + [("INFO", "Slack message sent successfully!")]) * 3,
        ("INFO", "Done getting SOTA LLM Super parity dates."),
        *[
            record
            for source_type in ("dataset", "market", "overall")
            for record in (
                ("INFO", f"Summarizing parity date {source_type} tournament 0"),
                ("ERROR", f"PROBLEM CALCULATING PARITY DATE for {source_type}, tournament"),
            )
        ],
    ]
    assert job.records == expected


def test_a_tournament_without_a_round_old_enough_stops_before_it_writes(run_job):
    job = without_the_failure_post(
        run_job("tournament", night=datetime_module.date(2026, 2, 1)),
        "tournament",
        night=datetime_module.date(2026, 2, 1),
    )

    assert job.error == ("ValueError", "No objects to concatenate")
    assert job.files == {}
    assert job.slack == []
    assert job.records == [
        ("INFO", "Making tournament leaderboard."),
        ("INFO", "Processing forecast due dates: []."),
        ("INFO", "Mount dir found: <processed>."),
        ("INFO", "Processing forecast due dates: []."),
        ("INFO", "Making tournament leaderboard"),
    ]


def test_every_round_filtered_out_stops_the_job_before_it_writes(run_job, local_bucket):
    always_05 = "ForecastBench.always-0.5"
    for path in processed(local_bucket).rglob(f"*.{always_05}.json"):
        path.write_text("{not json")
    rounds = [PASSING[0], SPARSE, UNREADABLE, PASSING[1]]

    job = without_the_failure_post(run_job("tournament"), "tournament")

    assert job.error == ("ValueError", "No objects to concatenate")
    assert job.files == {}
    assert job.slack == [
        message
        for due in rounds
        for message in (
            f"*FORECAST FILE SKIPPED*\n{not_json(f'{due}/{due}.{always_05}.json')}",
            left_out(due),
        )
    ]
    assert job.records == [
        ("INFO", "Making tournament leaderboard."),
        ("INFO", f"Processing forecast due dates: {rounds}."),
        ("INFO", "Mount dir found: <processed>."),
        *[
            record
            for due in rounds
            for record in (
                reading(due, always_05),
                ("ERROR", not_json(f"{due}/{due}.{always_05}.json")),
                ("INFO", "Slack message sent successfully!"),
                ("WARNING", left_out(due)),
                ("INFO", "Slack message sent successfully!"),
            )
        ],
        ("INFO", "Processing forecast due dates: []."),
        ("INFO", "Making tournament leaderboard"),
    ]


# The thresholds each leaderboard applies, at their boundaries. Each case adds rounds to the
# fixture's bucket, one on each side of a threshold, and runs both jobs; the digests are those the
# jobs wrote before the thresholds moved into `binary`'s config.


def _seed_round(local_bucket, due: str, rows: list[dict], extra: tuple[dict, ...] = ()) -> None:
    """Write one more round's processed files: each fixture forecaster's of the round, then extra.

    A forecaster with `imputed_rows` has that many of its first market forecasts imputed.
    """
    for forecaster in [*forecasters((due,)), *extra]:
        if due not in forecaster["rounds"]:
            continue
        content = processed_file(forecaster, due, rows)
        markets = [row for row in content["forecasts"] if row["source"] not in DATASET_SOURCES]
        for row in markets[: forecaster.get("imputed_rows", 0)]:
            row["imputed"] = True
        local_bucket.seed_processed_forecast_set(due, filename(forecaster, due), content)


def _without_one_resolved_dataset_row(rows: list[dict]) -> list[dict]:
    first = next(i for i, row in enumerate(rows) if row["source"] in DATASET_SOURCES)
    return [{**row, "resolved": False} if i == first else row for i, row in enumerate(rows)]


def _external(organization: str, model: str, due: str, imputed_rows: int) -> dict:
    return {
        **_forecaster(organization, model, organization, 0.25, (due,)),
        "imputed_rows": imputed_rows,
    }


def _claude_3_7_sonnet(rounds: tuple[str, ...], error: float = 0.4) -> dict:
    # Released 2025-02-19: 364 days old on 2026-02-18, 365 on 2026-02-19.
    return _forecaster(
        "ForecastBench",
        "claude-3-7-sonnet",
        "Anthropic",
        error,
        rounds,
        model_run_key="claude-3-7-sonnet-20250219-run-variant-01",
        forecast_variant_key="scratchpad-with-news",
    )


def _boundary_rounds(local_bucket, boundary: str) -> None:
    if boundary == "round age":
        # 50 and 49 days before the night.
        _seed_round(local_bucket, "2026-04-12", questions("2026-04-12"))
        _seed_round(local_bucket, "2026-04-13", questions("2026-04-13"))
    elif boundary == "resolved dataset questions":
        # 225 and 224 resolved dataset rows.
        _seed_round(local_bucket, "2026-03-15", questions("2026-03-15", n_dataset=75))
        rows = _without_one_resolved_dataset_row(questions("2026-03-29", n_dataset=75))
        _seed_round(local_bucket, "2026-03-29", rows)
    elif boundary == "resolved market questions":
        # 50 and 49 resolved market rows.
        _seed_round(local_bucket, "2026-03-15", questions("2026-03-15", n_market=54))
        _seed_round(local_bucket, "2026-03-29", questions("2026-03-29", n_market=53))
    elif boundary == "imputed forecasts":
        # 3 of 60 market forecasts imputed, exactly 5 percent, and 4 of 60.
        due = "2026-03-15"
        extra = (_external("Edge Labs", "edge-1", due, 3), _external("Over Labs", "over-1", due, 4))
        _seed_round(local_bucket, due, questions(due, n_market=60), extra)
    elif boundary == "model age":
        rounds = ("2026-02-18", "2026-02-19")
        for due in rounds:
            _seed_round(local_bucket, due, questions(due), (_claude_3_7_sonnet(rounds),))
    else:
        raise ValueError(boundary)


# The last record each leaderboard job logged, its entry point's runtime, which the digests of the
# records were taken with before the worker replaced the jobs.
RUNTIME_RECORDS = {
    "tournament": ("INFO", "Runtime of driver: <runtime>"),
    "preliminary": ("INFO", "Runtime of driver_preliminary: <runtime>"),
}


def records_digest(records: list[tuple[str, str]], ended_as: str | None = None) -> str:
    """The digest of a run's records as its job logged them.

    A job that ended without an error logged its runtime last, by the leaderboard `ended_as`
    names.
    """
    ended = [] if ended_as is None else [RUNTIME_RECORDS[ended_as]]
    return hashlib.sha256(repr([*records, *ended]).encode()).hexdigest()


def excluding(due: str, n: int, questions: str, minimum: int) -> str:
    return (
        f"Excluding forecast due date {due}: {n} resolved {questions} questions "
        f"(minimum required: {minimum})."
    )


def ignoring(forecaster: str) -> str:
    return f"Ignoring {forecaster}—imputed cutoff exceeded."


BOUNDARY_CASES = {
    ("round age", "tournament"): {
        "files": {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "4b0852ddf1215a0e79f5143f23f3408b44fe104ad2c9ad06bdfc32f52fa09589"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "0d9f9770a11b6c86bd851b7a728cc2e6fdb90ce099c19fb1e5c3ef700300b650"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "4511f7efd2a594d005a5921018b50c03fa32d0d9331c97c1e7b3d7f69afc8e4a"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "bad9c30c8db1439f482fb0b72ea14088002c1a3b2dc030b4be4e35e7f6bf2361"
            ),
        },
        "listed": ["2026-01-04", "2026-01-18", "2026-02-01", "2026-03-01", "2026-04-12"],
        "kept": ["2026-01-04", "2026-03-01", "2026-04-12"],
        "dropped": [
            excluding("2026-01-18", 40, "market_resolved", 50),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "8e783be7a1a6cf95073c8346e8be524577d3975520119b19436c6fbf70c6ab6c",
    },
    ("round age", "preliminary"): {
        "files": {
            "leaderboards/json/leaderboard_preliminary.json": (
                "cf670f8db3039f9f7de084ae2f9a93a30b207c8a95c2d77c25c37b45cc7e7ff1"
            ),
            "leaderboards/csv/leaderboard_preliminary.csv": (
                "704a9ed634d782aacedbd7ad9f1d2887e20435e82821240b3eb0658d69197640"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-04-12",
            "2026-04-13",
            "2026-05-03",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-04-12", "2026-04-13", "2026-05-03"],
        "dropped": [
            excluding("2026-01-18", 198, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "09c5ab5de9ea680783355985034bfd9038f3910c4cdf5ccfd172f04c6bf2ba75",
    },
    ("resolved dataset questions", "tournament"): {
        "files": {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "2838872ea98126bc9de885d951576c446b8aed19c3fcb500ae649ae75a81c79f"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "dfe6281667525196ec12095d6cdfb1dc41766a56b9352e7dec9cea8613466837"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "84b010d41dded22e84e21ffe8a4fdfa0ce27763b1dedba110fedc915d9589e45"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "a2d1ce59a5be0a99798dceecb08bc2f0f04b6ef3e129a2893593ac306f7f5b1d"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-03-15",
            "2026-03-29",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15"],
        "dropped": [
            excluding("2026-01-18", 40, "market_resolved", 50),
            excluding("2026-03-29", 224, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "f8d744b202678fcc7caafe06788a15220012c375ea3ac2f641b915e56897f803",
    },
    ("resolved dataset questions", "preliminary"): {
        "files": {
            "leaderboards/json/leaderboard_preliminary.json": (
                "6da4dfc4715b2e99f4de5e0f3fd34e617019fda68425603e9a4ddc265c51fd08"
            ),
            "leaderboards/csv/leaderboard_preliminary.csv": (
                "e5af5cc532076674539dcaff4af97bd7f5bfa9ab5ed1f17979e11495cb6a0fb0"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-03-15",
            "2026-03-29",
            "2026-05-03",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15", "2026-05-03"],
        "dropped": [
            excluding("2026-01-18", 198, "dataset", 225),
            excluding("2026-03-29", 224, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "83e73545369db4a6478f8cb971c05cabfc67b0aeb400bc647f2b0e5aa5ade8d9",
    },
    ("resolved market questions", "tournament"): {
        "files": {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "494c5cba34b2671c887d81dc16f0e7ccd73466083a97df78cfb78a98d79a9f2f"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "c668b4270654cae5c7d119ed9c804a20a4f4f47b5d1640cd2ae996dadb236e72"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "84f41dc184ca8416f9bb8edd67c55e71ef55dbc6b72dda2079f2b85a41845d02"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "e8cd7c3dc50d272cf04fa91bfb093fb58ca25aab88830c84bc5655335db53b5d"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-03-15",
            "2026-03-29",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15"],
        "dropped": [
            excluding("2026-01-18", 40, "market_resolved", 50),
            excluding("2026-03-29", 49, "market_resolved", 50),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "33e6bb43aaff2e846d9e7d5cfdfb0e1bd384c314fca0dee888c268805ee2235a",
    },
    ("resolved market questions", "preliminary"): {
        "files": {
            "leaderboards/json/leaderboard_preliminary.json": (
                "2e7732c13ea144bfb17115040ce1bab3d68bc0ca1d94fa70863a15c310bdff21"
            ),
            "leaderboards/csv/leaderboard_preliminary.csv": (
                "56e10867fd341a3ba4f0a5a30242b7bcd7ea3fcd9f3a854518f2301dc131c16b"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-03-15",
            "2026-03-29",
            "2026-05-03",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15", "2026-03-29", "2026-05-03"],
        "dropped": [
            excluding("2026-01-18", 198, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "c5afbe59e6c9a0f514b940d95f375a2209c65a48ba9d7b4f9e5b0fdc1331ba79",
    },
    ("imputed forecasts", "tournament"): {
        "files": {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "ff274026088c97bd92de223dff643f931034a5c88ac2574ed4dd2f48ba709104"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "b686705b9fac314ef210985cbf8805e4fedfa10806eb9e6376eea42fc90673cd"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "275f226450b3cf0312e6a5ab6ed2af750ada636fde2da686f6285391ca37f6d1"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "6449277cd732df3a8f42300fa43cb50004bccc856f4be8259311ba602e1b93fa"
            ),
        },
        "listed": ["2026-01-04", "2026-01-18", "2026-02-01", "2026-03-01", "2026-03-15"],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15"],
        "dropped": [
            excluding("2026-01-18", 40, "market_resolved", 50),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Over Labs over-1"),
        ],
        "records": "c856e6101a2b0e24b7073274f504da364854c1a2b9fd2fa1526089b198e7c1ff",
    },
    ("imputed forecasts", "preliminary"): {
        "files": {
            "leaderboards/json/leaderboard_preliminary.json": (
                "a28294103ef3b3fc8516efc8bc37283ec9546a215119c00831cc505dfd2e232a"
            ),
            "leaderboards/csv/leaderboard_preliminary.csv": (
                "7b445f359cffc7743bcd82bd1d5d20a6276f1632ef7c2aef99fb854afbf7fc70"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-03-01",
            "2026-03-15",
            "2026-05-03",
        ],
        "kept": ["2026-01-04", "2026-03-01", "2026-03-15", "2026-05-03"],
        "dropped": [
            excluding("2026-01-18", 198, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
            ignoring("Over Labs over-1"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "7efabeaabf2942840eff0704de3d02c182c06dba331327f58b53de91c5d9cc94",
    },
    ("model age", "tournament"): {
        "files": {
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json": (
                "38f0f9f615521813e3b2a465390e55d245f10ad738ae8bf9de2d806c64e66606"
            ),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json": (
                "a7dcb00c93496d44237a5f9c64a11e51115aa44b4ba88511116cf673c64fae22"
            ),
            "leaderboards/json/leaderboard_tournament.json": (
                "105547d3d2cd1269acce1e0f0eaf8f75f2c49350e8f8ffae71b6b928b1ceced9"
            ),
            "leaderboards/csv/leaderboard_tournament.csv": (
                "2ed7ca5253e9a73fb3a09aea3a8e19f1d3ae0fa35c144faac322e75ec5e43c88"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-02-18",
            "2026-02-19",
            "2026-03-01",
        ],
        "kept": ["2026-01-04", "2026-02-18", "2026-02-19", "2026-03-01"],
        "dropped": [
            excluding("2026-01-18", 40, "market_resolved", 50),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "b43487ba5d7d476ed4e885870ace42c9aedc9635dada78d9aaa67f7f99e69bc3",
    },
    ("model age", "preliminary"): {
        "files": {
            "leaderboards/json/leaderboard_preliminary.json": (
                "cc7f2f26cc80ca0b43579f794572372b18660ce4c0a01588cf2dac23d6870225"
            ),
            "leaderboards/csv/leaderboard_preliminary.csv": (
                "1d641d38c362244cd7dcaee36d88cdb3d67875ae41ff358d4a9d00af4f033d26"
            ),
        },
        "listed": [
            "2026-01-04",
            "2026-01-18",
            "2026-02-01",
            "2026-02-18",
            "2026-02-19",
            "2026-03-01",
            "2026-05-03",
        ],
        "kept": ["2026-01-04", "2026-02-18", "2026-02-19", "2026-03-01", "2026-05-03"],
        "dropped": [
            excluding("2026-01-18", 198, "dataset", 225),
            ignoring("Hunchfox hunch-2"),
            ignoring("Hunchfox hunch-2"),
        ],
        "records": "a34fd08dbd344d3a8e348fa168e2414f35d261ac10af8dd339405c70cb8845e6",
    },
}


@pytest.mark.parametrize("boundary,leaderboard_type", list(BOUNDARY_CASES))
def test_each_threshold_keeps_and_drops_what_it_did_at_its_boundary(
    run_job, local_bucket, boundary, leaderboard_type
):
    _boundary_rounds(local_bucket, boundary)
    expected = BOUNDARY_CASES[(boundary, leaderboard_type)]

    job = run_job(leaderboard_type)

    assert job.error is None
    assert list(job.files.items()) == in_release(expected["files"])
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    rounds = [
        message for _level, message in job.records if message.startswith(("Processing", "Made"))
    ]
    assert rounds == [
        f"Processing forecast due dates: {expected['listed']}.",
        f"Processing forecast due dates: {expected['kept']}.",
        f"Made {leaderboard_type} leaderboard for forecast due dates: {expected['kept']}.",
    ]
    dropped = [
        message for _level, message in job.records if message.startswith(("Excluding", "Ignoring"))
    ]
    assert dropped == expected["dropped"]
    assert records_digest(job.records, leaderboard_type) == expected["records"]


def test_a_parity_trend_that_never_rises_stops_the_tournament_before_it_writes(
    run_job, local_bucket
):
    # The oldest LLM run forecasts best, so the trend of the leaderboard's own scores has no
    # intersection with the superforecasters' while some replicates' trends do.
    rounds = ("2026-02-18", "2026-02-19")
    for due in rounds:
        _seed_round(local_bucket, due, questions(due), (_claude_3_7_sonnet(rounds, error=0.26),))

    job = without_the_failure_post(run_job("tournament"), "tournament")

    assert job.error == ("TypeError", "type NaTType doesn't define __round__ method")
    assert job.files == {}
    assert job.slack == [*SLACK, "*PROBLEM CALCULATING LLM PARITY DATES*"]
    assert job.records[-1] == ("INFO", "Summarizing parity date dataset tournament 5")
    assert records_digest(job.records) == (
        "7fef80dfae531ecc2143f02e776fc96891434c3c866a675c60a6d11c824e2c6d"
    )


# The documents against the CSVs the same run wrote, with arithmetic of the test's own.

CSV_SUBSETS = {"dataset": ("Dataset", "N dataset"), "market": ("Market", "N market")}
CSV_SUBSETS["overall"] = ("Overall", "N")
CSV_P_VALUES = {
    "p_value_supers_beat_forecaster": "Supers > Forecaster?",
    "p_value_forecaster_beats_public": "Forecaster > Public?",
}


def near(value: float, shown: str, decimals: int) -> bool:
    """Whether a number is within half a unit of the last decimal shown of it."""
    return abs(value - float(shown)) <= 0.5 * 10**-decimals + 1e-9


def p_value_text(p: float) -> tuple[str, str]:
    """A p-value as the leaderboard reads it, and as it shows it."""
    p = round(p, 3)
    reading = "Yes" if p < 0.01 else "Likely" if p < 0.1 else "No"
    shown = "<0.001" if p < 0.001 else "<0.01" if p < 0.01 else f"{p:.2f}"
    return reading, shown


@pytest.mark.parametrize("leaderboard_type", ["tournament", "preliminary"])
def test_each_document_holds_the_numbers_of_the_csv_the_same_run_wrote(
    run_job, local_bucket, leaderboard_type
):
    job = run_job(leaderboard_type)

    assert job.error is None
    release = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    document = json.loads(
        (release / f"leaderboards/json/leaderboard_{leaderboard_type}.json").read_text()
    )
    with open(release / f"leaderboards/csv/leaderboard_{leaderboard_type}.csv") as f:
        lines = list(csv.DictReader(f))
    subsets = ["dataset", "market", "overall"] if leaderboard_type == "tournament" else ["dataset"]
    rows = document["rows"]
    assert len(rows) == len(lines)
    for row, line in zip(rows, lines):
        assert row["rank"] == int(line["Rank"])
        assert (row["organization"], row["model_organization"], row["model"]) == (
            line["Team"],
            line["Model Organization"],
            line["Model"],
        )
        for subset in subsets:
            label, count = CSV_SUBSETS[subset]
            key = f"brier_index_{subset}"
            assert near(row[key], line[label], 1)
            assert row[f"n_{subset}"] == int(line[count])
            lower, upper = line[f"{label} 95% CI"].strip("[]").split(", ")
            assert near(row[f"{key}_ci_lower"], lower, 1)
            assert near(row[f"{key}_ci_upper"], upper, 1)
        for field, label in CSV_P_VALUES.items():
            if row[field] is None:
                assert (line[label], line[f"p-val {label}"]) == ("—", "—")
            else:
                assert p_value_text(row[field]) == (line[label], line[f"p-val {label}"])
        assert near(row["pct_times_best_performer"], line["Pct times № 1"], 3)
        assert near(row["pct_times_top_5_percentile"], line["Pct times top 5%"], 3)
        assert near(row[f"peer_score_{subsets[-1]}"], line["Peer"], 3)
        if leaderboard_type == "tournament":
            for subset in subsets:
                label, _count = CSV_SUBSETS[subset]
                assert near(row[f"adjusted_brier_{subset}"], line[f"Brier {label}"], 3)
    # The document holds the numbers before they are rounded for the CSV.
    ranked = f"brier_index_{subsets[-1]}"
    assert any(row[ranked] != round(row[ranked], 1) for row in rows)
    ranking = [column["key"] for column in document["columns"] if column["ranking"]]
    assert ranking == [ranked]


def _imputed_without_resolution(due: str) -> dict:
    """An eligible external file whose every forecast is imputed and whose rows say nothing of
    whether their question resolved."""
    content = processed_file(_external("Zero Labs", "zero-1", due, 0), due, questions(due))
    for row in content["forecasts"]:
        row["imputed"] = True
        del row["resolved"]
    return content


@pytest.mark.parametrize(
    "leaderboard_type,files,records",
    [
        ("tournament", TOURNAMENT_FILES, tournament_records),
        ("preliminary", PRELIMINARY_FILES, preliminary_records),
    ],
)
def test_a_file_over_the_imputed_cutoff_overall_is_skipped_before_its_resolution_is_read(
    run_job, local_bucket, leaderboard_type, files, records
):
    due = PASSING[1]
    local_bucket.seed_processed_forecast_set(
        due, f"{due}.Zero-Labs.zero-1.json", _imputed_without_resolution(due)
    )

    job = run_job(leaderboard_type)

    assert job.error is None
    assert list(job.files.items()) == in_release(files)
    assert job.writes == list(job.files)
    assert job.slack == SLACK
    expected = records(cpus=1)
    after = expected.index(reading(due, "Qwen.ghost-7b")) + 1
    expected[after:after] = [
        reading(due, "Zero-Labs.zero-1"),
        ("WARNING", ignoring("Zero Labs zero-1")),
    ]
    assert job.records == expected


# The leaderboards before the thresholds moved into `binary`'s config stopped with this error
# after these records; the tournament had written its question fixed effects and parity dates.
UNSAMPLED_CASES = {
    "tournament": "4fe19619a1024037cfac135a6af8d46000d999f2c9a30d354e6fb6a3ce07b94c",
    "preliminary": "7e0a3d44fb6acfbcb9ebf83b51d4304e96982a37ce3c8ccb242c943f0a645ce3",
}


@pytest.mark.parametrize("leaderboard_type", list(UNSAMPLED_CASES))
def test_a_forecaster_no_bootstrap_replicate_holds_stops_the_job_before_it_writes(
    run_job, local_bucket, monkeypatch, leaderboard_type
):
    # With three replicates seeded with `SEED`, no replicate draws either question.
    binary = benchmarks.binary.binary
    monkeypatch.setattr(
        benchmarks.binary,
        "binary",
        dataclasses.replace(
            binary, scoring=dataclasses.replace(binary.scoring, n_bootstrap_replicates=3)
        ),
    )
    due = PASSING[1]
    unsampled = {("fred-2", "2026-03-08"), ("manifold-42", "2026-03-08")}
    rows = [row for row in questions(due) if (row["id"], row["resolution_date"]) in unsampled]
    sparse = _forecaster("Sparse Labs", "sparse-1", "Sparse Labs", 0.25, (due,))
    local_bucket.seed_processed_forecast_set(
        due, f"{due}.Sparse-Labs.sparse-1.json", processed_file(sparse, due, rows)
    )

    job = without_the_failure_post(run_job(leaderboard_type), leaderboard_type)

    assert job.error == ("TypeError", "Expected numeric dtype, got object instead.")
    assert job.files == {}
    assert job.slack == SLACK
    assert job.records[-1][1].startswith("Making")
    assert records_digest(job.records) == UNSAMPLED_CASES[leaderboard_type]
