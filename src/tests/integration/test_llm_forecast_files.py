"""The files the LLM forecast step writes for one model run, pinned byte for byte.

The worker runs the step as one Cloud Run task, on the task the orchestrator sets for the model run
on the due date, on the question set of `tests._llm_forecast_run`, seeded in the question sets
bucket, with the buckets on the local bucket fixture. An opener installed for
`urllib.request.urlopen` serves no file of the datasets repository on GitHub.
Each final forecast file and both transcripts, in the buckets and in the task's local folder, are
pinned by their SHA-256, and so is every request that reaches the provider: its model, its prompt
and its options. The log records of the step and the adapters are pinned by level, message and
exception, without their logger's name. The digests are those the job's own entry point wrote,
sent and logged before the worker replaced it.

What stands in for the outside world, and why:
- `utils.llm.model_registry.get_response`, the provider call of fri-utils, answers from a script.
  It is the same function before and after the job's code moves, and every request the job builds
  passes through it.
- `utils.llm.model_registry.get_secret` and `adapters.openai_safety.get_secret` return dummy
  secrets, so the provider keys and the OpenAI safety identifier are set up without Secret
  Manager; the configured keys go into an empty table that is dropped after the test.
- `binary`'s model runs are two of the registry, one served by OpenAI and one by Anthropic, so the
  pins do not move when `binary`'s list does, and the registry counts the Anthropic run as active;
  the task's key names one. The options of every model run the task touches are restored
  afterwards.
- The worker's `LLM_LOCAL_DIR`, the task's local folder, is a temporary one.
- The clock, through `freeze_today`.
"""

import hashlib
import json
import logging
import urllib.request
from dataclasses import replace

import pytest
from utils.llm import model_registry
from utils.llm import model_runs as shared_model_runs

from adapters import openai_safety
from benchmarks.binary import binary
from main import worker as main_worker
from sources import SOURCE_METADATA
from tests._llm_forecast_run import (
    DUE,
    QUESTION_SET,
    TODAY,
    ProgressTurnstile,
    ScriptedModel,
    completion_order,
    question_set_bytes,
)
from tests._resolve_round import serve_question_sets

OPENAI_RUN = "gpt-5-mini-2025-08-07-run-variant-01"
ANTHROPIC_RUN = "claude-3-5-sonnet-20241022-run-variant-01"
EXTRACTION_RUN = "gpt-6.1-terra-run-variant-07"
TRANSCRIPTS_BUCKET = "forecast-sets-transcripts"
SOURCE_TYPES = {name: meta["source_type"].name.lower() for name, meta in SOURCE_METADATA.items()}

# The name every file of a run starts with, and the end of its final forecast file's name.
PROD_STEM = f"{DUE}.ForecastBench.OpenAI.OpenAI.{OPENAI_RUN}"
TEST_STEM = f"TEST.{DUE}.ForecastBench.Anthropic.Anthropic.{ANTHROPIC_RUN}"
FINAL = "-zero-shot-with-freeze-values.json"

PROD_FILES = {
    "forecast_sets": {
        f"{DUE}/{PROD_STEM}{FINAL}": "451ad3fdf555b38fcae1fd27a384f8fbdd56666a81794d5b3fc5dde1e50a5530",
    },
    "transcripts": {
        f"{DUE}/prod/{PROD_STEM}.llm-calls.jsonl": (
            "ff0ff2a15fcc52bb940a37e76d8b1ed861835baf1740c65a214eeeaf8b3ded40"
        ),
        f"{DUE}/prod/{PROD_STEM}.llm-calls.md": (
            "0ec0c1db49dda6fd855accef44f3873d1c9c87db94ac5ffe78d9afdf792095c5"
        ),
    },
    "local": {
        f"{PROD_STEM}{FINAL}": "451ad3fdf555b38fcae1fd27a384f8fbdd56666a81794d5b3fc5dde1e50a5530",
        f"{PROD_STEM}.llm-calls.jsonl": "ff0ff2a15fcc52bb940a37e76d8b1ed861835baf1740c65a214eeeaf8b3ded40",
        f"{PROD_STEM}.llm-calls.md": "0ec0c1db49dda6fd855accef44f3873d1c9c87db94ac5ffe78d9afdf792095c5",
    },
}
PROD_REQUESTS = "b214f3c7712ffb18bccef537baf1126855efc33f2b608149dd2e92b094f9425d"
TEST_FILES = {
    "forecast_sets": {
        f"{DUE}/{TEST_STEM}{FINAL}": "95f2f1f4b748ed63a0b74d1715f3b8785e91591c2313bb88baf4455188a5b9a0",
    },
    "transcripts": {
        f"{DUE}/test/{TEST_STEM}.llm-calls.jsonl": (
            "cec6f5698c8f755b90ea98a94ea6218d3ef98a9c95cd1a72cc35fe4047db8cd7"
        ),
        f"{DUE}/test/{TEST_STEM}.llm-calls.md": (
            "1f83c30b1b4756195929b68317645251b1b96b49e725c7c11e5e5eb1f51665d7"
        ),
    },
    "local": {
        f"{TEST_STEM}{FINAL}": "95f2f1f4b748ed63a0b74d1715f3b8785e91591c2313bb88baf4455188a5b9a0",
        f"{TEST_STEM}.llm-calls.jsonl": "cec6f5698c8f755b90ea98a94ea6218d3ef98a9c95cd1a72cc35fe4047db8cd7",
        f"{TEST_STEM}.llm-calls.md": "1f83c30b1b4756195929b68317645251b1b96b49e725c7c11e5e5eb1f51665d7",
    },
}
TEST_REQUESTS = "4336a0a440328ba05ebf36cd8c9ef22b04464162b8ff4a8db14311a3f9edf3fe"
# The records of the step and the adapters, without the worker's.
PROD_STEP_LOGS = "047facbf99a66918c05ac4a7c323c02cb660a9840cc6aacd93b4fcec510754cc"
TEST_STEP_LOGS = "f85bb83014c4f25c0f23bcf16ad75eadb29627f1004e6425e3ec868dd589cc58"
# What logs for the worker, and not for the step.
RUNNER_LOGGERS = (main_worker.__name__,)


def _digests(folder) -> dict[str, str]:
    return {
        path.relative_to(folder).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(folder.rglob("*"))
        if path.is_file()
    }


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False).encode()).hexdigest()


class _Records(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.INFO)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture()
def run_task(local_bucket, monkeypatch, freeze_today, tmp_path, caplog):
    """Return a function that runs one task and returns what it wrote, sent and logged."""
    # The set is read from the question sets bucket; GitHub serves nothing.
    monkeypatch.setattr(urllib.request, "_opener", serve_question_sets({}))
    question_sets = local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]
    monkeypatch.setenv("FORECAST_SETS_TRANSCRIPTS_BUCKET", TRANSCRIPTS_BUCKET)
    (local_bucket.root / TRANSCRIPTS_BUCKET).mkdir()
    local_dir = tmp_path / "local"
    monkeypatch.setattr(main_worker, "LLM_LOCAL_DIR", str(local_dir))
    freeze_today(TODAY)

    runs = [shared_model_runs.get_model_run(key) for key in (OPENAI_RUN, ANTHROPIC_RUN)]
    monkeypatch.setattr(
        main_worker, "BENCHMARKS", {"binary": replace(binary, models=[OPENAI_RUN, ANTHROPIC_RUN])}
    )
    monkeypatch.setitem(
        shared_model_runs.ACTIVE_MODEL_RUNS_BY_KEY,
        ANTHROPIC_RUN,
        shared_model_runs.get_model_run(ANTHROPIC_RUN),
    )
    touched = [*runs, shared_model_runs.get_model_run(EXTRACTION_RUN)]
    saved_options = [dict(run.options) for run in touched]
    secrets_read: list[str] = []

    def fake_secret(name, *args, **kwargs):
        secrets_read.append(name)
        return f"fake-{name}"

    monkeypatch.setattr(model_registry, "_PROVIDER_API_KEYS", {})
    monkeypatch.setattr(model_registry, "get_secret", fake_secret)
    monkeypatch.setattr(openai_safety, "get_secret", fake_secret)
    openai_safety.get_openai_safety_identifier.cache_clear()
    caplog.set_level(logging.INFO)

    def run(run_index: int, test_or_prod: str, question_set: dict) -> dict:
        human = {**question_set, "question_set": f"{DUE}-human.json"}
        files = {f"{DUE}-llm.json": question_set, f"{DUE}-human.json": human}
        for name, content in files.items():
            (question_sets / name).write_bytes(question_set_bytes(content))
        local_bucket.seed_published_question_set(DUE)
        monkeypatch.setenv("TEST_OR_PROD", test_or_prod)
        # The orchestrator sets the night and the task's model run.
        for name, value in {
            "NIGHT": DUE,
            "STAGE": "binary.run_llm_forecasts",
            "UNITS": "binary",
            "KEYS": runs[run_index].model_run_key,
            "CLOUD_RUN_TASK_INDEX": "0",
        }.items():
            monkeypatch.setenv(name, value)
        questions = question_set["questions"]
        if test_or_prod != "PROD":
            dataset = [q for q in questions if SOURCE_TYPES[q["source"]] == "dataset"][:2]
            market = [q for q in questions if SOURCE_TYPES[q["source"]] == "market"][:2]
            questions = dataset + market
        turnstile = ProgressTurnstile(completion_order(questions, SOURCE_TYPES))
        model = ScriptedModel(turnstile)
        monkeypatch.setattr(model_registry, "get_response", model)
        records = _Records()
        root = logging.getLogger()
        root.addHandler(turnstile)
        root.addHandler(records)
        try:
            main_worker.main()
        finally:
            root.removeHandler(turnstile)
            root.removeHandler(records)
        assert turnstile.timed_out == []

        local = str(local_dir)
        step_logs, requests_logged = [], []
        for record in records.records:
            message = record.getMessage().replace(local, "<local>")
            if message.startswith("Requesting LLM response "):
                requests_logged.append(message)
                continue
            error = record.exc_info[1] if record.exc_info else None
            logged = [
                record.levelname,
                message,
                type(error).__name__ if error else None,
                str(error) if error else None,
            ]
            if record.name not in RUNNER_LOGGERS:
                step_logs.append(logged)
        return {
            "files": {
                "forecast_sets": _digests(local_bucket.root / "forecast-sets"),
                "transcripts": _digests(local_bucket.root / TRANSCRIPTS_BUCKET),
                "local": _digests(local_dir) if local_dir.exists() else {},
            },
            "calls": model.calls,
            "step_logs": step_logs,
            # Calls start on threads in no fixed order, and each logs its request as it starts.
            "requests_logged": sorted(requests_logged),
            "secrets_read": list(secrets_read),
        }

    yield run
    for run_, options in zip(touched, saved_options):
        run_.options.clear()
        run_.options.update(options)
    openai_safety.get_openai_safety_identifier.cache_clear()


def _requests(calls: list[dict]) -> list[list]:
    return [
        [c["model_id"], c["role"], c["question_id"], _digest(c["prompt"]), c["options"]]
        for c in calls
    ]


def test_a_prod_run_writes_its_forecast_file_and_both_transcripts_byte_for_byte(run_task):
    result = run_task(0, "PROD", QUESTION_SET)

    assert result["files"] == PROD_FILES
    assert _digest(_requests(result["calls"])) == PROD_REQUESTS
    assert _digest([result["step_logs"], result["requests_logged"]]) == PROD_STEP_LOGS


def test_a_test_run_cuts_the_set_and_names_its_files_for_the_test_mode(run_task):
    result = run_task(1, "TEST", QUESTION_SET)

    assert result["files"] == TEST_FILES
    assert _digest(_requests(result["calls"])) == TEST_REQUESTS
    assert _digest([result["step_logs"], result["requests_logged"]]) == TEST_STEP_LOGS


def test_the_extraction_model_answers_only_the_answers_that_do_not_parse(run_task):
    result = run_task(0, "PROD", QUESTION_SET)

    extracted = sorted(c["question_id"] for c in result["calls"] if c["role"] == "extract")
    assert extracted == [
        "acled-repaired",
        "dbnomics-unparsed",
        "kalshi-extraction-raises",
        "polymarket-repaired",
    ]
    assert {c["model_id"] for c in result["calls"] if c["role"] == "extract"} == {"gpt-6.1-terra"}
    assert {c["model_id"] for c in result["calls"] if c["role"] == "forecast"} == {
        "gpt-5-mini-2025-08-07"
    }


def test_a_run_whose_files_all_exist_stops_before_the_keys_and_calls_nothing(
    run_task, local_bucket
):
    first = run_task(0, "PROD", QUESTION_SET)
    stored = local_bucket.root / "forecast-sets"
    before = _digests(stored)

    again = run_task(0, "PROD", QUESTION_SET)

    assert first["files"]["forecast_sets"] == before
    assert _digests(stored) == before
    assert again["calls"] == []
    assert again["secrets_read"] == first["secrets_read"]
    assert again["step_logs"][-1][0] == "WARNING"
    assert again["step_logs"][-1][1] == (
        f"All final forecast files already exist: Remote forecast file already exists: "
        f"{next(iter(before))}. Exiting LLM forecast run without overwriting."
    )
