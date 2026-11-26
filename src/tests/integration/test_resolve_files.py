"""The files the resolve job writes for one round, pinned byte for byte.

The step runs as one Cloud Run task on the round of `tests._resolve_round`, the round in the
task's key: it reads the whole question bank from the mounted bucket, resolves the round's
question sets and writes one processed forecast file per forecast file it resolves and the round's
resolution set. Each file is pinned by its SHA-256, so a change to a resolved value, an imputed
forecast, a key, its order, a date's format or the layout fails here. The retired Naive
Forecaster's file is not resolved, and a processed file already stored for it stays as it was.

What stands in for the outside world: the clock (`freeze_today`), the buckets (`local_bucket`),
where the round's question sets are seeded, an opener installed for `urllib.request.urlopen` that
serves no file of the datasets repository on GitHub, and the Slack client, which records the
messages. Nothing the job calls is patched.

Each case runs through the worker on the task the orchestrator sets for the round. The digests
and the messages are those the job's own driver wrote and sent before the worker replaced it.
"""

import hashlib
import urllib.request

import pytest

from adapters import slack
from main import worker
from tests._resolve_round import DUE, TODAY, seed_round, serve_question_sets

PROCESSED = {
    f"{DUE}/{DUE}.ForecastBench.gpt-5-mini-2025-08-07-zero-shot-with-freeze-values.json": (
        "861bbd405877a4bd40cfac2a111fb86ae6c7846b8de9382c466ecaa257256de7"
    ),
    f"{DUE}/{DUE}.ForecastBench.imputed.json": (
        "d962acfffde50883a73daabf02fcae368ec203a5444aeaa82f27030d8b1ef4f0"
    ),
    f"{DUE}/{DUE}.ForecastBench.superforecaster.json": (
        "eda43e723ec1af95a6b1d02bdf57f9db6beb9247d1f9291feb3ddce08994e34b"
    ),
    f"{DUE}/{DUE}.OrgA.model-a.json": (
        "b8c838fa3e008bf8818cf8204129c213a9df3e6ca89c7a0696c0281a1cda3d1b"
    ),
    f"{DUE}/{DUE}.OrgB.model-b.json": (
        "3f56e1ab3592000ecc63a2bf33f8a01e5e0005e32eb49e67fc14f0af9bb96909"
    ),
}
RELEASED = {
    f"datasets/resolution_sets/{DUE}_resolution_set.json": (
        "5a4e48183ddc17f6807e86166f2371abad103ea4f920837c6b407688290083ca"
    ),
}
SLACK_MESSAGES = [
    "*FORECAST FILE SKIPPED*\nProblem processing"
    " <forecast sets>/{due}/{due}.Broken.invalid-json.json. Invalid JSON: Expecting property name"
    " enclosed in double quotes: line 1 column 2 (char 1)",
    "*FORECAST FILE SKIPPED*\nProblem processing"
    " <forecast sets>/{due}/{due}.Broken.missing-fields.json. Missing required fields.",
    "`metaculus` question metaculus-odd resolved to 0.5 (not 0 or 1). Resolving to NaN for now."
    " Check to ensure data pulled correctly.\nhttps://example.com/metaculus/odd\n",
]


# The retired Naive Forecaster's processed file, as an earlier night left it.
NAIVE = f"{DUE}.ForecastBench.naive.json"


@pytest.fixture()
def run_round(local_bucket, monkeypatch, freeze_today):
    """Return a function that runs the worker on the round.

    It returns the files in the two buckets the job writes to and the job's Slack messages.
    """
    seed_round(local_bucket)
    monkeypatch.setattr(urllib.request, "_opener", serve_question_sets({}))
    freeze_today(TODAY)
    sent = []

    class RecordingWebClient:
        def __init__(self, token):
            pass

        def chat_postMessage(self, channel, text):
            sent.append(text)

    monkeypatch.setattr(slack, "WebClient", RecordingWebClient)

    def run() -> tuple[dict[str, dict[str, str]], list[str]]:
        for name, value in {
            "NIGHT": TODAY.isoformat(),
            "STAGE": "binary.resolve_forecasts",
            "UNITS": "binary",
            "KEYS": DUE,
            "CLOUD_RUN_TASK_INDEX": "0",
        }.items():
            monkeypatch.setenv(name, value)
        worker.main()

        written = {}
        for bucket in ("PROCESSED_FORECAST_SETS_BUCKET", "PUBLIC_RELEASE_BUCKET"):
            folder = local_bucket.root / local_bucket.bucket_names[bucket]
            written[bucket] = {
                path.relative_to(folder).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
                for path in sorted(folder.rglob("*"))
                if path.is_file()
            }
        forecast_sets = local_bucket.root / local_bucket.bucket_names["FORECAST_SETS_BUCKET"]
        return written, [message.replace(str(forecast_sets), "<forecast sets>") for message in sent]

    return run


@pytest.fixture()
def resolved_round(run_round):
    """Run the worker on the round; return the files it wrote and its Slack messages."""
    return run_round()


def test_the_job_writes_the_processed_forecast_files_of_the_round_byte_for_byte(resolved_round):
    written, _sent = resolved_round

    assert written["PROCESSED_FORECAST_SETS_BUCKET"] == PROCESSED


def test_the_job_writes_the_resolution_set_of_the_round_byte_for_byte(resolved_round):
    written, _sent = resolved_round

    assert written["PUBLIC_RELEASE_BUCKET"] == RELEASED


def test_the_job_tells_slack_of_each_unreadable_file_and_each_odd_market_in_order(resolved_round):
    _written, sent = resolved_round

    assert sent == [message.format(due=DUE) for message in SLACK_MESSAGES]


def test_the_job_leaves_the_retired_naive_forecaster_s_processed_file_as_it_was(
    run_round, local_bucket
):
    stored = local_bucket.seed_processed_forecast_set(
        DUE, NAIVE, {"model": "Naive Forecaster", "forecasts": []}
    )
    as_stored = stored.read_bytes()

    written, _sent = run_round()

    assert stored.read_bytes() == as_stored
    assert written["PROCESSED_FORECAST_SETS_BUCKET"] == PROCESSED | {
        f"{DUE}/{NAIVE}": hashlib.sha256(as_stored).hexdigest()
    }
