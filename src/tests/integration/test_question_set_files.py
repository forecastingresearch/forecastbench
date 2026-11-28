"""The question set files the job writes, pinned byte for byte.

The step runs on one fixture bank that holds every source `binary` samples, on a curation
day, and writes both sets to the question sets bucket, each under its own name and as the
`latest-` copy. Each of the four files is pinned by its SHA-256, so a change to a question, its
place in the set, a key, the encoding or the layout fails here. The draws are pinned for three
values of `RANDOM_SEED` and, with it unset, for numpy's global generator seeded before the run.

The job runs through the worker, on the task the orchestrator sets for the curation night; the
digests are those the job's own driver wrote before the worker replaced it.

The curation day is a Thursday. Each source's question file and fetch file were last written that
night, and ACLED's, which is fetched and updated on Wednesdays, the night before: every source is
current. A source whose question file or fetch file is older stops the job before it writes.
"""

import hashlib
import os
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from adapters import slack
from adapters.gcs_storage import GcsStorage
from adapters.git_datasets_repository import GitDatasetsRepository
from core import constants
from main import registries, worker
from pipeline.forecasting import StaleSources
from sources import MARKET_SOURCE_NAMES, SOURCE_METADATA
from tests.factories import make_question_df

# A curation day: the forecast due date ten days later, 2026-10-25, is a publication date.
CURATION_DAY = date(2026, 10, 15)
DUE = CURATION_DAY + timedelta(days=10)
SAMPLED_SOURCES = ["metaculus", "kalshi", "polymarket", "acled", "dbnomics", "fred", "serpapi"]
SAMPLED_SOURCES += ["yfinance"]
QUESTIONS_PER_SOURCE = 160
# Days from the due date to a market's close: before the window, across it, and past it.
CLOSE_IN_DAYS = [3, 9, 20, 40, 60, 80, 100, 150, 250, 364, 400]
FILES = [f"{DUE}-llm.json", f"{DUE}-human.json", "latest-llm.json", "latest-human.json"]


def _text(source: str, i: int) -> dict:
    """Text fields, some with non-ASCII characters, quotes and line breaks."""
    special = i % 5 == 0
    return {
        "question": (
            f"Will the “Südmo – décor” index of {source} rise ✓ {i}?"
            if special
            else f"Will {source} question {i} resolve Yes?"
        ),
        "background": f'Background of {source} {i}: "quoted"\nsecond line — ü' if special else "",
        "url": f"https://example.com/{source}/{i}",
        "freeze_datetime_value_explanation": f"The value of {source} {i} at the freeze, in €.",
    }


def _market_questions(source: str) -> pd.DataFrame:
    rows = []
    for i in range(QUESTIONS_PER_SOURCE):
        close = DUE + timedelta(days=CLOSE_IN_DAYS[i % len(CLOSE_IN_DAYS)])
        rows.append(
            {
                "id": f"{source}{i}",
                **_text(source, i),
                "resolved": i % 17 == 0,
                "freeze_datetime_value": "N/A" if i % 23 == 0 else str(round((i % 41) / 40, 4)),
                "market_info_open_datetime": "2026-01-01T00:00:00+00:00",
                "market_info_close_datetime": f"{close.isoformat()}T12:00:00+00:00",
                "market_info_resolution_datetime": (
                    f"{(DUE + timedelta(days=2)).isoformat()}T00:00:00+00:00"
                    if i % 29 == 0
                    else "N/A"
                ),
                "market_info_resolution_criteria": f"Resolves as {source} market {i} does.",
            }
        )
    return make_question_df(rows)


def _dataset_question_id(source: str, i: int) -> str:
    if source == "yfinance":
        return f"T{i}A_T{i}B"  # yfinance samples its pair questions only
    if source == "fred" and i == 1:
        return "AMERIBOR"  # nullified in `sources/_metadata.py`
    if source == "fred" and i == 2:
        return sorted(SOURCE_METADATA["fred"]["retired_question_ids"])[0]
    return f"{source}{i}"


def _dataset_questions(source: str) -> pd.DataFrame:
    rows = []
    for i in range(QUESTIONS_PER_SOURCE):
        horizons = [7, 30, 1095] if i % 5 == 0 else [7, 30, 90, 180, 365]
        rows.append(
            {
                "id": _dataset_question_id(source, i),
                **_text(source, i),
                "freeze_datetime_value": "N/A" if i % 23 == 0 else str(10 + i % 37),
                "forecast_horizons": [] if i % 31 == 0 else horizons,
                "resolution_criteria": f"Resolves on the value of {source} {i}.",
            }
        )
    return make_question_df(rows)


def _metadata(banks: dict[str, pd.DataFrame]) -> list[dict]:
    """Every category in turn; some questions invalid, not English, or not classified yet."""
    return [
        {
            "source": source,
            "id": question_id,
            "category": constants.QUESTION_CATEGORIES[i % len(constants.QUESTION_CATEGORIES)],
            "valid_question": i % 11 != 0,
            "english": "" if i % 19 == 0 else i % 13 != 0,
        }
        for source, dfq in banks.items()
        for i, question_id in enumerate(dfq["id"])
    ]


# When the fetch and update jobs last wrote a source's question and fetch files: during the
# curation night, a Thursday, and for ACLED, fetched and updated on Wednesdays, the night before.
CURATION_NIGHT_UPDATE = datetime(2026, 10, 15, 2, 30, tzinfo=timezone.utc)
UPDATED = {"acled": datetime(2026, 10, 14, 3, 0, tzinfo=timezone.utc)}


def _last_updated(local_bucket, source: str, updated: datetime, files=("questions", "fetch")):
    """Set when the bank's question file or fetch file of a source was last written."""
    for file in files:
        path = local_bucket.question_bank_dir() / f"{source}_{file}.jsonl"
        os.utime(path, (updated.timestamp(), updated.timestamp()))


@pytest.fixture()
def bank(local_bucket, monkeypatch):
    """Seed the question bank, and return a function that runs the job and hashes its files.

    The worker runs the step on the curation day.
    """
    banks = {
        source: (
            _market_questions(source)
            if source in MARKET_SOURCE_NAMES
            else _dataset_questions(source)
        )
        for source in SAMPLED_SOURCES
    }
    for source, dfq in banks.items():
        local_bucket.seed_questions(source, dfq.to_dict("records"))
        local_bucket.seed_fetch(source, [])
        # The night's fetch and update wrote each source's files; ACLED's, the Wednesday before.
        _last_updated(local_bucket, source, UPDATED.get(source, CURATION_NIGHT_UPDATE))
    local_bucket.seed_metadata(_metadata(banks))
    # ACLED reads each question's template from its hash mapping; the job loads it into the source.
    monkeypatch.setattr(registries.SOURCES["acled"], "hash_mapping", {})
    local_bucket.seed_hash_mapping(
        "acled",
        {
            question_id: {
                "key": "last30Days.gt.30DayAvgOverPast360Days",
                "event_type": "Battles",
                "country": "Yemen",
            }
            for question_id in banks["acled"]["id"]
        },
    )
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)
    folder = local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]
    # What the worker posts when its task fails.
    posts: list[str] = []
    monkeypatch.setattr(slack, "send_message", lambda message="": posts.append(message))

    def run() -> dict[str, str]:
        for name, value in {
            "NIGHT": CURATION_DAY.isoformat(),
            "STAGE": "binary.create_question_set",
            "UNITS": "binary",
            "KEYS": "",
            "CLOUD_RUN_TASK_INDEX": "0",
        }.items():
            monkeypatch.setenv(name, value)
        worker.main()
        return {name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in FILES}

    run.posts = posts
    return run


SEEDED = {
    0: {
        f"{DUE}-llm.json": "b0cbe665472a2a66b5a10c81787bf931efee9bf54558e45a63b630d39a333aa3",
        f"{DUE}-human.json": "235c49792fb054f0599de5c48d76b59846325f612e32e041ec67da6c7fec833f",
    },
    1: {
        f"{DUE}-llm.json": "8b497ec0d8ebae2790c5cd0ed21ccbb9df29bb4bb08a347bb3e872883171fbd1",
        f"{DUE}-human.json": "7406f81a584b2252d6ff16e3af3748b64cc27964362e32707f15ab5643319203",
    },
    2026: {
        f"{DUE}-llm.json": "e142401718ba9388e4e7fa534f43b575fbfdb0ccd504b98bb8c9d77a777e24a8",
        f"{DUE}-human.json": "e1059f28c34cc073a944e59f0accaa3fa2dcdaf073a4a11ad583621344ebdbb4",
    },
}


@pytest.mark.parametrize("seed", sorted(SEEDED))
def test_the_job_writes_the_same_bytes_for_the_same_bank_and_seed(bank, monkeypatch, seed):
    monkeypatch.setenv("RANDOM_SEED", str(seed))

    digests = bank()

    expected = SEEDED[seed]
    assert digests == {
        **expected,
        "latest-llm.json": expected[f"{DUE}-llm.json"],
        "latest-human.json": expected[f"{DUE}-human.json"],
    }


def test_the_set_published_on_its_due_date_has_the_bytes_the_job_wrote(bank, monkeypatch, tmp_path):
    """The publish step reads the set back and writes it again: the pushed file keeps the pin."""
    monkeypatch.setenv("RANDOM_SEED", "0")
    bank()
    monkeypatch.setenv("RUNNING_LOCALLY", "1")  # stage the push, do not make it
    monkeypatch.setattr(worker, "GcsStorage", lambda local_dir: GcsStorage(tmp_path / "bucket"))
    monkeypatch.setattr(
        worker, "GitDatasetsRepository", lambda local_dir: GitDatasetsRepository(tmp_path / "git")
    )
    for name, value in {"NIGHT": DUE.isoformat(), "STAGE": "binary.publish_question_set"}.items():
        monkeypatch.setenv(name, value)

    worker.main()

    staged = tmp_path / "git" / "datasets" / "question_sets" / f"{DUE}-llm.json"
    assert hashlib.sha256(staged.read_bytes()).hexdigest() == SEEDED[0][f"{DUE}-llm.json"]


# Numpy's global generator, seeded with 7 before the run.
UNSEEDED = {
    f"{DUE}-llm.json": "79115f9a08aee2208846297c41a1631caf53a4873774ac088bb288f56cfbdb4d",
    f"{DUE}-human.json": "ce583978aa9c7caa8f3475ae61102b4fdb303ca072450bb4e6875190976aea8f",
}


def test_without_a_seed_the_job_draws_from_the_global_generator_in_the_same_order(
    bank, monkeypatch
):
    monkeypatch.delenv("RANDOM_SEED", raising=False)
    state = np.random.get_state()
    np.random.seed(7)
    try:
        digests = bank()
    finally:
        np.random.set_state(state)

    assert digests == {
        **UNSEEDED,
        "latest-llm.json": UNSEEDED[f"{DUE}-llm.json"],
        "latest-human.json": UNSEEDED[f"{DUE}-human.json"],
    }


@pytest.mark.parametrize("file", ["questions", "fetch"])
@pytest.mark.parametrize("source, behind", [("kalshi", 1), ("acled", 8)])
def test_a_sampled_source_whose_file_was_not_written_on_its_last_night_stops_the_job(
    bank, local_bucket, monkeypatch, file, source, behind
):
    """A failed fetch or a failed update leaves its file behind, and no set is drawn."""
    monkeypatch.setenv("RANDOM_SEED", "0")
    updated = UPDATED.get(source, CURATION_NIGHT_UPDATE) - timedelta(days=behind)
    _last_updated(local_bucket, source, updated, files=[file])

    with pytest.raises(
        StaleSources, match=f"{source} is current through {updated.date()}"
    ) as stale:
        bank()

    folder = local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]
    assert list(folder.iterdir()) == []
    # The task posts its failure.
    assert bank.posts == [
        "Task failed: `binary.create_question_set` for binary, key None, on the night of "
        f"{CURATION_DAY} (execution None, task 0).\nStaleSources: {stale.value}"
    ]
