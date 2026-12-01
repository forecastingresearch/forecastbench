"""The global stages of phase 1: which of today's jobs each launches, for which unit, on which night.

The question bank summary the night posts once the metadata jobs have run is pinned in full: for
each source `binary` samples, the unresolved questions and those of them the shared metadata
marks valid, with a total row, in a fixed-width table.
"""

from datetime import date, timedelta

import pandas as pd
import pytest

from benchmarks.binary import binary
from core.protocols import Deps
from core.stage import EVERY_BENCHMARK
from core.types import MetadataFrame
from main.legacy_stages import (
    LEGACY_ONCE_STAGES,
    LEGACY_SOURCE_STAGES,
    LegacyJob,
    question_bank_summary,
)
from main.registries import SOURCES
from sources import ALL_SOURCE_NAMES
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)


def _questions(ids: list[str], resolved: list[bool]) -> pd.DataFrame:
    return pd.DataFrame({"id": ids, "resolved": resolved, "question": "?"})


KALSHI_IDS = [f"K-{n}" for n in range(1300)]

# Each sampled source's questions, as its question file holds them.
QUESTIONS = {
    "acled": _questions(["a1", "a2", "a3", "a4"], [False, False, False, True]),
    "dbnomics": _questions(["d1"], [False]),
    "fred": _questions(["f1", "f2"], [True, True]),
    "kalshi": _questions(KALSHI_IDS, [n >= 1234 for n in range(1300)]),
    "metaculus": _questions(["101", "102", "103"], [False, False, False]),
    "polymarket": _questions(["0xab", "0xcd"], [False, True]),
    "serpapi": _questions(["s1"], [False]),
    "yfinance": _questions(["AAPL", "MSFT"], [False, False]),
}


def _metadata_rows() -> list[dict]:
    rows = [
        ("acled", "a1", True),
        ("acled", "a2", False),
        # Between the tag and the validate jobs a row holds "" in `valid_question`.
        ("acled", "a3", ""),
        ("acled", "a4", True),
        ("dbnomics", "d1", True),
        ("fred", "f1", True),
        *(("kalshi", qid, n % 13 != 0) for n, qid in enumerate(KALSHI_IDS)),
        ("metaculus", "101", True),
        ("metaculus", "103", True),
        ("polymarket", "0xab", True),
        ("serpapi", "s1", False),
        ("yfinance", "AAPL", True),
        ("yfinance", "MSFT", True),
        # Not sampled: left out of the summary.
        ("wikipedia", "w1", True),
    ]
    return [
        {
            "source": source,
            "id": qid,
            "category": "Other",
            "valid_question": valid,
            "english": valid if valid == "" else True,
        }
        for source, qid, valid in rows
    ]


METADATA = MetadataFrame.validate(pd.DataFrame(_metadata_rows()))

SUMMARY = (
    "```+------------+----------------+----------------------+\n"
    "| source     |   N unresolved |   N valid unresolved |\n"
    "|------------+----------------+----------------------|\n"
    "| acled      |              3 |                    1 |\n"
    "| dbnomics   |              1 |                    1 |\n"
    "| fred       |              0 |                    0 |\n"
    "| kalshi     |          1,234 |                1,139 |\n"
    "| metaculus  |              3 |                    2 |\n"
    "| polymarket |              1 |                    1 |\n"
    "| serpapi    |              1 |                    0 |\n"
    "| yfinance   |              2 |                    2 |\n"
    "| Total      |          1,245 |                1,146 |\n"
    "+------------+----------------+----------------------+```"
)


def summarize(metadata: pd.DataFrame, questions: dict[str, pd.DataFrame]) -> str:
    """Return the summary the `shared_metadata` stage reports on a bank, read through the storage."""
    storage = FakeBenchmarkStorage()
    storage.shared_metadata = metadata
    storage.questions = {source: dfq.copy() for source, dfq in questions.items()}
    return question_bank_summary(
        Deps(
            storage,
            FakeDatasetsRepository(),
            FakeNotifier(),
            FakeForecasterIdentities(),
            {},
            run_settings=make_run_settings(),
        )
    )


def test_the_question_bank_summary_counts_each_sampled_source_s_unresolved_questions():
    """The text today's nightly manager posted on the same bank, which this pin was taken from."""
    assert summarize(METADATA, QUESTIONS) == SUMMARY


def test_the_question_bank_summary_covers_only_sampled_sources():
    """Wikipedia and INFER still resolve but are no longer sampled, so they are left out."""
    metadata = MetadataFrame.validate(
        pd.DataFrame(
            [
                {
                    "id": "q1",
                    "source": source,
                    "category": "Sports",
                    "valid_question": True,
                    "english": True,
                }
                for source in ALL_SOURCE_NAMES
            ]
        )
    )
    questions = {source: _questions(["q1"], [False]) for source in ALL_SOURCE_NAMES}

    message = summarize(metadata, questions)

    for source in ALL_SOURCE_NAMES:
        assert (f"| {source} " in message) == (source in binary.required_question_types())


def test_the_question_bank_summary_counts_a_question_as_valid_only_on_a_true_verdict():
    """Between the tag and validate jobs a row holds "" in `valid_question`: not yet sampled."""
    metadata = MetadataFrame.validate(
        pd.DataFrame(
            {
                "source": ["kalshi"] * 4,
                "id": ["q1", "q2", "q3", "q4"],
                "category": ["Sports"] * 4,
                "valid_question": [True, False, "", True],
                "english": [True, True, "", True],
            }
        )
    )
    questions = {
        **{source: _questions(["x"], [True]) for source in binary.required_question_types()},
        "kalshi": _questions(["q1", "q2", "q3", "q4"], [False, False, False, True]),
    }

    message = summarize(metadata, questions)

    (row,) = [line for line in message.splitlines() if line.startswith("| kalshi")]
    assert [cell.strip() for cell in row.strip("|").split("|")] == ["kalshi", "3", "1"]


def test_the_shared_metadata_stage_reports_the_summary():
    assert LEGACY_ONCE_STAGES["shared_metadata"].report is question_bank_summary


HOUR = 3600
# A week from a Monday.
WEEK = [date(2026, 11, 16) + timedelta(days=n) for n in range(7)]


def expected_source_jobs(source: str, night: date) -> tuple[LegacyJob | None, LegacyJob | None]:
    """The fetch and the update of a source on a night: ACLED on Wednesdays only, INFER and
    Manifold never fetched, every other source every night, each launched with three hours."""
    if source == "acled" and night.weekday() != 2:
        return None, None
    fetch = None if source in {"infer", "manifold"} else f"func-data-{source}-fetch"
    return (
        None if fetch is None else LegacyJob(fetch, 3 * HOUR),
        LegacyJob(f"func-data-{source}-update-questions", 3 * HOUR),
    )


@pytest.mark.parametrize("night", WEEK, ids=lambda night: night.strftime("%A"))
@pytest.mark.parametrize("source", list(SOURCES))
def test_each_source_s_fetch_and_update_launch_today_s_jobs_on_its_nights(source, night):
    unit = SOURCES[source]
    launched = tuple(
        stage.job(unit) if stage.runs_when is None or stage.runs_when(unit, night) else None
        for stage in (
            LEGACY_SOURCE_STAGES["fetch"],
            LEGACY_SOURCE_STAGES["update_resolution_series"],
        )
    )

    assert launched == expected_source_jobs(source, night)


def test_the_update_needs_the_fetch():
    assert LEGACY_SOURCE_STAGES["fetch"].needs == []
    assert LEGACY_SOURCE_STAGES["update_resolution_series"].needs == ["fetch"]


def test_the_stages_that_run_once_launch_today_s_jobs_with_today_s_timeouts(monkeypatch):
    monkeypatch.setenv("FORECAST_SETS_BUCKET", "forecast-sets")
    monkeypatch.setenv("QUESTION_BANK_BUCKET", "question-bank")
    monkeypatch.setenv("PROCESSED_FORECAST_SETS_BUCKET", "processed-forecast-sets")

    assert {
        name: (stage.needs, stage.job(None), stage.runs_when)
        for name, stage in LEGACY_ONCE_STAGES.items()
    } == {
        "compress_forecast_sets": (
            [],
            LegacyJob("nightly-bucket-compression", HOUR, {"BUCKET_TO_COMPRESS": "forecast-sets"}),
            None,
        ),
        "tag_questions": (
            ["update_resolution_series"],
            LegacyJob("func-metadata-tag-questions", HOUR),
            None,
        ),
        "shared_metadata": (
            ["tag_questions"],
            LegacyJob("func-metadata-validate-questions", HOUR),
            None,
        ),
        "compress_question_bank": (
            ["shared_metadata"],
            LegacyJob(
                "nightly-bucket-compression", 2 * HOUR, {"BUCKET_TO_COMPRESS": "question-bank"}
            ),
            None,
        ),
        "compress_processed_forecast_sets": (
            [EVERY_BENCHMARK],
            LegacyJob(
                "nightly-bucket-compression",
                HOUR,
                {"BUCKET_TO_COMPRESS": "processed-forecast-sets"},
            ),
            None,
        ),
        "build_website": (
            [EVERY_BENCHMARK, "compress_forecast_sets", "compress_processed_forecast_sets"],
            LegacyJob("func-website", HOUR),
            None,
        ),
    }
