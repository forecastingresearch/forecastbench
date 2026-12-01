"""The question sets the job draws with the benchmark's own values, a fixed bank and a fixed seed.

The other tests of question set creation pass sources, shares or sizes of their own. This one
runs the step through the worker with none, so the sampled sources, their shares, the set sizes, the
bins, the category weights and the market window all come from the benchmark, the seed comes from
`RANDOM_SEED`, and a change to any of them changes the drawn sets.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from core import constants
from helpers import question_curation
from main import registries, worker
from sources import MARKET_SOURCE_NAMES
from tests._golden import check_golden
from tests.factories import make_question_df

FREEZE_DATETIME = datetime(2026, 10, 3, tzinfo=timezone.utc)
FORECAST_DATETIME = FREEZE_DATETIME + timedelta(days=10)
QUESTIONS_PER_SOURCE = 600
# Days from the due date to the close: before the market window, across it, and past it.
CLOSE_IN_DAYS = [3, 10, 20, 40, 60, 80, 100, 150, 250, 364, 400]


def _market_questions(source: str) -> pd.DataFrame:
    """Markets over every crowd-forecast bin and every time to resolution, some outside the window."""
    return make_question_df(
        [
            {
                "id": f"{source}{i}",
                "question": f"{source} question {i}?",
                "url": f"https://example.com/{source}{i}",
                "freeze_datetime_value": str(round(0.005 + 0.99 * (i % 37) / 37, 4)),
                "market_info_close_datetime": (
                    FORECAST_DATETIME + timedelta(days=CLOSE_IN_DAYS[i % len(CLOSE_IN_DAYS)])
                ).isoformat(),
            }
            for i in range(QUESTIONS_PER_SOURCE)
        ]
    )


def _dataset_questions(source: str) -> pd.DataFrame:
    """Dataset questions, every fifth with a horizon list the benchmark no longer asks in full."""
    # yfinance samples its pair questions only, and a pair's id joins two tickers.
    id_format = "T{i}A_T{i}B" if source == "yfinance" else source + "{i}"
    return make_question_df(
        [
            {
                "id": id_format.format(i=i),
                "question": f"Will there be more {source} {i}?",
                "url": f"https://example.com/{source}{i}",
                "freeze_datetime_value": str(10 + i),
                "forecast_horizons": [7, 30, 1095] if i % 5 == 0 else [7, 30, 90, 180, 365],
                "resolution_criteria": f"Resolves on the value of {source} {i}.",
            }
            for i in range(QUESTIONS_PER_SOURCE)
        ]
    )


def _metadata(questions: dict[str, pd.DataFrame]) -> list[dict]:
    """Every category in turn, so the category weights and the `Other` filter both apply."""
    return [
        {
            "source": source,
            "id": question_id,
            "category": constants.QUESTION_CATEGORIES[i % len(constants.QUESTION_CATEGORIES)],
            "valid_question": i % 11 != 0,
            "english": i % 13 != 0,
        }
        for source, dfq in questions.items()
        for i, question_id in enumerate(dfq["id"])
    ]


@pytest.fixture()
def acled_hash_mapping(monkeypatch) -> dict:
    """ACLED reads each question's template from its hash mapping, so map the ids the test mints.

    The worker loads the mapping into the registered source. Patching the attribute first puts
    the source back as it was when the test ends.
    """
    monkeypatch.setattr(registries.SOURCES["acled"], "hash_mapping", {})
    return {
        f"acled{i}": {
            "key": "last30Days.gt.30DayAvgOverPast360Days",
            "event_type": "Battles",
            "country": "Yemen",
        }
        for i in range(QUESTIONS_PER_SOURCE)
    }


def _drawn(question_set: dict) -> pd.DataFrame:
    """One row per question with its place in the set, its bins' inputs and its horizons."""
    df = pd.DataFrame(question_set["questions"])
    df["position"] = range(len(df))
    df["resolution_dates"] = df["resolution_dates"].apply(
        lambda dates: dates if isinstance(dates, str) else "|".join(dates)
    )
    return df


def test_the_step_draws_the_same_sets_from_the_same_bank_and_seed(
    local_bucket, monkeypatch, acled_hash_mapping
):
    questions = {
        source: (
            _market_questions(source)
            if source in MARKET_SOURCE_NAMES
            else _dataset_questions(source)
        )
        for source in question_curation.FREEZE_QUESTION_SOURCES
    }
    for source, dfq in questions.items():
        local_bucket.seed_questions(source, dfq.to_dict("records"))
        local_bucket.seed_fetch(source, [])
    local_bucket.seed_metadata(_metadata(questions))
    local_bucket.seed_hash_mapping("acled", acled_hash_mapping)
    monkeypatch.delenv("RUNNING_LOCALLY", raising=False)  # so the step uploads to the bucket
    monkeypatch.setenv("RANDOM_SEED", "0")
    for name, value in {
        "NIGHT": FREEZE_DATETIME.date().isoformat(),
        "STAGE": "binary.create_question_set",
        "UNITS": "binary",
        "KEYS": "",
        "CLOUD_RUN_TASK_INDEX": "0",
    }.items():
        monkeypatch.setenv(name, value)

    worker.main()

    llm = _drawn(local_bucket.read_json("QUESTION_SETS_BUCKET", "2026-10-13-llm.json"))
    human = _drawn(local_bucket.read_json("QUESTION_SETS_BUCKET", "2026-10-13-human.json"))
    assert len(llm) == 500
    assert len(human) == 200
    cols = [
        "source",
        "id",
        "position",
        "freeze_datetime_value",
        "market_info_close_datetime",
        "resolution_dates",
    ]
    check_golden("question_set_default_llm", llm, key=["source", "id"], cols=cols, rtol=0)
    check_golden("question_set_default_human", human, key=["source", "id"], cols=cols, rtol=0)
