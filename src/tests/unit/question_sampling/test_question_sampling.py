"""End-to-end tests of question set creation: filtering, allocation, sampling and output shape.

Each test runs `binary`'s `create_question_set` step on the in-memory storage, with the sizes and
the shares of the sources it samples set by the test.
"""

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from benchmarks.binary import binary
from core import constants
from core.protocols import Deps
from core.stage import Task
from core.types import (
    Audience,
    MetadataFrame,
    QuestionSet,
    QuestionSetFrame,
    QuestionType,
    SourceType,
)
from main.registries import SOURCES
from pipeline._candidates import (
    add_question_set_columns,
    draw_filters,
    join_shared_metadata,
)
from rules.samplers import stratified
from sources import SOURCE_METADATA
from tests.factories import make_question_df, make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

META_COLUMNS = list(MetadataFrame.to_schema().columns)

# tz-aware UTC, like the question bank datetimes and the freeze datetime the step derives.
FREEZE_DATETIME = datetime(2026, 10, 3, tzinfo=timezone.utc)
FORECAST_DATETIME = FREEZE_DATETIME + timedelta(days=10)
CATEGORIES = ["Politics & Governance", "Economics & Business", "Science & Tech"]

# The key order of a published question. Pinned literally so that dropping or reordering a column
# of the question set files fails here rather than in the forecasters that read them.
PUBLISHED_QUESTION_KEYS = [
    "id",
    "source",
    "question",
    "resolution_criteria",
    "background",
    "market_info_open_datetime",
    "market_info_close_datetime",
    "market_info_resolution_criteria",
    "url",
    "freeze_datetime",
    "freeze_datetime_value",
    "freeze_datetime_value_explanation",
    "source_intro",
    "resolution_dates",
]


def _iso_after_due(days: int) -> str:
    return (FORECAST_DATETIME + timedelta(days=days)).isoformat()


def _market_questions(prefix: str, n: int = 10) -> pd.DataFrame:
    """Market questions spread over probabilities and close dates well inside the sampling window."""
    rows = [
        {
            "id": f"{prefix}{i}",
            "question": f"{prefix} question {i}?",
            "url": f"https://example.com/{prefix}{i}",
            "freeze_datetime_value": str(0.15 + 0.08 * i),
            "market_info_close_datetime": _iso_after_due(20 + 15 * i),
        }
        for i in range(n)
    ]
    return make_question_df(rows)


def _dataset_questions(prefix: str, n: int = 10) -> pd.DataFrame:
    rows = [
        {
            "id": f"{prefix}{i}",
            "question": f"Will there be more {prefix} {i}?",
            "url": f"https://example.com/{prefix}{i}",
            "freeze_datetime_value": str(10 + i),
            "forecast_horizons": list(constants.FORECAST_HORIZONS_IN_DAYS),
        }
        for i in range(n)
    ]
    return make_question_df(rows)


def _metadata(questions: dict[str, pd.DataFrame], invalid: set[str] = frozenset()) -> pd.DataFrame:
    rows = []
    for source, dfq in questions.items():
        for i, qid in enumerate(dfq["id"]):
            rows.append(
                {
                    "source": source,
                    "id": qid,
                    "category": CATEGORIES[i % len(CATEGORIES)],
                    "valid_question": qid not in invalid,
                    "english": True,
                }
            )
    return pd.DataFrame(rows, columns=META_COLUMNS)


def _benchmark(names, llm=(6, 4), human=(2, 2)):
    """`binary`, sampling only the named sources, with its shares, and the given set sizes."""
    shares = {
        (name, QuestionType.BINARY): binary.question_sampling.shares[(name, QuestionType.BINARY)]
        for name in names
    }
    sizes = {
        audience: {SourceType.MARKET: market, SourceType.DATASET: dataset}
        for audience, (market, dataset) in ((Audience.LLM, llm), (Audience.HUMAN, human))
    }
    sampling = replace(binary.question_sampling, shares=shares, question_set_sizes=sizes)
    return replace(binary, question_sampling=sampling)


@pytest.fixture(autouse=True)
def acled_hash_mapping(monkeypatch):
    """ACLED reads each question's template from its hash mapping, so map the ids the tests mint."""
    mapping = {
        f"acled{i}": {
            "key": "last30Days.gt.30DayAvgOverPast360Days",
            "event_type": "Battles",
            "country": "Yemen",
        }
        for i in range(100)
    }
    monkeypatch.setattr(SOURCES["acled"], "hash_mapping", mapping)


def _ids(questions: pd.DataFrame) -> set[tuple[str, str]]:
    return set(zip(questions["source"], questions["id"]))


@pytest.fixture()
def create():
    """Return a function that runs the step on a bank and returns the question set it stores."""

    def _create(questions, dfmeta, seed=0, llm=(6, 4), human=(2, 2)) -> QuestionSet:
        benchmark = _benchmark(questions, llm, human)
        storage = FakeBenchmarkStorage()
        storage.questions = dict(questions)
        storage.shared_metadata = dfmeta
        night = FREEZE_DATETIME.date()
        storage.current_through = dict.fromkeys(benchmark.required_question_types(), night)
        task = Task(night=night, stage="binary.create_question_set", unit=benchmark, key=None)
        benchmark.create_question_set(
            task,
            Deps(
                storage,
                FakeDatasetsRepository(),
                FakeNotifier(),
                FakeForecasterIdentities(),
                SOURCES,
                run_settings=make_run_settings(random_seed=seed),
            ),
        )
        return storage.read_question_set("binary", FORECAST_DATETIME.date())

    return _create


@pytest.fixture()
def bank():
    questions = {
        "polymarket": _market_questions("pm"),
        "kalshi": _market_questions("ks"),
        "fred": _dataset_questions("fred"),
        "acled": _dataset_questions("acled"),
    }
    return questions, _metadata(questions)


class TestQuestionSetShape:
    def test_llm_and_human_set_sizes_and_nesting(self, bank, create):
        questions, dfmeta = bank
        result = create(questions, dfmeta)

        llm, human = result.llm, result.human
        assert len(llm) == 10
        assert len(human) == 4
        assert _ids(human) <= _ids(llm)

        # Even allocation across the sources of each source type.
        llm_counts = llm["source"].value_counts()
        assert llm_counts.to_dict() == {"polymarket": 3, "kalshi": 3, "fred": 2, "acled": 2}

    def test_question_set_metadata_and_columns(self, bank, create):
        questions, dfmeta = bank
        result = create(questions, dfmeta)

        assert result.benchmark == "binary"
        assert result.forecast_due_date == date(2026, 10, 13)
        assert list(result.llm.columns) == PUBLISHED_QUESTION_KEYS
        assert list(result.human.columns) == PUBLISHED_QUESTION_KEYS
        for question in result.llm.to_dict(orient="records"):
            assert list(question) == PUBLISHED_QUESTION_KEYS
            assert question["freeze_datetime"] == FREEZE_DATETIME.isoformat()
            source = SOURCES[question["source"]]
            assert question["source_intro"] == source.source_intro
            assert question["resolution_criteria"] == source.resolution_criteria.format(
                url=question["url"]
            )

    def test_question_set_rows_are_a_question_set_frame(self, bank, create):
        questions, dfmeta = bank
        result = create(questions, dfmeta)

        assert list(QuestionSetFrame.to_schema().columns) == PUBLISHED_QUESTION_KEYS
        for questions in (result.llm, result.human):
            QuestionSetFrame.validate(questions)

    def test_resolution_dates_follow_the_forecast_horizons(self, bank, create):
        questions, dfmeta = bank
        result = create(questions, dfmeta)

        expected_dataset_dates = [
            (FORECAST_DATETIME + timedelta(days=h)).date().isoformat()
            for h in constants.FORECAST_HORIZONS_IN_DAYS
        ]
        for question in result.llm.to_dict(orient="records"):
            if question["source"] in ("fred", "acled"):
                assert question["resolution_dates"] == expected_dataset_dates
            else:
                assert question["resolution_dates"] == "N/A"

    def test_days_to_close_count_from_the_due_date_s_midnight_utc(self, create):
        """A market closing 8 days and 3 hours after the due date's midnight UTC is in the 8 to 25
        day bin, which binary samples, though its close, written at -05:00, is on the 7th day."""
        close = FORECAST_DATETIME + timedelta(days=8, hours=3)
        markets = _market_questions("pm").assign(
            market_info_close_datetime=close.astimezone(timezone(timedelta(hours=-5))).isoformat()
        )
        questions = {"polymarket": markets, "fred": _dataset_questions("fred")}

        result = create(questions, _metadata(questions))

        assert (result.llm["source"] == "polymarket").sum() == 6

    def test_same_seed_gives_the_same_question_sets(self, bank, create):
        questions, dfmeta = bank
        first, second = create(questions, dfmeta, seed=7), create(questions, dfmeta, seed=7)
        pd.testing.assert_frame_equal(first.llm, second.llm)
        pd.testing.assert_frame_equal(first.human, second.human)

    def test_an_int_seed_is_one_generator_for_the_whole_run(self, bank):
        """An int seed must behave like the equivalent generator: one sequence shared by every draw.

        Otherwise each source re-seeds from the int and draws the same row positions as every
        other source, in the LLM pass and in the human pass.
        """
        questions, dfmeta = bank
        cfg = _benchmark(questions).question_sampling

        def sample(random_state):
            due = FORECAST_DATETIME.date()
            candidates = join_shared_metadata(questions, dfmeta, SOURCES)
            for question_filter in draw_filters(cfg.filters, SOURCES):
                candidates = question_filter(candidates, pd.DataFrame(), due)
            candidates = add_question_set_columns(candidates, SOURCES, FREEZE_DATETIME)
            return stratified(candidates, cfg, pd.DataFrame(), random_state, due)

        by_int, by_generator = sample(0), sample(np.random.RandomState(0))
        for audience in Audience:
            pd.testing.assert_frame_equal(by_int[audience], by_generator[audience])


class TestEligibilityFilters:
    def test_ineligible_questions_are_never_sampled(self, bank, create):
        """The sampled set is exactly the eligible set, so a filter that stops working is caught.

        The request equals the number of eligible questions, so a question that leaked through a
        filter would be drawn and displace an eligible one. The ineligible market rows close
        inside a sampled time-horizon bin (the too-soon/too-late dates are carried by the
        resolution datetime) and each ineligible dataset row has a category of its own, so a leak
        is drawn whatever the seed instead of being hidden by a zero-weight bin or by chance.
        """
        questions, dfmeta = bank
        pm, fred = questions["polymarket"], questions["fred"]

        def market_row(question_id: str, **overrides) -> dict:
            return {
                "id": question_id,
                "resolved": False,
                "freeze_datetime_value": "0.5",
                "market_info_close_datetime": _iso_after_due(30),
                "market_info_resolution_datetime": "N/A",
                **overrides,
            }

        extra_market = make_question_df(
            [
                market_row("resolved", resolved=True),
                market_row("no_freeze", freeze_datetime_value="N/A"),
                market_row("too_soon", market_info_resolution_datetime=_iso_after_due(3)),
                market_row("too_late", market_info_resolution_datetime=_iso_after_due(400)),
                market_row("invalid"),
                market_row("not_english"),
                market_row("other_category"),
            ]
        )
        questions["polymarket"] = pd.concat([pm, extra_market], ignore_index=True)

        def dataset_row(question_id: str, **overrides) -> dict:
            return {
                "id": question_id,
                "freeze_datetime_value": "5.0",
                "forecast_horizons": [30],
                **overrides,
            }

        retired_id = sorted(SOURCE_METADATA["fred"]["retired_question_ids"])[0]
        extra_dataset = make_question_df(
            [
                dataset_row("AMERIBOR"),  # nullified in sources/_metadata.py
                dataset_row(retired_id),
                dataset_row("no_horizons", forecast_horizons=[]),
                dataset_row("no_freeze", freeze_datetime_value="N/A"),
            ]
        )
        questions["fred"] = pd.concat([fred, extra_dataset], ignore_index=True)

        dfmeta = _metadata(questions, invalid={"invalid"})
        dfmeta.loc[dfmeta["id"] == "not_english", "english"] = False
        dfmeta.loc[dfmeta["id"] == "other_category", "category"] = "Other"
        own_categories = [
            "Healthcare & Biology",
            "Environment & Energy",
            "Arts & Recreation",
            "Security & Defense",
        ]
        for question_id, category in zip(extra_dataset["id"], own_categories):
            is_row = (dfmeta["source"] == "fred") & (dfmeta["id"] == question_id)
            dfmeta.loc[is_row, "category"] = category

        result = create(questions, dfmeta, seed=0, llm=(20, 20), human=(2, 2))

        eligible = {
            (source, f"{prefix}{i}")
            for source, prefix in (
                ("polymarket", "pm"),
                ("kalshi", "ks"),
                ("fred", "fred"),
                ("acled", "acled"),
            )
            for i in range(10)
        }
        assert _ids(result.llm) == eligible

    def test_stale_forecast_horizons_are_not_asked(self, bank, create):
        """Horizons the benchmark no longer asks are dropped from the bank's lists; current ones stay."""
        questions, dfmeta = bank
        questions["fred"]["forecast_horizons"] = [[7, 30, 365, 1095, 1825, 3650]] * len(
            questions["fred"]
        )
        questions["acled"]["forecast_horizons"] = [[30, 365]] * len(questions["acled"])

        result = create(questions, dfmeta)

        def resolution_dates(horizons: list[int]) -> list[str]:
            return [
                (FORECAST_DATETIME + timedelta(days=h)).date().isoformat()
                for h in horizons
                if h in constants.FORECAST_HORIZONS_IN_DAYS
            ]

        by_source = {}
        for question in result.llm.to_dict(orient="records"):
            by_source.setdefault(question["source"], []).append(question["resolution_dates"])
        assert by_source["fred"] and by_source["acled"]
        assert all(dates == resolution_dates([7, 30, 365]) for dates in by_source["fred"])
        assert all(dates == resolution_dates([30, 365]) for dates in by_source["acled"])

    def test_source_without_questions_is_skipped(self, bank, create):
        questions, dfmeta = bank
        questions["fred"] = pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS)

        result = create(questions, dfmeta)

        assert set(result.llm["source"]) == {"polymarket", "kalshi", "acled"}
        assert len(result.llm) == 10
