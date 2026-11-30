"""`ForecastingBenchmark`: the four configs and what is derived from them.

`mypy` checks this module from `make lint`, so the functions below are held to the plug-in
signatures of the config fields they fill.
"""

import json
from dataclasses import replace
from datetime import date, timedelta
from typing import Any

import pandas as pd
import pytest
from numpy.random import RandomState
from pandera.typing import DataFrame

from core import constants
from core.benchmark import (
    Benchmark,
    ForecasterConfig,
    ForecastLeaderboardSpec,
    ForecastScoringConfig,
    PublicationConfig,
    QuestionSamplingConfig,
)
from core.plugins import QuestionFilter
from core.protocols import Deps
from core.stage import Task
from core.types import (
    Audience,
    Candidates,
    Column,
    Forecast,
    Output,
    ProcessedForecastSet,
    QuestionSetFrame,
    QuestionSubset,
    QuestionType,
    SourceType,
    StepOutcome,
    Table,
    TaskOutcome,
    TaskStatus,
)
from main.registries import SOURCES
from pipeline.forecasting import ForecastingBenchmark, HumanSetNotSubsetError, StaleSources
from tests.factories import make_question_df, make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

BINARY, NUMERIC = QuestionType.BINARY, QuestionType.NUMERIC
MARKET, DATASET = SourceType.MARKET, SourceType.DATASET


def every_night(night: date) -> bool:
    return True


def no_questions(
    candidates: Candidates,
    cfg: QuestionSamplingConfig,
    meta: Table,
    random_state: RandomState | None,
    forecast_due_date: date,
) -> dict[Audience, DataFrame[QuestionSetFrame]]:
    return {
        Audience.LLM: DataFrame[QuestionSetFrame](),
        Audience.HUMAN: DataFrame[QuestionSetFrame](),
    }


def always_half(rows: Table) -> Forecast:
    return 0.5


def no_scores(forecasts: Table) -> Table:
    return forecasts.assign(score=0.0)


def unadjusted(scores: Table, source_type: SourceType) -> Table:
    return scores


def has_forecasts(forecast_set: ProcessedForecastSet) -> str | None:
    if forecast_set.forecasts is None or not forecast_set.forecasts.empty:
        return None
    return "No forecasts."


def forecasting_benchmark(
    shares: dict[tuple[str, QuestionType], float],
    published_outputs: set[Output] | None = None,
) -> ForecastingBenchmark:
    return ForecastingBenchmark(
        name="example",
        models=["model-run-01"],
        leaderboards=[
            ForecastLeaderboardSpec(
                "tournament",
                ranking_column="score",
                columns=[Column("score", "Score", ["score"])],
                forecast_set_filters=[has_forecasts],
                question_subset=QuestionSubset.ALL,
            )
        ],
        question_sampling=QuestionSamplingConfig(
            shares=shares,
            question_set_sizes={
                Audience.LLM: {MARKET: 250, DATASET: 250},
                Audience.HUMAN: {MARKET: 130, DATASET: 70},
            },
            freeze_window_days=10,
            market_value_bins=[],
            time_horizon_bins=[],
            category_weights={},
            unknown_bin_weight=0.0,
            sampler=no_questions,
        ),
        publication=PublicationConfig(
            published_outputs={Output.QUESTION_SETS}
            if published_outputs is None
            else published_outputs,
            is_publication_day=every_night,
        ),
        forecasters=ForecasterConfig(
            forecast_variants=["zero-shot"],
            dummy_forecasters={"Always 0.5": always_half},
        ),
        scoring=ForecastScoringConfig(
            scoring_rules=[no_scores],
            difficulty_adjustment=unadjusted,
            comparison_forecasters=[],
            human_baselines=[],
            n_bootstrap_replicates=1999,
        ),
    )


def test_required_question_types_lists_each_source_once_with_the_types_its_shares_name() -> None:
    benchmark = forecasting_benchmark(
        {
            ("kalshi", BINARY): 1.0,
            ("fred", BINARY): 0.5,
            ("fred", NUMERIC): 0.25,
            ("acled", NUMERIC): 0.25,
        }
    )

    assert benchmark.required_question_types() == {
        "kalshi": {BINARY},
        "fred": {BINARY, NUMERIC},
        "acled": {NUMERIC},
    }


def test_a_forecasting_benchmark_is_a_benchmark_the_orchestrator_can_read() -> None:
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0, ("fred", BINARY): 1.0})

    assert isinstance(benchmark, Benchmark)
    assert benchmark.name == "example"
    assert benchmark.models == ["model-run-01"]
    assert list(benchmark.pipeline) == [
        "create_question_set",
        "publish_question_set",
        "run_llm_forecasts",
        "run_baseline_forecasts",
        "resolve_forecasts",
        "compute_leaderboards",
    ]


NIGHT = date(2026, 10, 25)


def question_set_files(due: date, ids: list[str]) -> dict[str, bytes]:
    """Both files of a set due on a date, as the bucket stores them: raw UTF-8, indented."""
    rows = question_set_rows(ids).assign(question="Will the “Südmo – décor” index rise? ✓")
    return {
        f"{due}-{audience}.json": json.dumps(
            {
                "forecast_due_date": due.isoformat(),
                "question_set": f"{due}-{audience}.json",
                "questions": rows.to_dict(orient="records"),
            },
            indent=4,
            ensure_ascii=False,
        ).encode()
        for audience in ("llm", "human")
    }


def publish_tonight(
    benchmark: ForecastingBenchmark,
    stored: dict[str, bytes],
    repository: FakeDatasetsRepository | None = None,
    storage: FakeBenchmarkStorage | None = None,
) -> FakeDatasetsRepository:
    storage = FakeBenchmarkStorage() if storage is None else storage
    repository = FakeDatasetsRepository() if repository is None else repository
    storage.question_set_files.update(
        {("example", name): content for name, content in stored.items()}
    )
    task = Task(night=NIGHT, stage="example.publish_question_set", unit=benchmark, key=None)

    benchmark.publish_question_set(
        task,
        Deps(
            storage,
            repository,
            FakeNotifier(),
            FakeForecasterIdentities(),
            sources={},
            run_settings=make_run_settings(),
        ),
    )

    return repository


def test_publish_question_set_releases_the_llm_set_due_that_night_with_the_bytes_stored() -> None:
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0})
    tonight = question_set_files(NIGHT, ["q1", "q2"])
    storage = FakeBenchmarkStorage()

    repository = publish_tonight(
        benchmark,
        {
            **question_set_files(date(2026, 10, 11), ["q0"]),
            **tonight,
            **question_set_files(date(2026, 11, 8), ["q3"]),
        },
        storage=storage,
    )

    assert repository.question_sets == {("example", NIGHT): tonight["2026-10-25-llm.json"]}
    assert repository.latest_question_sets == {"example": NIGHT}
    assert storage.published_question_sets == {("example", NIGHT): tonight["2026-10-25-llm.json"]}
    assert storage.is_published("example", NIGHT)


@pytest.mark.parametrize(
    "failure",
    [RuntimeError("Cannot push"), SystemExit(1)],
    ids=["the push raises", "the push exits"],
)
def test_publish_question_set_marks_nothing_published_when_the_push_fails(
    failure: BaseException,
) -> None:
    """The set is staged as released only once the repository holds it."""
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0})
    storage, repository = FakeBenchmarkStorage(), FakeDatasetsRepository()
    repository.failure = failure

    with pytest.raises(type(failure)):
        publish_tonight(benchmark, question_set_files(NIGHT, ["q1"]), repository, storage)

    assert repository.question_sets == {}
    assert storage.published_question_sets == {}
    assert not storage.is_published("example", NIGHT)


def test_publish_question_set_releases_nothing_when_question_sets_are_not_published() -> None:
    """A benchmark that publishes no question sets may store none: the step reads nothing."""
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0}, published_outputs=set())
    storage = FakeBenchmarkStorage()

    repository = publish_tonight(benchmark, {}, storage=storage)

    assert repository.question_sets == {}
    assert storage.published_question_sets == {}


@pytest.mark.parametrize(
    "tonight, missing",
    [([], "2026-10-25-llm.json"), (["2026-10-25-llm.json"], "2026-10-25-human.json")],
    ids=["no set", "no human set"],
)
def test_publish_question_set_fails_naming_the_file_it_lacks(
    tonight: list[str], missing: str
) -> None:
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0})
    files = question_set_files(date(2026, 10, 11), ["q0"])
    files.update({name: question_set_files(NIGHT, ["q1"])[name] for name in tonight})
    storage, repository = FakeBenchmarkStorage(), FakeDatasetsRepository()

    with pytest.raises(FileNotFoundError, match=missing):
        publish_tonight(benchmark, files, repository, storage)

    assert repository.question_sets == {}
    assert storage.published_question_sets == {}


CURATION_NIGHT = date(2026, 10, 15)


def question_set_rows(ids: list[str]) -> pd.DataFrame:
    """Rows of a published question set, one per id."""
    return pd.DataFrame(
        [
            {
                "id": question_id,
                "source": "fred",
                "question": "Will the series be higher on the resolution date?",
                "resolution_criteria": "Resolves to the value at the source's page.",
                "background": "N/A",
                "market_info_open_datetime": "N/A",
                "market_info_close_datetime": "N/A",
                "market_info_resolution_criteria": "N/A",
                "url": "https://example.org/series",
                "freeze_datetime": "2026-10-15T00:00:00+00:00",
                "freeze_datetime_value": "4.1",
                "freeze_datetime_value_explanation": "The latest value of the series.",
                "source_intro": "The question comes from a data series.",
                "resolution_dates": ["2026-11-01", "2026-11-24"],
            }
            for question_id in ids
        ]
    )


class RecordingSampler:
    """A sampler that draws fixed sets and keeps what each call was given.

    Its LLM set is `q1` and `q2` and its human set `q2`, all from fred, unless it is given others.
    """

    def __init__(self, llm: pd.DataFrame | None = None, human: pd.DataFrame | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.llm = question_set_rows(["q1", "q2"]) if llm is None else llm
        self.human = question_set_rows(["q2"]) if human is None else human

    def __call__(
        self,
        candidates: Candidates,
        cfg: QuestionSamplingConfig,
        meta: Table,
        random_state: RandomState | None,
        forecast_due_date: date,
    ) -> dict[Audience, DataFrame[QuestionSetFrame]]:
        self.calls.append(
            {
                "candidates": candidates,
                "cfg": cfg,
                "meta": meta,
                "random_state": random_state,
                "forecast_due_date": forecast_due_date,
            }
        )
        return {
            Audience.LLM: DataFrame[QuestionSetFrame](self.llm),
            Audience.HUMAN: DataFrame[QuestionSetFrame](self.human),
        }


def create_tonight(
    storage: FakeBenchmarkStorage,
    filters: list[QuestionFilter] | None = None,
    sampler: RecordingSampler | None = None,
    random_seed: int | None = None,
) -> tuple[ForecastingBenchmark, RecordingSampler]:
    """Run `create_question_set` of a benchmark sampling kalshi and fred on the curation night."""
    sampler = RecordingSampler() if sampler is None else sampler
    benchmark = forecasting_benchmark({("kalshi", BINARY): 1.0, ("fred", BINARY): 1.0})
    benchmark = replace(
        benchmark,
        question_sampling=replace(
            benchmark.question_sampling, sampler=sampler, filters=filters or []
        ),
    )
    task = Task(night=CURATION_NIGHT, stage="example.create_question_set", unit=benchmark, key=None)

    benchmark.create_question_set(
        task,
        Deps(
            storage,
            FakeDatasetsRepository(),
            FakeNotifier(),
            FakeForecasterIdentities(),
            sources=SOURCES,
            run_settings=make_run_settings(random_seed=random_seed),
        ),
    )

    return benchmark, sampler


def bank_of_two_sources() -> FakeBenchmarkStorage:
    """A kalshi market that is eligible and one that is not; a fred bank with one question."""
    close = "2026-12-01T00:00:00+00:00"
    storage = FakeBenchmarkStorage()
    storage.questions = {
        "kalshi": make_question_df(
            [
                {
                    "id": "open",
                    "resolved": False,
                    "freeze_datetime_value": "0.4",
                    "market_info_close_datetime": close,
                },
                {"id": "closed", "freeze_datetime_value": "0.4", "resolved": True},
            ]
        ),
        "fred": make_question_df(
            [{"id": "GDP", "freeze_datetime_value": "1.5", "forecast_horizons": [7, 30, 90]}]
        ),
    }
    storage.shared_metadata = pd.DataFrame(
        [
            {"source": source, "id": question_id, "category": "Economics & Business"}
            | {"valid_question": True, "english": True}
            for source, question_id in [("kalshi", "open"), ("kalshi", "closed"), ("fred", "GDP")]
        ]
    )
    storage.current_through = {"kalshi": CURATION_NIGHT, "fred": CURATION_NIGHT}
    return storage


def test_create_question_set_stores_the_drawn_sets_due_the_freeze_window_after_the_night() -> None:
    storage = bank_of_two_sources()

    benchmark, _sampler = create_tonight(storage)

    due = CURATION_NIGHT + timedelta(days=benchmark.question_sampling.freeze_window_days)
    question_set = storage.read_question_set("example", due)
    assert question_set.forecast_due_date == date(2026, 10, 25)
    assert question_set.llm["id"].tolist() == ["q1", "q2"]
    assert question_set.human["id"].tolist() == ["q2"]
    assert storage.latest_question_sets == {
        ("example", Audience.LLM): due,
        ("example", Audience.HUMAN): due,
    }


def test_create_question_set_stores_nothing_when_the_human_set_holds_questions_the_llm_set_lacks() -> (
    None
):
    """A question is its source and its id: fred's `q1` is not kalshi's `q1`."""
    storage = bank_of_two_sources()
    human = pd.concat(
        [
            question_set_rows(["q2", "q3"]),
            question_set_rows(["q1"]).assign(source="kalshi"),
            question_set_rows(["q4", "q5", "q6", "q7", "q8"]),
        ],
        ignore_index=True,
    )

    with pytest.raises(HumanSetNotSubsetError) as not_subset:
        create_tonight(storage, sampler=RecordingSampler(human=human))

    assert str(not_subset.value) == (
        "The question set drawn on 2026-10-15 is not stored: 7 questions of the human set are not "
        "in the LLM set: fred q3, kalshi q1, fred q4, fred q5, fred q6 and 2 more."
    )
    assert storage.question_set_files == {}


def test_create_question_set_compares_a_combination_question_by_the_pair_of_its_ids() -> None:
    """A combination question whose id is the pair of its two ids, a tuple or the file's list."""
    storage = bank_of_two_sources()
    llm = question_set_rows(["q1", "q2"])
    llm["id"] = pd.Series(["q1", ("q1", "q2")], dtype=object)
    human = question_set_rows(["q1", "q2"])
    human["id"] = pd.Series([["q1", "q2"], ("q2", "q1")], dtype=object)

    with pytest.raises(HumanSetNotSubsetError) as not_subset:
        create_tonight(storage, sampler=RecordingSampler(llm=llm, human=human.iloc[[1]]))

    assert str(not_subset.value).endswith(
        "1 question of the human set is not in the LLM set: fred ('q2', 'q1')."
    )
    assert storage.question_set_files == {}

    create_tonight(storage, sampler=RecordingSampler(llm=llm, human=human.iloc[[0]]))

    question_set = storage.read_question_set("example", date(2026, 10, 25))
    assert question_set.human["id"].tolist() == [("q1", "q2")]


def test_create_question_set_samples_each_source_s_eligible_questions_by_source_type() -> None:
    benchmark, sampler = create_tonight(bank_of_two_sources())

    (call,) = sampler.calls
    candidates = call["candidates"]
    assert list(candidates) == [MARKET, DATASET]
    assert candidates[MARKET]["kalshi"]["id"].tolist() == ["open"]
    assert candidates[DATASET]["fred"]["id"].tolist() == ["GDP"]
    assert (candidates[DATASET]["fred"]["freeze_datetime"] == "2026-10-15T00:00:00+00:00").all()
    assert call["cfg"] is benchmark.question_sampling
    assert call["forecast_due_date"] == date(2026, 10, 25)
    assert type(call["forecast_due_date"]) is date
    assert call["random_state"] is None


# The columns the step adds to the candidates after the filters, and the ones it drops then.
ADDED_COLUMNS = ["source_intro", "resolution_criteria", "freeze_datetime"]
FILTERS_ONLY_COLUMNS = ["valid_question", "resolved", "market_info_resolution_datetime"]


def test_create_question_set_hands_the_sampler_the_question_set_s_columns() -> None:
    _benchmark, sampler = create_tonight(bank_of_two_sources())

    (call,) = sampler.calls
    kalshi = call["candidates"][MARKET]["kalshi"]
    assert kalshi[ADDED_COLUMNS].to_dict("records") == [
        {
            "source_intro": SOURCES["kalshi"].source_intro,
            "resolution_criteria": SOURCES["kalshi"].resolution_criteria.format(url="N/A"),
            "freeze_datetime": "2026-10-15T00:00:00+00:00",
        }
    ]
    for by_source in call["candidates"].values():
        for dfq in by_source.values():
            assert not set(FILTERS_ONLY_COLUMNS) & set(dfq.columns)


def bank_of_every_kind_of_ineligible_question() -> FakeBenchmarkStorage:
    """A kalshi and a fred bank, each with one eligible question and one of each ineligible kind.

    Ineligible: invalid, not validated yet, with no metadata row, with no freeze value, resolved,
    retired and nullified.
    """
    storage = bank_of_two_sources()
    rows: dict[str, list[dict]] = {}
    for source in ("kalshi", "fred"):
        retired = sorted(SOURCES[source].retired_question_ids)[0]
        nullified = sorted(SOURCES[source].get_nullified_ids())[0]
        eligible = storage.questions[source].iloc[0].to_dict()
        changes_by_id: list[tuple[str, dict[str, object]]] = [
            ("invalid", {}),
            ("not_validated", {}),
            ("no_metadata", {}),
            ("no_freeze_value", {"freeze_datetime_value": "N/A"}),
            ("resolved", {"resolved": True}),
            (retired, {}),
            (nullified, {}),
        ]
        rows[source] = [eligible] + [
            eligible | {"id": question_id} | changes for question_id, changes in changes_by_id
        ]
    storage.questions = {source: make_question_df(rows[source]) for source in rows}
    validity = {"invalid": False, "not_validated": ""}
    storage.shared_metadata = pd.DataFrame(
        [
            {"source": source, "id": row["id"], "category": "Economics & Business"}
            | {"valid_question": validity.get(row["id"], True), "english": True}
            for source in rows
            for row in rows[source]
            if row["id"] != "no_metadata"
        ]
    )
    return storage


def test_create_question_set_hands_a_benchmark_with_no_filters_only_eligible_questions() -> None:
    _benchmark, sampler = create_tonight(bank_of_every_kind_of_ineligible_question())

    (call,) = sampler.calls
    assert candidate_ids(call["candidates"]) == {"kalshi": ["open"], "fred": ["GDP"]}


def test_create_question_set_hands_a_benchmark_s_filters_the_valid_unresolved_questions() -> None:
    """With a freeze value, and the shared metadata's `category` and `english` beside each one.

    The sources are asked last: a retired and a nullified question are still there, and are
    dropped after the benchmark's filters.
    """
    calls: list[tuple[str, Candidates, Table, date]] = []

    _benchmark, sampler = create_tonight(
        bank_of_every_kind_of_ineligible_question(), filters=[RecordingFilter("none", calls)]
    )

    ((_drops, candidates, _meta, _due),) = calls
    retired_and_nullified = {
        source: [
            sorted(SOURCES[source].retired_question_ids)[0],
            sorted(SOURCES[source].get_nullified_ids())[0],
        ]
        for source in ("kalshi", "fred")
    }
    assert candidate_ids(candidates) == {
        "kalshi": ["open", *retired_and_nullified["kalshi"]],
        "fred": ["GDP", *retired_and_nullified["fred"]],
    }
    for by_source in candidates.values():
        for dfq in by_source.values():
            assert (dfq["category"] == "Economics & Business").all()
            assert dfq["english"].eq(True).all()
    (call,) = sampler.calls
    assert candidate_ids(call["candidates"]) == {"kalshi": ["open"], "fred": ["GDP"]}


def candidate_ids(candidates: Candidates) -> dict[str, list[str]]:
    return {
        source: dfq["id"].tolist()
        for by_source in candidates.values()
        for source, dfq in by_source.items()
    }


class RecordingFilter:
    """A filter that drops one source's questions and keeps what each call was given."""

    def __init__(self, drops: str, calls: list[tuple[str, Candidates, Table, date]]) -> None:
        self.drops = drops
        self.calls = calls
        self.returned: list[Candidates] = []

    def __call__(self, candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        self.calls.append((self.drops, candidates, meta, forecast_due_date))
        kept = {
            source_type: {
                source: dfq.iloc[0:0] if source == self.drops else dfq
                for source, dfq in by_source.items()
            }
            for source_type, by_source in candidates.items()
        }
        self.returned.append(kept)
        return kept


def test_create_question_set_filters_the_candidates_in_order_before_the_sampler_draws() -> None:
    """Each filter is given the one before's candidates; each, and the sampler, an empty table.

    Each filter is given the forecast due date too, as the sampler is.
    """
    storage = bank_of_two_sources()
    calls: list[tuple[str, Candidates, Table, date]] = []
    drop_fred, drop_kalshi = RecordingFilter("fred", calls), RecordingFilter("kalshi", calls)

    _benchmark, sampler = create_tonight(storage, filters=[drop_fred, drop_kalshi])

    assert [(drops, candidate_ids(candidates)) for drops, candidates, _meta, _due in calls] == [
        ("fred", {"kalshi": ["open"], "fred": ["GDP"]}),
        ("kalshi", {"kalshi": ["open"], "fred": []}),
    ]
    for *_given, forecast_due_date in calls:
        assert forecast_due_date == date(2026, 10, 25)
        assert type(forecast_due_date) is date
    (call,) = sampler.calls
    assert candidate_ids(call["candidates"]) == {"kalshi": [], "fred": []}
    (last,) = drop_kalshi.returned
    for source_type, by_source in last.items():
        for source, dfq in by_source.items():
            pd.testing.assert_frame_equal(
                call["candidates"][source_type][source].drop(columns=ADDED_COLUMNS),
                dfq.drop(columns=FILTERS_ONLY_COLUMNS),
            )
    for given in [filter_meta for _drops, _candidates, filter_meta, _due in calls] + [call["meta"]]:
        assert given.empty


def test_create_question_set_leaves_out_a_source_whose_bank_is_empty() -> None:
    """A source with questions none of which is eligible keeps its empty frame instead."""
    storage = bank_of_two_sources()
    storage.questions["kalshi"] = pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS)
    storage.questions["fred"]["resolved"] = True

    _benchmark, sampler = create_tonight(storage)

    (call,) = sampler.calls
    assert list(call["candidates"]) == [DATASET]
    assert call["candidates"][DATASET]["fred"].empty


def test_create_question_set_keeps_the_empty_frame_of_a_market_source_with_no_eligible_question():
    """The sampler is handed the source's empty frame, with the columns of its candidates."""
    _benchmark, eligible = create_tonight(bank_of_two_sources())
    storage = bank_of_two_sources()
    storage.questions["kalshi"] = storage.questions["kalshi"].iloc[[1]]  # resolved

    _benchmark, sampler = create_tonight(storage)

    (call,) = sampler.calls
    kalshi = call["candidates"][MARKET]["kalshi"]
    assert kalshi.empty
    assert list(kalshi.columns) == list(eligible.calls[0]["candidates"][MARKET]["kalshi"].columns)
    assert candidate_ids(call["candidates"])["fred"] == ["GDP"]


@pytest.mark.parametrize("seed", [7, 0])
def test_create_question_set_draws_from_one_generator_seeded_by_random_seed(seed: int) -> None:
    _benchmark, sampler = create_tonight(bank_of_two_sources(), random_seed=seed)

    (call,) = sampler.calls
    assert call["random_state"].randint(1_000_000) == RandomState(seed).randint(1_000_000)


@pytest.mark.parametrize(
    "current_through, message",
    [
        (
            {"kalshi": CURATION_NIGHT - timedelta(days=1), "fred": CURATION_NIGHT},
            "kalshi is current through 2026-10-14",
        ),
        ({"kalshi": CURATION_NIGHT}, "fred is current through no night"),
    ],
)
def test_create_question_set_draws_nothing_when_a_sampled_source_is_not_current(
    current_through: dict[str, date], message: str
) -> None:
    storage = FakeBenchmarkStorage()
    # No bank: a read of the candidates would fail on its own.
    storage.current_through = current_through

    with pytest.raises(StaleSources, match=f"No question set is drawn on 2026-10-15: {message}"):
        create_tonight(storage)

    assert storage.question_set_files == {}


def test_create_question_set_names_every_stale_source() -> None:
    storage = bank_of_two_sources()
    storage.current_through = {"fred": CURATION_NIGHT - timedelta(days=2)}

    with pytest.raises(StaleSources) as stale:
        create_tonight(storage)

    assert str(stale.value) == (
        "No question set is drawn on 2026-10-15: kalshi is current through no night; "
        "fred is current through 2026-10-13."
    )


def source_outcome(stage: str, statuses: dict[str, TaskStatus]) -> StepOutcome:
    """The night's outcome of a source stage, one task per source."""
    return StepOutcome(
        CURATION_NIGHT,
        stage,
        [
            TaskOutcome(name, None, status, f"https://logs/{name}")
            for name, status in statuses.items()
        ],
    )


@pytest.mark.parametrize("stage", ["fetch", "update_resolution_series"])
def test_create_question_set_draws_nothing_when_a_sampled_source_s_task_failed_tonight(
    stage: str,
) -> None:
    """An update can fail after it has written its question file: the file looks fresh."""
    storage = bank_of_two_sources()
    statuses = {
        "kalshi": TaskStatus.FAILED,
        "fred": TaskStatus.SUCCEEDED,
        "acled": TaskStatus.FAILED,
    }
    storage.write_step_outcome(source_outcome(stage, statuses))
    # No metadata: a read of the candidates would fail on its own.
    storage.shared_metadata = None

    with pytest.raises(StaleSources) as stale:
        create_tonight(storage)

    assert str(stale.value) == (
        f"No question set is drawn on 2026-10-15: kalshi's {stage} task failed tonight."
    )
    assert storage.question_set_files == {}


def test_create_question_set_draws_when_every_sampled_source_s_tasks_succeeded_tonight() -> None:
    storage = bank_of_two_sources()
    succeeded = {"kalshi": TaskStatus.SUCCEEDED, "fred": TaskStatus.SUCCEEDED}
    for stage in ("fetch", "update_resolution_series"):
        storage.write_step_outcome(source_outcome(stage, succeeded))
    # Another night's failure is not tonight's.
    storage.write_step_outcome(
        replace(
            source_outcome("fetch", {"kalshi": TaskStatus.FAILED}),
            night=CURATION_NIGHT - timedelta(days=1),
        )
    )

    _benchmark, sampler = create_tonight(storage)

    assert len(sampler.calls) == 1


def test_create_question_set_draws_on_a_thursday_from_acled_s_files_of_the_wednesday_before() -> (
    None
):
    storage = bank_of_two_sources()
    storage.questions["acled"] = pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS)
    storage.current_through["acled"] = CURATION_NIGHT - timedelta(days=1)
    assert CURATION_NIGHT.strftime("%A") == "Thursday"
    sampler = RecordingSampler()
    benchmark = forecasting_benchmark(
        {("kalshi", BINARY): 1.0, ("fred", BINARY): 0.5, ("acled", BINARY): 0.5}
    )
    benchmark = replace(
        benchmark, question_sampling=replace(benchmark.question_sampling, sampler=sampler)
    )
    task = Task(night=CURATION_NIGHT, stage="example.create_question_set", unit=benchmark, key=None)

    benchmark.create_question_set(
        task,
        Deps(
            storage,
            FakeDatasetsRepository(),
            FakeNotifier(),
            FakeForecasterIdentities(),
            sources=SOURCES,
            run_settings=make_run_settings(),
        ),
    )

    assert len(sampler.calls) == 1


def test_the_set_created_on_the_curation_night_is_published_on_its_due_date() -> None:
    """One storage across both steps, as a night and the publication day ten days on share it."""
    storage, repository = bank_of_two_sources(), FakeDatasetsRepository()
    benchmark, _sampler = create_tonight(storage)
    due = CURATION_NIGHT + timedelta(days=benchmark.question_sampling.freeze_window_days)
    task = Task(night=due, stage="example.publish_question_set", unit=benchmark, key=None)

    benchmark.publish_question_set(
        task,
        Deps(
            storage,
            repository,
            FakeNotifier(),
            FakeForecasterIdentities(),
            sources={},
            run_settings=make_run_settings(),
        ),
    )

    published = repository.question_sets[("example", due)]
    assert published == storage.question_set_files[("example", "2026-10-25-llm.json")]
    assert json.loads(published)["forecast_due_date"] == "2026-10-25"
    assert [question["id"] for question in json.loads(published)["questions"]] == ["q1", "q2"]
    assert repository.latest_question_sets == {"example": due}
    assert storage.is_published("example", due)
