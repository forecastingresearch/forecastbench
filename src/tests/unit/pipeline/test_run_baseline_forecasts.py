"""`ForecastingBenchmark.run_baseline_forecasts` on the fakes.

The question set due 2026-05-10 holds market questions of two market sources, one a combination
question in the old format, dataset questions of two dataset sources with one and with several
resolution dates, and a question of a source that is neither.
"""

import dataclasses
import logging
from datetime import date

import numpy as np
import pytest

from benchmarks.binary import binary
from core.protocols import Deps
from core.stage import Task
from core.types import SourceType
from pipeline.forecasting import ForecastingBenchmark
from rules.dummy_forecasters import always, imputed, random
from tests.factories import make_question_set_file, make_question_set_row, make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

DUE = "2026-05-10"
NIGHT = date(2026, 5, 10)
TASK = Task(night=NIGHT, stage="binary.run_baseline_forecasts", unit=binary, key=None)
SOURCE_TYPES = {
    "fred": SourceType.DATASET,
    "acled": SourceType.DATASET,
    "kalshi": SourceType.MARKET,
    "metaculus": SourceType.MARKET,
}
FILES = [
    f"{DUE}/{DUE}.ForecastBench.always-0.5.json",
    f"{DUE}/{DUE}.ForecastBench.always-1.json",
    f"{DUE}/{DUE}.ForecastBench.always-0.json",
    f"{DUE}/{DUE}.ForecastBench.random-uniform.json",
    f"{DUE}/{DUE}.ForecastBench.imputed-forecaster.json",
]


def question(qid: object, source: str, resolution_dates: object) -> dict:
    return make_question_set_row(qid, source, resolution_dates)


QUESTIONS = [
    question("f1", "fred", ["2026-06-09", "2026-05-17"]),
    question("k1", "kalshi", "N/A"),
    question("a1", "acled", ["2026-05-17"]),
    question("m1", "metaculus", "N/A"),
    question("x1", "other", ["2026-05-17"]),
    question(["m1", "m2"], "metaculus", "N/A"),
    question("f2", "fred", ["2026-05-17"]),
]

# Ordered by source and resolution date, then fred's rows and acled's moved to the end in the
# order of the source types: a source that is neither stays with the markets.
ROWS = [
    ("k1", "kalshi", None),
    ("m1", "metaculus", None),
    (["m1", "m2"], "metaculus", None),
    ("x1", "other", "2026-05-17"),
    ("f1", "fred", "2026-05-17"),
    ("f2", "fred", "2026-05-17"),
    ("f1", "fred", "2026-06-09"),
    ("a1", "acled", "2026-05-17"),
]


def run(
    questions: list[dict] = QUESTIONS,
    benchmark: ForecastingBenchmark = binary,
    source_types: dict[str, SourceType] = SOURCE_TYPES,
    storage: FakeBenchmarkStorage | None = None,
    published: date | None = NIGHT,
    **declared: str,
) -> FakeBenchmarkStorage:
    storage = FakeBenchmarkStorage() if storage is None else storage
    for audience in ("llm", "human"):
        storage.question_set_files[("binary", f"{DUE}-{audience}.json")] = make_question_set_file(
            DUE, audience, questions, **declared
        )
    if published is not None:
        # Released on that due date, as `publish_question_set` stages a set.
        storage.published_question_sets[("binary", published)] = storage.question_set_files[
            ("binary", f"{DUE}-llm.json")
        ]
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        source_types=source_types,
        run_settings=make_run_settings(),
    )
    benchmark.run_baseline_forecasts(TASK, deps)
    return storage


def rows_of(forecast_file: dict) -> list[tuple]:
    return [(r["id"], r["source"], r["resolution_date"]) for r in forecast_file["forecasts"]]


def test_one_file_per_dummy_forecaster_in_the_order_the_benchmark_names_them():
    storage = run()

    assert list(storage.forecast_files) == FILES
    for filename, model in zip(FILES, binary.forecasters.dummy_forecasters):
        assert storage.forecast_files[filename] == {
            "organization": "ForecastBench",
            "model_organization": "ForecastBench",
            "question_set": f"{DUE}-llm.json",
            "forecast_due_date": DUE,
            "model": model,
            "forecasts": storage.forecast_files[filename]["forecasts"],
        }
        assert list(storage.forecast_files[filename]) == [
            "organization",
            "model_organization",
            "question_set",
            "forecast_due_date",
            "model",
            "forecasts",
        ]


def test_every_file_forecasts_one_row_per_market_question_and_per_other_resolution_date():
    storage = run()

    for filename in FILES:
        forecast_file = storage.forecast_files[filename]
        assert rows_of(forecast_file) == ROWS
        for row in forecast_file["forecasts"]:
            assert list(row) == ["id", "source", "forecast", "resolution_date", "reasoning"]
            assert row["reasoning"] == ""


def test_the_dataset_sources_come_last_in_the_order_of_the_source_types():
    storage = run(source_types=dict(reversed(SOURCE_TYPES.items())))

    assert rows_of(storage.forecast_files[FILES[0]]) == ROWS[:4] + [ROWS[7]] + ROWS[4:7]


def test_each_forecaster_fills_the_forecast_column_of_every_row():
    state = np.random.get_state()
    try:
        np.random.seed(5)
        storage = run()
    finally:
        np.random.set_state(state)

    forecasts = {
        filename: [row["forecast"] for row in storage.forecast_files[filename]["forecasts"]]
        for filename in FILES
    }
    n = len(ROWS)
    assert forecasts[FILES[0]] == [0.5] * n
    assert forecasts[FILES[1]] == [1.0] * n
    assert forecasts[FILES[2]] == [0.0] * n
    assert forecasts[FILES[3]] == np.random.RandomState(5).rand(n).tolist()
    assert forecasts[FILES[4]] == [None] * n


def test_a_benchmark_writes_the_dummy_forecasters_it_names_and_no_other():
    benchmark = dataclasses.replace(
        binary,
        forecasters=dataclasses.replace(
            binary.forecasters,
            dummy_forecasters={"Imputed Forecaster": imputed, "Always 0.25": always(0.25)},
        ),
    )

    storage = run(benchmark=benchmark)

    assert list(storage.forecast_files) == [
        f"{DUE}/{DUE}.ForecastBench.imputed-forecaster.json",
        f"{DUE}/{DUE}.ForecastBench.always-0.25.json",
    ]


def test_a_benchmark_with_no_dummy_forecaster_reads_logs_and_writes_nothing(caplog):
    benchmark = dataclasses.replace(
        binary, forecasters=dataclasses.replace(binary.forecasters, dummy_forecasters={})
    )
    storage = FakeBenchmarkStorage()
    storage.published_question_sets[("binary", NIGHT)] = b"{}"
    # No source types, and no set to read: the step must not need either.
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        run_settings=make_run_settings(),
    )

    with caplog.at_level(logging.INFO):
        benchmark.run_baseline_forecasts(TASK, deps)

    assert storage.forecast_files == {}
    assert caplog.records == []


def test_a_set_of_market_questions_only_has_no_resolution_date():
    storage = run(questions=[q for q in QUESTIONS if q["resolution_dates"] == "N/A"])

    assert rows_of(storage.forecast_files[FILES[0]]) == [r for r in ROWS if r[2] is None]


def test_the_step_logs_that_it_creates_the_dummy_forecasts(caplog):
    with caplog.at_level(logging.INFO):
        run()

    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        ("INFO", "Creating dummy forecasts.")
    ]


def test_a_set_published_and_missing_from_storage_fails_and_writes_nothing():
    storage = FakeBenchmarkStorage()
    storage.published_question_sets[("binary", NIGHT)] = b"{}"
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        source_types=SOURCE_TYPES,
        run_settings=make_run_settings(),
    )

    with pytest.raises(FileNotFoundError, match=f"{DUE}-llm.json"):
        binary.run_baseline_forecasts(TASK, deps)
    assert storage.forecast_files == {}


@pytest.mark.parametrize(
    "declared,read",
    [
        ({"question_set": "2026-05-03-llm.json"}, "2026-05-03-llm.json, due 2026-05-10"),
        ({"forecast_due_date": "2026-05-03"}, "2026-05-10-llm.json, due 2026-05-03"),
    ],
    ids=["another name", "another due date"],
)
def test_a_set_that_names_another_file_or_due_date_stops_the_step_before_any_file(declared, read):
    storage = FakeBenchmarkStorage()

    with pytest.raises(ValueError) as error:
        run(storage=storage, **declared)

    assert str(error.value) == f"Question set {DUE}-llm.json names itself {read}."
    assert storage.forecast_files == {}


def test_each_forecaster_is_called_once_with_every_row_of_the_set():
    calls = []

    def counted(rows):
        calls.append(len(rows))
        return random(rows)

    benchmark = dataclasses.replace(
        binary,
        forecasters=dataclasses.replace(
            binary.forecasters, dummy_forecasters={"Random Uniform": counted}
        ),
    )

    run(benchmark=benchmark)

    assert calls == [len(ROWS)]


@pytest.mark.parametrize(
    "published", [None, date(2026, 4, 26)], ids=["not published", "another set published"]
)
def test_a_set_not_published_on_the_night_gets_no_baseline_forecast(caplog, published):
    """The set is stored and was not released on its due date: the step stops before anything."""
    notifier = FakeNotifier()
    storage = FakeBenchmarkStorage()
    for audience in ("llm", "human"):
        storage.question_set_files[("binary", f"{DUE}-{audience}.json")] = make_question_set_file(
            DUE, audience, QUESTIONS
        )
    if published is not None:
        storage.published_question_sets[("binary", published)] = b"{}"
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=notifier,
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        source_types=SOURCE_TYPES,
        run_settings=make_run_settings(),
    )

    with caplog.at_level(logging.INFO):
        binary.run_baseline_forecasts(TASK, deps)

    assert storage.forecast_files == {}
    assert notifier.warnings == []
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        (
            "WARNING",
            "The binary question set due 2026-05-10 was not published; no baseline forecasts "
            "are made.",
        )
    ]


def test_a_set_not_published_is_not_read():
    """Without its files in storage, a read would fail; the step returns before one."""
    storage = FakeBenchmarkStorage()
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        source_types=SOURCE_TYPES,
        run_settings=make_run_settings(),
    )

    binary.run_baseline_forecasts(TASK, deps)

    assert storage.forecast_files == {}
