"""A forecasting benchmark's steps: what each needs, when it runs, how it splits.

`mypy` checks this module from `make lint`, so the predicates and the splits are held to the units
they take.
"""

from dataclasses import replace
from datetime import date, timedelta

from benchmarks.binary import binary
from core.protocols import Deps
from core.stage import EVERY_BENCHMARK
from core.types import OnFailure
from pipeline.forecasting import ForecastingBenchmark, is_curation_window, is_publication_day
from pipeline.global_stages import CLOSING_STAGES, push_datasets
from pipeline.splits import leaderboards, models, rounds
from rules import cadences
from tests._harness.buckets import LocalBucket
from tests._resolve_round import EARLIER_ROUND, RECENT_ROUND, seed_round
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

FIRST_DUE_DATE = date(2024, 7, 21)
DAYS = [
    date(2019, 1, 1) + timedelta(days=n) for n in range((date(2041, 1, 1) - date(2019, 1, 1)).days)
]


def test_binary_publishes_every_14_days_from_the_first_due_date_and_on_no_other_night() -> None:
    published = [night for night in DAYS if is_publication_day(binary, night)]

    assert published == [night for night in DAYS if (night - FIRST_DUE_DATE).days % 14 == 0]


def test_binary_creates_its_set_ten_nights_before_each_due_date_and_on_no_other_night() -> None:
    created = [night for night in DAYS if is_curation_window(binary, night)]

    assert created == [
        night for night in DAYS if (night + timedelta(days=10) - FIRST_DUE_DATE).days % 14 == 0
    ]


def weekly_with_a_three_day_freeze() -> ForecastingBenchmark:
    """A benchmark due every Monday, whose set is created three days before."""
    return replace(
        binary,
        name="weekly",
        question_sampling=replace(binary.question_sampling, freeze_window_days=3),
        publication=replace(
            binary.publication, is_publication_day=cadences.every_n_days(7, date(2026, 11, 2))
        ),
    )


def test_a_benchmark_s_own_cadence_and_freeze_window_set_its_nights() -> None:
    benchmark = weekly_with_a_three_day_freeze()
    november = [date(2026, 11, 1) + timedelta(days=n) for n in range(30)]

    assert [night.day for night in november if is_publication_day(benchmark, night)] == [
        2,
        9,
        16,
        23,
        30,
    ]
    assert [night.day for night in november if is_curation_window(benchmark, night)] == [
        6,
        13,
        20,
        27,
    ]


def fake_deps(storage: FakeBenchmarkStorage | None = None) -> Deps:
    return Deps(
        benchmark_storage=FakeBenchmarkStorage() if storage is None else storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=FakeForecasterIdentities(),
        sources={},
        run_settings=make_run_settings(),
    )


# Each step of a forecasting benchmark, in order: what it needs, when it runs, how it splits, and
# what its failure means for the steps that need it.
STEPS = {
    "build_benchmark_metadata": (["shared_metadata"], None, None, OnFailure.BLOCK),
    "create_question_set": (
        ["build_benchmark_metadata", "update_resolution_series"],
        is_curation_window,
        None,
        OnFailure.BLOCK,
    ),
    "publish_question_set": ([], is_publication_day, None, OnFailure.BLOCK),
    "run_llm_forecasts": (["publish_question_set"], is_publication_day, models, OnFailure.CONTINUE),
    "run_baseline_forecasts": (
        ["publish_question_set"],
        is_publication_day,
        None,
        OnFailure.CONTINUE,
    ),
    "resolve_forecasts": (["update_resolution_series"], None, rounds, OnFailure.BLOCK),
    "compute_leaderboards": (["resolve_forecasts"], None, leaderboards, OnFailure.BLOCK),
}


def test_binary_runs_the_seven_forecasting_steps_each_on_its_schedule() -> None:
    pipeline = binary.pipeline

    assert list(pipeline) == list(STEPS)
    for name, (needs, runs_when, split, on_failure) in STEPS.items():
        stage = pipeline[name]
        assert (stage.needs, stage.runs_when, stage.split, stage.on_failure) == (
            needs,
            runs_when,
            split,
            on_failure,
        ), name


def test_each_step_runs_the_benchmark_s_own_method_of_its_name() -> None:
    benchmark = weekly_with_a_three_day_freeze()

    for name, stage in benchmark.pipeline.items():
        # A bound method equals another only when both are bound to the same object.
        assert stage.run == getattr(benchmark, name)


def test_a_step_needs_only_steps_of_its_own_pipeline_or_the_two_source_stages_phase_1_has() -> None:
    for name, stage in binary.pipeline.items():
        assert set(stage.needs) <= set(binary.pipeline) | {
            "shared_metadata",
            "update_resolution_series",
        }, name


def test_the_llm_forecasts_run_one_task_per_model_run_in_the_benchmark_s_order() -> None:
    assert models(binary, fake_deps()) == binary.models


def test_the_leaderboards_run_one_task_per_leaderboard_in_the_benchmark_s_order() -> None:
    assert leaderboards(binary, fake_deps()) == ["tournament", "preliminary"]


def test_resolve_runs_one_task_per_round_the_nightly_worker_counts(
    local_bucket: LocalBucket,
) -> None:
    """Every dated folder of the forecast sets bucket, the young round included, sorted."""
    from adapters.gcs_storage import GcsStorage, get_valid_forecast_files_and_dates

    seed_round(local_bucket)
    deps = replace(fake_deps(), benchmark_storage=GcsStorage(local_dir="/tmp"))

    keys = rounds(binary, deps)

    listed = get_valid_forecast_files_and_dates(
        bucket=local_bucket.bucket_names["FORECAST_SETS_BUCKET"]
    )
    assert isinstance(listed, tuple)
    assert keys == listed[1]
    assert keys == [EARLIER_ROUND, "2025-03-02", RECENT_ROUND]


def test_a_folder_that_holds_only_a_test_run_s_files_is_no_round() -> None:
    storage = FakeBenchmarkStorage()
    storage.forecast_files = {
        "2026-05-10/2026-05-10.OrgA.model.json": {},
        "2026-05-24/TEST.2026-05-24.OrgA.model.json": {},
    }

    assert rounds(binary, fake_deps(storage)) == ["2026-05-10"]


def test_the_push_closes_the_night_once_after_every_benchmark_s_steps() -> None:
    (name,) = CLOSING_STAGES
    stage = CLOSING_STAGES[name]

    assert name == "push_datasets"
    assert (stage.run, stage.needs, stage.runs_when, stage.split) == (
        push_datasets,
        [EVERY_BENCHMARK],
        None,
        None,
    )
