"""The jobs launched on each night, against one rule written out here, not read from the code.

A night launches three compressions, the fetch and the update of every source scheduled that night,
the two metadata jobs, `binary`'s own metadata step, one resolve task per round, both leaderboards,
the website and the push. On
a curation day it also creates the question set, and on a publication day it publishes the set and
runs the LLM forecasts, one task per model run, and the baseline forecasts. A set is due every 14
days from 2024-07-21 and is created ten days before it is due; ACLED is fetched and updated on
Wednesdays only, and INFER and Manifold are updated and never fetched.

The orchestrator is held to the rule, every launch recorded and none made, over 120 consecutive
nights across a year's end, 2024-07-21 and a leap day, as the nightly manager it replaced was. It
launches today's source, metadata, compression and website jobs as the manager did, and each other
job as its step's definition, whose launches are mapped back to the manager's jobs here: the task
count, the definition's timeout and each task's key. `binary`'s own metadata step is the one launch
no job of today stands for, and stays its definition.
"""

from collections import Counter
from dataclasses import dataclass, replace
from datetime import date, timedelta

import pytest

from benchmarks.binary import binary
from core.protocols import Deps
from main import registries
from main.launcher import Launch
from main.legacy_stages import LEGACY_ONCE_STAGES, LEGACY_SOURCE_STAGES
from main.orchestrator import build_graph, run_night
from main.sizing import size_of
from pipeline.global_stages import CLOSING_STAGES
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLauncher,
    FakeNotifier,
)

FIRST_DUE_DATE = date(2024, 7, 21)
NIGHTS = [
    *(date(2026, 9, 20) + timedelta(days=n) for n in range(120)),
    FIRST_DUE_DATE,
    date(2028, 2, 29),
]
SOURCES = [
    "acled",
    "dbnomics",
    "fred",
    "infer",
    "kalshi",
    "manifold",
    "metaculus",
    "polymarket",
    "serpapi",
    "wikipedia",
    "yfinance",
]
NEVER_FETCHED = {"infer", "manifold"}
WEDNESDAY_ONLY = {"acled"}
ROUNDS = ["2026-08-30", "2026-09-13", "2026-09-27"]
BUCKETS = {
    "FORECAST_SETS_BUCKET": "forecast-sets",
    "QUESTION_BANK_BUCKET": "question-bank",
    "PROCESSED_FORECAST_SETS_BUCKET": "processed-forecast-sets",
}
HOUR = 3600

# The definition of `binary`'s own metadata step, which no job of today runs.
BENCHMARK_METADATA_JOB = "binary--build-benchmark-metadata"

SUMMARY = "<the question bank summary>"
CREATED = "Question set successfully created 😊"
SUCCEEDED = "Nightly update succeeded 😊"


@dataclass(frozen=True)
class Leaf:
    """One launch of a job that does the work: its name, task count, timeout and environment.

    `keys` names what each task of the LLM forecasts runs: the model runs, by task index.
    """

    job: str
    tasks: int
    timeout: int  # seconds
    env: frozenset[tuple[str, str]] = frozenset()
    keys: tuple[str, ...] = ()


def is_due(night: date) -> bool:
    """Whether a question set is due on the night: its publication day."""
    return (night - FIRST_DUE_DATE).days % 14 == 0


def is_curation_day(night: date) -> bool:
    """Whether a question set is created on the night, ten days before it is due."""
    return is_due(night + timedelta(days=10))


def expected(night: date) -> list[Leaf]:
    """Return the jobs the rule launches on a night."""
    leaves = [
        Leaf(
            "nightly-bucket-compression",
            1,
            HOUR,
            frozenset({("BUCKET_TO_COMPRESS", BUCKETS["FORECAST_SETS_BUCKET"])}),
        ),
        Leaf(
            "nightly-bucket-compression",
            1,
            2 * HOUR,
            frozenset({("BUCKET_TO_COMPRESS", BUCKETS["QUESTION_BANK_BUCKET"])}),
        ),
        Leaf(
            "nightly-bucket-compression",
            1,
            HOUR,
            frozenset({("BUCKET_TO_COMPRESS", BUCKETS["PROCESSED_FORECAST_SETS_BUCKET"])}),
        ),
        Leaf("func-metadata-tag-questions", 1, HOUR),
        Leaf("func-metadata-validate-questions", 1, HOUR),
        Leaf(BENCHMARK_METADATA_JOB, 1, 30 * 60),
        Leaf("func-resolve-forecasts", len(ROUNDS), 3 * HOUR),
        Leaf("func-leaderboard-tournament", 1, 6 * HOUR),
        Leaf("func-leaderboard-preliminary", 1, 6 * HOUR),
        Leaf("func-website", 1, HOUR),
        Leaf("func-push-datasets-to-git", 1, HOUR),
    ]
    for source in SOURCES:
        if source in WEDNESDAY_ONLY and night.weekday() != 2:
            continue
        if source not in NEVER_FETCHED:
            leaves.append(Leaf(f"func-data-{source}-fetch", 1, 3 * HOUR))
        leaves.append(Leaf(f"func-data-{source}-update-questions", 1, 3 * HOUR))
    if is_curation_day(night):
        leaves.append(Leaf("func-question-set-create", 1, HOUR))
    if is_due(night):
        leaves += [
            Leaf("func-question-set-publish", 1, HOUR),
            Leaf(
                "func-llm-forecaster-worker",
                len(binary.models),
                24 * HOUR,
                frozenset({("FORECAST_DUE_DATE", night.isoformat()), ("TEST_OR_PROD", "TEST")}),
                tuple(binary.models),
            ),
            Leaf("func-baseline-naive-and-dummy-forecasters", 1, 2 * HOUR),
        ]
    return leaves


def expected_posts(night: date) -> list[str]:
    """Return what a night without a failure posts, in order."""
    return [SUMMARY, *([CREATED] if is_curation_day(night) else []), SUCCEEDED]


@pytest.fixture()
def environment(monkeypatch):
    """Set the buckets and the run mode every job is launched with."""
    for name, bucket in BUCKETS.items():
        monkeypatch.setenv(name, bucket)
    monkeypatch.setenv("TEST_OR_PROD", "TEST")


def test_every_model_run_of_binary_is_an_active_one_so_each_gets_a_task():
    """The manager launched one task per active model run; the orchestrator one per key."""
    from utils.llm.model_runs import select_model_runs

    assert [run.model_run_key for run in select_model_runs(binary.models)] == binary.models


def test_the_span_holds_every_kind_of_night():
    assert sum(night.weekday() == 2 for night in NIGHTS) >= 17
    assert sum(is_curation_day(night) for night in NIGHTS) >= 8
    assert sum(is_due(night) for night in NIGHTS) >= 8
    assert {date(2026, 12, 31), date(2027, 1, 1), FIRST_DUE_DATE, date(2028, 2, 29)} <= set(NIGHTS)


# Today's job of each step the orchestrator launches from the image, which replaces it.
TODAY_S_JOB = {
    "binary.create_question_set": "func-question-set-create",
    "binary.publish_question_set": "func-question-set-publish",
    "binary.run_llm_forecasts": "func-llm-forecaster-worker",
    "binary.run_baseline_forecasts": "func-baseline-naive-and-dummy-forecasters",
    "binary.resolve_forecasts": "func-resolve-forecasts",
    "push_datasets": "func-push-datasets-to-git",
}


def seconds(timeout: str) -> int:
    """Return a definition's timeout, such as `3h`, in seconds."""
    return int(timeout[:-1]) * {"h": HOUR, "m": 60}[timeout[-1]]


def as_today_s(launch: Launch) -> list[Leaf]:
    """Return the jobs of today a launch of the orchestrator stands for.

    A launch of today's job is that job. A launch of a step's definition carries no timeout and
    the task's night, step, units and keys: it is today's job of the step with the definition's
    timeout, one leaderboard job per leaderboard, and the LLM forecasts' due date the night, their
    run mode the definition's, `TEST` for any build but production (`test_deploy.py`). A step
    no job of today runs stands for its own definition, with its timeout.
    """
    if "STAGE" not in launch.env:
        return [Leaf(launch.job, launch.task_count, launch.timeout, frozenset(launch.env.items()))]
    step = launch.env["STAGE"]
    assert launch.timeout is None
    assert launch.job == step.replace("_", "-").replace(".", "--")
    timeout = seconds(size_of(step).timeout)
    keys = launch.env["KEYS"].split(",")
    assert launch.env["UNITS"].split(",") == ["" if step == "push_datasets" else "binary"] * len(
        keys
    )
    if step == "binary.build_benchmark_metadata":
        return [Leaf(launch.job, launch.task_count, timeout)]
    if step == "binary.compute_leaderboards":
        return [Leaf(f"func-leaderboard-{key}", 1, timeout) for key in keys]
    if step == "binary.run_llm_forecasts":
        due = {("FORECAST_DUE_DATE", launch.env["NIGHT"]), ("TEST_OR_PROD", "TEST")}
        return [Leaf(TODAY_S_JOB[step], launch.task_count, timeout, frozenset(due), tuple(keys))]
    if step == "binary.resolve_forecasts":
        assert keys == ROUNDS
    return [Leaf(TODAY_S_JOB[step], launch.task_count, timeout)]


def run_orchestrator(night: date) -> tuple[list[Leaf], list[str]]:
    """Run the orchestrator on a night; return today's jobs its launches stand for, and its posts.

    Every execution ends at once with every task succeeded. The storage holds the rounds, and the
    question bank summary stands in for itself.
    """
    storage = FakeBenchmarkStorage()
    for round_name in ROUNDS:
        storage.forecast_files[f"{round_name}/{round_name}.ForecastBench.always-0.5.json"] = {}
    notifier = FakeNotifier()
    deps = Deps(
        storage,
        FakeDatasetsRepository(),
        notifier,
        FakeForecasterIdentities(),
        {},
        run_settings=make_run_settings(),
    )
    once = {
        **LEGACY_ONCE_STAGES,
        "shared_metadata": replace(LEGACY_ONCE_STAGES["shared_metadata"], report=lambda d: SUMMARY),
    }
    graph = build_graph(
        registries.BENCHMARKS, CLOSING_STAGES, LEGACY_SOURCE_STAGES, once, registries.SOURCES
    )
    launcher = FakeLauncher()

    assert run_night(night, graph, launcher, deps, sleep=lambda seconds: None)

    return [leaf for launch in launcher.launches for leaf in as_today_s(launch)], notifier.warnings


@pytest.mark.usefixtures("environment")
@pytest.mark.parametrize("night", NIGHTS, ids=str)
def test_the_orchestrator_launches_the_jobs_of_the_rule(night):
    leaves, posts = run_orchestrator(night)

    assert Counter(leaves) == Counter(expected(night))
    assert posts == expected_posts(night)
