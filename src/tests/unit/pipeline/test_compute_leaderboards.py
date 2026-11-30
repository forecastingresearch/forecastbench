"""`ForecastingBenchmark.compute_leaderboards` on the fakes.

The fake storage holds the processed forecast files of `tests._leaderboard_run`, the fake
identities know its forecasters as the model run registry does, and `binary` bootstraps few
replicates, seeded. Unless a test says otherwise, the night is a deployed one whose resolve
tasks all succeeded, as the stored outcome of `binary.resolve_forecasts` records. The step stages
the same files, byte for byte and in the same order, as the leaderboard jobs write on the same
files, which `tests/integration/test_leaderboard_files.py` pins.
"""

import dataclasses
import datetime
import hashlib
import json
import logging

import pytest
import termcolor

from adapters.llm_identities import LlmIdentities
from benchmarks.binary import binary
from core.protocols import Deps
from core.stage import Task
from core.types import Output, SourceType, StepOutcome, TaskOutcome, TaskStatus
from pipeline.forecasting import ForecastingBenchmark
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES
from tests._leaderboard_run import (
    DATASET_SOURCES,
    NIGHT,
    PASSING,
    filename,
    forecasters,
    processed_forecast_sets,
    questions,
)
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)
from tests.integration.test_leaderboard_files import (
    PRELIMINARY_FILES,
    REPLICATES,
    SEED,
    TOURNAMENT_FILES,
    left_out,
)

BENCHMARK = dataclasses.replace(
    binary,
    scoring=dataclasses.replace(binary.scoring, n_bootstrap_replicates=REPLICATES),
)
SKIPPED = (
    "*FORECAST FILE SKIPPED*\nProblem processing "
    "2026-02-01/2026-02-01.ForecastBench.always-0.5.json. Invalid JSON."
)
LEFT_OUT = left_out("2026-02-01")


def task(key: str | None) -> Task:
    return Task(night=NIGHT, stage="binary.compute_leaderboards", unit=BENCHMARK, key=key)


# The rounds of a night's resolve tasks; which rounds they are does not change what is scored.
ROUNDS = ["2026-01-04", "2026-02-01", "2026-03-01"]


def resolve_outcome(*statuses: TaskStatus) -> StepOutcome:
    """Return the night's outcome of `binary.resolve_forecasts`, one round per status."""
    return StepOutcome(
        night=NIGHT,
        step="binary.resolve_forecasts",
        tasks=[
            TaskOutcome("binary", round_name, status, f"https://logs/{n}")
            for n, (round_name, status) in enumerate(zip(ROUNDS, statuses, strict=True))
        ],
    )


ALL_RESOLVED = resolve_outcome(TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED, TaskStatus.SUCCEEDED)


def fake_deps(resolved: StepOutcome | None = ALL_RESOLVED, running_locally: bool = False) -> Deps:
    """Return `Deps` on the fakes, filled with the fixture's files and forecasters.

    The bootstrap is seeded with `SEED` and computed in this process.

    Args:
      resolved (StepOutcome | None): The stored outcome of the night's resolve; None stores none
      running_locally (bool): Whether the run is local
    """
    storage = FakeBenchmarkStorage()
    if resolved is not None:
        storage.write_step_outcome(resolved)
    for name, content in processed_forecast_sets():
        storage.processed_forecast_files[("binary", name)] = (
            content if isinstance(content, dict) else None
        )
    identities = FakeForecasterIdentities()
    registry = LlmIdentities()
    for forecaster in forecasters():
        identity = {
            "organization": forecaster["organization"],
            "model": forecaster["model"],
            "model_organization": forecaster["model_organization"],
            "model_run_key": forecaster["fields"].get("model_run_key"),
            "forecast_variant_key": forecaster["fields"].get("forecast_variant_key"),
        }
        key = identities.key(identity)
        identities.without_prompt_context[key] = (
            registry.is_forecastbench_llm_without_prompt_context(identity)
        )
        identities.identities[key] = registry.read_identity(identity)
        if identity["model_run_key"]:
            identities.release_dates[identity["model_run_key"]] = registry.read_release_date(
                identity["model_run_key"]
            )
    return Deps(
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
        notifier=FakeNotifier(),
        forecaster_identities=identities,
        sources={},
        source_types={
            **dict.fromkeys(DATASET_SOURCE_NAMES, SourceType.DATASET),
            **dict.fromkeys(MARKET_SOURCE_NAMES, SourceType.MARKET),
        },
        run_settings=make_run_settings(
            random_seed=SEED, running_locally=running_locally, num_cpus=1
        ),
    )


def staged(deps: Deps) -> list[tuple[str, str]]:
    """Each file the step staged, in the order first written, with its SHA-256."""
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
    files = deps.benchmark_storage.release_files
    paths = list(dict.fromkeys(path for _name, path in deps.benchmark_storage.release_writes))
    return [
        (path, hashlib.sha256(files[("binary", path)].encode("utf-8")).hexdigest())
        for path in paths
    ]


@pytest.mark.parametrize(
    "key, files",
    [("tournament", TOURNAMENT_FILES), ("preliminary", PRELIMINARY_FILES)],
)
def test_the_step_stages_the_files_the_job_writes_byte_for_byte_in_order(
    key: str, files: dict[str, str]
) -> None:
    deps = fake_deps()

    BENCHMARK.compute_leaderboards(task(key), deps)

    assert staged(deps) == list(files.items())
    assert isinstance(deps.notifier, FakeNotifier)
    assert deps.notifier.warnings == [SKIPPED, LEFT_OUT]


def without(withheld: Output) -> ForecastingBenchmark:
    """Return the benchmark, publishing every output it does but the one withheld."""
    publication = BENCHMARK.publication
    return dataclasses.replace(
        BENCHMARK,
        publication=dataclasses.replace(
            publication, published_outputs=publication.published_outputs - {withheld}
        ),
    )


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_a_benchmark_that_does_not_publish_leaderboards_stages_none_of_their_files(
    key: str,
) -> None:
    benchmark = without(Output.LEADERBOARDS)
    deps = fake_deps()

    benchmark.compute_leaderboards(
        Task(night=NIGHT, stage="binary.compute_leaderboards", unit=benchmark, key=key), deps
    )

    # Neither document nor CSV, and no question fixed effects or parity dates.
    assert staged(deps) == []
    assert isinstance(deps.notifier, FakeNotifier)
    assert deps.notifier.warnings == [SKIPPED, LEFT_OUT]


@pytest.mark.parametrize(
    "key, files",
    [("tournament", TOURNAMENT_FILES), ("preliminary", PRELIMINARY_FILES)],
)
def test_a_benchmark_that_publishes_leaderboards_without_resolution_sets_stages_them_all(
    key: str, files: dict[str, str]
) -> None:
    benchmark = without(Output.RESOLUTION_SETS)
    deps = fake_deps()

    benchmark.compute_leaderboards(
        Task(night=NIGHT, stage="binary.compute_leaderboards", unit=benchmark, key=key), deps
    )

    assert staged(deps) == list(files.items())


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_each_document_names_the_rounds_whose_resolution_failed_that_night(key: str) -> None:
    deps = fake_deps()
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
    outcome = resolve_outcome(TaskStatus.FAILED, TaskStatus.SUCCEEDED, TaskStatus.CANCELLED)
    deps.benchmark_storage.write_step_outcome(outcome)
    # Another night's failures, and another step's, are not this night's.
    deps.benchmark_storage.write_step_outcome(
        dataclasses.replace(outcome, night=NIGHT - datetime.timedelta(days=1))
    )

    BENCHMARK.compute_leaderboards(task(key), deps)

    files = deps.benchmark_storage.release_files
    document = json.loads(files[("binary", f"leaderboards/json/leaderboard_{key}.json")])
    assert document["failed_rounds"] == [ROUNDS[0], ROUNDS[2]]
    # The rest of the document, and every other file, is as on a night when no round failed.
    clean = fake_deps()
    BENCHMARK.compute_leaderboards(task(key), clean)
    assert isinstance(clean.benchmark_storage, FakeBenchmarkStorage)
    clean_files = clean.benchmark_storage.release_files
    clean_document = json.loads(
        clean_files[("binary", f"leaderboards/json/leaderboard_{key}.json")]
    )
    assert clean_document["computed_for"] == NIGHT.isoformat()
    assert clean_document["failed_rounds"] == []
    del document["failed_rounds"], clean_document["failed_rounds"]
    assert document == clean_document
    assert {path: text for path, text in files.items() if "json/leaderboard_" not in path[1]} == {
        path: text for path, text in clean_files.items() if "json/leaderboard_" not in path[1]
    }


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_a_deployed_night_without_the_outcome_of_resolve_fails_and_stages_nothing(key: str) -> None:
    # Another night's outcome is not this night's.
    deps = fake_deps(
        resolved=dataclasses.replace(ALL_RESOLVED, night=NIGHT - datetime.timedelta(1))
    )
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)

    with pytest.raises(ValueError) as raised:
        BENCHMARK.compute_leaderboards(task(key), deps)

    message = str(raised.value)
    for named in ("binary.compute_leaderboards", NIGHT.isoformat(), "binary.resolve_forecasts"):
        assert named in message
    assert deps.benchmark_storage.release_writes == []
    assert deps.benchmark_storage.release_files == {}
    assert isinstance(deps.notifier, FakeNotifier)
    assert deps.notifier.warnings == []


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_a_local_run_without_the_outcome_of_resolve_says_so_and_lists_no_failed_round(
    key: str, caplog: pytest.LogCaptureFixture
) -> None:
    deps = fake_deps(resolved=None, running_locally=True)
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)

    with caplog.at_level(logging.WARNING):
        BENCHMARK.compute_leaderboards(task(key), deps)

    told = [
        record
        for record in caplog.records
        if "binary.resolve_forecasts" in record.getMessage()
        and NIGHT.isoformat() in record.getMessage()
    ]
    assert [record.levelname for record in told] == ["WARNING"]
    files = deps.benchmark_storage.release_files
    document = json.loads(files[("binary", f"leaderboards/json/leaderboard_{key}.json")])
    assert document["failed_rounds"] == []
    # Every file is as on a local run of a night whose rounds all resolved.
    resolved = fake_deps(running_locally=True)
    BENCHMARK.compute_leaderboards(task(key), resolved)
    assert isinstance(resolved.benchmark_storage, FakeBenchmarkStorage)
    assert files == resolved.benchmark_storage.release_files


def test_a_local_run_bootstraps_five_replicates_whatever_the_benchmark_asks(
    caplog: pytest.LogCaptureFixture,
) -> None:
    deps = fake_deps(running_locally=True)

    with caplog.at_level(logging.INFO):
        BENCHMARK.compute_leaderboards(task("preliminary"), deps)

    assert "Generate 5 simulated leaderboards" in caplog.messages
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
    document = json.loads(
        deps.benchmark_storage.release_files[
            ("binary", "leaderboards/json/leaderboard_preliminary.json")
        ]
    )
    tooltips = [column["tooltip"] or "" for column in document["columns"]]
    assert sum("based on 5 simulations" in tooltip for tooltip in tooltips) == 2


@pytest.mark.parametrize("key", [None, "baseline"])
def test_a_leaderboard_the_benchmark_does_not_compute_fails_and_stages_nothing(
    key: str | None,
) -> None:
    deps = fake_deps()
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)

    with pytest.raises(ValueError, match="has no leaderboard"):
        BENCHMARK.compute_leaderboards(task(key), deps)

    assert deps.benchmark_storage.release_writes == []


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_a_round_without_its_always_0_5_file_is_left_out_and_a_person_told(key: str) -> None:
    deps = fake_deps()
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
    always_05 = f"{PASSING[1]}/{PASSING[1]}.ForecastBench.always-0.5.json"
    del deps.benchmark_storage.processed_forecast_files[("binary", always_05)]
    without_the_round = fake_deps()
    assert isinstance(without_the_round.benchmark_storage, FakeBenchmarkStorage)
    files = without_the_round.benchmark_storage.processed_forecast_files
    for name in [name for name in files if name[1].startswith(f"{PASSING[1]}/")]:
        del files[name]

    BENCHMARK.compute_leaderboards(task(key), deps)
    BENCHMARK.compute_leaderboards(task(key), without_the_round)

    assert staged(deps) == staged(without_the_round) != []
    assert isinstance(deps.notifier, FakeNotifier)
    assert deps.notifier.warnings == [SKIPPED, LEFT_OUT, left_out(PASSING[1])]


@pytest.mark.parametrize("key", ["tournament", "preliminary"])
def test_a_round_too_few_forecasters_estimate_the_difficulty_of_is_left_out_and_a_person_told(
    key: str,
) -> None:
    deps = fake_deps()
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
    # One LLM run and no human baseline: each dataset question of the round has one forecast its
    # difficulty is estimated from. The dummy forecasters and the external teams stay.
    for forecaster in forecasters():
        llm = forecaster["fields"].get("model_run_key") is not None
        human = forecaster["model"] in BENCHMARK.scoring.human_baselines
        if (llm and forecaster["model"] != "gpt-5-mini") or human:
            name = ("binary", f"{PASSING[1]}/{filename(forecaster, PASSING[1])}")
            deps.benchmark_storage.processed_forecast_files.pop(name, None)
    without_the_round = fake_deps()
    assert isinstance(without_the_round.benchmark_storage, FakeBenchmarkStorage)
    files = without_the_round.benchmark_storage.processed_forecast_files
    for name in [name for name in files if name[1].startswith(f"{PASSING[1]}/")]:
        del files[name]

    BENCHMARK.compute_leaderboards(task(key), deps)
    BENCHMARK.compute_leaderboards(task(key), without_the_round)

    assert staged(deps) == staged(without_the_round) != []
    n_dataset = len(
        {row["id"] for row in questions(PASSING[1]) if row["source"] in DATASET_SOURCES}
    )
    assert isinstance(deps.notifier, FakeNotifier)
    assert deps.notifier.warnings == [
        SKIPPED,
        LEFT_OUT,
        f"Leaderboard: too few forecasts to estimate the difficulty of {n_dataset} of the "
        f"{PASSING[1]} round's dataset questions. Dropping the round from evaluation.",
    ]


def test_the_rows_are_ranked_and_ordered_by_the_spec_s_ranking_column() -> None:
    tournament = next(spec for spec in BENCHMARK.leaderboards if spec.name == "tournament")
    by_market = dataclasses.replace(tournament, ranking_column="brier_index_market")
    benchmark = dataclasses.replace(BENCHMARK, leaderboards=[by_market])
    deps = fake_deps()
    assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)

    benchmark.compute_leaderboards(task("tournament"), deps)

    document = json.loads(
        deps.benchmark_storage.release_files[
            ("binary", "leaderboards/json/leaderboard_tournament.json")
        ]
    )
    ranking = [column["key"] for column in document["columns"] if column["ranking"]]
    assert ranking == ["brier_index_market"]
    rows = document["rows"]
    shown = [(round(row["brier_index_market"], 1), row["n_market"]) for row in rows]
    assert shown == sorted(shown, reverse=True)
    assert [row["rank"] for row in rows] == [
        1 + sum(other > score for other, _n in shown) for score, _n in shown
    ]
    # The Imputed Forecaster forecasts the markets well and the datasets at 0.5.
    assert rows[1]["model"] == "Imputed Forecaster"


def test_the_step_says_why_it_drops_a_round_and_a_forecast_set_from_its_own_logger(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FORCE_COLOR", "1")
    monkeypatch.delenv("NO_COLOR", raising=False)
    # termcolor decides once whether to colour; decide again with colour forced, and after.
    termcolor.can_colorize.cache_clear()
    try:
        with caplog.at_level(logging.INFO):
            BENCHMARK.compute_leaderboards(task("tournament"), fake_deps())
    finally:
        termcolor.can_colorize.cache_clear()

    dropped = [
        (record.name, record.levelname, record.getMessage())
        for record in caplog.records
        if "minimum required" in record.getMessage() or "imputed cutoff" in record.getMessage()
    ]
    assert dropped == [
        (
            "pipeline._leaderboard",
            "INFO",
            "Excluding forecast due date 2026-01-18: 40 resolved market_resolved questions "
            "(minimum required: 50).",
        ),
        (
            "pipeline._leaderboard",
            "WARNING",
            "\x1b[33mIgnoring Hunchfox hunch-2—imputed cutoff exceeded.\x1b[0m",
        ),
    ]
