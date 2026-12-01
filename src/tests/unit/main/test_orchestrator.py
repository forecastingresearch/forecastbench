"""The nightly orchestrator: the graph it builds and the order, blocks and posts of a night.

Every night runs against `FakeLauncher`, which starts nothing, on the fake storage with three
rounds of forecast files, and posts to the fake notifier. The graph is `binary`'s pipeline, the
phase 1 global stages and the closing stages, on the registered sources.
"""

import dataclasses
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from adapters import slack
from benchmarks.binary import binary
from core.protocols import Deps
from core.stage import EVERY_BENCHMARK, Pipeline, Stage, Task
from core.types import OnFailure, StepOutcome, TaskOutcome, TaskStatus
from main import orchestrator, worker
from main.deploy import job_name
from main.legacy_stages import LEGACY_ONCE_STAGES, LEGACY_SOURCE_STAGES, LegacyJob, LegacyStage
from main.orchestrator import NIGHT_SUCCEEDED, ConfigError, build_graph, run_night
from main.registries import BENCHMARKS, SOURCES
from pipeline.global_stages import CLOSING_STAGES
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLauncher,
    FakeNotifier,
)

ORDINARY = date(2026, 10, 20)  # a Tuesday
WEDNESDAY = date(2026, 10, 21)
CURATION = date(2026, 10, 15)  # a Thursday
PUBLICATION = date(2026, 10, 25)  # a Sunday
ROUNDS = ["2026-08-30", "2026-09-13", "2026-09-27"]
SUMMARY = "<the question bank summary>"
CREATED = "Question set successfully created 😊"

FETCHED = ["dbnomics", "fred", "kalshi", "metaculus", "polymarket", "serpapi", "wikipedia"]
FETCHED += ["yfinance"]
UPDATED = sorted([*FETCHED, "infer", "manifold"])


@pytest.fixture(autouse=True)
def buckets(monkeypatch):
    monkeypatch.setenv("FORECAST_SETS_BUCKET", "forecast-sets")
    monkeypatch.setenv("QUESTION_BANK_BUCKET", "question-bank")
    monkeypatch.setenv("PROCESSED_FORECAST_SETS_BUCKET", "processed-forecast-sets")


def fake_deps(rounds: list[str] = ROUNDS) -> Deps:
    """Return `Deps` on the fakes: a storage with forecast files in each round, three by default."""
    storage = FakeBenchmarkStorage()
    for round_name in rounds:
        storage.forecast_files[f"{round_name}/{round_name}.ForecastBench.always-0.5.json"] = {}
    return Deps(
        storage,
        FakeDatasetsRepository(),
        FakeNotifier(),
        FakeForecasterIdentities(),
        {},
        run_settings=make_run_settings(),
    )


def graph(closing: Pipeline[None] = CLOSING_STAGES, **once_changes: LegacyStage[None]):
    """Return the night's graph, the summary standing in for the question bank's."""
    once = {
        **LEGACY_ONCE_STAGES,
        "shared_metadata": dataclasses.replace(
            LEGACY_ONCE_STAGES["shared_metadata"], report=lambda deps: SUMMARY
        ),
        **once_changes,
    }
    return build_graph(BENCHMARKS, closing, LEGACY_SOURCE_STAGES, once, SOURCES)


@dataclasses.dataclass
class Night:
    night: date
    launcher: FakeLauncher
    deps: Deps
    clean: bool

    @property
    def jobs(self) -> list[str]:
        return [launch.job for launch in self.launcher.launches]

    @property
    def posts(self) -> list[str]:
        assert isinstance(self.deps.notifier, FakeNotifier)
        return self.deps.notifier.warnings

    def outcome(self, step: str) -> StepOutcome | None:
        return self.deps.benchmark_storage.read_step_outcome(self.night, step)


def run(
    night: date,
    launcher: FakeLauncher | None = None,
    sleep=None,
    steps=None,
    deps: Deps | None = None,
) -> Night:
    launcher = launcher or FakeLauncher()
    deps = deps or fake_deps()

    def no_wait(seconds):
        launcher.release()

    clean = run_night(night, steps or graph(), launcher, deps, sleep=sleep or no_wait)
    return Night(night, launcher, deps, clean)


def jobs_by_wave(night: date) -> list[set[str]]:
    """Run a night whose executions end only when the loop waits; return the jobs of each wave."""
    launcher = FakeLauncher()
    launcher.hold = True
    waves: list[set[str]] = []
    seen = [0]

    def sleep(seconds):
        waves.append({launch.job for launch in launcher.launches[seen[0] :]})
        seen[0] = len(launcher.launches)
        launcher.release()

    run(night, launcher, sleep)
    waves.append({launch.job for launch in launcher.launches[seen[0] :]})
    return [wave for wave in waves if wave]


def fetches(sources: list[str]) -> set[str]:
    return {f"func-data-{source}-fetch" for source in sources}


def updates(sources: list[str]) -> set[str]:
    return {f"func-data-{source}-update-questions" for source in sources}


COMPRESSION = "nightly-bucket-compression"


@pytest.mark.parametrize(
    "night, waves",
    [
        (
            ORDINARY,
            [
                fetches(FETCHED) | {COMPRESSION},
                updates(UPDATED),
                {"binary--resolve-forecasts", "func-metadata-tag-questions"},
                {"binary--compute-leaderboards", "func-metadata-validate-questions"},
                {COMPRESSION, "push-datasets"},
                {"func-website"},
            ],
        ),
        (
            WEDNESDAY,
            [
                fetches([*FETCHED, "acled"]) | {COMPRESSION},
                updates([*UPDATED, "acled"]),
                {"binary--resolve-forecasts", "func-metadata-tag-questions"},
                {"binary--compute-leaderboards", "func-metadata-validate-questions"},
                {COMPRESSION, "push-datasets"},
                {"func-website"},
            ],
        ),
        (
            CURATION,
            [
                fetches(FETCHED) | {COMPRESSION},
                updates(UPDATED),
                {"binary--resolve-forecasts", "func-metadata-tag-questions"},
                {"binary--compute-leaderboards", "func-metadata-validate-questions"},
                {COMPRESSION, "binary--create-question-set"},
                {COMPRESSION, "push-datasets"},
                {"func-website"},
            ],
        ),
        (
            PUBLICATION,
            [
                fetches(FETCHED) | {COMPRESSION, "binary--publish-question-set"},
                updates(UPDATED) | {"binary--run-llm-forecasts", "binary--run-baseline-forecasts"},
                {"binary--resolve-forecasts", "func-metadata-tag-questions"},
                {"binary--compute-leaderboards", "func-metadata-validate-questions"},
                {COMPRESSION, "push-datasets"},
                {"func-website"},
            ],
        ),
    ],
    ids=["ordinary", "wednesday", "curation", "publication"],
)
def test_each_step_starts_when_the_steps_it_needs_have_ended_the_source_jobs_first(night, waves):
    assert jobs_by_wave(night) == waves


def test_a_step_that_does_not_run_tonight_starts_no_task_and_counts_as_ended():
    night = run(ORDINARY)

    assert not {"binary--create-question-set", "binary--publish-question-set"} & set(night.jobs)
    assert {"push-datasets", "func-website"} <= set(night.jobs)
    assert night.outcome("binary.create_question_set") == StepOutcome(
        ORDINARY, "binary.create_question_set", []
    )
    assert night.clean


def test_a_failed_publish_skips_both_forecast_steps_and_nothing_else():
    launcher = FakeLauncher()
    launcher.failing["binary--publish-question-set"] = {0}

    night = run(PUBLICATION, launcher)

    assert not {"binary--run-llm-forecasts", "binary--run-baseline-forecasts"} & set(night.jobs)
    assert any(
        post.startswith(f"binary.publish_question_set failed on {PUBLICATION}: 1 of 1 tasks")
        for post in night.posts
    )
    assert "binary.run_llm_forecasts skipped: a step it needs failed" in night.posts
    assert "binary.run_baseline_forecasts skipped: a step it needs failed" in night.posts
    assert {
        "binary--resolve-forecasts",
        "binary--compute-leaderboards",
        "push-datasets",
        "func-website",
    } <= set(night.jobs)
    assert not night.clean


def test_a_split_step_blocks_only_when_every_task_failed():
    some = FakeLauncher()
    some.failing["binary--resolve-forecasts"] = {1}
    every = FakeLauncher()
    every.failing["binary--resolve-forecasts"] = {0, 1, 2}

    some_failed, every_failed = run(ORDINARY, some), run(ORDINARY, every)

    assert "binary--compute-leaderboards" in some_failed.jobs
    assert "binary--compute-leaderboards" not in every_failed.jobs
    assert "binary.compute_leaderboards skipped: a step it needs failed" in every_failed.posts
    assert {"push-datasets", "func-website"} <= set(every_failed.jobs)


def test_the_outcome_of_a_step_names_each_task_and_the_rounds_that_failed():
    launcher = FakeLauncher()
    launcher.failing["binary--resolve-forecasts"] = {1}

    night = run(ORDINARY, launcher)

    (handle,) = [
        f"binary--resolve-forecasts#{n}"
        for n, launch in enumerate(night.launcher.launches)
        if launch.job == "binary--resolve-forecasts"
    ]
    outcome = night.outcome("binary.resolve_forecasts")
    assert outcome == StepOutcome(
        ORDINARY,
        "binary.resolve_forecasts",
        [
            TaskOutcome("binary", ROUNDS[0], TaskStatus.SUCCEEDED, f"https://logs/{handle}/0"),
            TaskOutcome("binary", ROUNDS[1], TaskStatus.FAILED, f"https://logs/{handle}/1"),
            TaskOutcome("binary", ROUNDS[2], TaskStatus.SUCCEEDED, f"https://logs/{handle}/2"),
        ],
    )
    assert outcome.failed_keys == [ROUNDS[1]]
    assert night.outcome("fetch") is not None
    assert [task.unit for task in night.outcome("fetch").tasks] == FETCHED


def test_the_forecast_steps_are_started_and_not_awaited_and_their_failures_block_nothing():
    launcher = FakeLauncher()
    launcher.hold = {"binary--run-llm-forecasts"}
    launcher.failing["binary--run-baseline-forecasts"] = {0}

    night = run(PUBLICATION, launcher)

    assert [launch.job for launch in launcher.launches if "forecasts" in launch.job] == [
        "binary--run-llm-forecasts",
        "binary--run-baseline-forecasts",
        "binary--resolve-forecasts",
    ]
    llm = night.jobs.index("binary--run-llm-forecasts")
    assert launcher.running() == [f"binary--run-llm-forecasts#{llm}"]
    assert night.outcome("binary.run_llm_forecasts") is None
    assert night.outcome("binary.run_baseline_forecasts") is None
    # The baseline task reports its own failure; the night is clean of what it awaited.
    assert night.clean
    assert night.posts[-1] == NIGHT_SUCCEEDED


def test_a_failed_global_stage_blocks_nothing():
    launcher = FakeLauncher()
    fetched = sorted(FETCHED)
    launcher.failing["func-data-kalshi-fetch"] = {0}

    night = run(CURATION, launcher)

    assert "func-data-kalshi-update-questions" in night.jobs
    assert {
        "binary--create-question-set",
        "binary--resolve-forecasts",
        "binary--compute-leaderboards",
        "push-datasets",
        "func-website",
    } <= set(night.jobs)
    assert [task.status for task in night.outcome("fetch").tasks] == [
        TaskStatus.FAILED if source == "kalshi" else TaskStatus.SUCCEEDED for source in fetched
    ]
    assert not night.clean


@pytest.mark.parametrize(
    "failing",
    ["binary--compute-leaderboards", "binary--create-question-set", "func-metadata-tag-questions"],
)
def test_the_closing_stages_run_whatever_failed(failing):
    launcher = FakeLauncher()
    launcher.failing[failing] = {0, 1}

    night = run(CURATION, launcher)

    assert {"push-datasets", "func-website"} <= set(night.jobs)
    assert night.jobs.count(COMPRESSION) == 3


@pytest.mark.parametrize("night", [ORDINARY, CURATION, PUBLICATION], ids=str)
def test_each_task_of_a_step_of_the_image_reads_the_task_the_orchestrator_meant(night):
    meant = {
        name: [task for planned in step.plan(night, fake_deps()) for task in planned.tasks]
        for name, step in graph().items()
        if step.benchmark is not None or name in CLOSING_STAGES
    }

    launched = run(night).launcher.launches

    for name, tasks in meant.items():
        launches = [launch for launch in launched if launch.job == job_name(name)]
        if not tasks:
            assert launches == []
            continue
        (launch,) = launches
        assert launch.task_count == len(tasks)
        for index, task in enumerate(tasks):
            read, _stage = worker.read_task({**launch.env, "CLOUD_RUN_TASK_INDEX": str(index)})
            assert read == task


def test_a_step_of_the_image_launches_the_job_deploy_names_for_it():
    launched = run(PUBLICATION).jobs

    assert {
        job_name(name) for name, step in graph().items() if step.benchmark or name in CLOSING_STAGES
    } - {"binary--create-question-set"} <= set(launched)


def test_a_launch_of_today_s_job_carries_its_timeout_and_environment_and_one_of_the_image_none():
    night = run(ORDINARY)

    by_job = {launch.job: launch for launch in night.launcher.launches}
    assert by_job["func-data-kalshi-fetch"].timeout == 3 * 3600
    assert by_job["func-data-kalshi-fetch"].env == {}
    assert by_job["func-metadata-tag-questions"].timeout == 3600
    compressions = [launch for launch in night.launcher.launches if launch.job == COMPRESSION]
    assert [(launch.env, launch.timeout) for launch in compressions] == [
        ({"BUCKET_TO_COMPRESS": "forecast-sets"}, 3600),
        ({"BUCKET_TO_COMPRESS": "question-bank"}, 2 * 3600),
        ({"BUCKET_TO_COMPRESS": "processed-forecast-sets"}, 3600),
    ]
    for launch in night.launcher.launches:
        if launch.job.startswith("binary--") or launch.job == "push-datasets":
            assert launch.timeout is None
            names = {"NIGHT", "STAGE", "UNITS", "KEYS"}
            assert names <= set(launch.env) <= names | {worker.ORCHESTRATOR_POSTS_FAILURES}


def test_a_launch_that_cannot_start_counts_as_a_failed_task_and_the_night_goes_on():
    launcher = FakeLauncher()
    launcher.cannot_start.add("binary--resolve-forecasts")

    night = run(ORDINARY, launcher)

    outcome = night.outcome("binary.resolve_forecasts")
    assert [task.status for task in outcome.tasks] == [TaskStatus.FAILED] * 3
    assert "binary.compute_leaderboards skipped: a step it needs failed" in night.posts
    assert {"push-datasets", "func-website"} <= set(night.jobs)
    assert (
        f"binary.resolve_forecasts failed on {ORDINARY}: 3 of 3 tasks ({', '.join(ROUNDS)}). "
        "Log: none"
    ) in night.posts


def test_a_step_with_failed_tasks_is_posted_once_naming_them_and_one_log():
    launcher = FakeLauncher()
    launcher.failing["binary--resolve-forecasts"] = {0, 2}

    night = run(ORDINARY, launcher)

    handle = f"binary--resolve-forecasts#{night.jobs.index('binary--resolve-forecasts')}"
    assert [post for post in night.posts if "resolve_forecasts" in post] == [
        f"binary.resolve_forecasts failed on {ORDINARY}: 2 of 3 tasks ({ROUNDS[0]}, "
        f"{ROUNDS[2]}). Log of {ROUNDS[0]}: https://logs/{handle}/0"
    ]


def test_the_post_of_a_failed_step_names_every_failed_task():
    rounds = [(date(2026, 3, 1) + timedelta(days=14 * n)).isoformat() for n in range(12)]
    launcher = FakeLauncher()
    launcher.failing["binary--resolve-forecasts"] = set(range(1, len(rounds)))

    night = run(ORDINARY, launcher, deps=fake_deps(rounds))

    handle = f"binary--resolve-forecasts#{night.jobs.index('binary--resolve-forecasts')}"
    assert [post for post in night.posts if "resolve_forecasts" in post] == [
        f"binary.resolve_forecasts failed on {ORDINARY}: {len(rounds) - 1} of {len(rounds)} "
        f"tasks ({', '.join(rounds[1:])}). Log of {rounds[1]}: https://logs/{handle}/1"
    ]


def test_the_tasks_of_a_closing_stage_with_a_split_leave_the_post_to_the_orchestrator():
    parts = Stage(lambda task, deps: None, needs=[EVERY_BENCHMARK], split=lambda unit, deps: ["a"])
    steps = graph(closing={**CLOSING_STAGES, "push_parts": parts})

    launches = {
        launch.env["STAGE"]: launch.env
        for launch in run(ORDINARY, steps=steps).launcher.launches
        if "STAGE" in launch.env
    }

    assert launches["push_parts"].get(worker.ORCHESTRATOR_POSTS_FAILURES) == "1"
    assert worker.ORCHESTRATOR_POSTS_FAILURES not in launches["push_datasets"]


def test_the_post_of_a_failed_step_links_the_log_of_the_first_failed_task_that_has_one():
    class FirstLogMissing(FakeLauncher):
        def results(self, execution):
            results = super().results(execution)
            if results is None or not execution.startswith("binary--resolve-forecasts"):
                return results
            return [dataclasses.replace(results[0], log_uri=""), *results[1:]]

    launcher = FirstLogMissing()
    launcher.failing["binary--resolve-forecasts"] = {0, 1}

    night = run(ORDINARY, launcher)

    handle = f"binary--resolve-forecasts#{night.jobs.index('binary--resolve-forecasts')}"
    assert [post for post in night.posts if "resolve_forecasts" in post] == [
        f"binary.resolve_forecasts failed on {ORDINARY}: 2 of 3 tasks ({ROUNDS[0]}, "
        f"{ROUNDS[1]}). Log of {ROUNDS[1]}: https://logs/{handle}/1"
    ]


def test_a_failed_task_posts_itself_unless_the_orchestrator_awaits_its_split_step(monkeypatch):
    """The orchestrator posts once for an awaited split step; every other task is posted by itself.

    A step without a split is posted by its task, and a detached step is not awaited, so nothing
    but its task reports it.
    """
    posted: list[str] = []
    monkeypatch.setattr(slack, "send_message", lambda message="": posted.append(message))

    def fails(task):
        raise RuntimeError("the step failed")

    monkeypatch.setattr(worker, "load_hash_mappings", fails)
    image = [
        launch
        for launch in run(PUBLICATION).launcher.launches
        if launch.job.startswith("binary--") or launch.job == "push-datasets"
    ]

    posts_itself = {}
    for launch in image:
        for name, value in {**launch.env, "CLOUD_RUN_TASK_INDEX": "0"}.items():
            monkeypatch.setenv(name, value)
        before = len(posted)
        with pytest.raises(RuntimeError):
            worker.main()
        posts_itself[launch.env["STAGE"]] = len(posted) - before
        monkeypatch.delenv(worker.ORCHESTRATOR_POSTS_FAILURES, raising=False)

    assert posts_itself == {
        "binary.publish_question_set": 1,
        "binary.run_llm_forecasts": 1,
        "binary.run_baseline_forecasts": 1,
        "binary.resolve_forecasts": 0,
        "binary.compute_leaderboards": 0,
        "push_datasets": 1,
    }


def test_a_night_posts_the_summary_and_on_a_curation_day_the_set_it_created_then_success():
    assert run(ORDINARY).posts == [SUMMARY, NIGHT_SUCCEEDED]
    assert run(CURATION).posts == [SUMMARY, CREATED, NIGHT_SUCCEEDED]
    assert run(PUBLICATION).posts == [SUMMARY, NIGHT_SUCCEEDED]


def test_the_summary_is_posted_whatever_the_metadata_did_and_a_failed_create_says_nothing_good():
    launcher = FakeLauncher()
    launcher.failing["func-metadata-validate-questions"] = {0}
    launcher.failing["binary--create-question-set"] = {0}

    night = run(CURATION, launcher)

    assert SUMMARY in night.posts
    assert CREATED not in night.posts
    assert NIGHT_SUCCEEDED not in night.posts
    assert not night.clean


def test_a_summary_that_cannot_be_made_is_posted_and_the_night_goes_on():
    def broken(deps):
        raise ValueError("no metadata file")

    steps = graph(
        shared_metadata=dataclasses.replace(LEGACY_ONCE_STAGES["shared_metadata"], report=broken)
    )

    night = run(ORDINARY, steps=steps)

    assert (
        f"The report of shared_metadata on {ORDINARY} could not be made: no metadata file"
        in night.posts
    )
    assert "func-website" in night.jobs


def test_the_night_is_not_clean_only_after_every_step_has_run():
    launcher = FakeLauncher()
    launcher.failing["func-data-kalshi-fetch"] = {0}

    night = run(ORDINARY, launcher)

    assert not night.clean
    assert night.jobs[-1] == "func-website"
    assert NIGHT_SUCCEEDED not in night.posts


def test_every_benchmark_stands_for_the_steps_the_night_awaits_not_the_forecast_steps():
    steps = graph()

    assert set(steps["push_datasets"].needs) == {
        "binary.create_question_set",
        "binary.publish_question_set",
        "binary.resolve_forecasts",
        "binary.compute_leaderboards",
    }
    assert steps["binary.run_llm_forecasts"].detached
    assert steps["binary.run_baseline_forecasts"].detached
    assert not any(step.detached for name, step in steps.items() if "forecasts" not in name)


def _stage(needs: list[str]) -> Stage[None]:
    return Stage(lambda task, deps: None, needs=needs)


@pytest.mark.parametrize(
    "closing, once, message",
    [
        ({"push": _stage(["nowhere"])}, {}, "push needs \\['nowhere'\\]"),
        (
            {"fetch": _stage([])},
            {},
            "Two global stages share a name",
        ),
        (
            {"a": _stage(["b"]), "b": _stage(["a"])},
            {},
            "make a cycle",
        ),
        (
            {},
            {"site": LegacyStage(needs=["site"], job=lambda unit: LegacyJob("site", 1))},
            "make a cycle",
        ),
    ],
)
def test_the_graph_refuses_an_unknown_need_a_name_taken_twice_and_a_cycle(closing, once, message):
    with pytest.raises(ConfigError, match=message):
        build_graph(
            BENCHMARKS, closing, LEGACY_SOURCE_STAGES, {**LEGACY_ONCE_STAGES, **once}, SOURCES
        )


def test_a_benchmark_step_that_needs_no_step_of_its_pipeline_or_the_graph_is_refused():
    class Broken(type(binary)):
        @property
        def pipeline(self):
            return {"resolve_forecasts": Stage(self.resolve_forecasts, needs=["nowhere"])}

    broken = Broken(
        **{field.name: getattr(binary, field.name) for field in dataclasses.fields(binary)}
    )

    with pytest.raises(ConfigError, match="binary.resolve_forecasts needs \\['nowhere'\\]"):
        build_graph(
            {"binary": broken}, CLOSING_STAGES, LEGACY_SOURCE_STAGES, LEGACY_ONCE_STAGES, SOURCES
        )


def test_a_block_stays_inside_its_benchmark():
    """A global stage that needs a blocked step still runs: only a need in its pipeline blocks."""
    steps = graph()

    assert steps["binary.compute_leaderboards"].own_needs == ["binary.resolve_forecasts"]
    assert steps["binary.create_question_set"].own_needs == []
    assert steps["push_datasets"].own_needs == []
    assert steps["binary.publish_question_set"].on_failure is OnFailure.BLOCK


@pytest.fixture()
def on_cloud_run(monkeypatch):
    """Run `main()` on the fake launcher and the fakes, recording the night it ran."""
    launcher = FakeLauncher()
    deps = fake_deps()
    ran: list[date] = []
    real_run_night = orchestrator.run_night

    def run_night_recorded(night, steps, used_launcher, used_deps, **kwargs):
        ran.append(night)
        return real_run_night(night, steps, used_launcher, used_deps, sleep=lambda s: None)

    monkeypatch.setattr(orchestrator, "CloudRunLauncher", lambda: launcher)
    monkeypatch.setattr(orchestrator, "deps_without_model_runs", lambda: deps)
    monkeypatch.setattr(orchestrator, "run_night", run_night_recorded)
    return launcher, deps, ran


def test_main_runs_the_night_named_or_the_clock_s(monkeypatch, on_cloud_run):
    launcher, deps, ran = on_cloud_run
    monkeypatch.setenv("NIGHT", ORDINARY.isoformat())
    orchestrator.main()
    monkeypatch.delenv("NIGHT")
    monkeypatch.setattr("core.dates.get_date_today", lambda: CURATION)
    orchestrator.main()

    assert ran == [ORDINARY, CURATION]


def test_main_fails_after_a_night_with_a_failed_task(monkeypatch, on_cloud_run):
    launcher, deps, ran = on_cloud_run
    launcher.failing["func-website"] = {0}
    monkeypatch.setenv("NIGHT", ORDINARY.isoformat())

    with pytest.raises(SystemExit) as stop:
        orchestrator.main()

    assert stop.value.code == 1
    assert "func-website" in [launch.job for launch in launcher.launches]


def test_main_posts_its_own_failure_and_fails(monkeypatch, on_cloud_run):
    launcher, deps, ran = on_cloud_run
    monkeypatch.setenv("NIGHT", ORDINARY.isoformat())

    def broken(*args, **kwargs):
        raise ConfigError("a cycle")

    monkeypatch.setattr(orchestrator, "build_graph", broken)

    with pytest.raises(ConfigError):
        orchestrator.main()

    assert deps.notifier.warnings == [
        f"The nightly orchestrator failed on the night of {ORDINARY}: ConfigError: a cycle"
    ]


def test_a_task_of_a_benchmark_step_is_one_of_its_own_unit():
    tasks = orchestrator.tasks_of(
        "binary.resolve_forecasts",
        binary.pipeline["resolve_forecasts"],
        binary,
        ORDINARY,
        fake_deps(),
    )

    assert tasks == [
        Task(ORDINARY, "binary.resolve_forecasts", binary, round_name) for round_name in ROUNDS
    ]


def test_every_benchmark_is_never_a_step_name():
    assert EVERY_BENCHMARK not in graph()


class UnreachableNotifier(FakeNotifier):
    """A notifier whose every post fails, after it records the message."""

    def warn(self, message: str) -> None:
        super().warn(message)
        raise ConnectionError("Slack is down")


def test_a_post_that_fails_is_logged_and_the_night_goes_on(caplog):
    launcher = FakeLauncher()
    launcher.failing["binary--resolve-forecasts"] = {1}
    deps = dataclasses.replace(fake_deps(), notifier=UnreachableNotifier())

    clean = run_night(ORDINARY, graph(), launcher, deps, sleep=lambda seconds: launcher.release())

    jobs = [launch.job for launch in launcher.launches]
    assert {"binary--compute-leaderboards", "push-datasets", "func-website"} <= set(jobs)
    assert not clean
    assert any("resolve_forecasts failed" in post for post in deps.notifier.warnings)
    assert "A post could not be sent." in caplog.messages


def test_main_posts_a_night_it_cannot_read_and_fails_with_its_error(monkeypatch, on_cloud_run):
    launcher, deps, ran = on_cloud_run
    monkeypatch.setenv("NIGHT", "the 22nd")

    with pytest.raises(ValueError, match="the 22nd"):
        orchestrator.main()

    assert ran == []
    (post,) = deps.notifier.warnings
    assert post.startswith("The nightly orchestrator failed on the night of the 22nd: ValueError:")


def test_main_posts_adapters_it_cannot_build_through_slack_and_fails_with_their_error(
    monkeypatch, on_cloud_run
):
    posted: list[str] = []

    def unbuildable():
        raise PermissionError("no secret")

    monkeypatch.setattr(orchestrator, "deps_without_model_runs", unbuildable)
    monkeypatch.setattr(orchestrator, "SlackNotifier", lambda: SimpleNamespace(warn=posted.append))
    monkeypatch.setenv("NIGHT", ORDINARY.isoformat())

    with pytest.raises(PermissionError, match="no secret"):
        orchestrator.main()

    assert posted == [
        f"The nightly orchestrator failed on the night of {ORDINARY}: PermissionError: no secret"
    ]


def test_main_raises_its_own_error_when_its_post_fails(monkeypatch, on_cloud_run):
    launcher, deps, ran = on_cloud_run
    unreachable = dataclasses.replace(deps, notifier=UnreachableNotifier())
    monkeypatch.setattr(orchestrator, "deps_without_model_runs", lambda: unreachable)
    monkeypatch.setenv("NIGHT", ORDINARY.isoformat())

    def broken(*args, **kwargs):
        raise ConfigError("a cycle")

    monkeypatch.setattr(orchestrator, "build_graph", broken)

    with pytest.raises(ConfigError, match="a cycle"):
        orchestrator.main()


def test_a_benchmark_step_named_as_a_global_stage_is_refused():
    """A need on that name would be ambiguous: the benchmark's own step, or the global stage."""

    class Shadowing(type(binary)):
        @property
        def pipeline(self):
            return {
                "fetch": Stage(self.resolve_forecasts, needs=[]),
                "resolve_forecasts": Stage(self.resolve_forecasts, needs=["fetch"]),
            }

    shadowing = Shadowing(
        **{field.name: getattr(binary, field.name) for field in dataclasses.fields(binary)}
    )

    with pytest.raises(ConfigError, match="binary.fetch takes the name of a global stage"):
        build_graph(
            {"binary": shadowing},
            CLOSING_STAGES,
            LEGACY_SOURCE_STAGES,
            LEGACY_ONCE_STAGES,
            SOURCES,
        )
