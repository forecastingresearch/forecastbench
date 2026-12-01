"""`CloudRunLauncher`: the request each launch sends, and how it reads each task's end.

The last cases run a night on it, as `run_night` reads it, through a failed read or a late one.

`main.cloud_run.run_job` and the Cloud Run clients are stubbed; no client is built.
"""

from datetime import date
from types import SimpleNamespace

import pytest
from google.cloud import run_v2

from core.protocols import Deps
from core.stage import Task
from core.types import TaskOutcome, TaskStatus
from main import cloud_run
from main import launcher as launcher_module
from main.launcher import CloudRunLauncher, Launch, TaskResult
from main.orchestrator import GraphStep, Planned, run_night
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

EXECUTION = "projects/p/locations/r/jobs/binary--resolve-forecasts/executions/x1"


class Operation:
    """A long-running operation of a job's run, done once the test says so."""

    def __init__(self) -> None:
        self.metadata: SimpleNamespace | None = SimpleNamespace(name=EXECUTION)
        self.finished = False
        self.failing_reads = 0  # how many reads of its status raise before one answers

    def done(self) -> bool:
        if self.failing_reads:
            self.failing_reads -= 1
            raise ConnectionError("the status could not be read")
        return self.finished


@pytest.fixture()
def cloud(monkeypatch):
    """Stub the run request and the clients; return what was sent and what Cloud Run reports."""
    state = SimpleNamespace(requests=[], operation=Operation(), execution=None, tasks=[], listed=[])

    def run_job(job_name, env_vars=None, task_count=1, timeout=3600):
        state.requests.append(
            {"job": job_name, "env": env_vars, "tasks": task_count, "timeout": timeout}
        )
        return state.operation

    class Executions:
        def get_execution(self, name):
            assert name == EXECUTION
            return state.execution

    class Tasks:
        def list_tasks(self, parent):
            state.listed.append(parent)
            return state.tasks

    monkeypatch.setattr(cloud_run, "run_job", run_job)
    monkeypatch.setattr(launcher_module.run_v2, "ExecutionsClient", Executions)
    monkeypatch.setattr(launcher_module.run_v2, "TasksClient", Tasks)
    return state


def task(index: int, state, reason=None, log_uri: str = "") -> run_v2.Task:
    condition = run_v2.Condition(type_="Completed", state=state)
    if reason is not None:
        condition.execution_reason = reason
    return run_v2.Task(index=index, conditions=[condition], log_uri=log_uri)


def test_a_launch_runs_the_job_with_its_task_count_environment_and_timeout(cloud):
    launcher = CloudRunLauncher()

    handle = launcher.start(
        Launch("binary--resolve-forecasts-new", 3, {"NIGHT": "2026-11-22", "KEYS": "a,b,c"}, None)
    )
    launcher.start(Launch("func-data-kalshi-fetch", 1, {}, 3 * 3600))

    assert isinstance(handle, str)
    assert cloud.requests == [
        {
            "job": "binary--resolve-forecasts-new",
            "env": {"NIGHT": "2026-11-22", "KEYS": "a,b,c"},
            "tasks": 3,
            "timeout": None,
        },
        # No environment overrides none, as the nightly worker launched today's jobs.
        {"job": "func-data-kalshi-fetch", "env": None, "tasks": 1, "timeout": 3 * 3600},
    ]


def test_a_running_execution_has_no_result(cloud):
    launcher = CloudRunLauncher()
    handle = launcher.start(Launch("binary--resolve-forecasts", 3, {}, None))

    assert launcher.results(handle) is None


def test_an_execution_whose_tasks_all_succeeded_gives_each_its_log(cloud):
    launcher = CloudRunLauncher()
    handle = launcher.start(Launch("binary--resolve-forecasts", 3, {}, None))
    cloud.operation.finished = True
    cloud.execution = run_v2.Execution(name=EXECUTION, succeeded_count=3, log_uri="https://log")

    assert launcher.results(handle) == [
        TaskResult(index, TaskStatus.SUCCEEDED, "https://log") for index in range(3)
    ]
    assert cloud.listed == []


def test_an_execution_with_a_failed_task_reads_each_task_by_its_index(cloud):
    launcher = CloudRunLauncher()
    handle = launcher.start(Launch("binary--resolve-forecasts", 4, {}, None))
    cloud.operation.finished = True
    cloud.execution = run_v2.Execution(name=EXECUTION, succeeded_count=1, failed_count=2)
    succeeded = run_v2.Condition.State.CONDITION_SUCCEEDED
    failed = run_v2.Condition.State.CONDITION_FAILED
    cloud.tasks = [
        task(2, failed, run_v2.Condition.ExecutionReason.CANCELLED, "https://log/2"),
        task(0, succeeded, log_uri="https://log/0"),
        task(1, failed, run_v2.Condition.ExecutionReason.NON_ZERO_EXIT_CODE, "https://log/1"),
    ]

    assert launcher.results(handle) == [
        TaskResult(0, TaskStatus.SUCCEEDED, "https://log/0"),
        TaskResult(1, TaskStatus.FAILED, "https://log/1"),
        TaskResult(2, TaskStatus.CANCELLED, "https://log/2"),
        # A task the execution never started failed.
        TaskResult(3, TaskStatus.FAILED, ""),
    ]
    assert cloud.listed == [EXECUTION]


def test_a_launch_that_cannot_start_raises(cloud, monkeypatch):
    def refused(**kwargs):
        raise PermissionError("the job does not exist")

    monkeypatch.setattr(cloud_run, "run_job", refused)

    with pytest.raises(PermissionError):
        CloudRunLauncher().start(Launch("binary--resolve-forecasts", 1, {}, None))


def night_of_one_step(launcher: CloudRunLauncher, on_wait) -> tuple[bool, FakeNotifier, list]:
    """Run a night of two steps on the launcher: `cloud`'s job, then a step of no task after it.

    `on_wait` is called each time the night waits, with the number of the wait.
    """
    waits = [0]

    def sleep(seconds):
        waits[0] += 1
        on_wait(waits[0])

    def first(night, deps):
        task = Task(night=night, stage="first", unit=None, key=None)
        return [Planned(Launch("binary--resolve-forecasts", 1, {}, None), [task])]

    graph = {
        "first": GraphStep([], [], None, None, False, first),
        "after": GraphStep(["first"], [], None, None, False, lambda night, deps: []),
    }
    storage, notifier = FakeBenchmarkStorage(), FakeNotifier()
    deps = Deps(
        storage,
        FakeDatasetsRepository(),
        notifier,
        FakeForecasterIdentities(),
        {},
        run_settings=make_run_settings(),
    )
    clean = run_night(date(2026, 11, 22), graph, launcher, deps, sleep=sleep, poll_seconds=60)
    outcomes = [storage.read_step_outcome(date(2026, 11, 22), name) for name in ("first", "after")]
    return clean, notifier, outcomes


def test_a_status_read_that_fails_is_read_again_at_the_next_poll(cloud):
    cloud.operation.failing_reads = 2
    cloud.execution = run_v2.Execution(name=EXECUTION, succeeded_count=1, log_uri="https://log")

    def on_wait(n):
        cloud.operation.finished = True

    clean, notifier, (first, after) = night_of_one_step(CloudRunLauncher(), on_wait)

    assert clean
    assert [task.status for task in first.tasks] == [TaskStatus.SUCCEEDED]
    assert after is not None


def test_an_execution_whose_status_cannot_be_read_for_an_hour_fails_and_the_night_goes_on(cloud):
    cloud.operation.failing_reads = 10_000
    waited = []

    clean, notifier, (first, after) = night_of_one_step(CloudRunLauncher(), waited.append)

    # The night waits a minute between two looks: an hour of failed reads before the step ends.
    assert len(waited) == 60
    assert [task.status for task in first.tasks] == [TaskStatus.FAILED]
    assert after is not None
    assert not clean
    assert any(
        post.startswith("first failed on 2026-11-22: 1 of 1 tasks") for post in notifier.warnings
    )


def test_a_launch_whose_operation_has_no_execution_yet_is_read_once_it_has_one(cloud):
    cloud.operation.metadata = None
    cloud.execution = run_v2.Execution(name=EXECUTION, succeeded_count=1, log_uri="https://log")

    def on_wait(n):
        cloud.operation.metadata = SimpleNamespace(name=EXECUTION)
        cloud.operation.finished = True

    clean, _notifier, (first, _after) = night_of_one_step(CloudRunLauncher(), on_wait)

    assert clean
    assert first.tasks == [TaskOutcome(None, None, TaskStatus.SUCCEEDED, "https://log")]


def test_a_get_execution_or_list_tasks_that_fails_is_read_again(cloud, monkeypatch):
    calls = {"get": 0, "list": 0}

    class Executions:
        def get_execution(self, name):
            calls["get"] += 1
            if calls["get"] == 1:
                raise ConnectionError("unavailable")
            return run_v2.Execution(name=EXECUTION, succeeded_count=0, failed_count=1)

    class Tasks:
        def list_tasks(self, parent):
            calls["list"] += 1
            if calls["list"] == 1:
                raise ConnectionError("unavailable")
            failed = run_v2.Condition.State.CONDITION_FAILED
            return [task(0, failed, log_uri="https://log/0")]

    monkeypatch.setattr(launcher_module.run_v2, "ExecutionsClient", Executions)
    monkeypatch.setattr(launcher_module.run_v2, "TasksClient", Tasks)
    cloud.operation.finished = True

    clean, _notifier, (first, _after) = night_of_one_step(CloudRunLauncher(), lambda n: None)

    assert first.tasks == [TaskOutcome(None, None, TaskStatus.FAILED, "https://log/0")]
    assert calls == {"get": 3, "list": 2}
    assert not clean
