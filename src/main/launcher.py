"""How the orchestrator starts a Cloud Run job and learns how each of its tasks ended."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from google.cloud import run_v2

from core.types import TaskStatus
from main import cloud_run


@dataclass(frozen=True)
class Launch:
    """One execution of a Cloud Run job."""

    job: str  # the job's name, the deployment's suffix included
    task_count: int
    env: Mapping[str, str]  # overrides of the job's environment
    timeout: int | None  # of one task, in seconds; None: the job definition's


@dataclass(frozen=True)
class TaskResult:
    """How one task of an execution ended."""

    index: int  # the task's index in its execution
    status: TaskStatus
    log_uri: str  # empty when there is none


class Launcher(Protocol):
    """Starts executions and reports how their tasks ended."""

    def start(self, launch: Launch) -> str:
        """Start one execution and return its handle.

        Args:
          launch (Launch): What to start

        Raises:
          Exception: The execution could not be started.
        """

    def results(self, execution: str) -> list[TaskResult] | None:
        """Return how each task of an execution ended, by index, or None while it runs.

        Args:
          execution (str): The handle `start` returned
        """


def _status(task: run_v2.Task) -> TaskStatus:
    """Return how a Cloud Run task ended, from its `Completed` condition."""
    for condition in task.conditions:
        if condition.type_ != "Completed":
            continue
        if condition.state == run_v2.Condition.State.CONDITION_SUCCEEDED:
            return TaskStatus.SUCCEEDED
        if condition.execution_reason == run_v2.Condition.ExecutionReason.CANCELLED:
            return TaskStatus.CANCELLED
    return TaskStatus.FAILED


class CloudRunLauncher:
    """`Launcher` on Cloud Run: each execution is the request `main.cloud_run.run_job` sends.

    A read of an execution's status that fails raises; the caller reads it again later.
    """

    def __init__(self) -> None:
        """Start with no execution."""
        # Each execution's operation, task count and name once known, by its handle.
        self._executions: dict[str, tuple[Any, int]] = {}
        self._names: dict[str, str] = {}

    def start(self, launch: Launch) -> str:
        """Run the job with the launch's task count, environment and timeout.

        A launch without an environment overrides none, as the nightly worker's launches did. The
        execution's name is learned from the operation once it holds it.

        Args:
          launch (Launch): What to start

        Returns:
          str: The execution's handle, the job's name and the launch's number

        Raises:
          Exception: The request to run the job failed.
        """
        operation = cloud_run.run_job(
            job_name=launch.job,
            env_vars=dict(launch.env) or None,
            task_count=launch.task_count,
            timeout=launch.timeout,
        )
        handle = f"{launch.job}#{len(self._executions)}"
        self._executions[handle] = (operation, launch.task_count)
        return handle

    def _name(self, handle: str) -> str:
        """Return the execution's name, from its operation's metadata once it holds it.

        Raises:
          RuntimeError: The operation does not name its execution yet.
        """
        if handle not in self._names:
            operation, _task_count = self._executions[handle]
            metadata = getattr(operation, "metadata", None)
            if metadata is None or not metadata.name:
                raise RuntimeError(f"The execution of {handle} has no name yet.")
            self._names[handle] = metadata.name
        return self._names[handle]

    def results(self, execution: str) -> list[TaskResult] | None:
        """Return how each task of the execution ended, or None while it runs.

        When every task succeeded, the execution's counts are enough, and each task has the
        execution's log URI. Otherwise each task is read from the execution's list of tasks, with
        its own log URI; a task the list does not hold never started, and failed.

        Args:
          execution (str): The handle `start` returned

        Raises:
          Exception: The status could not be read: the operation, the execution, its tasks, or
            its name, which the operation does not give yet.
        """
        operation, task_count = self._executions[execution]
        if not operation.done():
            return None
        name = self._name(execution)
        record = run_v2.ExecutionsClient().get_execution(name=name)
        if record.succeeded_count == task_count:
            return [
                TaskResult(index, TaskStatus.SUCCEEDED, record.log_uri)
                for index in range(task_count)
            ]
        results = {index: TaskResult(index, TaskStatus.FAILED, "") for index in range(task_count)}
        for task in run_v2.TasksClient().list_tasks(parent=name):
            results[task.index] = TaskResult(task.index, _status(task), task.log_uri)
        return [results[index] for index in range(task_count)]
