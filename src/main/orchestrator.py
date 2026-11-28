"""The nightly orchestrator: one graph of every step, each started the moment its needs have ended.

The graph holds the global stages that launch today's jobs (`main.legacy_stages`), every
registered benchmark's pipeline under `<benchmark>.<step>`, and the closing stages. A step of a
benchmark or a closing stage runs from the one image, as one execution of its job definition, one
task per unit and key. A step whose needs have ended starts at once, whatever else is still
running. A benchmark step that fails, every one of its tasks, with `BLOCK` skips the steps of its
benchmark that need it; nothing else blocks. A `CONTINUE` step that nothing of its pipeline needs
is detached: it is started and not awaited. When an awaited step ends, or a step's tasks cannot be
listed, its `StepOutcome` is stored; a skipped step and a started detached step store none. An
awaited step that failed is posted once by the orchestrator, naming every failed task. The tasks of
an awaited split step leave the post to it; every other task posts its own failure, a detached
step's being the only post of it.

`python -m main.orchestrator` runs the night `NIGHT` names, or the clock's UTC date, and fails when
a task it awaited failed, a step was skipped, or a detached step could not be started.
"""

import logging
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date
from functools import partial

from adapters.slack_notifier import SlackNotifier
from core import dates
from core.benchmark import Benchmark
from core.protocols import Deps, Source
from core.stage import EVERY_BENCHMARK, Pipeline, Stage, Task, Unit
from core.types import OnFailure, StepOutcome, TaskOutcome, TaskStatus
from main.deploy import job_name
from main.launcher import CloudRunLauncher, Launch, Launcher, TaskResult
from main.legacy_stages import LEGACY_ONCE_STAGES, LEGACY_SOURCE_STAGES, LegacyStage
from main.registries import BENCHMARKS, SOURCES
from main.worker import ORCHESTRATOR_POSTS_FAILURES, deps_without_model_runs
from pipeline.global_stages import CLOSING_STAGES

logger = logging.getLogger(__name__)

# How long the orchestrator waits between two looks at the running steps, in seconds.
POLL_SECONDS = 60
# How many looks in a row may fail to read an execution's status before its tasks count as failed:
# at `POLL_SECONDS`, over an hour of waiting, with a look or two before the first wait.
MAX_FAILED_READS = 62

# What a step of this name posts when it ran at least one task and every one succeeded.
POSTED_ON_SUCCESS = {"create_question_set": "Question set successfully created 😊"}
NIGHT_SUCCEEDED = "Nightly update succeeded 😊"


class ConfigError(ValueError):
    """The stages do not make one graph: a name taken twice, a need on no step, or a cycle."""


@dataclass(frozen=True)
class Planned:
    """One execution a step starts, and the tasks it runs, in the order of the execution's tasks."""

    launch: Launch
    tasks: list[Task]


@dataclass(frozen=True)
class GraphStep:
    """One step of the night's graph: what it needs, and how its executions are planned.

    The plan holds the stage and the unit it runs for together, so the stage is only ever asked
    about its own unit.
    """

    needs: list[str]  # graph names
    own_needs: list[str]  # the needs on steps of the same benchmark's pipeline
    benchmark: str | None  # the benchmark whose step it is; None for a global stage
    on_failure: OnFailure | None  # a benchmark step's; None for a global stage, which never blocks
    detached: bool  # started and not awaited
    plan: Callable[[date, Deps], list[Planned]]
    report: Callable[[Deps], str] | None = None  # what to post when it has ended


@dataclass
class _Running:
    """A step that has started and not ended: its executions, and their results so far."""

    planned: list[tuple[str | None, Planned]]  # each execution's handle; None if it did not start
    results: dict[int, list[TaskResult]] = field(default_factory=dict)  # by execution's place
    # The looks in a row that failed to read an execution's status, by execution's place.
    failed_reads: dict[int, int] = field(default_factory=dict)


def tasks_of[U: Unit](name: str, stage: Stage[U], unit: U, night: date, deps: Deps) -> list[Task]:
    """Return the tasks of a stage for its unit on a night.

    One task per key of the stage's split, or one task without a key; none when the stage does
    not run on the night.

    Args:
      name (str): The step's graph name
      stage (Stage[U]): The stage
      unit (U): The unit the stage is for, of the type its predicate and split take
      night (date): The night
      deps (Deps): What the split reads
    """
    if stage.runs_when is not None and not stage.runs_when(unit, night):
        return []
    keys: list[str | None] = [None] if stage.split is None else list(stage.split(unit, deps))
    return [Task(night=night, stage=name, unit=unit, key=key) for key in keys]


def _unit_name(unit: Unit) -> str | None:
    return None if unit is None else unit.name


def image_plan[U: Unit](
    name: str, stage: Stage[U], unit: U, night: date, deps: Deps, posts_failures: bool = False
) -> list[Planned]:
    """Return the one execution of the step's job definition that runs its tasks, if it has any.

    Each task's unit and key are its entries of `UNITS` and `KEYS`, as `main.worker` reads them.
    With `posts_failures`, the orchestrator posts the step's failed tasks, and its tasks do not.
    """
    tasks = tasks_of(name, stage, unit, night, deps)
    if not tasks:
        return []
    env = {
        "NIGHT": night.isoformat(),
        "STAGE": name,
        "UNITS": ",".join(_unit_name(task.unit) or "" for task in tasks),
        "KEYS": ",".join(task.key or "" for task in tasks),
    }
    if posts_failures:
        env[ORCHESTRATOR_POSTS_FAILURES] = "1"
    return [Planned(Launch(job_name(name), len(tasks), env, None), tasks)]


def legacy_plan[U: Source | None](
    name: str, stage: LegacyStage[U], units: list[U], night: date, deps: Deps
) -> list[Planned]:
    """Return one execution of today's job for each unit the stage runs for on the night."""
    planned = []
    for unit in units:
        if stage.runs_when is not None and not stage.runs_when(unit, night):
            continue
        job = stage.job(unit)
        planned.append(
            Planned(
                Launch(job.name, 1, dict(job.env), job.timeout),
                [Task(night=night, stage=name, unit=unit, key=None)],
            )
        )
    return planned


def benchmark_steps[B: Benchmark](
    registered: str, benchmark: B, global_names: set[str]
) -> dict[str, GraphStep]:
    """Return a benchmark's steps under `<benchmark>.<step>`.

    A need names a step of the benchmark's pipeline, or else a global stage.

    Raises:
      ConfigError: A step takes the name of a global stage, or a need names neither.
    """
    pipeline: Pipeline[B] = benchmark.pipeline
    needed = {need for stage in pipeline.values() for need in stage.needs}
    steps = {}
    for step, stage in pipeline.items():
        name = f"{registered}.{step}"
        if step in global_names:
            raise ConfigError(f"{name} takes the name of a global stage.")
        unknown = [
            need for need in stage.needs if need not in pipeline and need not in global_names
        ]
        if unknown:
            raise ConfigError(
                f"{name} needs {unknown}, which are no step of its pipeline or graph."
            )
        own = [f"{registered}.{need}" for need in stage.needs if need in pipeline]
        detached = stage.on_failure is OnFailure.CONTINUE and step not in needed
        steps[name] = GraphStep(
            needs=own + [need for need in stage.needs if need not in pipeline],
            own_needs=own,
            benchmark=registered,
            on_failure=stage.on_failure,
            detached=detached,
            # The one post for an awaited split step replaces a post from each of its tasks.
            plan=partial(
                image_plan,
                name,
                stage,
                benchmark,
                posts_failures=stage.split is not None and not detached,
            ),
        )
    return steps


def build_graph(
    benchmarks: Mapping[str, Benchmark],
    closing_stages: Pipeline[None],
    source_stages: Mapping[str, LegacyStage[Source]],
    once_stages: Mapping[str, LegacyStage[None]],
    sources: Mapping[str, Source],
) -> dict[str, GraphStep]:
    """Return every step of the night by its graph name.

    The global stages keep their names; each benchmark's steps are `<benchmark>.<step>`.
    `EVERY_BENCHMARK` in a global stage's needs stands for every benchmark step not detached.

    Args:
      benchmarks (Mapping[str, Benchmark]): The registered benchmarks, by name
      closing_stages (Pipeline[None]): The closing stages, which run from the image
      source_stages (Mapping[str, LegacyStage[Source]]): The stages that run once per source
      once_stages (Mapping[str, LegacyStage[None]]): The other stages that launch today's jobs
      sources (Mapping[str, Source]): The registered sources, by name

    Raises:
      ConfigError: Two global stages share a name, a benchmark's step takes a global stage's
        name, a need names no step, or the needs make a cycle.
    """
    global_names = [*source_stages, *once_stages, *closing_stages]
    if len(set(global_names)) != len(global_names):
        raise ConfigError(f"Two global stages share a name: {sorted(global_names)}.")
    steps: dict[str, GraphStep] = {}
    for registered, benchmark in benchmarks.items():
        steps |= benchmark_steps(registered, benchmark, set(global_names))
    awaited = [name for name, step in steps.items() if not step.detached]

    def global_needs(needs: list[str]) -> list[str]:
        return [name for need in needs for name in (awaited if need == EVERY_BENCHMARK else [need])]

    for name, source_stage in source_stages.items():
        steps[name] = GraphStep(
            needs=global_needs(source_stage.needs),
            own_needs=[],
            benchmark=None,
            on_failure=None,
            detached=False,
            plan=partial(legacy_plan, name, source_stage, list(sources.values())),
            report=source_stage.report,
        )
    for name, once_stage in once_stages.items():
        steps[name] = GraphStep(
            needs=global_needs(once_stage.needs),
            own_needs=[],
            benchmark=None,
            on_failure=None,
            detached=False,
            plan=partial(legacy_plan, name, once_stage, [None]),
            report=once_stage.report,
        )
    for name, closing_stage in closing_stages.items():
        steps[name] = GraphStep(
            needs=global_needs(closing_stage.needs),
            own_needs=[],
            benchmark=None,
            on_failure=None,
            detached=False,
            plan=partial(
                image_plan,
                name,
                closing_stage,
                None,
                posts_failures=closing_stage.split is not None,
            ),
        )
    for name, step in steps.items():
        unknown = [need for need in step.needs if need not in steps]
        if unknown:
            raise ConfigError(f"{name} needs {unknown}, which are no step of the graph.")
    _check_no_cycle(steps)
    return steps


def _check_no_cycle(steps: Mapping[str, GraphStep]) -> None:
    """Raise `ConfigError` when the needs make a cycle."""
    ended: set[str] = set()
    pending = dict(steps)
    while pending:
        ready = [name for name, step in pending.items() if set(step.needs) <= ended]
        if not ready:
            raise ConfigError(f"The needs of these steps make a cycle: {sorted(pending)}.")
        for name in ready:
            ended.add(name)
            del pending[name]


def _label(task: TaskOutcome) -> str:
    """Name a task in a post: by its key, else its unit."""
    return task.key or task.unit or "its one task"


def run_night(
    night: date,
    graph: Mapping[str, GraphStep],
    launcher: Launcher,
    deps: Deps,
    sleep: Callable[[float], None] = time.sleep,
    poll_seconds: float = POLL_SECONDS,
) -> bool:
    """Run every step of the graph for a night, each the moment its needs have ended.

    A step ends when every task of every execution it started has ended; a step with no task
    tonight ends at once. Its outcome is stored, and a person is told when a task failed, when a
    step is skipped, what a step reports, and when the whole night succeeded. A step whose tasks
    cannot be listed counts as one failed task, and an execution that cannot start as the failure
    of each of its tasks. The detached steps are started and left to run; their tasks report their
    own failures, and one that cannot start fails the night.

    Args:
      night (date): The night
      graph (Mapping[str, GraphStep]): The steps, as `build_graph` returns them
      launcher (Launcher): What starts the executions
      deps (Deps): The storage the outcomes go to and the splits read, the notifier, the sources
      sleep (Callable[[float], None]): Waits between two looks at the running steps
      poll_seconds (float): How long to wait between two looks

    Returns:
      bool: Whether every task the orchestrator awaited succeeded, no step was skipped and every
        detached step started
    """
    pending = dict(graph)
    running: dict[str, _Running] = {}
    ended: set[str] = set()
    blocked: set[str] = set()
    clean = True

    def post(message: str) -> None:
        """Tell a person; a post that fails is logged, and the night goes on."""
        logger.info(message)
        try:
            deps.notifier.warn(message)
        except Exception:
            logger.exception("A post could not be sent.")

    def end(name: str, tasks: list[TaskOutcome]) -> None:
        nonlocal clean
        step = graph[name]
        outcome = StepOutcome(night=night, step=name, tasks=tasks)
        ended.add(name)
        try:
            deps.benchmark_storage.write_step_outcome(outcome)
        except Exception as error:
            logger.exception(f"The outcome of {name} could not be stored.")
            post(f"The outcome of {name} on {night} could not be stored: {error}")
        failed = [task for task in tasks if task.status is not TaskStatus.SUCCEEDED]
        logger.info(f"{name} ended: {len(tasks) - len(failed)} of {len(tasks)} tasks succeeded.")
        if failed:
            clean = False
            named = ", ".join(_label(task) for task in failed)
            logged = next((task for task in failed if task.log_uri), None)
            log = "Log: none" if logged is None else f"Log of {_label(logged)}: {logged.log_uri}"
            post(f"{name} failed on {night}: {len(failed)} of {len(tasks)} tasks ({named}). {log}")
        if step.benchmark is not None and step.on_failure is OnFailure.BLOCK:
            if tasks and not outcome.succeeded:
                blocked.add(name)
        if step.report is not None:
            try:
                post(step.report(deps))
            except Exception as error:
                logger.exception(f"The report of {name} could not be made.")
                post(f"The report of {name} on {night} could not be made: {error}")
        message = POSTED_ON_SUCCESS.get(name.rpartition(".")[2])
        if message and tasks and not failed:
            post(message)

    def start(name: str, step: GraphStep) -> None:
        nonlocal clean
        try:
            planned = step.plan(night, deps)
        except Exception as error:
            logger.exception(f"The tasks of {name} could not be listed.")
            post(f"The tasks of {name} on {night} could not be listed: {error}")
            end(name, [TaskOutcome(step.benchmark, None, TaskStatus.FAILED, "")])
            return
        executions: list[tuple[str | None, Planned]] = []
        for plan in planned:
            try:
                handle: str | None = launcher.start(plan.launch)
                logger.info(f"Started {plan.launch.job}, {plan.launch.task_count} tasks.")
            except Exception:
                logger.exception(f"{plan.launch.job} could not be started.")
                handle = None
            executions.append((handle, plan))
        if step.detached:
            ended.add(name)
            not_started = [plan for handle, plan in executions if handle is None]
            if not_started:
                clean = False
                post(
                    f"{name} could not be started on {night}: "
                    + ", ".join(plan.launch.job for plan in not_started)
                    + "."
                )
            return
        running[name] = _Running(executions)

    def look(name: str) -> bool:
        """Read the results of a running step; end it when every execution has ended."""
        state = running[name]
        for place, (handle, plan) in enumerate(state.planned):
            if place in state.results:
                continue
            if handle is None:
                state.results[place] = [
                    TaskResult(index, TaskStatus.FAILED, "") for index in range(len(plan.tasks))
                ]
                continue
            try:
                results = launcher.results(handle)
            except Exception:
                failed = state.failed_reads.get(place, 0) + 1
                state.failed_reads[place] = failed
                logger.exception(f"The status of {handle} could not be read ({failed} in a row).")
                if failed >= MAX_FAILED_READS:
                    results = [
                        TaskResult(index, TaskStatus.FAILED, "") for index in range(len(plan.tasks))
                    ]
                else:
                    continue
            state.failed_reads.pop(place, None)
            if results is not None:
                state.results[place] = results
        if len(state.results) < len(state.planned):
            return False
        del running[name]
        tasks = [
            TaskOutcome(_unit_name(task.unit), task.key, result.status, result.log_uri)
            for place, (_handle, plan) in enumerate(state.planned)
            for task, result in zip(plan.tasks, state.results[place], strict=True)
        ]
        end(name, tasks)
        return True

    while pending or running:
        progressed = False
        for name in [name for name, step in pending.items() if set(step.needs) <= ended]:
            step = pending.pop(name)
            progressed = True
            if any(need in blocked for need in step.own_needs):
                blocked.add(name)
                ended.add(name)
                clean = False
                post(f"{name} skipped: a step it needs failed")
                continue
            start(name, step)
        for name in list(running):
            progressed |= look(name)
        if progressed:
            continue
        if not running:
            raise ConfigError(f"No step can start: {sorted(pending)}.")
        sleep(poll_seconds)
    if clean:
        post(NIGHT_SUCCEEDED)
    return clean


def main() -> None:
    """Run the night `NIGHT` names, or the clock's UTC date, on Cloud Run.

    Raises:
      SystemExit: A task the orchestrator awaited failed, a step was skipped, or a detached step
        could not be started.
      Exception: The orchestrator itself failed; a person is told first.
    """
    logging.basicConfig(level=logging.INFO)
    deps: Deps | None = None
    night: date | str | None = os.environ.get("NIGHT") or None
    try:
        deps = deps_without_model_runs()
        night = date.fromisoformat(night) if isinstance(night, str) else dates.get_date_today()
        graph = build_graph(
            BENCHMARKS,
            CLOSING_STAGES,
            LEGACY_SOURCE_STAGES,
            LEGACY_ONCE_STAGES,
            SOURCES,
        )
        clean = run_night(night, graph, CloudRunLauncher(), deps)
    except Exception as error:
        # Without the night's adapters, Slack is told directly.
        notifier = SlackNotifier() if deps is None else deps.notifier
        try:
            notifier.warn(
                f"The nightly orchestrator failed on the night of {night or 'the clock'}: "
                f"{type(error).__name__}: {error}"
            )
        except Exception:
            logger.exception("The orchestrator's failure could not be posted.")
        raise
    if not clean:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
