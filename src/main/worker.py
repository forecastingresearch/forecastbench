"""The worker: runs one task of one step, as the environment the orchestrator sets names it.

`NIGHT` is the night, an ISO date. `STAGE` is the step's graph name: `<benchmark>.<step>` for a
benchmark's step, the stage's name for a closing stage. `UNITS` and `KEYS` hold one entry per
task of the execution, comma separated: the benchmark's name, or an empty entry for a closing
stage; the task's key, or an empty entry for none. `CLOUD_RUN_TASK_INDEX`, which Cloud Run sets,
picks the task's entries.

A task that fails posts its failure to Slack itself, and then fails: nobody else may report it. The
orchestrator does not await a detached step, such as the forecast steps, and a task run by hand
has no orchestrator. When `ORCHESTRATOR_POSTS_FAILURES` is `1`, as the orchestrator sets it for a
split step it awaits, the task logs its failure instead: the orchestrator's one post for the step
names every failed task.
"""

import logging
import os
from collections.abc import Mapping
from datetime import date

from adapters import env
from adapters.gcs_storage import GcsStorage, load_hash_mapping
from adapters.git_datasets_repository import GitDatasetsRepository
from adapters.llm_identities import LlmIdentities
from adapters.slack_notifier import SlackNotifier
from core.benchmark import Benchmark
from core.protocols import Deps
from core.stage import Stage, Task
from core.types import RunSettings, SourceType
from main.registries import BENCHMARKS, SOURCES
from pipeline.forecasting import ForecastingBenchmark, is_too_young_to_resolve
from pipeline.global_stages import CLOSING_STAGES
from pipeline.splits import models
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES

logger = logging.getLogger(__name__)

# Set to `1` by the orchestrator when it posts the failed tasks of the step itself.
ORCHESTRATOR_POSTS_FAILURES = "ORCHESTRATOR_POSTS_FAILURES"

# Where a step split by model runs keeps its forecast files and its transcript before their upload.
LLM_LOCAL_DIR = "/tmp/forecasts/llm_forecaster"

# Each source's type by name, the dataset sources first: the order the steps that read the types
# keep their rows in.
SOURCE_TYPES = {
    **dict.fromkeys(DATASET_SOURCE_NAMES, SourceType.DATASET),
    **dict.fromkeys(MARKET_SOURCE_NAMES, SourceType.MARKET),
}

type AnyStage = Stage[Benchmark] | Stage[None]


def configure_logging() -> None:
    """Send INFO records and above to stderr, in the format every job has logged in."""
    logging.basicConfig(level=logging.INFO)


def _variable(environ: Mapping[str, str], name: str) -> str:
    """Return one variable of the environment.

    Raises:
      ValueError: The variable is not set.
    """
    if name not in environ:
        raise ValueError(f"{name} must be set.")
    return environ[name]


def read_step(name: str) -> tuple[Benchmark | None, AnyStage]:
    """Return the unit and the stage of a step's graph name.

    Args:
      name (str): `<benchmark>.<step>`, or the name of a closing stage

    Raises:
      ValueError: No step of that name exists.
    """
    benchmark_name, dot, step_name = name.partition(".")
    if not dot:
        if name in CLOSING_STAGES:
            return None, CLOSING_STAGES[name]
    elif benchmark_name in BENCHMARKS:
        benchmark = BENCHMARKS[benchmark_name]
        if step_name in benchmark.pipeline:
            return benchmark, benchmark.pipeline[step_name]
    raise ValueError(f"STAGE names no step: {name!r}.")


def read_task(environ: Mapping[str, str]) -> tuple[Task, AnyStage]:
    """Return the task the environment names and the stage it runs.

    Args:
      environ (Mapping[str, str]): The process environment

    Raises:
      ValueError: A variable is missing or malformed, `UNITS` and `KEYS` have a different number
        of entries, the task index is not one of theirs, `STAGE` names no step, the task's unit
        is not the step's, or a step split by model runs has a key that is not one of its unit's.
    """
    raw_night = _variable(environ, "NIGHT")
    try:
        night = date.fromisoformat(raw_night)
    except ValueError as error:
        raise ValueError(f"NIGHT must be an ISO date: {raw_night!r}.") from error
    stage_name = _variable(environ, "STAGE")
    units = _variable(environ, "UNITS").split(",")
    keys = _variable(environ, "KEYS").split(",")
    raw_index = _variable(environ, "CLOUD_RUN_TASK_INDEX")
    if len(units) != len(keys):
        raise ValueError(
            f"UNITS and KEYS must hold one entry per task: {len(units)} against {len(keys)}."
        )
    if not raw_index.isdigit() or int(raw_index) >= len(units):
        raise ValueError(
            f"CLOUD_RUN_TASK_INDEX must be the index of a task of UNITS and KEYS, from 0 to "
            f"{len(units) - 1}: {raw_index!r}."
        )
    index = int(raw_index)
    unit, stage = read_step(stage_name)
    if units[index] != ("" if unit is None else unit.name):
        raise ValueError(f"The unit of {stage_name} is not {units[index]!r}.")
    key = keys[index] or None
    if stage.split is models and (unit is None or key not in unit.models):
        raise ValueError(f"{key!r} is not a model run of {units[index]}.")
    return Task(night=night, stage=stage_name, unit=unit, key=key), stage


def read_run_settings() -> RunSettings:
    """Return the run settings the environment names.

    Raises:
      ValueError: `RUNNING_LOCALLY` or `NUM_CPUS` is set and not an integer, or `RANDOM_SEED` is
        neither empty nor an integer. Every task and the orchestrator read them as they start.
    """
    return RunSettings(
        random_seed=env.RANDOM_SEED,
        running_locally=env.RUNNING_LOCALLY,
        run_mode=env.TEST_OR_PROD,
        num_cpus=env.NUM_CPUS,
    )


def deps_without_model_runs() -> Deps:
    """Return the adapters of a step that calls no model: every step's but the LLM forecasts'."""
    return Deps(
        benchmark_storage=GcsStorage(local_dir="/tmp"),
        datasets_repository=GitDatasetsRepository(local_dir="/tmp"),
        notifier=SlackNotifier(),
        forecaster_identities=LlmIdentities(),
        sources=SOURCES,
        run_settings=read_run_settings(),
        source_types=SOURCE_TYPES,
    )


def build_deps(task: Task, stage: AnyStage) -> Deps:
    """Return the adapters every step runs on, for one task.

    A step split by model runs keeps its files under its own folder and gets the LLM clients: one
    bound to the task's model run, one to the model that extracts the forecasts.

    Args:
      task (Task): The task
      stage (AnyStage): The stage the task runs
    """
    if stage.split is not models:
        return deps_without_model_runs()
    # Only a step split by model runs loads the model run registry and the provider SDKs.
    from utils.llm.model_runs import select_model_runs

    from adapters.fri_utils_llm import FORECAST_EXTRACTION_MODEL, FriUtilsLLMClient

    assert task.key is not None  # `read_task` checked it is one of the unit's model runs
    (model_run,) = select_model_runs([task.key])
    return Deps(
        benchmark_storage=GcsStorage(local_dir=LLM_LOCAL_DIR),
        datasets_repository=GitDatasetsRepository(local_dir="/tmp"),
        notifier=SlackNotifier(),
        forecaster_identities=LlmIdentities(),
        sources=SOURCES,
        run_settings=read_run_settings(),
        llm=FriUtilsLLMClient(model_run),
        extraction_llm=FriUtilsLLMClient(FORECAST_EXTRACTION_MODEL),
        source_types=SOURCE_TYPES,
    )


def load_hash_mappings(task: Task) -> None:
    """Load each source's hash mapping the step reads its questions' fields from.

    ACLED and Wikipedia read the fields of their questions from their hash mapping. Creating a
    question set loads those of the sources the benchmark samples, in the order of its shares;
    resolving a round loads every source's, in the registry's order, unless the round is too young
    to resolve, which the step leaves alone; no other step reads them.

    Args:
      task (Task): The task
    """
    step_name = task.stage.rpartition(".")[2]
    if step_name == "create_question_set" and isinstance(task.unit, ForecastingBenchmark):
        names = list(task.unit.required_question_types())
    elif step_name == "resolve_forecasts":
        assert task.key is not None  # a round's task always carries its round
        if is_too_young_to_resolve(task.key, task.night):
            return
        names = list(SOURCES)
    else:
        return
    for name in names:
        SOURCES[name].populate_hash_mapping(load_hash_mapping(name))


def post_failure(environ: Mapping[str, str], task: Task | None, error: BaseException) -> None:
    """Tell a person that a task failed: its step, unit, key and night, and the error.

    The Cloud Run execution and the task index name where its log is. When the environment names
    no task, the step and the night are as the environment gives them. When the orchestrator
    posts the step's failed tasks, the failure is logged and not posted. A post that fails is
    logged and not raised.

    Args:
      environ (Mapping[str, str]): The process environment
      task (Task | None): The task, or None when the environment names none
      error (BaseException): What stopped the task
    """
    if task is None:
        what = f"`{environ.get('STAGE')}` on the night of {environ.get('NIGHT')}"
    else:
        unit = "no unit" if task.unit is None else task.unit.name
        what = f"`{task.stage}` for {unit}, key {task.key}, on the night of {task.night}"
    message = (
        f"Task failed: {what} (execution {environ.get('CLOUD_RUN_EXECUTION')}, task "
        f"{environ.get('CLOUD_RUN_TASK_INDEX')}).\n{type(error).__name__}: {error}"
    )
    if environ.get(ORCHESTRATOR_POSTS_FAILURES) == "1":
        logger.error(message)
        return
    try:
        SlackNotifier().warn(message)
    except Exception:
        logger.exception("The task's failure could not be posted.")


def main() -> None:
    """Run the task the environment names; when it fails, report the failure and fail.

    Raises:
      ValueError: The environment does not name a task of a step, as `read_task` says.
      Exception: Whatever stopped the step.
      SystemExit: The step exited; with a code other than 0 or None, it is reported as a failure.
    """
    configure_logging()
    task = None
    try:
        task, stage = read_task(os.environ)
        unit = "no unit" if task.unit is None else task.unit.name
        logger.info(
            f"Running {task.stage} for {unit}, key {task.key}, on the night of {task.night}."
        )
        load_hash_mappings(task)
        stage.run(task, build_deps(task, stage))
    except Exception as error:
        post_failure(os.environ, task, error)
        raise
    except SystemExit as stop:
        # A step's helper may exit the process, as `adapters.git` does when a git command fails.
        if stop.code not in (0, None):
            post_failure(os.environ, task, stop)
        raise


if __name__ == "__main__":
    main()
