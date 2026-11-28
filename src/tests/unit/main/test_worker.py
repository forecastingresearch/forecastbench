"""The worker: one task of one step, read from the environment the orchestrator sets.

The pins of each step's files run the worker; this module holds what the worker reads, what it
builds, how it logs, and what it posts when its task fails.
"""

import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

from adapters import slack
from adapters.fri_utils_llm import FORECAST_EXTRACTION_MODEL
from adapters.gcs_storage import GcsStorage
from benchmarks.binary import binary
from core.run_mode import RunMode
from core.stage import Task
from core.types import RunSettings, SourceType
from main import worker
from main.registries import SOURCES
from pipeline.global_stages import CLOSING_STAGES
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES

SRC = Path(__file__).resolve().parents[3]

PUBLISH = {
    "NIGHT": "2026-10-25",
    "STAGE": "binary.publish_question_set",
    "UNITS": "binary",
    "KEYS": "",
    "CLOUD_RUN_TASK_INDEX": "0",
}
MODEL_RUN = binary.models[0]


def test_the_environment_names_the_night_the_step_the_unit_and_the_key_of_the_task():
    environ = {
        "NIGHT": "2025-04-15",
        "STAGE": "binary.resolve_forecasts",
        "UNITS": "binary,binary,binary",
        "KEYS": "2025-02-16,2025-03-02,2025-04-13",
        "CLOUD_RUN_TASK_INDEX": "1",
    }

    task, stage = worker.read_task(environ)

    assert task == Task(
        night=date(2025, 4, 15),
        stage="binary.resolve_forecasts",
        unit=binary,
        key="2025-03-02",
    )
    assert stage == binary.pipeline["resolve_forecasts"]


def test_a_closing_stage_has_no_unit_and_an_empty_key_is_none():
    environ = {"NIGHT": "2026-11-22", "STAGE": "push_datasets", "UNITS": "", "KEYS": ""}

    task, stage = worker.read_task({**environ, "CLOUD_RUN_TASK_INDEX": "0"})

    assert (task.unit, task.key) == (None, None)
    assert stage == CLOSING_STAGES["push_datasets"]


@pytest.mark.parametrize("name", [*(f"binary.{step}" for step in binary.pipeline), "push_datasets"])
def test_every_step_s_graph_name_finds_its_unit_and_its_stage(name):
    unit, stage = worker.read_step(name)

    if name == "push_datasets":
        assert (unit, stage) == (None, CLOSING_STAGES[name])
    else:
        assert (unit, stage) == (binary, binary.pipeline[name.removeprefix("binary.")])


@pytest.mark.parametrize("missing", list(PUBLISH))
def test_a_missing_variable_stops_the_worker_naming_it(missing):
    environ = {name: value for name, value in PUBLISH.items() if name != missing}

    with pytest.raises(ValueError, match=f"^{missing} must be set"):
        worker.read_task(environ)


@pytest.mark.parametrize(
    "changes,message",
    [
        ({"NIGHT": "25 October 2026"}, "NIGHT must be an ISO date"),
        ({"UNITS": "binary,binary", "KEYS": ""}, "UNITS and KEYS must hold one entry per task"),
        ({"CLOUD_RUN_TASK_INDEX": "1"}, "CLOUD_RUN_TASK_INDEX must be the index of a task"),
        ({"CLOUD_RUN_TASK_INDEX": "-1"}, "CLOUD_RUN_TASK_INDEX must be the index of a task"),
        ({"STAGE": "binary.fetch"}, "STAGE names no step"),
        ({"STAGE": "quantile.publish_question_set"}, "STAGE names no step"),
        ({"STAGE": "publish_question_set"}, "STAGE names no step"),
        ({"UNITS": "quantile"}, "The unit of binary.publish_question_set is not 'quantile'"),
        ({"STAGE": "push_datasets"}, "The unit of push_datasets is not 'binary'"),
        (
            {"STAGE": "binary.run_llm_forecasts", "KEYS": "no-such-run"},
            "'no-such-run' is not a model run of binary",
        ),
        ({"STAGE": "binary.run_llm_forecasts"}, "None is not a model run of binary"),
    ],
)
def test_an_environment_that_names_no_task_of_a_step_stops_the_worker(changes, message):
    with pytest.raises(ValueError, match=message):
        worker.read_task({**PUBLISH, **changes})


def test_a_step_runs_on_the_adapters_the_jobs_built():
    task, stage = worker.read_task(PUBLISH)

    deps = worker.build_deps(task, stage)

    assert isinstance(deps.benchmark_storage, GcsStorage)
    assert deps.benchmark_storage.local_dir == "/tmp"
    assert deps.datasets_repository == worker.GitDatasetsRepository(local_dir="/tmp")
    assert deps.sources is SOURCES
    assert (deps.llm, deps.extraction_llm) == (None, None)
    # Each source's type, the dataset sources first, as the baseline and leaderboard jobs gave
    # them.
    assert deps.source_types == {
        **dict.fromkeys(DATASET_SOURCE_NAMES, SourceType.DATASET),
        **dict.fromkeys(MARKET_SOURCE_NAMES, SourceType.MARKET),
    }
    assert list(deps.source_types) == [*DATASET_SOURCE_NAMES, *MARKET_SOURCE_NAMES]


def test_a_step_split_by_model_runs_gets_clients_bound_to_the_task_s_run_and_the_extraction():
    environ = {**PUBLISH, "STAGE": "binary.run_llm_forecasts", "KEYS": MODEL_RUN}
    task, stage = worker.read_task(environ)

    deps = worker.build_deps(task, stage)

    assert deps.llm is not None and deps.extraction_llm is not None
    assert deps.llm.model_run == MODEL_RUN
    assert deps.extraction_llm.model_run == FORECAST_EXTRACTION_MODEL.model_run_key
    assert deps.benchmark_storage.local_dir == "/tmp/forecasts/llm_forecaster"


RUN_SETTINGS_VARIABLES = ("RANDOM_SEED", "RUNNING_LOCALLY", "TEST_OR_PROD", "NUM_CPUS")


@pytest.mark.parametrize(
    "environment,settings",
    [
        (
            {},
            RunSettings(random_seed=None, running_locally=False, run_mode=RunMode.TEST, num_cpus=1),
        ),
        (
            {"RANDOM_SEED": "7", "RUNNING_LOCALLY": "1", "TEST_OR_PROD": "prod", "NUM_CPUS": "3"},
            RunSettings(random_seed=7, running_locally=True, run_mode=RunMode.PROD, num_cpus=3),
        ),
    ],
)
@pytest.mark.parametrize(
    "task_environment",
    [PUBLISH, {**PUBLISH, "STAGE": "binary.run_llm_forecasts", "KEYS": MODEL_RUN}],
    ids=["no model run", "split by model runs"],
)
def test_every_step_gets_the_run_settings_the_environment_names(
    monkeypatch, environment, settings, task_environment
):
    for name in RUN_SETTINGS_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    task, step = worker.read_task(task_environment)

    assert worker.build_deps(task, step).run_settings == settings


@pytest.mark.parametrize(
    "stage,loaded",
    [
        ("binary.create_question_set", list(binary.required_question_types())),
        ("binary.resolve_forecasts", list(SOURCES)),
        ("binary.publish_question_set", []),
        ("binary.run_llm_forecasts", []),
        ("binary.run_baseline_forecasts", []),
        ("binary.compute_leaderboards", []),
        ("push_datasets", []),
    ],
)
def test_the_hash_mappings_a_step_reads_are_loaded_in_order_before_it_runs(
    monkeypatch, stage, loaded
):
    downloads, populated = [], []
    monkeypatch.setattr(worker, "load_hash_mapping", lambda name: downloads.append(name) or name)
    for name in loaded:
        monkeypatch.setattr(SOURCES[name], "populate_hash_mapping", populated.append)
    unit = None if stage == "push_datasets" else binary
    # A resolve task's round, old enough to resolve.
    key = "2026-09-27" if stage == "binary.resolve_forecasts" else None

    worker.load_hash_mappings(Task(night=date(2026, 10, 15), stage=stage, unit=unit, key=key))

    assert downloads == populated == loaded


def test_a_round_too_young_to_resolve_loads_no_hash_mapping_and_writes_nothing(
    local_bucket, monkeypatch
):
    """The worker winds a young round's task down before it loads anything, as the resolve job did.

    The bucket is empty, so the step would fail on any read.
    """
    downloads = []
    monkeypatch.setattr(worker, "load_hash_mapping", lambda name: downloads.append(name) or "")
    for name, value in {
        "NIGHT": "2025-04-15",
        "STAGE": "binary.resolve_forecasts",
        "UNITS": "binary,binary",
        "KEYS": "2025-03-02,2025-04-13",
        "CLOUD_RUN_TASK_INDEX": "1",
    }.items():
        monkeypatch.setenv(name, value)

    worker.main()

    assert downloads == []
    assert [path for path in local_bucket.root.rglob("*") if path.is_file()] == []


def run_worker(args: list[str], tmp_path: Path, **environ: str) -> subprocess.CompletedProcess:
    """Run the worker from `src` in a process of its own, with the buckets under a folder.

    By default the task is the push, on an empty public release bucket, on a local run.
    """
    for bucket in ("public-release", "question-sets"):
        (tmp_path / bucket).mkdir(exist_ok=True)
    return subprocess.run(
        [sys.executable, *args],
        cwd=SRC,
        env={
            "PATH": "/usr/bin:/bin",
            "GCP_STORAGE_LOCAL_ROOT": str(tmp_path),
            "BUCKET_MOUNT_POINT": str(tmp_path),
            "PUBLIC_RELEASE_BUCKET": "public-release",
            "QUESTION_SETS_BUCKET": "question-sets",
            "RUNNING_LOCALLY": "1",
            "NIGHT": "2026-11-22",
            "STAGE": "push_datasets",
            "UNITS": "",
            "KEYS": "",
            "CLOUD_RUN_TASK_INDEX": "0",
            **environ,
        },
        capture_output=True,
        text=True,
        check=False,
    )


def logged(worker_logger: str) -> list[str]:
    """The worker's own record and the step's, as the worker's logging writes them.

    Run as `python -m main.worker`, the worker's module, and so its logger, is `__main__`, as a
    job's `main.py` is today.
    """
    return [
        f"INFO:{worker_logger}:Running push_datasets for no unit, key None, on the night of "
        "2026-11-22.",
        "INFO:adapters.git_datasets_repository:Running locally; not pushing datasets to git.",
    ]


def test_the_worker_logs_the_step_s_info_records_to_stderr_as_the_image_starts_it(tmp_path):
    """`python -m main.worker` from `src`, as the image's command runs it."""
    run = run_worker(["-m", "main.worker"], tmp_path)

    assert run.returncode == 0, run.stderr
    expected = logged("__main__")
    assert [line for line in run.stderr.splitlines() if line in expected] == expected


def test_the_worker_sets_up_its_logging_itself_whatever_the_modules_it_imports_do(tmp_path):
    """Only the worker's own call reaches `logging.basicConfig`."""
    code = (
        "import logging, sys\n"
        "configure = logging.basicConfig\n"
        "def only_the_worker_s(**kwargs):\n"
        "    if sys._getframe(1).f_globals.get('__name__') == 'main.worker':\n"
        "        configure(**kwargs)\n"
        "logging.basicConfig = only_the_worker_s\n"
        "from main import worker\n"
        "worker.main()\n"
    )

    run = run_worker(["-c", code], tmp_path)

    assert run.returncode == 0, run.stderr
    expected = logged("main.worker")
    assert [line for line in run.stderr.splitlines() if line in expected] == expected


def test_without_the_worker_s_logging_the_step_s_info_records_are_lost(tmp_path):
    """The check above fails when the worker does not set its logging up."""
    code = (
        "import logging\n"
        "logging.basicConfig = lambda **kwargs: None\n"
        "from main import worker\n"
        "worker.main()\n"
    )

    run = run_worker(["-c", code], tmp_path)

    assert run.returncode == 0, run.stderr
    assert [line for line in run.stderr.splitlines() if line in logged("main.worker")] == []


def test_importing_the_worker_loads_no_benchmark_source_provider_or_leaderboard_code():
    """A task loads its own unit's modules and nothing else of the image."""
    heavy = [
        "benchmarks.binary",
        "sources.acled",
        "yfinance",
        "utils.llm",
        "adapters.fri_utils_llm",
        "pipeline._leaderboard",
        "pyfixest",
    ]
    loaded = subprocess.check_output(
        [
            sys.executable,
            "-I",
            "-c",
            f"import sys; sys.path.insert(0, {str(SRC)!r}); import main.worker; "
            f"print([name for name in {heavy!r} if name in sys.modules])",
        ],
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert loaded.strip() == "[]"


def test_a_failed_step_fails_the_worker_after_it_posts_the_failure(tmp_path):
    """A task whose step raises ends with the error, so its Cloud Run task fails."""
    code = (
        "import sys\n"
        "from adapters import slack\n"
        "slack.send_message = lambda message='': print('POSTED', repr(message), file=sys.stderr)\n"
        "from main import worker\n"
        "worker.main()\n"
    )

    run = run_worker(
        ["-c", code],
        tmp_path,
        NIGHT="2026-10-25",
        STAGE="binary.publish_question_set",
        UNITS="binary",
        CLOUD_RUN_EXECUTION="binary--publish-question-set-abc12",
    )

    assert run.returncode == 1
    error = "Question set 2026-10-25-llm.json not found in bucket question-sets."
    assert run.stderr.splitlines()[-1] == f"FileNotFoundError: {error}"
    posted = [line for line in run.stderr.splitlines() if line.startswith("POSTED")]
    assert posted == [
        "POSTED "
        + repr(
            "Task failed: `binary.publish_question_set` for binary, key None, on the night of "
            "2026-10-25 (execution binary--publish-question-set-abc12, task 0).\n"
            f"FileNotFoundError: {error}"
        )
    ]


@pytest.fixture()
def posts(monkeypatch):
    """Record what the worker posts, in place of Slack."""
    posted: list[str] = []
    monkeypatch.setattr(slack, "send_message", lambda message="": posted.append(message))
    return posted


def set_environment(monkeypatch, environ: dict[str, str]) -> None:
    for name in [
        "NIGHT",
        "STAGE",
        "UNITS",
        "KEYS",
        "CLOUD_RUN_TASK_INDEX",
        "CLOUD_RUN_EXECUTION",
        worker.ORCHESTRATOR_POSTS_FAILURES,
    ]:
        monkeypatch.delenv(name, raising=False)
    for name, value in environ.items():
        monkeypatch.setenv(name, value)


def test_a_task_whose_step_fails_posts_once_and_still_fails(local_bucket, monkeypatch, posts):
    """The question sets bucket holds no set due the night, so the publish step fails."""
    set_environment(
        monkeypatch,
        {**PUBLISH, "CLOUD_RUN_EXECUTION": "binary--publish-question-set-x1"},
    )

    with pytest.raises(FileNotFoundError, match="2026-10-25-llm.json not found"):
        worker.main()

    assert posts == [
        "Task failed: `binary.publish_question_set` for binary, key None, on the night of "
        "2026-10-25 (execution binary--publish-question-set-x1, task 0).\n"
        "FileNotFoundError: Question set 2026-10-25-llm.json not found in bucket question-sets."
    ]


def test_an_environment_that_names_no_task_is_posted_as_the_environment_gives_it(
    monkeypatch, posts
):
    set_environment(monkeypatch, {**PUBLISH, "STAGE": "binary.fetch"})

    with pytest.raises(ValueError, match="STAGE names no step"):
        worker.main()

    assert posts == [
        "Task failed: `binary.fetch` on the night of 2026-10-25 (execution None, task 0).\n"
        "ValueError: STAGE names no step: 'binary.fetch'."
    ]


def test_a_post_that_fails_does_not_hide_the_task_s_error(monkeypatch, caplog):
    set_environment(monkeypatch, {**PUBLISH, "STAGE": "binary.fetch"})

    def unreachable(message=""):
        raise ConnectionError("Slack is down")

    monkeypatch.setattr(slack, "send_message", unreachable)

    with pytest.raises(ValueError, match="STAGE names no step"):
        worker.main()

    assert "The task's failure could not be posted." in caplog.messages


def test_a_task_that_succeeds_posts_nothing(local_bucket, monkeypatch, posts):
    set_environment(
        monkeypatch,
        {
            "NIGHT": "2025-04-15",
            "STAGE": "binary.resolve_forecasts",
            "UNITS": "binary",
            "KEYS": "2025-04-13",
            "CLOUD_RUN_TASK_INDEX": "0",
        },
    )

    worker.main()

    assert posts == []


@pytest.mark.parametrize("code", [1, "the push failed"])
def test_a_task_that_exits_with_a_failure_posts_it_and_still_exits(monkeypatch, posts, code):
    """The push's `adapters.git` calls `sys.exit(1)` when a git command fails."""
    set_environment(monkeypatch, {**PUBLISH, "STAGE": "push_datasets", "UNITS": ""})

    def exits(task):
        raise SystemExit(code)

    monkeypatch.setattr(worker, "load_hash_mappings", exits)

    with pytest.raises(SystemExit) as stopped:
        worker.main()

    assert stopped.value.code == code
    assert posts == [
        "Task failed: `push_datasets` for no unit, key None, on the night of 2026-10-25 "
        f"(execution None, task 0).\nSystemExit: {code}"
    ]


@pytest.mark.parametrize("code", [0, None])
def test_a_task_that_exits_with_success_posts_nothing(monkeypatch, posts, code):
    set_environment(monkeypatch, {**PUBLISH, "STAGE": "push_datasets", "UNITS": ""})

    def exits(task):
        raise SystemExit(code)

    monkeypatch.setattr(worker, "load_hash_mappings", exits)

    with pytest.raises(SystemExit):
        worker.main()

    assert posts == []


ROUND = {
    **PUBLISH,
    "STAGE": "binary.resolve_forecasts",
    "KEYS": "2026-09-27",
    "CLOUD_RUN_EXECUTION": "binary--resolve-forecasts-x1",
}
ROUND_FAILED = (
    "Task failed: `binary.resolve_forecasts` for binary, key 2026-09-27, on the night of "
    "2026-10-25 (execution binary--resolve-forecasts-x1, task 0)."
)


@pytest.mark.parametrize(
    "stop, error",
    [
        (RuntimeError("the round could not be read"), "RuntimeError: the round could not be read"),
        (SystemExit(1), "SystemExit: 1"),
    ],
    ids=["exception", "exit"],
)
def test_a_task_whose_failure_the_orchestrator_posts_logs_it_posts_nothing_and_still_fails(
    monkeypatch, posts, caplog, stop, error
):
    set_environment(monkeypatch, {**ROUND, worker.ORCHESTRATOR_POSTS_FAILURES: "1"})

    def fails(task):
        raise stop

    monkeypatch.setattr(worker, "load_hash_mappings", fails)

    with pytest.raises(type(stop)):
        worker.main()

    assert posts == []
    assert f"{ROUND_FAILED}\n{error}" in caplog.messages


def test_a_task_of_a_split_step_run_by_hand_posts_its_failure(monkeypatch, posts):
    set_environment(monkeypatch, ROUND)

    def fails(task):
        raise RuntimeError("the round could not be read")

    monkeypatch.setattr(worker, "load_hash_mappings", fails)

    with pytest.raises(RuntimeError):
        worker.main()

    assert posts == [f"{ROUND_FAILED}\nRuntimeError: the round could not be read"]
