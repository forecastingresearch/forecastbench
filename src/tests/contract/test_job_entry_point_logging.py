"""A job entry point writes its INFO records to stderr.

Cloud Run keeps what a job writes to stderr. Each entry point sets its logging up itself, so its
INFO records reach the log whatever the modules it imports do about logging when imported: the
entry points that time their driver with `log_runtime`, and the entry points of `main` that load a
module that sets logging up when imported. The other modules of `main` set nothing up when
imported.
"""

import ast
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from tests._harness.logging_changes import first_import_that_changes_logging

SRC = Path(__file__).resolve().parents[2]

MESSAGE = "A record of the job."


def decorates_with_log_runtime(path: Path) -> bool:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for decorator in node.decorator_list:
                if isinstance(decorator, ast.Attribute) and decorator.attr == "log_runtime":
                    return True
                if isinstance(decorator, ast.Name) and decorator.id == "log_runtime":
                    return True
    return False


# Every job entry point under `src`, outside the tests and the staged upload folders.
ENTRY_POINTS = sorted(
    ".".join(path.relative_to(SRC).with_suffix("").parts)
    for path in SRC.rglob("main.py")
    if not any(part.startswith(("upload", "tests")) for part in path.relative_to(SRC).parts)
    and decorates_with_log_runtime(path)
)


def import_and_log(module: str, logging_set_up: bool) -> subprocess.CompletedProcess:
    """Import the entry point from `src` in a fresh interpreter and log as its driver does.

    `logging.basicConfig` acts only when the entry point's own module calls it, and is a no-op for
    every module it imports, so the records reach stderr through the job's own set-up; with
    `logging_set_up` false it is a no-op throughout. The job's own `log_runtime` times a no-op
    step and the job's own `logger` logs one INFO record. Prints the name of the decorator's
    logger, which the runtime record goes to.
    """
    own_set_up = (
        "set_up = logging.basicConfig\n"
        "def own_set_up(*args, **kwargs):\n"
        f"    if sys._getframe(1).f_globals.get('__name__') == {module!r}:\n"
        "        set_up(*args, **kwargs)\n"
        "logging.basicConfig = own_set_up\n"
    )
    code = (
        "import importlib, logging, sys\n"
        + (own_set_up if logging_set_up else "logging.basicConfig = lambda *args, **kwargs: None\n")
        + f"job = importlib.import_module({module!r})\n"
        + "job.decorator.log_runtime(lambda: None)()\n"
        + f"job.logger.info({MESSAGE!r})\n"
        + "print(job.decorator.logger.name)\n"
    )
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=SRC,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/"),
            "PYTHONPATH": str(SRC),
        },
        capture_output=True,
        text=True,
        timeout=300,
    )


def expected_lines(module: str, run: subprocess.CompletedProcess) -> list[str]:
    """The runtime record of the job's step and the job's own record, as stderr shows them."""
    return [
        f"INFO:{run.stdout.strip()}:Runtime of <lambda>: 0s.",
        f"INFO:{module}:{MESSAGE}",
    ]


@pytest.fixture(scope="module")
def runs() -> dict[tuple[str, bool], subprocess.CompletedProcess]:
    """Every entry point's run, and one with `logging.basicConfig` a no-op, all at once."""
    cases = [(module, True) for module in ENTRY_POINTS] + [(ENTRY_POINTS[0], False)]
    with ThreadPoolExecutor(max_workers=len(cases)) as pool:
        return dict(zip(cases, pool.map(lambda case: import_and_log(*case), cases)))


def test_the_job_entry_points_are_found():
    assert ENTRY_POINTS


@pytest.mark.parametrize("module", ENTRY_POINTS)
def test_the_job_entry_point_writes_its_info_records_to_stderr(module, runs):
    run = runs[(module, True)]

    assert run.returncode == 0, run.stderr
    expected = expected_lines(module, run)
    assert [line for line in run.stderr.splitlines() if line in expected] == expected


def test_without_logging_set_up_the_job_s_info_records_are_lost(runs):
    """The check above fails when nothing sets the root logger up."""
    module = ENTRY_POINTS[0]
    run = runs[(module, False)]

    assert run.returncode == 0, run.stderr
    expected = expected_lines(module, run)
    assert [line for line in run.stderr.splitlines() if line in expected] == []


def runs_as_a_script(path: Path) -> bool:
    """Whether the module ends in `if __name__ == "__main__":`, as one run with `python -m` does."""
    return any(
        isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and isinstance(node.test.left, ast.Name)
        and node.test.left.id == "__name__"
        for node in ast.parse(path.read_text()).body
    )


# The entry points of the one image, run as `python -m main.<module>`.
MAIN_ENTRY_POINTS = sorted(
    f"main.{path.stem}" for path in (SRC / "main").glob("*.py") if runs_as_a_script(path)
)

# The package and every other module of `main`, found by a glob, so a new one is covered.
MAIN_MODULES = ["main"] + sorted(
    f"main.{path.stem}"
    for path in (SRC / "main").glob("*.py")
    if path.stem != "__init__" and not runs_as_a_script(path)
)


def test_importing_the_modules_of_main_but_its_entry_points_sets_no_logging_up():
    """The check fails when an import changes the handlers or the level of any logger."""
    run = first_import_that_changes_logging(MAIN_MODULES)

    assert run.returncode == 0, run.stderr
    assert run.stdout == ""


def run_in_src(code: str) -> subprocess.CompletedProcess:
    """Run the code from `src` in a fresh interpreter, offline."""
    return subprocess.run(
        [sys.executable, "-c", code],
        cwd=SRC,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/"),
            "PYTHONPATH": str(SRC),
            "NIGHT": "2026-11-22",
        },
        capture_output=True,
        text=True,
        timeout=300,
    )


def run_orchestrator(logging_set_up: bool) -> subprocess.CompletedProcess:
    """Run `main.orchestrator.main()` with the night's work replaced by one INFO record.

    `logging.basicConfig` is a no-op while the module and what it imports are imported, so the
    record does not depend on what they set up. It is restored before `main()` runs, unless
    `logging_set_up` is false. The stubs leave out the adapters, the graph and Cloud Run.
    """
    return run_in_src(
        "import importlib, logging\n"
        "set_up = logging.basicConfig\n"
        "logging.basicConfig = lambda *args, **kwargs: None\n"
        "orchestrator = importlib.import_module('main.orchestrator')\n"
        + ("logging.basicConfig = set_up\n" if logging_set_up else "")
        + "def run_night(*args, **kwargs):\n"
        + f"    orchestrator.logger.info({MESSAGE!r})\n"
        + "    return True\n"
        + "orchestrator.deps_without_model_runs = lambda: None\n"
        + "orchestrator.build_graph = lambda *args, **kwargs: {}\n"
        + "orchestrator.CloudRunLauncher = lambda: None\n"
        + "orchestrator.run_night = run_night\n"
        + "orchestrator.main()\n"
    )


# The entry points of `main` whose own logging set-up a test runs with only their own
# `logging.basicConfig` live: the test's file under `src`, and its name.
HARNESSED = {
    "main.orchestrator": (
        "tests/contract/test_job_entry_point_logging.py",
        "test_the_orchestrator_writes_its_info_records_to_stderr",
    ),
    "main.worker": (
        "tests/unit/main/test_worker.py",
        "test_the_worker_sets_up_its_logging_itself_whatever_the_modules_it_imports_do",
    ),
}


@pytest.fixture(scope="module")
def orchestrator_runs() -> dict[object, subprocess.CompletedProcess]:
    """The orchestrator's two runs, and an import of every entry point of `main`, all at once.

    Each import prints the name of every module that called `logging.basicConfig` during it.
    """
    cases: list[object] = [True, False, *MAIN_ENTRY_POINTS]

    def run(case: object) -> subprocess.CompletedProcess:
        if isinstance(case, bool):
            return run_orchestrator(case)
        return run_in_src(
            "import importlib, json, logging, sys\n"
            "callers = []\n"
            "set_up = logging.basicConfig\n"
            "def recording(*args, **kwargs):\n"
            "    callers.append(sys._getframe(1).f_globals.get('__name__'))\n"
            "    set_up(*args, **kwargs)\n"
            "logging.basicConfig = recording\n"
            f"importlib.import_module({case!r})\n"
            "print(json.dumps(callers))\n"
        )

    with ThreadPoolExecutor(max_workers=len(cases)) as pool:
        return dict(zip(cases, pool.map(run, cases)))


def test_every_entry_point_of_main_set_up_by_another_module_when_imported_has_its_test(
    orchestrator_runs,
):
    """Every entry point of `main` that needs its own logging set-up has a test of it.

    One needs it when another module calls `logging.basicConfig` while the entry point is imported:
    that call would hide a missing set-up of the entry point's own.
    """
    assert "main.orchestrator" in MAIN_ENTRY_POINTS
    for module in MAIN_ENTRY_POINTS:
        assert orchestrator_runs[module].returncode == 0, orchestrator_runs[module].stderr
    set_up_by_another = {
        module
        for module in MAIN_ENTRY_POINTS
        if set(json.loads(orchestrator_runs[module].stdout)) - {module}
    }

    assert set_up_by_another <= HARNESSED.keys()
    for path, test in HARNESSED.values():
        assert f"\ndef {test}(" in (SRC / path).read_text()


def test_the_orchestrator_writes_its_info_records_to_stderr(orchestrator_runs):
    run = orchestrator_runs[True]

    assert run.returncode == 0, run.stderr
    assert f"INFO:main.orchestrator:{MESSAGE}" in run.stderr.splitlines()


def test_without_logging_set_up_the_orchestrator_s_info_records_are_lost(orchestrator_runs):
    """The check above fails when nothing sets the root logger up."""
    run = orchestrator_runs[False]

    assert run.returncode == 0, run.stderr
    assert f"INFO:main.orchestrator:{MESSAGE}" not in run.stderr.splitlines()
