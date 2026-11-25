"""Every step the image's worker runs and every unit of both registries import, each on its own.

One CI test imports every stage function and every entry of both registries, so a broken import
fails here and not in the task that happens to need it. Each import runs in a fresh interpreter,
offline and without credentials, side by side:

- each step of each registered benchmark's pipeline and each closing stage, found from the
  registries and the stage tables, is resolved from its graph name as the worker resolves it; its
  `run` is reached from its module by name, and every module the function imports when it runs is
  imported;
- each entry of `BENCHMARKS` and `SOURCES` is looked up through its registry with nothing else of
  the project loaded, so a module that leans on another's import fails, and the lookup returns a
  `Benchmark` or a source under the name it is registered by.

The global stages that launch today's jobs (`main.legacy_stages`) run those jobs' entry points,
which `test_offline_imports.py` imports.
"""

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from main.registries import BENCHMARKS, SOURCES
from pipeline.global_stages import CLOSING_STAGES

SRC = Path(__file__).resolve().parents[2]

# The graph name of every step the worker runs: `<benchmark>.<step>`, or a closing stage's name.
STEPS = [
    *(f"{name}.{step}" for name in BENCHMARKS for step in BENCHMARKS[name].pipeline),
    *CLOSING_STAGES,
]

STEP = """
import ast, functools, importlib, inspect, textwrap
from main.worker import read_step
_unit, stage = read_step({name!r})
function = getattr(stage.run, "__func__", stage.run)
module = importlib.import_module(function.__module__)
assert functools.reduce(getattr, function.__qualname__.split("."), module) is function
for node in ast.walk(ast.parse(textwrap.dedent(inspect.getsource(function)))):
    if isinstance(node, ast.Import):
        for alias in node.names:
            importlib.import_module(alias.name)
    elif isinstance(node, ast.ImportFrom):
        name = "." * node.level + (node.module or "")
        imported = importlib.import_module(name, module.__package__)
        for alias in node.names:
            if not hasattr(imported, alias.name):
                importlib.import_module(f"{{imported.__name__}}.{{alias.name}}")
print(f"{{function.__module__}}:{{function.__qualname__}}")
"""

UNIT = """
import sys
from core.benchmark import Benchmark
from main.registries import {registry}
loaded = sorted(module for module in sys.modules if module.split(".")[0] in {project!r})
assert loaded == [], loaded
unit = {registry}[{name!r}]
if {registry!r} == "SOURCES":
    from sources._base import BaseSource
    assert isinstance(unit, BaseSource), type(unit)
else:
    assert isinstance(unit, Benchmark), type(unit)
print(f"{{type(unit).__module__}}:{{type(unit).__qualname__}}:{{unit.name}}")
"""

# The project's packages but `core` and `main`, none of which a lookup may find already loaded.
PROJECT = (
    "adapters",
    "benchmarks",
    "helpers",
    "metadata",
    "orchestration",
    "pipeline",
    "rules",
    "sources",
)


def run_offline(code: str) -> subprocess.CompletedProcess:
    """Run the code from `src` in a fresh interpreter, with the network blocked and no credentials."""
    return subprocess.run(
        [sys.executable, "-c", f"from tests._harness import network\nnetwork.install()\n{code}"],
        cwd=SRC,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/tmp"),
            "PYTHONPATH": str(SRC),
            "GOOGLE_APPLICATION_CREDENTIALS": "/nonexistent",
            "MPLCONFIGDIR": "/tmp/fb_mplconfig",
            "XDG_CACHE_HOME": "/tmp/fb_xdg_cache",
        },
        capture_output=True,
        text=True,
        timeout=300,
    )


@pytest.fixture(scope="module")
def runs() -> dict[tuple[str, str], subprocess.CompletedProcess]:
    """Every import, side by side, by its kind and name."""
    cases = {("step", name): STEP.format(name=name) for name in STEPS}
    for registry, names in (("BENCHMARKS", BENCHMARKS), ("SOURCES", SOURCES)):
        for name in names:
            cases[(registry, name)] = UNIT.format(registry=registry, name=name, project=PROJECT)
    with ThreadPoolExecutor(max_workers=len(cases)) as pool:
        return dict(zip(cases, pool.map(run_offline, cases.values())))


def test_the_image_runs_steps_of_every_benchmark_and_the_closing_stages():
    assert set(BENCHMARKS) and set(CLOSING_STAGES)
    assert {name.partition(".")[0] for name in STEPS if "." in name} == set(BENCHMARKS)
    assert set(CLOSING_STAGES) <= set(STEPS)


@pytest.mark.parametrize("name", STEPS)
def test_every_step_the_worker_runs_imports(runs, name):
    run = runs[("step", name)]

    assert run.returncode == 0, run.stderr[-3000:]
    assert run.stdout.strip()


@pytest.mark.parametrize(
    "registry, name",
    [("BENCHMARKS", name) for name in BENCHMARKS] + [("SOURCES", name) for name in SOURCES],
)
def test_every_registered_unit_imports_alone_under_its_name(runs, registry, name):
    run = runs[(registry, name)]

    assert run.returncode == 0, run.stderr[-3000:]
    assert run.stdout.strip().rpartition(":")[2] == name
