"""`core` depends on nothing: no other project module, and no package a job bundle lacks.

Every deploy bundle stages `src/core`, so an import here that some bundle cannot satisfy fails that
job at startup.
"""

import ast
import sys
from pathlib import Path

import pytest

from tests._harness.logging_changes import first_import_that_changes_logging

CORE = Path(__file__).resolve().parents[2] / "core"
# What a job that reaches a `core` module installs. pandas and pandera, and numpy as pandas needs
# it. pytz and dateutil for `core/dates.py` only: the jobs that import it, the 22 job entry points
# under `orchestration/`, pin `pandas>=2.2.2,<3.0`, and pandas 2 requires both; the image's root
# `requirements.txt` names both. `compress_buckets` stages `core` and imports `core.decorator` only.
THIRD_PARTY = {"dateutil", "numpy", "pandas", "pandera", "pytz"}


def imported_top_level_modules(path: Path) -> set[str]:
    modules = set()
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.Import):
            modules.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0:
            modules.add(node.module.split(".")[0])
    return modules


@pytest.mark.parametrize("path", sorted(CORE.glob("*.py")), ids=lambda path: path.name)
def test_core_module_imports_only_core_the_standard_library_and_what_every_bundle_has(path):
    allowed = {"core"} | THIRD_PARTY | set(sys.stdlib_module_names)

    assert imported_top_level_modules(path) <= allowed


def test_importing_core_sets_no_logging_up():
    """No `core` module configures logging when imported: each entry point sets its own up.

    The check fails when an import changes the handlers or the level of the root logger or of any
    named logger.
    """
    modules = ["core"] + sorted(
        f"core.{path.stem}" for path in CORE.glob("*.py") if path.stem != "__init__"
    )

    run = first_import_that_changes_logging(modules)

    assert run.returncode == 0, run.stderr
    assert run.stdout == ""
