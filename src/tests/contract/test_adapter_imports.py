"""No adapter configures logging when imported.

Each entry point sets its own logging up. The check names every module of `src/adapters`, found by
a glob, so a new adapter is covered when it is added, and fails when an import changes the handlers
or the level of the root logger or of any named logger.
"""

from pathlib import Path

from tests._harness.logging_changes import first_import_that_changes_logging

SRC = Path(__file__).resolve().parents[2]

ADAPTERS = SRC / "adapters"

MODULES = ["adapters"] + sorted(
    f"adapters.{path.stem}" for path in ADAPTERS.glob("*.py") if path.stem != "__init__"
)


def test_importing_the_adapters_sets_no_logging_up():
    run = first_import_that_changes_logging(MODULES)

    assert run.returncode == 0, run.stderr
    assert run.stdout == ""
