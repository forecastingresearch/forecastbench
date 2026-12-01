"""Which module, imported in a fresh interpreter, changes how records are logged."""

import os
import subprocess
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parents[2]

# Compares the root logger and every named logger, before the imports and after each one. A logger
# made by the import with no handler and level `NOTSET` is unchanged, as `getLogger(__name__)` makes
# it. A `NullHandler` is left out: a library adds one to its own logger, which emits nothing.
CODE = """\
import importlib, logging, sys

def state():
    loggers = {"": logging.getLogger(), **logging.Logger.manager.loggerDict}
    return {
        name: (
            [h for h in logger.handlers if not isinstance(h, logging.NullHandler)],
            logger.level,
        )
        for name, logger in loggers.items()
        if isinstance(logger, logging.Logger)
    }

before = state()
for module in sys.argv[1:]:
    importlib.import_module(module)
    after = state()
    changed = sorted(n for n, s in after.items() if s != before.get(n, ([], logging.NOTSET)))
    if changed:
        print(module, changed)
        break
"""


def first_import_that_changes_logging(modules: list[str]) -> subprocess.CompletedProcess:
    """Import the modules in order from `src`, offline, in a fresh interpreter.

    Prints the first module after whose import any logger's handlers or level differ from before
    the imports, with the names of those loggers ("" is the root logger); prints nothing otherwise.
    """
    return subprocess.run(
        [sys.executable, "-c", CODE, *modules],
        cwd=SRC,
        env={
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/"),
            "PYTHONPATH": str(SRC),
        },
        capture_output=True,
        text=True,
        timeout=120,
    )
