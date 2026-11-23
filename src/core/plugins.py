"""The call signature of every function a benchmark can supply in a config field."""

from collections.abc import Callable
from datetime import date

Cadence = Callable[[date], bool]
