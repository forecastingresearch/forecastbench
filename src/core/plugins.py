"""The call signature of every function a benchmark can supply in a config field."""

from collections.abc import Callable
from datetime import date, datetime
from typing import TYPE_CHECKING

from numpy.random import RandomState
from pandera.typing import DataFrame

from .types import Audience, Candidates, QuestionSetFrame, Table

if TYPE_CHECKING:
    from .benchmark import QuestionSamplingConfig

# The last two: the forecast due date at midnight, and whether to show the sampling plots.
type Sampler = Callable[
    [Candidates, QuestionSamplingConfig, Table, RandomState | None, datetime, bool],
    dict[Audience, DataFrame[QuestionSetFrame]],
]
type Cadence = Callable[[date], bool]
