"""The call signature of every function a benchmark can supply in a config field."""

from collections.abc import Callable
from datetime import date, datetime
from typing import TYPE_CHECKING

import numpy as np
from numpy.random import RandomState
from numpy.typing import NDArray
from pandera.typing import DataFrame

from .types import (
    Audience,
    Candidates,
    Forecast,
    QuestionSetFrame,
    Table,
)

if TYPE_CHECKING:
    from .benchmark import QuestionSamplingConfig


# The last two: the forecast due date at midnight, and whether to show the sampling plots.
type Sampler = Callable[
    [Candidates, QuestionSamplingConfig, Table, RandomState | None, datetime, bool],
    dict[Audience, DataFrame[QuestionSetFrame]],
]

type Cadence = Callable[[date], bool]

# The forecasts on the rows of a question set, one row per question and resolution date: one
# forecast for every row, one per row in their order, or None for no forecast at all.
type DummyForecaster = Callable[[Table], Forecast | NDArray[np.float64] | None]
