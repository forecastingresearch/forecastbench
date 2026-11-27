"""The call signature of every function a benchmark can supply in a config field."""

from collections.abc import Callable
from datetime import date, datetime
from typing import TYPE_CHECKING

import numpy as np
from numpy.random import RandomState
from numpy.typing import NDArray
from pandera.typing import DataFrame

from .protocols import Deps
from .types import (
    Audience,
    Candidates,
    Forecast,
    ProcessedForecastSet,
    QuestionSetFrame,
    SourceType,
    Table,
)

if TYPE_CHECKING:
    from .benchmark import QuestionSamplingConfig

# The last argument is the forecast due date at midnight, tz-aware UTC.
type Sampler = Callable[
    [Candidates, QuestionSamplingConfig, Table, RandomState | None, datetime],
    dict[Audience, DataFrame[QuestionSetFrame]],
]
# The candidates it keeps, given the candidates and the benchmark's own metadata.
type QuestionFilter = Callable[[Candidates, Table], Candidates]
# Builds the benchmark's own metadata of the questions it is given, ones it has not seen before.
type MetadataBuilder = Callable[[Candidates, Deps], Table]
type Cadence = Callable[[date], bool]
# The resolved forecasts, one row per forecast, with the rule's score of each in a column of its own.
type ScoringRule = Callable[[Table], Table]
# The scored forecasts on questions of one source type, with each adjusted score in a column named
# for the adjustment, beside the question's `question_fixed_effect`. It raises
# `QuestionsWithoutEffectError` naming the questions it estimates no effect for.
type DifficultyAdjustment = Callable[[Table, SourceType], Table]
# Why a leaderboard drops a forecast set, judged on as much of it as has been read, or None to
# keep it.
type ForecastSetFilter = Callable[[ProcessedForecastSet], str | None]
# The forecasts on the rows of a question set, one row per question and resolution date: one
# forecast for every row, one per row in their order, or None for no forecast at all.
type DummyForecaster = Callable[[Table], Forecast | NDArray[np.float64] | None]
