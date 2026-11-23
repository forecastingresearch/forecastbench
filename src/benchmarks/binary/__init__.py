"""FB Binary: probability forecasts on binary questions."""

from datetime import date

from core.benchmark import PublicationConfig
from core.types import Output
from pipeline.forecasting import ForecastingBenchmark
from rules import cadences

binary = ForecastingBenchmark(
    name="binary",
    publication=PublicationConfig(
        published_outputs={Output.QUESTION_SETS, Output.RESOLUTION_SETS},
        # Every 14 days from the first forecast due date of the tournament.
        is_publication_day=cadences.every_n_days(14, start=date(2024, 7, 21)),
    ),
)
