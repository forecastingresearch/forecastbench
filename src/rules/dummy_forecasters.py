"""The dummy forecasters a forecasting benchmark names in `forecasters.dummy_forecasters`.

Each one forecasts every row of a question set at once, without looking at the questions.
"""

import numpy as np
from numpy.typing import NDArray

from core.plugins import DummyForecaster
from core.types import Forecast, Table


def always(p: float) -> DummyForecaster:
    """Return a forecaster that forecasts `p` on every row.

    Args:
      p (float): The forecast
    """

    def forecast(rows: Table) -> Forecast:
        return p

    return forecast


def random(rows: Table) -> NDArray[np.float64]:
    """Draw one forecast per row, uniform on [0, 1), from numpy's global generator in one call.

    Args:
      rows (Table): The rows to forecast
    """
    return np.random.rand(len(rows))


def imputed(rows: Table) -> None:
    """Forecast no row: resolving the forecast file imputes every forecast.

    Args:
      rows (Table): The rows to forecast
    """
    return None
