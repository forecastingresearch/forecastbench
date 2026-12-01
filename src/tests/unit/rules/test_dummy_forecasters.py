"""The dummy forecasters: what each puts in the forecast column of a question set's rows."""

import numpy as np
import pandas as pd
import pytest

from rules.dummy_forecasters import always, imputed, random


def rows(n: int) -> pd.DataFrame:
    """Rows as a forecast file holds them, before any forecast."""
    return pd.DataFrame(
        {
            "id": [f"q{i}" for i in range(n)],
            "source": "fred",
            "forecast": None,
            "resolution_date": "2026-05-17",
            "reasoning": "",
        }
    )


def forecast_column(forecaster, n: int) -> list:
    forecasts = rows(n)
    forecasts["forecast"] = forecaster(forecasts)
    return forecasts["forecast"].tolist()


@pytest.mark.parametrize("p", [0.5, 1.0, 0.0])
def test_always_forecasts_the_same_probability_on_every_row(p):
    assert forecast_column(always(p), 4) == [p] * 4


def test_random_draws_one_forecast_per_row_from_numpy_s_global_generator():
    state = np.random.get_state()
    try:
        np.random.seed(7)
        forecasts = forecast_column(random, 5)
        after = np.random.rand()
    finally:
        np.random.set_state(state)

    expected = np.random.RandomState(7).rand(6)
    assert forecasts == expected[:5].tolist()
    assert after == expected[5]
    assert all(0 <= forecast < 1 for forecast in forecasts)


def test_random_forecasts_no_row_of_an_empty_set():
    assert forecast_column(random, 0) == []


def test_imputed_leaves_every_row_without_a_forecast():
    assert forecast_column(imputed, 3) == [None] * 3
