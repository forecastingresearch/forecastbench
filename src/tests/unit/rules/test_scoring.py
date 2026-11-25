"""The scoring rules: the score each puts beside every forecast."""

import pandas as pd

from rules.scoring import brier


def test_brier_is_the_squared_distance_of_the_forecast_from_the_resolution():
    forecasts = pd.DataFrame({"forecast": [0.9, 0.2, 0.5], "resolved_to": [1.0, 1.0, 0.37]})

    scored = brier(forecasts)

    assert scored["brier_score"].tolist() == [
        (0.9 - 1.0) ** 2,
        (0.2 - 1.0) ** 2,
        (0.5 - 0.37) ** 2,
    ]
    assert scored[["forecast", "resolved_to"]].equals(forecasts)


def test_brier_leaves_the_frame_it_is_given_as_it_was():
    forecasts = pd.DataFrame({"forecast": [0.9], "resolved_to": [1.0]})

    brier(forecasts)

    assert list(forecasts.columns) == ["forecast", "resolved_to"]
