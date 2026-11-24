"""The scoring rules: each scores every forecast of a frame."""

from core.types import Table


def brier(forecasts: Table) -> Table:
    """Return the forecasts with each one's Brier score, in a `brier_score` column.

    Args:
      forecasts (Table): One row per forecast, with its `forecast` and what it `resolved_to`
    """
    df = forecasts.copy()
    df["brier_score"] = (df["forecast"] - df["resolved_to"]) ** 2
    return df
