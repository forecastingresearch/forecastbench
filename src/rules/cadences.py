"""The cadences a benchmark or a source names: which days a recurring event falls on."""

from datetime import date

from core.plugins import Cadence


def every_n_days(n: int, start: date) -> Cadence:
    """Return the cadence that is true on `start` and every `n` days from it, before it too.

    Args:
      n (int): The days between two days of the cadence
      start (date): One day of the cadence
    """

    def cadence(day: date) -> bool:
        return (day - start).days % n == 0

    return cadence
