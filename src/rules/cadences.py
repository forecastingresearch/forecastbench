"""The cadences a benchmark or a source names: which days a recurring event falls on."""

from dataclasses import dataclass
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


@dataclass(frozen=True)
class _Weekly:
    """True on one day of the week.

    An object, not a function: a source holds its cadence as a class attribute, where a function
    would be bound as a method.
    """

    weekday: int  # Monday 0 to Sunday 6, as `date.weekday` counts

    def __call__(self, day: date) -> bool:
        return day.weekday() == self.weekday


def weekly(weekday: int) -> Cadence:
    """Return the cadence that is true on one day of every week.

    Args:
      weekday (int): The day, Monday 0 to Sunday 6, as `date.weekday` and `calendar` count
    """
    return _Weekly(weekday)
