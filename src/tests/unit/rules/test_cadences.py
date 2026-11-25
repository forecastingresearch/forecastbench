"""The cadences: which days a recurring event falls on."""

import calendar
from datetime import date, timedelta

import pytest

from rules import cadences


def test_every_n_days_is_true_on_its_start_and_every_n_days_after_it():
    cadence = cadences.every_n_days(14, start=date(2024, 7, 21))

    assert cadence(date(2024, 7, 21))
    assert cadence(date(2024, 8, 4))
    assert cadence(date(2026, 10, 25))
    assert not cadence(date(2024, 7, 22))
    assert not cadence(date(2024, 8, 3))


def test_every_n_days_runs_before_its_start_on_the_same_rhythm():
    cadence = cadences.every_n_days(14, start=date(2024, 7, 21))

    assert cadence(date(2024, 7, 7))
    assert not cadence(date(2024, 7, 11))


def test_every_n_days_is_true_on_exactly_one_day_in_n():
    cadence = cadences.every_n_days(3, start=date(2026, 1, 1))
    days = [date(2025, 12, 1) + timedelta(days=n) for n in range(90)]

    assert [day for day in days if cadence(day)] == days[1::3]


@pytest.mark.parametrize("weekday", range(7))
def test_weekly_is_true_on_its_day_of_the_week_and_on_no_other(weekday):
    cadence = cadences.weekly(weekday)
    days = [date(2026, 11, 2) + timedelta(days=n) for n in range(28)]  # from a Monday

    assert [day for day in days if cadence(day)] == days[weekday::7]


def test_a_weekly_cadence_held_by_a_class_is_asked_about_the_day_it_is_given():
    class Holder:
        cadence = cadences.weekly(calendar.WEDNESDAY)

    assert Holder().cadence(date(2026, 11, 18))
    assert not Holder().cadence(date(2026, 11, 19))
