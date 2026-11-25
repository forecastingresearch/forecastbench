"""The helpers any benchmark's steps call."""

from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from main.registries import SOURCES
from pipeline.shared import is_stale

THURSDAY = date(2026, 10, 15)
WEDNESDAY = THURSDAY - timedelta(days=1)


@pytest.mark.parametrize("name", ["kalshi", "fred", "yfinance"])
def test_a_source_updated_every_night_is_stale_through_any_night_but_tonight(name):
    source = SOURCES[name]

    assert not is_stale(source, THURSDAY, THURSDAY)
    assert is_stale(source, WEDNESDAY, THURSDAY)
    assert is_stale(source, THURSDAY - timedelta(days=30), THURSDAY)


def test_a_source_current_through_a_later_night_is_not_stale_as_on_a_rerun_of_a_past_night():
    assert not is_stale(SOURCES["kalshi"], THURSDAY + timedelta(days=38), THURSDAY)


def test_acled_is_stale_through_a_night_older_than_the_last_wednesday():
    acled = SOURCES["acled"]

    for night in [WEDNESDAY + timedelta(days=n) for n in range(7)]:
        assert not is_stale(acled, WEDNESDAY, night), night
        assert is_stale(acled, WEDNESDAY - timedelta(days=1), night), night
    # On the next Wednesday it must be current through that Wednesday.
    next_wednesday = WEDNESDAY + timedelta(days=7)
    assert is_stale(acled, WEDNESDAY, next_wednesday)
    assert not is_stale(acled, next_wednesday, next_wednesday)


def test_a_cadence_that_says_no_night_of_the_year_fails():
    never = SimpleNamespace(name="never", cadence=lambda night: False)

    with pytest.raises(ValueError, match="`never` says none of the year's nights"):
        is_stale(never, THURSDAY, THURSDAY)
