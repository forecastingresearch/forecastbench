"""The forecast set filters: which forecast sets a leaderboard keeps at each threshold, and why."""

import logging
from datetime import date, datetime

import pandas as pd
import pytest

from core.types import ProcessedForecastSet, SourceType
from rules.forecast_set_filters import (
    at_least_days_old,
    leaderboard_eligible,
    max_imputed_pct,
    min_resolved_questions,
)

NIGHT = date(2026, 6, 1)
SOURCE_TYPES = {"fred": SourceType.DATASET, "kalshi": SourceType.MARKET}
TEAM = {"organization": "Anthral Labs", "model_organization": "Anthral Labs", "model": "a-1"}


def forecast_set(round_name: str = "2026-03-01", **parts) -> ProcessedForecastSet:
    return ProcessedForecastSet(
        round_name=round_name,
        forecast_due_date=datetime.strptime(round_name, "%Y-%m-%d").date(),
        night=NIGHT,
        source_types=SOURCE_TYPES,
        **parts,
    )


def forecasts(
    *, market: int = 20, imputed_market: int = 0, dataset: int = 20, **more
) -> pd.DataFrame:
    """Forecasts on `market` market and `dataset` resolved dataset questions, the first imputed."""
    rows = [
        {"source": "kalshi", "resolved": i % 2 == 0, "imputed": i < imputed_market}
        for i in range(market)
    ] + [{"source": "fred", "resolved": True, "imputed": False} for _ in range(dataset)]
    rows += [
        {"source": "fred", "resolved": False, "imputed": True}
        for _ in range(more.get("unresolved_imputed_dataset", 0))
    ]
    return pd.DataFrame(rows)


@pytest.fixture(autouse=True)
def no_records(caplog: pytest.LogCaptureFixture):
    """A filter says why it drops a forecast set and logs nothing: the step does."""
    with caplog.at_level(logging.DEBUG):
        yield
    assert caplog.records == []


class TestAtLeastDaysOld:
    def test_keeps_a_round_exactly_old_enough_and_drops_one_a_day_younger(self):
        drop = at_least_days_old(50)

        assert drop(forecast_set("2026-04-12")) is None
        assert drop(forecast_set("2026-04-13")) == (
            "Forecast due date 2026-04-13 is less than 50 days old."
        )


class TestMinResolvedQuestions:
    def counts(self, market: int, dataset: int) -> dict[SourceType, int]:
        return {SourceType.MARKET: market, SourceType.DATASET: dataset}

    @pytest.mark.parametrize(
        "market, dataset, kept",
        [(50, 225, True), (49, 225, False), (50, 224, False), (49, 224, False)],
    )
    def test_keeps_a_round_with_at_least_each_count(self, market, dataset, kept):
        drop = min_resolved_questions(market=50, dataset=225)

        assert (drop(forecast_set(resolved_in_round=self.counts(market, dataset))) is None) is kept

    def test_a_count_of_zero_checks_nothing(self):
        drop = min_resolved_questions(dataset=225)

        assert drop(forecast_set(resolved_in_round=self.counts(0, 225))) is None

    def test_says_why_it_drops_a_round_the_market_count_first(self):
        drop = min_resolved_questions(market=50, dataset=225)

        reason = drop(forecast_set("2026-3-01", resolved_in_round=self.counts(49, 224)))

        assert reason == (
            "Excluding forecast due date 2026-3-01: 49 resolved market_resolved questions "
            "(minimum required: 50)."
        )

    def test_says_why_it_drops_a_round_short_of_dataset_questions(self):
        drop = min_resolved_questions(market=50, dataset=225)

        reason = drop(forecast_set(resolved_in_round=self.counts(50, 224)))

        assert reason == (
            "Excluding forecast due date 2026-03-01: 224 resolved dataset questions "
            "(minimum required: 225)."
        )

    def test_keeps_a_round_not_counted_yet(self):
        assert min_resolved_questions(market=50, dataset=225)(forecast_set()) is None


class TestLeaderboardEligible:
    @pytest.mark.parametrize("stored, kept", [(True, True), (False, False), (None, False)])
    def test_keeps_a_forecast_set_stored_as_eligible(self, stored, kept):
        fields = {**TEAM, "leaderboard_eligible": stored}

        assert (leaderboard_eligible(forecast_set(fields=fields)) is None) is kept

    def test_keeps_a_forecast_set_not_read_yet(self):
        assert leaderboard_eligible(forecast_set()) is None


class TestMaxImputedPct:
    drop = staticmethod(max_imputed_pct(5))

    def test_keeps_exactly_the_share_and_drops_one_forecast_more(self):
        assert (
            self.drop(forecast_set(fields=TEAM, forecasts=forecasts(market=60, imputed_market=3)))
            is None
        )
        assert self.drop(
            forecast_set(fields=TEAM, forecasts=forecasts(market=60, imputed_market=4))
        )

    def test_judges_all_forecasts_then_market_then_resolved_dataset_forecasts(self):
        # 2 of 100 forecasts imputed, but 2 of 20 market forecasts.
        assert self.drop(
            forecast_set(fields=TEAM, forecasts=forecasts(market=20, imputed_market=2, dataset=80))
        )
        # Imputed forecasts on unresolved dataset questions count among all forecasts only.
        assert (
            self.drop(
                forecast_set(
                    fields=TEAM,
                    forecasts=forecasts(market=60, dataset=60, unresolved_imputed_dataset=5),
                )
            )
            is None
        )

    def test_drops_a_set_over_the_share_overall_before_reading_which_questions_resolved(self):
        df = forecasts(imputed_market=20).drop(columns="resolved")

        assert self.drop(forecast_set(fields=TEAM, forecasts=df))

    def test_says_which_forecast_set_it_drops(self):
        reason = self.drop(forecast_set(fields=TEAM, forecasts=forecasts(imputed_market=20)))

        assert reason == "Ignoring Anthral Labs a-1—imputed cutoff exceeded."

    def test_keeps_the_benchmark_s_own_forecast_sets(self):
        own = {"organization": "ForecastBench", "model_organization": "ForecastBench", "model": "x"}

        assert self.drop(forecast_set(fields=own, forecasts=forecasts(imputed_market=20))) is None

    def test_keeps_a_forecast_set_whose_forecasts_are_not_read_yet(self):
        assert self.drop(forecast_set(fields=TEAM)) is None
