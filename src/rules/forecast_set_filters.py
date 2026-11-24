"""The forecast set filters: whether a leaderboard keeps a forecast set, and if not, why.

A filter returns the reason it drops a forecast set, or None to keep it. A leaderboard asks its
filters about a forecast set each time it has read more of it, so a filter keeps a set whose part
it judges is not read yet.
"""

from datetime import timedelta

from core.constants import BENCHMARK_NAME
from core.plugins import ForecastSetFilter
from core.types import ProcessedForecastSet, SourceType, Table


def at_least_days_old(days: int) -> ForecastSetFilter:
    """Return the filter that keeps the forecast sets due at least `days` before the night.

    Args:
      days (int): The least number of days between the forecast due date and the night
    """

    def at_least_days_old(forecast_set: ProcessedForecastSet) -> str | None:
        if forecast_set.forecast_due_date <= forecast_set.night - timedelta(days=days):
            return None
        return f"Forecast due date {forecast_set.round_name} is less than {days} days old."

    return at_least_days_old


def min_resolved_questions(*, market: int = 0, dataset: int = 0) -> ForecastSetFilter:
    """Return the filter that keeps the rounds with enough resolved questions of each source type.

    A round's resolved questions are counted in its reference forecast set. The market count is
    checked first, then the dataset count. A count of 0 checks nothing.

    Args:
      market (int): The least number of resolved market questions
      dataset (int): The least number of resolved dataset questions
    """
    minimums = [
        (SourceType.MARKET, "market_resolved", market),
        (SourceType.DATASET, "dataset", dataset),
    ]

    def min_resolved_questions(forecast_set: ProcessedForecastSet) -> str | None:
        if forecast_set.resolved_in_round is None:
            return None
        for source_type, questions, minimum in minimums:
            n_resolved = forecast_set.resolved_in_round[source_type]
            if minimum and n_resolved < minimum:
                return (
                    f"Excluding forecast due date {forecast_set.round_name}: "
                    f"{n_resolved} resolved {questions} questions "
                    f"(minimum required: {minimum})."
                )
        return None

    return min_resolved_questions


def leaderboard_eligible(forecast_set: ProcessedForecastSet) -> str | None:
    """Keep the forecast sets stored as eligible for the leaderboards."""
    if forecast_set.fields is None or forecast_set.fields.get("leaderboard_eligible"):
        return None
    return "Not eligible for the leaderboards."


def max_imputed_pct(pct: float) -> ForecastSetFilter:
    """Return the filter that drops a forecast set with too many imputed forecasts.

    A set is dropped when more than `pct` percent of its forecasts are imputed, or of its
    forecasts on market questions, or of those on resolved dataset questions, judged in that
    order, each only when the one before passed. The benchmark's own forecast sets are kept.

    Args:
      pct (float): The largest share of imputed forecasts kept, in percent
    """

    def max_imputed_pct(forecast_set: ProcessedForecastSet) -> str | None:
        if forecast_set.forecasts is None or forecast_set.fields is None:
            return None
        fields = forecast_set.fields
        if (
            fields.get("organization") == BENCHMARK_NAME
            and fields.get("model_organization") == BENCHMARK_NAME
        ):
            return None

        def over_cutoff(df: Table) -> bool:
            return df["imputed"].mean() * 100 > pct

        df = forecast_set.forecasts
        over = over_cutoff(df)
        if not over:
            source_type = df["source"].map(forecast_set.source_types)
            resolved = df["resolved"].astype(bool)
            over = over_cutoff(df[source_type == SourceType.MARKET]) or over_cutoff(
                df[(source_type == SourceType.DATASET) & resolved]
            )
        if over:
            return f"Ignoring {fields['organization']} {fields['model']}—imputed cutoff exceeded."
        return None

    return max_imputed_pct
