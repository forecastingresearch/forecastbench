"""The question filters a benchmark names in `question_sampling.filters`."""

from collections.abc import Callable, Collection
from datetime import date, datetime, timedelta

import pandas as pd

from core.plugins import QuestionFilter
from core.types import Candidates, SourceType, Table

from ._due_date import due_date_midnight


def _keep_rows(
    candidates: Candidates,
    keep: Callable[[pd.DataFrame], pd.Series],
    source_types: Collection[SourceType] | None = None,
) -> Candidates:
    """Return each source's rows that `keep` marks, numbered from zero, in a new mapping.

    With `source_types`, the frames of every other source type pass whole. A frame with no rows
    is returned as it is, with its columns, without calling `keep`.
    """
    return {
        source_type: {
            source: (
                dfq
                if dfq.empty or (source_types is not None and source_type not in source_types)
                else dfq[keep(dfq)]
            ).reset_index(drop=True)
            for source, dfq in by_source.items()
        }
        for source_type, by_source in candidates.items()
    }


def in_english(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
    """Keep the questions the shared metadata marks English.

    A question whose `english` is False, or "" because it is not classified yet, is dropped.

    Args:
      candidates (Candidates): The candidates, with the shared metadata's `english` column
      meta (Table): The benchmark's own metadata, which this filter does not read
      forecast_due_date (date): The forecast due date, which this filter does not read
    """
    return _keep_rows(candidates, lambda dfq: dfq["english"].eq(True))


def not_in_category(category: str) -> QuestionFilter:
    """Return the filter that drops the questions of one category and keeps every other question.

    A question not tagged yet, whose `category` is "", is kept. The filter reads neither the
    benchmark's own metadata nor the forecast due date.

    Args:
      category (str): The category, as the shared metadata's `category` column names it
    """

    def question_filter(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        return _keep_rows(candidates, lambda dfq: dfq["category"] != category)

    return question_filter


def at_horizons(horizons: Collection[int]) -> QuestionFilter:
    """Return the filter that asks dataset questions only at the given horizons.

    Each question's `forecast_horizons` keeps the horizons in `horizons`, and a question left with
    none, or whose horizons are "N/A", is dropped. Sources that refresh only some fields of
    existing questions leave stale horizon lists in the question bank, so the horizons are enforced
    here rather than trusted from storage. Market questions pass whole.

    Args:
      horizons (Collection[int]): Days after the forecast due date a dataset question is asked at
    """
    horizons = tuple(horizons)

    def current_horizons(dfq: pd.DataFrame) -> pd.DataFrame:
        dfq = dfq.copy()
        dfq["forecast_horizons"] = dfq["forecast_horizons"].apply(
            lambda question_horizons: (
                [h for h in question_horizons if h in horizons]
                if isinstance(question_horizons, list)
                else question_horizons
            )
        )
        return dfq

    def has_horizons(dfq: pd.DataFrame) -> pd.Series:
        empty_horizons = dfq["forecast_horizons"].apply(lambda x: len(x) == 0)
        is_na = dfq["forecast_horizons"] == "N/A"
        return ~(empty_horizons | is_na)

    not_markets = [
        source_type for source_type in SourceType if source_type is not SourceType.MARKET
    ]

    def question_filter(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        trimmed = {
            source_type: {
                source: dfq if source_type is SourceType.MARKET else current_horizons(dfq)
                for source, dfq in by_source.items()
            }
            for source_type, by_source in candidates.items()
        }
        return _keep_rows(trimmed, has_horizons, not_markets)

    return question_filter


def _market_datetimes(dfq: pd.DataFrame) -> list[list[datetime]]:
    """Return each market's known close and resolution datetimes, in its row order.

    The question bank stores "N/A" for a datetime it does not know yet, e.g. the resolution
    datetime of a market that has not resolved.
    """
    return [
        [datetime.fromisoformat(value) for value in (close, resolution) if value != "N/A"]
        for close, resolution in zip(
            dfq["market_info_close_datetime"], dfq["market_info_resolution_datetime"]
        )
    ]


def market_resolves_within(min_days: int, max_days: int) -> QuestionFilter:
    """Return the filter that keeps the markets resolving inside a window after the due date.

    A market resolves too soon when its close datetime or its resolution datetime is at or before
    the end of the forecast due date plus `min_days`, and too late when either is after the due
    date's midnight plus `max_days`; it is kept when it is neither, and so is a market with no
    known datetime. The due date's midnight is `rules._due_date.due_date_midnight`, from which the
    sampler bins the markets too. Dataset questions pass whole.

    Args:
      min_days (int): Days after the end of the due date within which a market resolves too soon
      max_days (int): Days after the due date's midnight beyond which a market resolves too late
    """

    def question_filter(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        midnight = due_date_midnight(forecast_due_date)
        too_soon_cutoff = midnight.replace(
            hour=23, minute=59, second=59, microsecond=999999
        ) + timedelta(days=min_days)
        too_late_cutoff = midnight + timedelta(days=max_days)

        def resolves_within(dfq: pd.DataFrame) -> pd.Series:
            return pd.Series(
                [
                    not any(dt <= too_soon_cutoff for dt in datetimes)
                    and all(dt <= too_late_cutoff for dt in datetimes)
                    for datetimes in _market_datetimes(dfq)
                ],
                index=dfq.index,
                dtype=bool,
            )

        return _keep_rows(candidates, resolves_within, [SourceType.MARKET])

    return question_filter
