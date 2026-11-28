"""ACLED shared helpers.

Light home of ACLED's pure computation, the aggregations its questions resolve on, which
`sources.acled` calls: the module imports only pandas and the lightweight metadata layer at load
time. The ``SOURCE_INTRO``/``RESOLUTION_CRITERIA`` constants are kept as a backwards-compatible
re-export of ``_metadata`` and are no longer read by ``question_curation``.
"""

from datetime import timedelta

import pandas as pd

from sources._metadata import SOURCE_METADATA

SOURCE_INTRO = SOURCE_METADATA["acled"]["source_intro"]
RESOLUTION_CRITERIA = SOURCE_METADATA["acled"]["resolution_criteria"]


# ACLED has served some countries under more than one spelling, so the question bank holds
# questions under each of them. A question resolves on the events recorded under any spelling of
# its country. See issue #303.
COUNTRY_SPELLINGS = [
    {"Akrotiri and Dekhelia", "Akrotiri and Dhekelia"},
]


def country_mask(dfr: pd.DataFrame, country: str) -> pd.Series:
    """Return a mask selecting the rows of dfr recorded under any spelling of country.

    Args:
      dfr (pd.DataFrame): ACLED events, with a `country` column.
      country (str): Country name as it appears in the question.
    """
    spellings = next((s for s in COUNTRY_SPELLINGS if country in s), {country})
    return dfr["country"].isin(spellings)


def get_base_comparison_value(key, dfr, country, col, ref_date):
    """Get the base comparison value given the question template.

    Used by resolve.
    """
    if key == "last30Days.gt.30DayAvgOverPast360Days":
        return thirty_day_avg_over_past_360_days(
            dfr=dfr, country=country, col=col, ref_date=ref_date
        )
    elif key == "last30DaysTimes10.gt.30DayAvgOverPast360DaysPlus1":
        return 10 * thirty_day_avg_over_past_360_days_plus_1(
            dfr=dfr, country=country, col=col, ref_date=ref_date
        )
    raise ValueError("Invalid key.")


def sum_over_past_30_days(dfr, country, col, ref_date):
    """Sum over the 30 days before the ref_date."""
    dfc = dfr[country_mask(dfr, country)].copy()
    if dfc.empty:
        return 0

    start_date = ref_date - timedelta(days=30)
    dfc = dfc[(dfc["event_date"].dt.date >= start_date) & (dfc["event_date"].dt.date < ref_date)]
    return dfc[col].sum() if not dfc.empty else 0


def thirty_day_avg_over_past_360_days(dfr, country, col, ref_date):
    """Get the 30 day average over the 360 days before the ref_date."""
    dfc = dfr[country_mask(dfr, country)].copy()
    if dfc.empty:
        return 0

    start_date = ref_date - timedelta(days=360)
    dfc = dfc[(dfc["event_date"].dt.date >= start_date) & (dfc["event_date"].dt.date < ref_date)]
    return dfc[col].sum() / 12 if not dfc.empty else 0


def thirty_day_avg_over_past_360_days_plus_1(dfr, country, col, ref_date):
    """Get 1 plus the 30 day average over the 360 days before the ref_date."""
    return 1 + thirty_day_avg_over_past_360_days(dfr, country, col, ref_date)
