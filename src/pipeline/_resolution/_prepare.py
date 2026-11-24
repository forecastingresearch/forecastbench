"""Prepare and validate forecast files for resolution."""

import logging

import pandas as pd
from pandas._libs.tslibs.np_datetime import OutOfBoundsDatetime

from core.types import make_columns_hashable

logger = logging.getLogger(__name__)

_VALID_FORECAST_KEYS = [
    "id",
    "source",
    "direction",
    "forecast",
    "resolution_date",
    "reasoning",
]


def convert_and_bound_dates(date_str):
    """Safely convert dates to datetime, setting max date for dates that are too large."""
    try:
        return pd.to_datetime(date_str)
    except OutOfBoundsDatetime, OverflowError:
        return pd.Timestamp("2262-04-11")


def check_and_prepare_forecast_file(
    df: pd.DataFrame,
    forecast_due_date: str,
    organization: str,
    valid_resolution_dates: list[str],
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Check and prepare the organization's forecast file.

    Args:
        df: Organization's forecasts DataFrame.
        forecast_due_date: Date as YYYY-MM-DD.
        organization: The organization that created the forecasts.
        valid_resolution_dates: ISO dates asked in the question set this file was forecast on.
            Dataset forecasts on any other date are dropped.
        market_sources: The names of the market sources.
        dataset_sources: The names of the dataset sources. Forecasts on any other source are
            dropped.

    Returns:
        Validated DataFrame ready for resolution.
    """
    df = df.drop(columns=[col for col in df.columns if col not in _VALID_FORECAST_KEYS])
    if "reasoning" in df.columns:
        df = df.drop(columns=["reasoning"])

    # Drop invalid sources
    df_len = len(df)
    df["source"] = df["source"].str.lower()
    df = df[df["source"].isin(market_sources + dataset_sources)]
    if df_len != len(df):
        logger.warning(
            f"Preparing {organization} dataframe: Dropped {df_len - len(df)} rows because of "
            "invalid data sources."
        )

    # Drop invalid forecasts
    df_len = len(df)
    df = df[~df["forecast"].isna()]
    df = df[(df["forecast"] >= 0) & (df["forecast"] <= 1)]
    if df_len != len(df):
        logger.warning(
            f"Preparing {organization} dataframe: Dropped {df_len - len(df)} rows because of "
            "invalid forecasts."
        )

    # Drop invalid resolution dates for dataset questions and overwrite all resolution dates for
    # market questions
    df_len = len(df)
    df["resolution_date"] = df["resolution_date"].str.slice(0, 10)
    df = df[
        df["source"].isin(market_sources)
        | (
            (df["source"].isin(dataset_sources))
            & (df["resolution_date"].isin(valid_resolution_dates))
        )
    ]
    df.loc[df["source"].isin(market_sources), "resolution_date"] = pd.NaT
    df["resolution_date"] = df["resolution_date"].apply(convert_and_bound_dates)
    if df_len != len(df):
        logger.warning(
            f"Preparing {organization} dataframe: Dropped {df_len - len(df)} rows because of "
            "invalid dates."
        )

    # Add forecast due date
    df["forecast_due_date"] = pd.to_datetime(forecast_due_date)

    # Make columns hashable
    df = make_columns_hashable(df)

    # Ensure no duplicate forecasts for dataset questions
    df_dataset = df[df["source"].isin(dataset_sources)]
    df_tmp = df_dataset.drop_duplicates(
        subset=["id", "source", "resolution_date", "direction"], keep="first", ignore_index=True
    )
    if len(df_tmp) != len(df_dataset):
        dropped_rows = (
            df_dataset.merge(
                df_tmp,
                on=["id", "source", "resolution_date", "direction"],
                how="left",
                indicator=True,
            )
            .query('_merge == "left_only"')
            .drop("_merge", axis=1)
        )
        logger.debug(f"Dropped duplicate rows:\n{dropped_rows}")
        msg = f"Duplicate Rows encountered in {organization} forecast file."
        logger.error(msg)
        raise ValueError(msg)

    return df


def set_resolution_dates(
    df: pd.DataFrame,
    df_question_resolutions: pd.DataFrame,
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Set resolution dates by merging forecast file with resolved question set.

    Args:
        df: Prepared forecast DataFrame.
        df_question_resolutions: Resolved question set DataFrame.
        market_sources: The names of the market sources.
        dataset_sources: The names of the dataset sources.

    Returns:
        Merged DataFrame with resolution dates set.
    """
    logger.info("Setting resolution dates.")

    df_market_sources = df[df["source"].isin(market_sources)].copy()
    df_dataset_sources = df[df["source"].isin(dataset_sources)].copy()

    # Market questions: drop resolution_date, join on existing resolution dates
    df_market_sources = df_market_sources.drop(
        columns=["resolution_date"] if "resolution_date" in df_market_sources.columns else []
    )
    df_market_sources = pd.merge(
        df_question_resolutions[df_question_resolutions["source"].isin(market_sources)],
        df_market_sources,
        how="left",
        on=["id", "source", "direction", "forecast_due_date"],
    )

    # Data questions: match on resolution_date too
    df_dataset_sources = pd.merge(
        df_question_resolutions[df_question_resolutions["source"].isin(dataset_sources)],
        df_dataset_sources,
        how="left",
        on=["id", "source", "direction", "forecast_due_date", "resolution_date"],
    )

    df = pd.concat([df_market_sources, df_dataset_sources], ignore_index=True)
    return df
