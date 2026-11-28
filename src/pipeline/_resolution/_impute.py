"""Impute missing forecasts."""

import logging

import pandas as pd

from core.constants import BENCHMARK_NAME, IMPUTED_FORECASTER

logger = logging.getLogger(__name__)


def impute_missing_forecasts(
    df: pd.DataFrame,
    organization: str,
    model_organization: str,
    model: str,
    market_sources: list[str],
) -> pd.DataFrame:
    """Fill in np.nan forecast values with context-appropriate forecasts.

    - Default imputation: 0.5
    - `IMPUTED_FORECASTER`: market_value_on_due_date

    The second applies to market questions, those of `market_sources`, of FRI's own
    `IMPUTED_FORECASTER`.
    """
    logger.info("Impute missing forecasts.")
    df["forecast"] = df["forecast"].astype(float)
    df["imputed"] = False
    n_orig = df["forecast"].isna().sum()
    if n_orig == 0:
        logger.info("No missing values → nothing to impute.")
        return df
    logger.info(f" Found {n_orig:,} missing values to impute.")

    df.loc[df["forecast"].isna(), "imputed"] = True
    df.loc[df["imputed"], "forecast"] = 0.5
    if organization == BENCHMARK_NAME and model_organization == BENCHMARK_NAME:
        market_imputed_mask = (df["source"].isin(market_sources)) & df["imputed"]
        if model == IMPUTED_FORECASTER:
            df.loc[market_imputed_mask, "forecast"] = df["market_value_on_due_date"]
    return df
