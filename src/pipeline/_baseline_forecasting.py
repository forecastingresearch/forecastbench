"""The rows the baseline forecasters forecast on a question set."""

from collections.abc import Collection, Sequence

import pandas as pd

from core.types import make_columns_hashable


def forecast_rows(
    questions: pd.DataFrame, market_sources: Collection[str], dataset_sources: Sequence[str]
) -> pd.DataFrame:
    """Return the rows of a baseline forecast file on a question set, with no forecast yet.

    One row per market question, and one per resolution date of any other question. The rows are
    ordered by source and resolution date, and then the rows of each dataset source are moved to
    the end in the order of `dataset_sources`. A row's
    `resolution_date` is its ISO date, or None for a market question.

    Args:
      questions (pd.DataFrame): The questions of the set, one row per question, with `id`,
        `source` and `resolution_dates`
      market_sources (Collection[str]): The names of the market sources
      dataset_sources (Sequence[str]): The names of the dataset sources, in order

    Returns:
      rows (pd.DataFrame): `id`, `source`, `forecast`, `resolution_date` and `reasoning`, the
        forecast None and the reasoning empty
    """
    df = questions[["id", "source", "resolution_dates"]].copy()
    df["reasoning"] = ""
    df["forecast"] = None
    df = make_columns_hashable(df)

    df["resolution_dates"] = df.apply(
        lambda x: [] if x["source"] in market_sources else x["resolution_dates"],
        axis=1,
    )
    df = df.explode("resolution_dates", ignore_index=True)
    df.rename(columns={"resolution_dates": "resolution_date"}, inplace=True)
    df["resolution_date"] = pd.to_datetime(df["resolution_date"]).dt.date
    df = df.sort_values(by=["source", "resolution_date"], ignore_index=True)

    for source in dataset_sources:
        mask = df["source"] == source
        df = pd.concat([df[~mask].copy(), df[mask].copy()], ignore_index=True)

    df = df[["id", "source", "forecast", "resolution_date", "reasoning"]]
    df["resolution_date"] = df["resolution_date"].astype(str).replace("NaT", None)
    return df
