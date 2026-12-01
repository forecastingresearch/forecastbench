"""Resolve all questions across sources."""

import logging
from collections.abc import Mapping
from datetime import date
from typing import cast

import numpy as np
import pandas as pd
from pandera.typing import DataFrame

from core.protocols import Source
from core.types import ExplodedQuestionSetFrame, QuestionBank, ResolveReadyFrame

logger = logging.getLogger(__name__)


def resolve_all(
    df: DataFrame[ExplodedQuestionSetFrame],
    question_bank: QuestionBank,
    sources: Mapping[str, Source],
    forecast_due_date: date,
    dataset_sources: list[str],
    *,
    night: date,
) -> tuple[DataFrame[ResolveReadyFrame], list[str]]:
    """Resolve all questions in the exploded question set.

    Args:
        df: Exploded question set DataFrame.
        question_bank: {source_name: SourceQuestionBank}.
        sources: {source_name: Source}.
        forecast_due_date: Forecast due date used for nullification gating.
        dataset_sources: The names of the dataset sources, whose unresolved rows are dropped.
        night: The night the resolution runs for; an open market resolves to its value on the day
            before it.

    Returns:
        (resolved_df, warnings_for_slack)
    """
    df = ExplodedQuestionSetFrame.validate(df)
    df = df.assign(
        resolved=False,
        resolved_to=np.nan,
        market_value_on_due_date=np.nan,
    )

    warnings_for_slack = []
    parts = []
    for source_name in df["source"].unique():
        logger.info(f"Resolving {source_name}.")
        if source_name not in sources:
            msg = f"Error in `resolve_all()`: not able to resolve {source_name}."
            logger.error(msg)
            raise ValueError(msg)

        source = sources[source_name]
        sqb = question_bank.get(source_name)
        if sqb is None:
            msg = f"Error in `resolve_all()`: {source_name}: question bank not found."
            logger.error(msg)
            raise ValueError(msg)

        dfq = sqb.dfq.copy()
        dfr = sqb.dfr.copy()
        if dfq.empty or dfr.empty:
            msg = (
                f"Error in `resolve_all()`: {source_name}: "
                f"dfq empty: {dfq.empty}. dfr empty: {dfr.empty}."
            )
            logger.error(msg)
            raise ValueError(msg)

        df_source = df[df["source"] == source_name].copy()
        df_source, source_warnings = source.resolve(
            df_source,
            dfq,
            dfr,
            forecast_due_date=forecast_due_date,
            night=night,
        )
        parts.append(df_source)
        warnings_for_slack.extend(source_warnings)

        # Log stats
        n_na = len(df_source[df_source["resolved_to"].isna()])
        n_dates = len(df_source["resolution_date"].unique())
        combo_mask = df_source["id"].apply(lambda x: isinstance(x, tuple))
        n_combo = int(len(df_source[combo_mask]) / n_dates) if n_dates > 0 else 0
        n_single = int(len(df_source[~combo_mask]) / n_dates) if n_dates > 0 else 0
        logger.info(
            f"* Resolving {source_name}: #NaN {n_na}/{len(df_source)} Total for "
            f"{n_dates} dates, {n_single} single & {n_combo} combo questions."
        )

    # Each part is what a source's `resolve` returns, a `ResolveReadyFrame`.
    df_resolved = cast(DataFrame[ResolveReadyFrame], pd.concat(parts, ignore_index=True))

    # Remove unresolved data-source rows
    n_pre_drop = len(df_resolved)
    df_resolved = df_resolved[
        ~(df_resolved["source"].isin(dataset_sources) & (~df_resolved["resolved"]))
    ]
    unresolved_drop = n_pre_drop - len(df_resolved)
    if unresolved_drop > 0:
        logger.info(f"Dropped {unresolved_drop:,} dataset questions that have not yet resolved.")

    # Remove NaN resolved_to rows
    n_pre_drop = len(df_resolved)
    df_resolved = df_resolved[~df_resolved["resolved_to"].isna()]
    na_drop = n_pre_drop - len(df_resolved)
    if na_drop > 0:
        logger.warning(f"! WARNING ! Dropped {na_drop:,} questions that have resolved to NaN.")

    return df_resolved.reset_index(drop=True), warnings_for_slack
