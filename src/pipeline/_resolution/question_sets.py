"""Resolve a round's question sets: the LLM set through the sources, the human set from it."""

import logging
from datetime import date
from typing import cast

import pandas as pd
from pandera.typing import DataFrame

from core.protocols import Deps
from core.types import (
    Audience,
    ExplodedQuestionSetFrame,
    QuestionBank,
    QuestionSet,
    question_set_filename,
)

from .explode_question_set import explode_question_set
from .resolve_all import resolve_all

logger = logging.getLogger(__name__)

# The columns of a resolved question set, as the resolution set and the forecast files take them.
QUESTION_SET_FIELDS = [
    "id",
    "source",
    "direction",
    "forecast_due_date",
    "market_value_on_due_date",
    "market_value_on_due_date_minus_one",
    "resolution_date",
    "resolved_to",
    "resolved",
]


def resolve_llm_question_set(
    question_set: QuestionSet,
    question_bank: QuestionBank,
    night: date,
    deps: Deps,
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Resolve the round's LLM question set, and tell a person what the sources warn of.

    Args:
      question_set (QuestionSet): The round's question set
      question_bank (QuestionBank): Every source's questions and resolution values
      night (date): Only the resolution dates before it are resolved, and an open market
        resolves to its value on the day before it
      deps (Deps): The sources and the notifier
      market_sources (list[str]): The names of the market sources
      dataset_sources (list[str]): The names of the dataset sources

    Returns:
      resolutions (pd.DataFrame): One row per question, direction and resolution date

    Raises:
      ValueError: The set's questions cannot be resolved, or they resolved to no rows.
    """
    forecast_due_date = question_set.forecast_due_date.isoformat()
    filename = question_set_filename(question_set.forecast_due_date, Audience.LLM)
    logger.info(f"Getting resolutions for {filename}.")

    df_orig_question_set = question_set.llm
    df = explode_question_set(
        question_set_df=df_orig_question_set,
        forecast_due_date=forecast_due_date,
        market_sources=market_sources,
        night=night,
    )

    # `resolve_all` validates its rows as `ExplodedQuestionSetFrame` before anything else.
    df, warnings_for_slack = resolve_all(
        df=cast(DataFrame[ExplodedQuestionSetFrame], df),
        question_bank=question_bank,
        sources=deps.sources,
        forecast_due_date=question_set.forecast_due_date,
        dataset_sources=dataset_sources,
        night=night,
    )

    for message in warnings_for_slack:
        deps.notifier.warn(message)

    if df.empty:
        raise ValueError(f"The LLM question set due {forecast_due_date} resolved to no rows.")

    _print_question_set_breakdown(
        human_or_llm="LLM",
        forecast_due_date=forecast_due_date,
        df=df,
        df_orig_question_set=df_orig_question_set,
        market_sources=market_sources,
        dataset_sources=dataset_sources,
    )
    return df[QUESTION_SET_FIELDS]


def resolve_human_question_set(
    question_set: QuestionSet,
    df_llm_resolutions: pd.DataFrame,
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Take the resolutions of the round's human question set from those of its LLM set.

    Args:
      question_set (QuestionSet): The round's question set
      df_llm_resolutions (pd.DataFrame): The resolutions of the LLM set
      market_sources (list[str]): The names of the market sources
      dataset_sources (list[str]): The names of the dataset sources

    Returns:
      resolutions (pd.DataFrame): One row per question, direction and resolution date

    Raises:
      ValueError: None of the set's questions is among the LLM set's resolutions.
    """
    forecast_due_date = question_set.forecast_due_date.isoformat()
    df_orig_question_set = question_set.human
    df = pd.merge(df_llm_resolutions, df_orig_question_set, on=["id", "source"]).reset_index(
        drop=True
    )
    df = df[QUESTION_SET_FIELDS]
    if df.empty:
        raise ValueError(f"The human question set due {forecast_due_date} resolved to no rows.")

    _print_question_set_breakdown(
        human_or_llm="HUMAN",
        forecast_due_date=forecast_due_date,
        df=df,
        df_orig_question_set=df_orig_question_set,
        market_sources=market_sources,
        dataset_sources=dataset_sources,
    )
    return df[QUESTION_SET_FIELDS]


def _print_question_set_breakdown(
    human_or_llm: str,
    forecast_due_date: str,
    df: pd.DataFrame,
    df_orig_question_set: pd.DataFrame,
    market_sources: list[str],
    dataset_sources: list[str],
) -> None:
    """Log how many questions of each source resolved, and each question that did not."""
    logger.info("")
    logger.info(f"{human_or_llm} QUESTION SET Breakdown {forecast_due_date}")

    resolution_dates = df["resolution_date"].unique()

    def is_combo(x):
        return isinstance(x, tuple)

    def get_df_len(df, single, sources):
        combo_mask = df["id"].apply(is_combo)
        df_tmp = df[~combo_mask] if single else df[combo_mask]
        df_tmp = df_tmp[df_tmp["resolution_date"].isin(resolution_dates)]
        df_tmp = df_tmp[df_tmp["source"].isin(sources)]
        return len(df_tmp) if single else int(len(df_tmp) / 4)

    for source_type in ["dataset", "market"]:
        sources = dataset_sources if source_type == "dataset" else market_sources
        for source in sources:
            if source in df["source"].unique():
                n_single = get_df_len(df=df, single=True, sources=[source])
                n_combo = get_df_len(df=df, single=False, sources=[source])
                n_orig = len(df_orig_question_set[df_orig_question_set["source"] == source])
                combo_info = (
                    "." if n_combo == 0 else f", No. Combo Q's {n_combo:,}/{n_orig:,} Orig No. Q's."
                )
                logger.info(
                    f" * {source} No. Single Q's: {n_single:,}/{n_orig:,} Orig No. Q's{combo_info}"
                )
        n_single = get_df_len(df=df, single=True, sources=sources)
        n_combo = get_df_len(df=df, single=False, sources=sources)
        n_questions = n_single + n_combo
        logger.info(f"TOTAL {source_type} questions: {n_questions:,}")

    n_single = get_df_len(
        df=df,
        single=True,
        sources=market_sources + dataset_sources,
    )
    n_combo = get_df_len(
        df=df,
        single=False,
        sources=market_sources + dataset_sources,
    )
    logger.info(f"TOTAL questions: {n_single + n_combo:,}")

    df_res_date = df[df["resolution_date"].isin(resolution_dates)]
    for _, row in df_orig_question_set.iterrows():
        df_tmp = df_res_date[
            (df_res_date["id"] == row["id"]) & (df_res_date["source"] == row["source"])
        ]
        if df_tmp.empty:
            logger.warning(f" N/A resolution for {row['source']} {row['id']}")
