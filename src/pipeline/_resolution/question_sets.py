"""Resolve a round's question sets: the LLM set through the sources, the human set from it."""

import logging
from datetime import date, datetime

import pandas as pd

from core.protocols import Deps
from core.types import QuestionBank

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
    name: str,
    forecast_due_date: str,
    question_bank: QuestionBank,
    today: date,
    deps: Deps,
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Resolve the round's LLM question set, and tell a person what the sources warn of.

    Args:
      name (str): The benchmark's name
      forecast_due_date (str): The round's forecast due date, `YYYY-MM-DD`
      question_bank (QuestionBank): Every source's questions and resolution values
      today (date): The night: only the resolution dates before it are resolved, and an open
        market resolves to its value on the day before it
      deps (Deps): The datasets repository the set is read from, the sources and the notifier
      market_sources (list[str]): The names of the market sources
      dataset_sources (list[str]): The names of the dataset sources

    Returns:
      resolutions (pd.DataFrame): One row per question, direction and resolution date
    """
    filename = f"{forecast_due_date}-llm.json"
    logger.info(f"Getting resolutions for {filename}.")

    df_orig_question_set = deps.datasets_repository.read_question_set(name, filename)
    df = explode_question_set(
        question_set_df=df_orig_question_set,
        forecast_due_date=forecast_due_date,
        market_sources=market_sources,
        today=today,
    )

    forecast_due_date_date = datetime.strptime(forecast_due_date, "%Y-%m-%d").date()
    df, warnings_for_slack = resolve_all(
        df=df,
        question_bank=question_bank,
        sources=deps.sources,
        forecast_due_date=forecast_due_date_date,
        dataset_sources=dataset_sources,
        night=today,
    )

    for message in warnings_for_slack:
        deps.notifier.warn(message)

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
    name: str,
    forecast_due_date: str,
    df_llm_resolutions: pd.DataFrame,
    deps: Deps,
    market_sources: list[str],
    dataset_sources: list[str],
) -> pd.DataFrame:
    """Take the resolutions of the round's human question set from those of its LLM set.

    Args:
      name (str): The benchmark's name
      forecast_due_date (str): The round's forecast due date, `YYYY-MM-DD`
      df_llm_resolutions (pd.DataFrame): The resolutions of the LLM set
      deps (Deps): The datasets repository the set is read from
      market_sources (list[str]): The names of the market sources
      dataset_sources (list[str]): The names of the dataset sources

    Returns:
      resolutions (pd.DataFrame): One row per question, direction and resolution date
    """
    filename = f"{forecast_due_date}-human.json"
    df_orig_question_set = deps.datasets_repository.read_question_set(name, filename)
    df = pd.merge(df_llm_resolutions, df_orig_question_set, on=["id", "source"]).reset_index(
        drop=True
    )
    df = df[QUESTION_SET_FIELDS]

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

    resolution_date = [df["resolution_date"].unique()]
    if len(resolution_date) == 0:
        logger.error("No resolution dates to breakdown.")
        return
    resolution_date = resolution_date[0]

    def is_combo(x):
        return isinstance(x, tuple)

    def get_df_len(df, single, sources):
        combo_mask = df["id"].apply(is_combo)
        df_tmp = df[~combo_mask] if single else df[combo_mask]
        df_tmp = df_tmp[df_tmp["resolution_date"].isin(resolution_date)]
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

    df_res_date = df[df["resolution_date"].isin(resolution_date)]
    for _, row in df_orig_question_set.iterrows():
        df_tmp = df_res_date[
            (df_res_date["id"] == row["id"]) & (df_res_date["source"] == row["source"])
        ]
        if df_tmp.empty:
            logger.warning(f" N/A resolution for {row['source']} {row['id']}")
