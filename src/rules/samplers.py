"""The samplers a forecasting benchmark names in `question_sampling.sampler`."""

import logging
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from functools import partial
from typing import cast

import pandas as pd
from numpy.random import RandomState
from pandera.typing import DataFrame

from core.benchmark import QuestionSamplingConfig
from core.types import Audience, Candidates, QuestionSetFrame, SourceType, Table

from ._allocation import allocate_across_sources
from ._sampling import (
    _as_random_state,
    human_sample_questions,
    llm_sample_questions,
    process_questions,
)

logger = logging.getLogger(__name__)

# The time zone of the datetimes stored in the question bank. A market's days to close are counted
# from the due date's midnight in it.
DUE_DATE_TIMEZONE = timezone.utc

# Column order of the questions in the published question set files.
QUESTION_SET_COLUMNS = [
    "id",
    "source",
    "question",
    "resolution_criteria",
    "background",
    "market_info_open_datetime",
    "market_info_close_datetime",
    "market_info_resolution_criteria",
    "url",
    "freeze_datetime",
    "freeze_datetime_value",
    "freeze_datetime_value_explanation",
    "source_intro",
    "resolution_dates",
]


def build_question_set(questions: dict, forecast_due_date: date) -> pd.DataFrame:
    """Assemble the sampled questions into the rows of a question set.

    Args:
        questions (dict): Source data keyed by source name, each with "dfq" DataFrame
        forecast_due_date (date): The forecast due date, from which the resolution dates of
            dataset questions are computed

    Returns
        df (pd.DataFrame): One row per question, columns `QUESTION_SET_COLUMNS`
    """

    def forecast_horizons_to_resolution_dates(forecast_horizons: list[int] | str) -> list | str:
        return (
            [
                (forecast_due_date + timedelta(days=day)).isoformat()  # type: ignore[arg-type]
                for day in forecast_horizons
            ]
            if forecast_horizons != "N/A"
            else forecast_horizons
        )

    dfs = []
    for _, values in questions.items():
        df_source = values["dfq"]
        # Order columns consistently for writing
        df_source = deepcopy(
            df_source[[c for c in QUESTION_SET_COLUMNS if c != "resolution_dates"]]
        )
        df_source["resolution_dates"] = values["dfq"]["forecast_horizons"].apply(
            forecast_horizons_to_resolution_dates
        )
        dfs.append(df_source)

    return pd.concat(dfs, ignore_index=True)


def stratified(
    candidates: Candidates,
    cfg: QuestionSamplingConfig,
    meta: Table,
    random_state: int | RandomState | None,
    forecast_due_date: date,
) -> dict[Audience, DataFrame[QuestionSetFrame]]:
    """Draw the LLM set by source, category and market bins, and the human set from it.

    Each source type's LLM size is split across its sources by their shares, renormalised over the
    sources that have candidates. Market questions are drawn across the crowd-forecast and the
    days-to-close bins, after the category weights thin the pool; dataset questions evenly across
    categories. The human set is drawn at random from the LLM set, by the same split.

    Args:
        candidates (Candidates): The eligible questions of each source, by source type
        cfg (QuestionSamplingConfig): The benchmark's sampling config
        meta (Table): The benchmark's own metadata, which this sampler does not read
        random_state (int | RandomState | None): One generator for every draw of the run, LLM and
            human set alike, so sources draw independently of each other. An int seeds one.
            ``None`` draws from numpy's global generator.
        forecast_due_date (date): The forecast due date. Markets are binned by the days from its
            midnight in `DUE_DATE_TIMEZONE` to their close; dataset questions resolve on the dates
            its horizons reach

    Returns
        question_sets (dict[Audience, DataFrame[QuestionSetFrame]]): The rows of each set
    """
    random_state = _as_random_state(random_state)
    forecast_datetime = datetime.combine(forecast_due_date, time(), tzinfo=DUE_DATE_TIMEZONE)

    shares = {source: share for (source, _question_type), share in cfg.shares.items()}
    sizes = cfg.question_set_sizes
    QUESTIONS = {
        source: {
            "dfq": dfq,
            "num_questions_available": len(dfq),
            "sampling_share": shares[source],
        }
        for source_type in sizes[Audience.LLM]
        for source, dfq in candidates.get(source_type, {}).items()
    }
    market_sources = list(candidates.get(SourceType.MARKET, {}))

    # Find allocations of questions
    LLM_QUESTIONS, HUMAN_QUESTIONS = {}, {}
    for source_type, num_llm_questions in sizes[Audience.LLM].items():
        type_sources = candidates.get(source_type, {})
        questions_of_source_type = {k: v for k, v in QUESTIONS.items() if k in type_sources}
        llm_questions_of_source_type = allocate_across_sources(
            questions=questions_of_source_type,
            num_questions=num_llm_questions,
        )
        LLM_QUESTIONS.update(llm_questions_of_source_type)
        human_questions_of_source_type = allocate_across_sources(
            questions=llm_questions_of_source_type,
            num_questions=sizes[Audience.HUMAN][source_type],
        )
        HUMAN_QUESTIONS.update(human_questions_of_source_type)

    # Sample questions
    logger.info("LLM SET")
    LLM_QUESTIONS = process_questions(
        questions=QUESTIONS,
        to_questions=LLM_QUESTIONS,
        single_generation_func=partial(
            llm_sample_questions,
            forecast_datetime=forecast_datetime,
            cfg=cfg,
            market_sources=market_sources,
        ),
        question_set_target=Audience.LLM,
        forecast_datetime=forecast_datetime,
        random_state=random_state,
        cfg=cfg,
        market_sources=market_sources,
    )

    logger.info("HUMAN SET")
    HUMAN_QUESTIONS = process_questions(
        questions=LLM_QUESTIONS,
        to_questions=HUMAN_QUESTIONS,
        single_generation_func=human_sample_questions,
        question_set_target=Audience.HUMAN,
        forecast_datetime=forecast_datetime,
        random_state=random_state,
        cfg=cfg,
        market_sources=market_sources,
    )

    # Every sampler's sets go into a `QuestionSet`, which validates them as `QuestionSetFrame`.
    return {
        Audience.LLM: cast(
            DataFrame[QuestionSetFrame], build_question_set(LLM_QUESTIONS, forecast_due_date)
        ),
        Audience.HUMAN: cast(
            DataFrame[QuestionSetFrame], build_question_set(HUMAN_QUESTIONS, forecast_due_date)
        ),
    }
