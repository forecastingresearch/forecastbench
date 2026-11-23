"""The candidates of a question set: each source's eligible questions, with the set's columns."""

import logging
from collections.abc import Mapping
from datetime import datetime, timedelta

import pandas as pd

from core.benchmark import QuestionSamplingConfig
from core.protocols import Source
from core.types import Candidates, SourceType

logger = logging.getLogger(__name__)


def get_resolution_criteria(dfq: pd.DataFrame, source_template: str) -> pd.Series:
    """Use source-wide criteria, or require custom criteria when the template is empty."""
    if source_template:
        return dfq["url"].apply(lambda url: source_template.format(url=url))
    # SerpAPI uses different resolution criteria for each API source, so its source-wide
    # template is empty and we preserve the criteria supplied for each question instead.
    criteria = dfq.get("resolution_criteria")
    if (
        criteria is None
        or not criteria.apply(
            lambda value: isinstance(value, str) and value.strip() not in {"", "N/A"}
        ).all()
    ):
        raise ValueError(
            "Missing per-question resolution_criteria; update the question bank first."
        )
    return criteria


def drop_invalid_questions(dfq: pd.DataFrame, dfmeta: pd.DataFrame) -> pd.DataFrame:
    """Keep the questions whose metadata marks them valid.

    `valid_question` is True, False or "" (not validated yet, see `MetadataFrame`); only True
    passes, so a question the validate job has not reached is dropped like an invalid one.

    Args:
        dfq (pd.DataFrame): Questions to filter
        dfmeta (pd.DataFrame): Metadata with valid_question column

    Returns
        dfq (pd.DataFrame): Only questions marked valid in metadata
    """
    if dfmeta.empty:
        return dfq
    dfq = pd.merge(
        dfq,
        dfmeta,
        how="inner",
        on=["id", "source"],
    )
    return dfq[dfq["valid_question"].eq(True)].drop(columns="valid_question")


def drop_questions_not_in_english(dfq: pd.DataFrame) -> pd.DataFrame:
    """Drop questions whose metadata does not mark them as English.

    A question with no language classification yet is dropped too, the same way an
    unvalidated question is dropped by `drop_invalid_questions`.

    Args:
        dfq (pd.DataFrame): Questions merged with metadata, with an `english` column

    Returns
        dfq (pd.DataFrame): Only questions marked English in metadata
    """
    return dfq[dfq["english"].eq(True)].drop(columns="english")


def drop_nullified_questions(dfq: pd.DataFrame, source: Source) -> pd.DataFrame:
    """Drop questions that the source has nullified.

    Nullified questions are never sampled into question sets, see `NullifiedQuestion`.

    Args:
        dfq (pd.DataFrame): Questions to filter
        source (Source): The source of the questions

    Returns
        dfq (pd.DataFrame): Questions that are not nullified
    """
    nullified_ids = source.get_nullified_ids()
    if not nullified_ids:
        return dfq
    return dfq[~dfq["id"].isin(nullified_ids)]


def drop_missing_freeze_datetime(dfq: pd.DataFrame) -> pd.DataFrame:
    """Drop questions with missing values in the freeze_datetime_value column.

    Args:
        dfq (pd.DataFrame): Questions to filter

    Returns
        dfq (pd.DataFrame): Questions with valid freeze_datetime_value
    """
    col = "freeze_datetime_value"
    dfq = dfq.dropna(subset=col, ignore_index=True)
    dfq = dfq[dfq[col] != "N/A"]
    dfq = dfq[dfq[col] != "nan"]
    return dfq


def keep_current_forecast_horizons(dfq: pd.DataFrame, cfg: QuestionSamplingConfig) -> pd.DataFrame:
    """Drop forecast horizons no longer in `cfg.horizons`.

    Sources that only refresh some fields of existing questions leave stale horizon lists in the
    question bank, so the benchmark's horizons are enforced here rather than trusted from storage.

    Args:
        dfq (pd.DataFrame): Dataset questions with a `forecast_horizons` column
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the horizons

    Returns
        dfq (pd.DataFrame): Copy with `forecast_horizons` restricted to current horizons
    """
    dfq = dfq.copy()
    dfq["forecast_horizons"] = dfq["forecast_horizons"].apply(
        lambda horizons: (
            [h for h in horizons if h in cfg.horizons] if isinstance(horizons, list) else horizons
        )
    )
    return dfq


def drop_questions_that_resolve_too_soon(
    source_type: SourceType,
    dfq: pd.DataFrame,
    forecast_datetime: datetime,
    cfg: QuestionSamplingConfig,
) -> pd.DataFrame:
    """Drop questions that resolve too soon.

    Given the freeze date:
    * for market questions determine whether or not the market will resolve within the minimum
      of `cfg.market_resolution_window_days` of the forecast due date. A market resolves too soon
      if its close datetime or its resolution datetime is at or before the cutoff. If it does,
      then do not use this question.
    * for data questions if forecast_horizons is empty, don't use the question

    Args:
        source_type (SourceType): The source type of the questions
        dfq (pd.DataFrame): Questions to filter
        forecast_datetime (datetime): The forecast due date
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the market window

    Returns
        dfq (pd.DataFrame): Questions that don't resolve too soon
    """
    if source_type is not SourceType.MARKET:
        empty_horizons = dfq["forecast_horizons"].apply(lambda x: len(x) == 0)
        is_na = dfq["forecast_horizons"] == "N/A"
        return dfq[~(empty_horizons | is_na)]

    forecast_due_date = forecast_datetime.replace(hour=23, minute=59, second=59, microsecond=999999)
    cutoff_date = forecast_due_date + timedelta(days=cfg.market_resolution_window_days["min"])
    resolves_too_soon = dfq.apply(
        lambda row: any(dt <= cutoff_date for dt in market_datetimes(row)),
        axis=1,
        result_type="reduce",
    )
    return dfq[~resolves_too_soon]


def drop_retired_questions(dfq: pd.DataFrame, source: Source) -> pd.DataFrame:
    """Drop the questions the source has retired from the sampling pool.

    Retirement only affects sampling: the bank keeps the rows and published questions keep
    resolving. See `BaseSource.is_retired`.

    Args:
        dfq (pd.DataFrame): Questions to filter
        source (Source): The source of the questions

    Returns
        dfq (pd.DataFrame): Questions that are not retired
    """
    return dfq[~source.is_retired(dfq)]


def market_datetimes(row: pd.Series) -> list[datetime]:
    """Return the known close and resolution datetimes of a market question.

    The question bank stores "N/A" for a datetime it does not know yet, e.g. the resolution
    datetime of a market that has not resolved.

    Args:
        row (pd.Series): One market question

    Returns
        datetimes (list[datetime]): The close and resolution datetimes that are not "N/A"
    """
    return [
        datetime.fromisoformat(value)
        for value in (row["market_info_close_datetime"], row["market_info_resolution_datetime"])
        if value != "N/A"
    ]


def drop_questions_that_resolve_too_late(
    source_type: SourceType,
    dfq: pd.DataFrame,
    forecast_datetime: datetime,
    cfg: QuestionSamplingConfig,
) -> pd.DataFrame:
    """Drop market questions that resolve after the market window of the due date.

    A market resolves too late if its close datetime or its resolution datetime is more than the
    maximum of `cfg.market_resolution_window_days` after the due date. Data questions resolve at
    the fixed forecast horizons and are returned unchanged.

    Args:
        source_type (SourceType): The source type of the questions
        dfq (pd.DataFrame): Questions to filter
        forecast_datetime (datetime): The forecast due date
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the market window

    Returns
        dfq (pd.DataFrame): Questions that resolve within the cap
    """
    if source_type is not SourceType.MARKET:
        return dfq
    cutoff_date = forecast_datetime + timedelta(days=cfg.market_resolution_window_days["max"])
    resolves_in_time = dfq.apply(
        lambda row: all(dt <= cutoff_date for dt in market_datetimes(row)),
        axis=1,
        result_type="reduce",
    )
    return dfq[resolves_in_time]


def prepare_source_questions(
    source: Source,
    dfq: pd.DataFrame,
    dfmeta: pd.DataFrame,
    freeze_datetime: datetime,
    forecast_datetime: datetime,
    cfg: QuestionSamplingConfig,
) -> pd.DataFrame:
    """Filter one source's question bank down to the questions eligible for sampling.

    Adds the `source`, `source_intro`, `resolution_criteria` and `freeze_datetime` columns the
    question set needs and drops the columns it does not.

    Args:
        source (Source): The source of the questions
        dfq (pd.DataFrame): The source's question bank (`QuestionFrame`)
        dfmeta (pd.DataFrame): Question metadata with `category`, `valid_question` and `english`
            columns
        freeze_datetime (datetime): The datetime the question bank values were frozen at
        forecast_datetime (datetime): The forecast due date
        cfg (QuestionSamplingConfig): The benchmark's sampling config, with the horizons and the
            market window

    Returns
        dfq (pd.DataFrame): Questions eligible for sampling
    """
    dfq = dfq.copy()
    dfq["source"] = source.name
    dfq = drop_invalid_questions(dfq=dfq, dfmeta=dfmeta)
    dfq = drop_questions_not_in_english(dfq)
    dfq = drop_missing_freeze_datetime(dfq)
    dfq = dfq[dfq["category"] != "Other"]
    dfq = dfq[~dfq["resolved"]]
    if source.source_type is not SourceType.MARKET:
        dfq = keep_current_forecast_horizons(dfq, cfg)
    dfq = drop_questions_that_resolve_too_soon(
        source_type=source.source_type, dfq=dfq, forecast_datetime=forecast_datetime, cfg=cfg
    )
    dfq = drop_questions_that_resolve_too_late(
        source_type=source.source_type, dfq=dfq, forecast_datetime=forecast_datetime, cfg=cfg
    )
    dfq = drop_retired_questions(dfq=dfq, source=source)
    dfq = drop_nullified_questions(dfq=dfq, source=source)
    dfq["source_intro"] = source.source_intro
    dfq["resolution_criteria"] = get_resolution_criteria(dfq, source.resolution_criteria)
    dfq["freeze_datetime"] = freeze_datetime.isoformat()
    dfq = dfq.drop(columns=["market_info_resolution_datetime", "resolved"])
    return dfq.reset_index(drop=True)


def prepare_candidates(
    questions: dict[str, pd.DataFrame],
    dfmeta: pd.DataFrame,
    sources: Mapping[str, Source],
    cfg: QuestionSamplingConfig,
    freeze_datetime: datetime,
    forecast_datetime: datetime,
) -> Candidates:
    """Keep each source's eligible questions, grouped by source type.

    A source whose bank holds no question is left out, with a warning. A source whose questions
    are all ineligible keeps an empty frame.

    Args:
        questions (dict[str, pd.DataFrame]): Each source's question bank (`QuestionFrame`), by
            source name
        dfmeta (pd.DataFrame): Question metadata with `category`, `valid_question` and `english`
            columns
        sources (Mapping[str, Source]): The registered sources by name
        cfg (QuestionSamplingConfig): The benchmark's sampling config
        freeze_datetime (datetime): The datetime the question bank values were frozen at;
            tz-aware UTC, like the datetimes stored in the question bank
        forecast_datetime (datetime): The forecast due date; tz-aware UTC

    Returns
        candidates (Candidates): Each source's eligible questions, by source type and source
    """
    candidates: Candidates = {}
    for source_name, dfq in questions.items():
        if dfq.empty:
            logger.warning(f"Found 0 questions from {source_name}.")
            continue
        source = sources[source_name]
        dfq = prepare_source_questions(
            source=source,
            dfq=dfq,
            dfmeta=dfmeta,
            freeze_datetime=freeze_datetime,
            forecast_datetime=forecast_datetime,
            cfg=cfg,
        )
        candidates.setdefault(source.source_type, {})[source_name] = dfq
        logger.info(f"Found {len(dfq):,} single questions from {source_name}.")
    return candidates
