"""The candidates of a question set, the filters of a draw, and the set's columns.

The candidates are each source's questions joined with the shared metadata.
"""

import logging
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime

import pandas as pd

from core.plugins import QuestionFilter
from core.protocols import Source
from core.types import Candidates, Table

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


def join_shared_metadata(
    questions: dict[str, pd.DataFrame], dfmeta: pd.DataFrame, sources: Mapping[str, Source]
) -> Candidates:
    """Join each source's questions with the shared metadata, grouped by source type.

    Each frame is a copy of the source's bank with a `source` column and the metadata's columns
    beside each question, by `id` and `source`. A question with no metadata row gets no
    `valid_question`, so `valid` drops it. With an empty metadata table nothing is joined and every
    question is valid. A source whose bank holds no question is left out, with a warning.

    Args:
        questions (dict[str, pd.DataFrame]): Each source's question bank (`QuestionFrame`), by
            source name
        dfmeta (pd.DataFrame): The shared metadata (`MetadataFrame`)
        sources (Mapping[str, Source]): The registered sources by name

    Returns
        candidates (Candidates): Each source's questions, by source type and source
    """
    candidates: Candidates = {}
    for source_name, dfq in questions.items():
        if dfq.empty:
            logger.warning(f"Found 0 questions from {source_name}.")
            continue
        logger.info(f"Found {len(dfq):,} questions from {source_name}.")
        source = sources[source_name]
        dfq = dfq.copy()
        dfq["source"] = source.name
        if dfmeta.empty:
            dfq["valid_question"] = True
        else:
            dfq = pd.merge(dfq, dfmeta, how="left", on=["id", "source"])
        candidates.setdefault(source.source_type, {})[source_name] = dfq
    return candidates


def _keep_rows(
    candidates: Candidates, keep: Callable[[str, pd.DataFrame], pd.Series]
) -> Candidates:
    """Return each source's rows that `keep(source, dfq)` marks, numbered from zero, in a new mapping.

    A frame with no rows is returned as it is, with its columns, without calling `keep`.
    """
    return {
        source_type: {
            source: (dfq if dfq.empty else dfq[keep(source, dfq)]).reset_index(drop=True)
            for source, dfq in by_source.items()
        }
        for source_type, by_source in candidates.items()
    }


def valid(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
    """Keep the questions the shared metadata marks valid.

    `valid_question` is True, False or "" (not validated yet, see `MetadataFrame`); only True
    passes, so a question the validate job has not reached is dropped like an invalid one.
    """
    return _keep_rows(candidates, lambda source, dfq: dfq["valid_question"].eq(True))


def has_freeze_value(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
    """Keep the questions with a freeze value: not null, "N/A" or "nan"."""

    def keep(source: str, dfq: pd.DataFrame) -> pd.Series:
        value = dfq["freeze_datetime_value"]
        return value.notna() & (value != "N/A") & (value != "nan")

    return _keep_rows(candidates, keep)


def unresolved(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
    """Keep the questions that have not resolved."""
    return _keep_rows(candidates, lambda source, dfq: ~dfq["resolved"])


def not_retired(sources: Mapping[str, Source]) -> QuestionFilter:
    """Return the filter that drops the questions each source has retired from the sampling pool.

    Retirement only affects sampling: the bank keeps the rows and published questions keep
    resolving. See `BaseSource.is_retired`.

    Args:
        sources (Mapping[str, Source]): The registered sources by name
    """

    def question_filter(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        return _keep_rows(candidates, lambda source, dfq: ~sources[source].is_retired(dfq))

    return question_filter


def not_nullified(sources: Mapping[str, Source]) -> QuestionFilter:
    """Return the filter that drops the questions each source has nullified.

    Nullified questions are never sampled into question sets, see `NullifiedQuestion`.

    Args:
        sources (Mapping[str, Source]): The registered sources by name
    """

    def keep(source: str, dfq: pd.DataFrame) -> pd.Series:
        nullified_ids = sources[source].get_nullified_ids()
        if not nullified_ids:
            return pd.Series(True, index=dfq.index)
        return ~dfq["id"].isin(nullified_ids)

    def question_filter(candidates: Candidates, meta: Table, forecast_due_date: date) -> Candidates:
        return _keep_rows(candidates, keep)

    return question_filter


def draw_filters(
    filters: Sequence[QuestionFilter], sources: Mapping[str, Source]
) -> list[QuestionFilter]:
    """Return every filter of a draw, in the order `create_question_set` runs them.

    First the filters that need nothing from a source: valid, has a freeze value, unresolved.
    Then the benchmark's own `filters`, in order. Last, not retired and not nullified, which ask
    the source: a source may read the freeze value to retire a question, and may raise on a
    question it cannot read, so it is asked only about the questions every other filter kept.
    Every benchmark gets the five; none names them.

    Args:
        filters (Sequence[QuestionFilter]): The benchmark's `question_sampling.filters`
        sources (Mapping[str, Source]): The registered sources by name
    """
    return [
        valid,
        has_freeze_value,
        unresolved,
        *filters,
        not_retired(sources),
        not_nullified(sources),
    ]


def add_question_set_columns(
    candidates: Candidates, sources: Mapping[str, Source], freeze_datetime: datetime
) -> Candidates:
    """Add the columns a question set needs, and drop the ones only the filters read.

    Adds `source_intro`, `resolution_criteria` and `freeze_datetime`, and drops `valid_question`,
    `resolved` and `market_info_resolution_datetime`. It runs after the filters: a source without
    a criteria template needs criteria on every question it keeps, and only on those.

    Args:
        candidates (Candidates): The candidates the filters kept
        sources (Mapping[str, Source]): The registered sources by name
        freeze_datetime (datetime): The datetime the question bank values were frozen at;
            tz-aware UTC, like the datetimes stored in the question bank

    Returns
        candidates (Candidates): The candidates with the question set's columns, in a new mapping
    """
    columns: Candidates = {}
    for source_type, by_source in candidates.items():
        for source_name, dfq in by_source.items():
            source = sources[source_name]
            dfq = dfq.copy()
            dfq["source_intro"] = source.source_intro
            dfq["resolution_criteria"] = get_resolution_criteria(dfq, source.resolution_criteria)
            dfq["freeze_datetime"] = freeze_datetime.isoformat()
            dfq = dfq.drop(
                columns=["valid_question", "resolved", "market_info_resolution_datetime"]
            )
            columns.setdefault(source_type, {})[source_name] = dfq.reset_index(drop=True)
    return columns
