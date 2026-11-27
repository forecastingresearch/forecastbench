"""The question filters a benchmark names in `question_sampling.filters`."""

from collections.abc import Callable

import pandas as pd

from core.plugins import QuestionFilter
from core.types import Candidates, Table


def _keep_rows(candidates: Candidates, keep: Callable[[pd.DataFrame], pd.Series]) -> Candidates:
    """Return each source's rows that `keep` marks, numbered from zero, in a new mapping."""
    return {
        source_type: {
            source: dfq[keep(dfq)].reset_index(drop=True) for source, dfq in by_source.items()
        }
        for source_type, by_source in candidates.items()
    }


def in_english(candidates: Candidates, meta: Table) -> Candidates:
    """Keep the questions the shared metadata marks English.

    A question whose `english` is False, or "" because it is not classified yet, is dropped.

    Args:
      candidates (Candidates): The candidates, with the shared metadata's `english` column
      meta (Table): The benchmark's own metadata, which this filter does not read
    """
    return _keep_rows(candidates, lambda dfq: dfq["english"].eq(True))


def not_in_category(category: str) -> QuestionFilter:
    """Return the filter that drops the questions of one category and keeps every other question.

    A question not tagged yet, whose `category` is "", is kept.

    Args:
      category (str): The category, as the shared metadata's `category` column names it
    """

    def question_filter(candidates: Candidates, meta: Table) -> Candidates:
        return _keep_rows(candidates, lambda dfq: dfq["category"] != category)

    return question_filter
