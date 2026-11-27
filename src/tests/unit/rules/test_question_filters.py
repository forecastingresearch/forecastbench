"""The question filters: which candidates a benchmark keeps before it samples."""

import pandas as pd
import pytest

from core.types import Candidates, SourceType
from rules import question_filters


def frame(ids: list[str], **columns: list) -> pd.DataFrame:
    """Return candidate rows with the given ids and columns, on an index that is not 0, 1, ..."""
    return pd.DataFrame({"id": ids, **columns}, index=[10 * (i + 1) for i in range(len(ids))])


def ids(candidates: Candidates) -> dict[SourceType, dict[str, list[str]]]:
    return {
        source_type: {source: dfq["id"].tolist() for source, dfq in by_source.items()}
        for source_type, by_source in candidates.items()
    }


def candidates_with(column: str, ids_by_source: dict[str, list[str]], value_of=None) -> Candidates:
    """Return two sources of each of two source types, with each row's value of the column.

    The value is `value_of(id)`, or the id itself without `value_of`.
    """

    def rows(source: str) -> pd.DataFrame:
        source_ids = ids_by_source[source]
        return frame(source_ids, **{column: [(value_of or str)(id_) for id_ in source_ids]})

    return {
        SourceType.DATASET: {"fred": rows("fred"), "acled": rows("acled")},
        SourceType.MARKET: {"polymarket": rows("polymarket"), "kalshi": rows("kalshi")},
    }


ENGLISH = {
    "fred": ["en-1", "es-1", "unclassified-1", "en-2"],
    "acled": ["es-2"],
    "polymarket": ["unclassified-2", "en-3"],
    "kalshi": ["en-4"],
}


def english_candidates() -> Candidates:
    """Each row's `english` is True for an `en-` id, False for `es-`, and "" when unclassified."""
    return candidates_with(
        "english", ENGLISH, lambda id_: {"en": True, "es": False}.get(id_.split("-")[0], "")
    )


def test_in_english_keeps_only_the_questions_marked_english_and_an_empty_frame_for_a_source():
    """A failed language call leaves `english` as ""; the question waits for the retry."""
    kept = question_filters.in_english(english_candidates(), pd.DataFrame())

    assert ids(kept) == {
        SourceType.DATASET: {"fred": ["en-1", "en-2"], "acled": []},
        SourceType.MARKET: {"polymarket": ["en-3"], "kalshi": ["en-4"]},
    }


CATEGORIES = {
    "fred": ["Other", "Sports", "", "Science & Tech"],
    "acled": ["Other"],
    "polymarket": ["Security & Defense", "Other"],
    "kalshi": [""],
}


def test_not_in_category_drops_the_questions_of_the_category_and_keeps_every_other_one():
    """A question not tagged yet, category "", stays."""
    kept = question_filters.not_in_category("Other")(
        candidates_with("category", CATEGORIES), pd.DataFrame()
    )

    assert ids(kept) == {
        SourceType.DATASET: {"fred": ["Sports", "", "Science & Tech"], "acled": []},
        SourceType.MARKET: {"polymarket": ["Security & Defense"], "kalshi": [""]},
    }


@pytest.mark.parametrize(
    "candidates, keep",
    [
        (english_candidates, question_filters.in_english),
        (
            lambda: candidates_with("category", CATEGORIES),
            question_filters.not_in_category("Other"),
        ),
    ],
    ids=["in_english", "not_in_category"],
)
def test_a_filter_leaves_its_input_as_it_was_and_numbers_the_rows_it_keeps_from_zero(
    candidates, keep
):
    given = candidates()
    before = {
        source_type: {source: dfq.copy() for source, dfq in by_source.items()}
        for source_type, by_source in given.items()
    }

    kept = keep(given, pd.DataFrame())

    for source_type, by_source in before.items():
        assert list(given[source_type]) == list(by_source)
        for source, dfq in by_source.items():
            pd.testing.assert_frame_equal(given[source_type][source], dfq)
    assert list(kept) == list(given)
    for source_type, by_source in kept.items():
        assert list(by_source) == list(given[source_type])
        for dfq in by_source.values():
            assert dfq.index.tolist() == list(range(len(dfq)))
