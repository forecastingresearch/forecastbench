"""The question filters: which candidates a benchmark keeps before it samples."""

import copy
from datetime import date, datetime, timedelta, timezone

import pandas as pd
import pytest

from core.types import Candidates, SourceType
from rules import question_filters

DUE = date(2026, 10, 13)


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
    kept = question_filters.in_english(english_candidates(), pd.DataFrame(), DUE)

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
        candidates_with("category", CATEGORIES), pd.DataFrame(), DUE
    )

    assert ids(kept) == {
        SourceType.DATASET: {"fred": ["Sports", "", "Science & Tech"], "acled": []},
        SourceType.MARKET: {"polymarket": ["Security & Defense"], "kalshi": [""]},
    }


# The market window `binary` names, from the end of the due date to its midnight a year on.
IN_THE_WINDOW = question_filters.market_resolves_within(min_days=7, max_days=365)
DUE_MIDNIGHT = datetime(2026, 10, 13, tzinfo=timezone.utc)
DUE_END_OF_DAY = DUE_MIDNIGHT.replace(hour=23, minute=59, second=59, microsecond=999999)


def market_candidates(rows: dict[str, tuple[datetime | None, datetime | None]]) -> Candidates:
    """kalshi markets from {id: (close, resolution)}, None standing for "N/A", beside a fred frame.

    The question bank stores "N/A" for a datetime it does not know yet, such as the resolution of
    an open market.
    """

    def iso(value: datetime | None) -> str:
        return "N/A" if value is None else value.isoformat()

    columns = {
        "market_info_close_datetime": [iso(close) for close, _ in rows.values()],
        "market_info_resolution_datetime": [iso(resolution) for _, resolution in rows.values()],
    }
    return {
        SourceType.MARKET: {"kalshi": frame(list(rows), **columns)},
        SourceType.DATASET: {"fred": frame(["GDP"], forecast_horizons=[[7]])},
    }


def test_market_resolves_within_drops_the_markets_resolving_within_the_minimum():
    """Too soon: a close or a resolution at or before the end of the due date plus the minimum."""
    minimum = DUE_END_OF_DAY + timedelta(days=7)
    candidates = market_candidates(
        {
            "before_due": (DUE_END_OF_DAY - timedelta(days=1), None),
            "at_due": (DUE_END_OF_DAY, None),
            "inside_minimum": (minimum - timedelta(days=1), None),
            "at_minimum": (minimum, None),
            "just_after_minimum": (minimum + timedelta(seconds=1), None),
            "well_after_minimum": (minimum + timedelta(days=30), None),
            "resolves_inside_minimum": (minimum + timedelta(days=30), minimum),
            "both_after_minimum": (minimum + timedelta(days=30), minimum + timedelta(days=60)),
        }
    )

    kept = IN_THE_WINDOW(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    assert kept[SourceType.MARKET]["kalshi"]["id"].tolist() == [
        "just_after_minimum",
        "well_after_minimum",
        "both_after_minimum",
    ]


def test_market_resolves_within_drops_the_markets_resolving_after_the_maximum():
    """Too late: a close or a resolution after the due date's midnight plus the maximum."""

    def after_due(days: int) -> datetime:
        return DUE_MIDNIGHT + timedelta(days=days)

    candidates = market_candidates(
        {
            "early": (after_due(30), None),
            "under_cap": (after_due(364), None),
            "at_cap": (after_due(365), None),
            "over_cap": (after_due(366), None),
            "far_over_cap": (after_due(765), None),
            "resolves_over_cap": (after_due(30), after_due(366)),
            "both_under_cap": (after_due(30), after_due(60)),
        }
    )

    kept = IN_THE_WINDOW(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    assert kept[SourceType.MARKET]["kalshi"]["id"].tolist() == [
        "early",
        "under_cap",
        "at_cap",
        "both_under_cap",
    ]


def test_market_resolves_within_compares_instants_whatever_the_offset_they_are_written_in():
    """A datetime written at another offset is the same instant as its UTC twin."""
    minus_five = timezone(timedelta(hours=-5))
    minimum, maximum = DUE_END_OF_DAY + timedelta(days=7), DUE_MIDNIGHT + timedelta(days=365)
    candidates = market_candidates(
        {
            "at_minimum": (minimum.astimezone(minus_five), None),
            "an_hour_after_minimum": ((minimum + timedelta(hours=1)).astimezone(minus_five), None),
            "at_maximum": (maximum.astimezone(minus_five), None),
            "an_hour_after_maximum": ((maximum + timedelta(hours=1)).astimezone(minus_five), None),
        }
    )

    kept = IN_THE_WINDOW(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    assert kept[SourceType.MARKET]["kalshi"]["id"].tolist() == [
        "an_hour_after_minimum",
        "at_maximum",
    ]


def test_market_resolves_within_keeps_a_market_with_no_known_datetime_and_passes_datasets():
    candidates = market_candidates({"no_dates": (None, None)})
    candidates[SourceType.DATASET]["fred"]["market_info_close_datetime"] = "not a datetime"

    kept = IN_THE_WINDOW(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    assert ids(kept) == {
        SourceType.MARKET: {"kalshi": ["no_dates"]},
        SourceType.DATASET: {"fred": ["GDP"]},
    }


def horizon_candidates(horizons_by_id: dict[str, object]) -> Candidates:
    """fred and acled questions from {id: forecast_horizons}, beside a kalshi market without any."""
    dataset = frame(list(horizons_by_id), forecast_horizons=list(horizons_by_id.values()))
    return {
        SourceType.DATASET: {"fred": dataset, "acled": dataset.copy()},
        SourceType.MARKET: {"kalshi": frame(["market"], forecast_horizons=[[]])},
    }


AT_THE_HORIZONS = question_filters.at_horizons([7, 30, 90, 180, 365])


def test_at_horizons_keeps_only_the_horizons_it_names_and_drops_questions_left_with_none():
    """Sources that refresh only some fields leave stale horizon lists in the question bank."""
    candidates = horizon_candidates(
        {
            "current": [7, 30, 90, 180, 365],
            "partly_stale": [7, 30, 365, 1095, 1825, 3650],
            "stale_only": [1095],
            "empty": [],
            "not_applicable": "N/A",
            "some": [30, 365],
        }
    )

    kept = AT_THE_HORIZONS(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    for source in ("fred", "acled"):
        dfq = kept[SourceType.DATASET][source]
        assert dict(zip(dfq["id"], dfq["forecast_horizons"])) == {
            "current": [7, 30, 90, 180, 365],
            "partly_stale": [7, 30, 365],
            "some": [30, 365],
        }
    assert ids(kept)[SourceType.MARKET] == {"kalshi": ["market"]}


def test_at_horizons_drops_the_dataset_questions_without_horizons():
    candidates = horizon_candidates({"a": [], "b": "N/A", "c": [7]})

    kept = AT_THE_HORIZONS(candidates, pd.DataFrame(), DUE_MIDNIGHT.date())

    assert ids(kept)[SourceType.DATASET] == {"fred": ["c"], "acled": ["c"]}


EVERY_FILTER = {
    "in_english": (english_candidates, question_filters.in_english),
    "not_in_category": (
        lambda: candidates_with("category", CATEGORIES),
        question_filters.not_in_category("Other"),
    ),
    "market_resolves_within": (
        lambda: market_candidates(
            {
                "kept": (DUE_MIDNIGHT + timedelta(days=30), None),
                "too_soon": (DUE_MIDNIGHT + timedelta(days=3), None),
            }
        ),
        IN_THE_WINDOW,
    ),
    "at_horizons": (lambda: horizon_candidates({"kept": [7], "none": [1095]}), AT_THE_HORIZONS),
}


def snapshot(dfq: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of the frame whose cells are copies too, such as a list of horizons.

    `DataFrame.copy` shares the objects in the cells, so a list trimmed in place would change
    in the copy as well.
    """
    copied = dfq.copy()
    for column in copied.select_dtypes(include="object"):
        copied[column] = copied[column].map(copy.deepcopy)
    return copied


@pytest.mark.parametrize("candidates, keep", EVERY_FILTER.values(), ids=EVERY_FILTER.keys())
def test_a_filter_leaves_its_input_as_it_was_and_numbers_the_rows_it_keeps_from_zero(
    candidates, keep
):
    given = candidates()
    before = {
        source_type: {source: snapshot(dfq) for source, dfq in by_source.items()}
        for source_type, by_source in given.items()
    }

    kept = keep(given, pd.DataFrame(), DUE)

    for source_type, by_source in before.items():
        assert list(given[source_type]) == list(by_source)
        for source, dfq in by_source.items():
            pd.testing.assert_frame_equal(given[source_type][source], dfq)
    assert list(kept) == list(given)
    for source_type, by_source in kept.items():
        assert list(by_source) == list(given[source_type])
        for dfq in by_source.values():
            assert dfq.index.tolist() == list(range(len(dfq)))


@pytest.mark.parametrize("candidates, keep", EVERY_FILTER.values(), ids=EVERY_FILTER.keys())
@pytest.mark.parametrize(
    "no_rows",
    [lambda dfq: dfq.iloc[0:0], lambda dfq: pd.DataFrame(columns=dfq.columns)],
    ids=["a_slice", "of_object_columns"],
)
def test_a_filter_keeps_the_columns_of_a_frame_with_no_rows(candidates, keep, no_rows):
    given = {
        source_type: {source: no_rows(dfq) for source, dfq in by_source.items()}
        for source_type, by_source in candidates().items()
    }

    kept = keep(given, pd.DataFrame(), DUE)

    for source_type, by_source in given.items():
        for source, dfq in by_source.items():
            assert kept[source_type][source].empty
            assert list(kept[source_type][source].columns) == list(dfq.columns)
