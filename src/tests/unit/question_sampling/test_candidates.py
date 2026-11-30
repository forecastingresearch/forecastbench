"""The candidates of a question set: the bank joined with the shared metadata, and the filters
every benchmark gets, which is where the `metadata` job's verdict takes effect.
"""

import json
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from core import constants
from core.types import Candidates, MetadataFrame, SourceType
from main.registries import SOURCES
from pipeline._candidates import (
    add_question_set_columns,
    draw_filters,
    has_freeze_value,
    join_shared_metadata,
    unresolved,
    valid,
)
from rules import question_filters
from sources.acled import AcledSource
from tests.factories import make_question_df

DUE = date(2026, 10, 13)
ACLED_KEY = "last30Days.gt.30DayAvgOverPast360Days"
FREEZE_DATETIME = datetime(2026, 10, 3, tzinfo=timezone.utc)


def kept_ids(candidates: Candidates) -> dict[str, list[str]]:
    return {
        source: dfq["id"].tolist()
        for by_source in candidates.values()
        for source, dfq in by_source.items()
    }


def metadata(rows: list[dict]) -> pd.DataFrame:
    """The shared metadata as the storage reads it, with "" where a row gives no value."""
    columns = list(MetadataFrame.to_schema().columns)
    return MetadataFrame.validate(pd.DataFrame(rows).reindex(columns=columns, fill_value=""))


def joined_valid(questions: dict[str, pd.DataFrame], dfmeta: pd.DataFrame) -> Candidates:
    return valid(join_shared_metadata(questions, dfmeta, SOURCES), pd.DataFrame(), DUE)


class TestValid:
    def test_keeps_only_the_questions_the_metadata_marks_valid(self):
        questions = {"manifold": make_question_df([{"id": "q1"}, {"id": "q2"}])}
        dfmeta = metadata(
            [
                {"id": "q1", "source": "manifold", "valid_question": True},
                {"id": "q2", "source": "manifold", "valid_question": False},
            ]
        )

        assert kept_ids(joined_valid(questions, dfmeta)) == {"manifold": ["q1"]}

    def test_questions_not_validated_yet_are_dropped(self):
        """The tag job writes `valid_question` as "" until the validate job reaches the row."""
        questions = {"manifold": make_question_df([{"id": "q1"}, {"id": "q2"}])}
        dfmeta = metadata(
            [
                {"id": "q1", "source": "manifold", "valid_question": True},
                {"id": "q2", "source": "manifold", "valid_question": ""},
            ]
        )

        assert kept_ids(joined_valid(questions, dfmeta)) == {"manifold": ["q1"]}

    def test_a_question_with_no_metadata_row_is_dropped(self):
        questions = {"manifold": make_question_df([{"id": "q1"}, {"id": "unseen"}])}
        dfmeta = metadata([{"id": "q1", "source": "manifold", "valid_question": True}])

        assert kept_ids(joined_valid(questions, dfmeta)) == {"manifold": ["q1"]}

    def test_joins_on_both_id_and_source(self):
        """The same id in two sources with opposite validity: only (dup, manifold) is valid."""
        questions = {
            "manifold": make_question_df([{"id": "dup"}]),
            "fred": make_question_df([{"id": "dup"}]),
        }
        dfmeta = metadata(
            [
                {"id": "dup", "source": "manifold", "valid_question": True},
                {"id": "dup", "source": "fred", "valid_question": False},
            ]
        )

        assert kept_ids(joined_valid(questions, dfmeta)) == {"manifold": ["dup"], "fred": []}

    def test_with_empty_metadata_every_question_passes_with_no_metadata_column(self):
        dfq = make_question_df([{"id": "q1"}, {"id": "q2"}])

        candidates = joined_valid({"manifold": dfq}, pd.DataFrame())

        kept = add_question_set_columns(candidates, SOURCES, FREEZE_DATETIME)
        manifold = kept[SourceType.MARKET]["manifold"]
        assert manifold["id"].tolist() == ["q1", "q2"]
        assert not {"category", "english", "valid_question"} & set(manifold.columns)


class TestJoinSharedMetadata:
    def test_files_each_source_by_its_type_with_its_name_and_its_metadata_columns(self):
        questions = {
            "kalshi": make_question_df([{"id": "k1"}]),
            "fred": make_question_df([{"id": "f1"}]),
        }
        dfmeta = metadata(
            [
                {"id": "k1", "source": "kalshi", "category": "Sports", "english": True},
                {"id": "f1", "source": "fred", "category": "Science & Tech", "english": False},
            ]
        )

        candidates = join_shared_metadata(questions, dfmeta, SOURCES)

        assert list(candidates) == [SourceType.MARKET, SourceType.DATASET]
        kalshi, fred = (
            candidates[SourceType.MARKET]["kalshi"],
            candidates[SourceType.DATASET]["fred"],
        )
        assert kalshi[["source", "category", "english"]].to_dict("records") == [
            {"source": "kalshi", "category": "Sports", "english": True}
        ]
        assert fred[["source", "category", "english"]].to_dict("records") == [
            {"source": "fred", "category": "Science & Tech", "english": False}
        ]

    def test_leaves_out_a_source_whose_bank_is_empty(self):
        questions = {
            "kalshi": pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS),
            "fred": make_question_df([{"id": "f1"}]),
        }

        candidates = join_shared_metadata(questions, pd.DataFrame(), SOURCES)

        assert kept_ids(candidates) == {"fred": ["f1"]}

    def test_leaves_the_bank_as_it_was(self):
        dfq = make_question_df([{"id": "f1"}])
        before = dfq.copy()

        join_shared_metadata({"fred": dfq}, pd.DataFrame(), SOURCES)

        pd.testing.assert_frame_equal(dfq, before)


def test_has_freeze_value_drops_the_questions_whose_freeze_value_is_missing():
    candidates = {
        SourceType.DATASET: {
            "fred": pd.DataFrame(
                {"id": ["a", "b", "c", "d"], "freeze_datetime_value": ["0.5", "N/A", "nan", None]}
            )
        }
    }

    assert kept_ids(has_freeze_value(candidates, pd.DataFrame(), DUE)) == {"fred": ["a"]}


def test_unresolved_drops_the_resolved_questions():
    candidates = {
        SourceType.MARKET: {
            "kalshi": pd.DataFrame({"id": ["open", "closed"], "resolved": [False, True]})
        }
    }

    assert kept_ids(unresolved(candidates, pd.DataFrame(), DUE)) == {"kalshi": ["open"]}


SAMPLED = ["metaculus", "kalshi", "polymarket", "acled", "dbnomics", "fred", "serpapi", "yfinance"]


@pytest.fixture(
    params=[lambda dfq: dfq.iloc[0:0], lambda dfq: pd.DataFrame(columns=dfq.columns)],
    ids=["a_slice", "of_object_columns"],
)
def no_rows(request) -> Candidates:
    """Every sampled source with its bank's columns, the shared metadata's, and no rows."""
    questions = {
        name: make_question_df([{"id": "x", "resolution_criteria": "Resolves."}])
        for name in SAMPLED
    }
    dfmeta = metadata([{"id": "x", "source": name, "valid_question": True} for name in SAMPLED])
    candidates = join_shared_metadata(questions, dfmeta, SOURCES)
    return {
        source_type: {source: request.param(dfq) for source, dfq in by_source.items()}
        for source_type, by_source in candidates.items()
    }


def test_every_filter_the_step_adds_keeps_the_columns_of_a_frame_with_no_rows(no_rows):
    for question_filter in draw_filters([], SOURCES):
        kept = question_filter(no_rows, pd.DataFrame(), DUE)

        for source_type, by_source in no_rows.items():
            for source, dfq in by_source.items():
                assert kept[source_type][source].empty
                assert list(kept[source_type][source].columns) == list(dfq.columns)


def test_a_draw_with_no_filters_of_its_own_keeps_only_the_eligible_questions():
    """Valid, with a freeze value, unresolved, not retired and not nullified."""
    fred = SOURCES["fred"]
    retired, nullified = sorted(fred.retired_question_ids)[0], sorted(fred.get_nullified_ids())[0]
    questions = {
        "fred": make_question_df(
            [
                {"id": "eligible", "freeze_datetime_value": "1.5", "resolved": False},
                {"id": "invalid", "freeze_datetime_value": "1.5", "resolved": False},
                {"id": "no_freeze_value", "freeze_datetime_value": "N/A", "resolved": False},
                {"id": "resolved", "freeze_datetime_value": "1.5", "resolved": True},
                {"id": retired, "freeze_datetime_value": "1.5", "resolved": False},
                {"id": nullified, "freeze_datetime_value": "1.5", "resolved": False},
            ]
        )
    }
    dfmeta = metadata(
        [
            {"id": question_id, "source": "fred", "valid_question": question_id != "invalid"}
            for question_id in questions["fred"]["id"]
        ]
    )
    candidates = join_shared_metadata(questions, dfmeta, SOURCES)

    for question_filter in draw_filters([], SOURCES):
        candidates = question_filter(candidates, pd.DataFrame(), DUE)

    assert kept_ids(candidates) == {"fred": ["eligible"]}


class TestAddQuestionSetColumns:
    def test_adds_the_set_s_columns_and_drops_the_ones_only_the_filters_read(self):
        questions = {"fred": make_question_df([{"id": "f1", "url": "https://example.com/f1"}])}
        candidates = join_shared_metadata(questions, pd.DataFrame(), SOURCES)

        fred = add_question_set_columns(candidates, SOURCES, FREEZE_DATETIME)[SourceType.DATASET][
            "fred"
        ]

        assert fred[["source_intro", "resolution_criteria", "freeze_datetime"]].to_dict(
            "records"
        ) == [
            {
                "source_intro": SOURCES["fred"].source_intro,
                "resolution_criteria": SOURCES["fred"].resolution_criteria.format(
                    url="https://example.com/f1"
                ),
                "freeze_datetime": "2026-10-03T00:00:00+00:00",
            }
        ]
        assert not {"valid_question", "resolved", "market_info_resolution_datetime"} & set(
            fred.columns
        )

    def test_requires_criteria_of_every_kept_question_of_a_source_without_a_template(self):
        """SerpAPI writes criteria only for the questions it still asks; a dropped row may lack them."""
        questions = {
            "serpapi": make_question_df(
                [
                    {
                        "id": "asked",
                        "resolution_criteria": "Resolves on the count.",
                        "resolved": False,
                    },
                    {"id": "resolved", "resolution_criteria": "N/A", "resolved": True},
                ]
            )
        }
        candidates = join_shared_metadata(questions, pd.DataFrame(), SOURCES)

        kept = add_question_set_columns(
            unresolved(candidates, pd.DataFrame(), DUE), SOURCES, FREEZE_DATETIME
        )

        assert kept[SourceType.DATASET]["serpapi"]["resolution_criteria"].tolist() == [
            "Resolves on the count."
        ]
        with pytest.raises(ValueError, match="update the question bank"):
            add_question_set_columns(candidates, SOURCES, FREEZE_DATETIME)


def acled_draw(rows: list[dict], mapped: list[str]) -> Candidates:
    """Run every filter of a draw with `at_horizons` as its own over ACLED questions.

    Only the ids in `mapped` are in ACLED's hash mapping.
    """
    acled = AcledSource()
    acled.populate_hash_mapping(
        json.dumps(
            {
                question_id: {"key": ACLED_KEY, "event_type": "Battles", "country": "Yemen"}
                for question_id in mapped
            }
        )
    )
    sources = {"acled": acled}
    questions = {
        "acled": make_question_df(
            [{"forecast_horizons": [7, 30], "resolved": False} | row for row in rows]
        )
    }
    dfmeta = metadata(
        [{"id": row["id"], "source": "acled", "valid_question": True} for row in rows]
    )
    candidates = join_shared_metadata(questions, dfmeta, sources)
    filters = [question_filters.at_horizons([7, 30, 90, 180, 365])]
    for question_filter in draw_filters(filters, sources):
        candidates = question_filter(candidates, pd.DataFrame(), DUE)
    return candidates


def test_a_source_is_asked_about_a_question_only_once_it_has_a_freeze_value():
    """ACLED reads the freeze value as a number to retire a question; "N/A" is dropped first."""
    candidates = acled_draw(
        [
            {"id": "kept", "freeze_datetime_value": "1.5"},
            {"id": "no_freeze_value", "freeze_datetime_value": "N/A"},
        ],
        mapped=["kept", "no_freeze_value"],
    )

    assert kept_ids(candidates) == {"acled": ["kept"]}


def test_a_source_is_asked_about_a_question_only_once_the_benchmark_s_filters_kept_it():
    """ACLED raises on an id its hash mapping lacks; `at_horizons` drops this one first."""
    candidates = acled_draw(
        [
            {"id": "kept", "freeze_datetime_value": "1.5"},
            {"id": "unmapped", "freeze_datetime_value": "1.5", "forecast_horizons": [1095]},
        ],
        mapped=["kept"],
    )

    assert kept_ids(candidates) == {"acled": ["kept"]}
