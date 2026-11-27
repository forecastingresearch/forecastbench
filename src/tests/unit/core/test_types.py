"""The records and frames `core.types` adds for the benchmark registry."""

import json
from datetime import date

import numpy as np
import pandas as pd
import pandera.pandas as pa
import pytest

from core.types import (
    Audience,
    Column,
    LeaderboardDocument,
    QuestionSet,
    QuestionType,
    StepOutcome,
    TaskOutcome,
    TaskStatus,
    make_columns_hashable,
)

DUE_DATE = date(2026, 11, 29)
NIGHT = date(2026, 6, 1)  # the night a leaderboard is computed for


def question_set_rows(ids: list[str | list[str]]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "id": question_id,
                "source": "fred",
                "question": "Will the series be higher on the resolution date?",
                "resolution_criteria": "Resolves to the value at the source's page.",
                "background": "N/A",
                "market_info_open_datetime": "N/A",
                "market_info_close_datetime": "N/A",
                "market_info_resolution_criteria": "N/A",
                "url": "https://example.org/series",
                "freeze_datetime": "2026-11-19T00:00:00+00:00",
                "freeze_datetime_value": "4.1",
                "freeze_datetime_value_explanation": "The latest value of the series.",
                "source_intro": "The question comes from a data series.",
                "resolution_dates": ["2026-12-06", "2026-12-29"],
            }
            for question_id in ids
        ]
    )


def forecast_rows() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "id": "q1",
                "source": "fred",
                "forecast": 0.61,
                "resolution_date": "2026-12-29",
                "reasoning": "",
            }
        ]
    )


def test_question_type_values_are_the_ones_question_files_hold():
    assert {member.value for member in QuestionType} == {"binary", "numeric", "combination"}


class TestQuestionSet:
    def test_holds_both_audiences_frames(self):
        question_set = QuestionSet(
            benchmark="binary",
            forecast_due_date=DUE_DATE,
            llm=question_set_rows(["q1", "q2"]),
            human=question_set_rows(["q1"]),
        )

        assert question_set.llm["id"].tolist() == ["q1", "q2"]
        assert question_set.human["id"].tolist() == ["q1"]

    def test_holds_a_combination_question_of_an_older_set_by_its_two_ids(self):
        llm = question_set_rows(["q1", ["q1", "q2"]])

        question_set = QuestionSet("binary", DUE_DATE, llm, question_set_rows(["q1"]))

        assert question_set.llm["id"].tolist() == ["q1", ["q1", "q2"]]

    def test_holds_a_market_question_without_resolution_dates(self):
        llm = question_set_rows(["q1", "q2"])
        llm["resolution_dates"] = llm["resolution_dates"].astype(object)
        llm.at[1, "resolution_dates"] = "N/A"

        question_set = QuestionSet("binary", DUE_DATE, llm, question_set_rows(["q1"]))

        assert question_set.llm["resolution_dates"].tolist()[1] == "N/A"

    @pytest.mark.parametrize("audience", ["llm", "human"])
    def test_rejects_a_frame_that_is_not_a_question_set_frame(self, audience):
        frames = {"llm": question_set_rows(["q1", "q2"]), "human": question_set_rows(["q1"])}
        frames[audience] = frames[audience].drop(columns="resolution_dates")

        with pytest.raises(pa.errors.SchemaError, match="resolution_dates"):
            QuestionSet("binary", DUE_DATE, **frames)


class TestMakeColumnsHashable:
    """A combination's `id` and a `direction` read from a file become tuples."""

    def test_turns_lists_into_tuples(self):
        df = pd.DataFrame({"id": [["a", "b"], "c"], "direction": [[1, -1], ()]})

        result = make_columns_hashable(df)

        assert result["id"].tolist() == [("a", "b"), "c"]
        assert result["direction"].tolist() == [(1, -1), ()]

    def test_turns_a_missing_value_into_an_empty_tuple(self):
        df = pd.DataFrame({"id": ["a", np.nan], "direction": [None, np.nan]})

        result = make_columns_hashable(df)

        assert result["id"].tolist() == ["a", ()]
        assert result["direction"].tolist() == [(), ()]

    def test_leaves_a_frame_without_the_columns_as_it_is(self):
        df = pd.DataFrame({"other": [1, [2]]})

        result = make_columns_hashable(df)

        assert result["other"].tolist() == [1, [2]]


class TestLeaderboardDocument:
    """The JSON the website reads a leaderboard from."""

    def document(self, rows: list[dict]) -> LeaderboardDocument:
        return LeaderboardDocument(
            benchmark="binary",
            name="tournament",
            ranking_column="score",
            columns=[
                Column("rank", "Rank", ["rank"], "integer", lower_is_better=True),
                Column("score", "Score (N)", ["score", "n"], "score_and_count", "H₀ ✓", False),
            ],
            rows=rows,
        )

    def test_names_the_benchmark_the_leaderboard_its_night_its_columns_and_its_rows_in_order(self):
        rows = [{"rank": 1, "score": 62.345678901234567, "n": 3, "team": "Südmo", "p": None}]

        text = self.document(rows).to_json(NIGHT, [])

        assert list(json.loads(text)) == [
            "benchmark",
            "leaderboard",
            "computed_for",
            "failed_rounds",
            "columns",
            "rows",
        ]
        assert json.loads(text)["leaderboard"] == "tournament"
        assert json.loads(text)["columns"] == [
            {
                "key": "rank",
                "label": "Rank",
                "format": "integer",
                "tooltip": None,
                "lower_is_better": True,
                "fields": ["rank"],
                "ranking": False,
            },
            {
                "key": "score",
                "label": "Score (N)",
                "format": "score_and_count",
                "tooltip": "H₀ ✓",
                "lower_is_better": False,
                "fields": ["score", "n"],
                "ranking": True,
            },
        ]
        assert "Südmo" in text and "H₀ ✓" in text

    def test_rows_read_back_exactly(self):
        rows = [
            {"rank": 1, "score": 0.1 + 0.2, "n": 3, "p": 1e-17},
            {"rank": 2, "score": 2 / 3, "n": 12345, "p": None},
        ]

        assert json.loads(self.document(rows).to_json(NIGHT, []))["rows"] == rows

    def test_a_value_that_is_not_a_number_is_refused(self):
        with pytest.raises(ValueError):
            self.document([{"rank": 1, "score": float("nan")}]).to_json(NIGHT, [])

    def test_records_the_night_it_was_computed_for_as_an_iso_date(self):
        document = json.loads(self.document([]).to_json(date(2026, 3, 2), []))

        assert document["computed_for"] == "2026-03-02"

    def test_records_the_rounds_whose_resolution_failed_and_an_empty_list_when_none_did(self):
        document = self.document([{"rank": 1, "score": 0.5, "n": 3}])

        failed = json.loads(document.to_json(NIGHT, ["2026-10-11", "2026-3-02"]))
        none_failed = json.loads(document.to_json(NIGHT, []))

        assert failed["failed_rounds"] == ["2026-10-11", "2026-3-02"]
        assert none_failed["failed_rounds"] == []
        del failed["failed_rounds"], none_failed["failed_rounds"]
        assert failed == none_failed


def test_a_step_outcome_names_the_tasks_that_succeeded_and_the_keys_of_those_that_did_not():
    tasks = [
        TaskOutcome("binary", "2026-10-11", TaskStatus.SUCCEEDED, "log-0"),
        TaskOutcome("binary", "2026-10-25", TaskStatus.FAILED, "log-1"),
        TaskOutcome("binary", "2026-11-08", TaskStatus.CANCELLED, ""),
        TaskOutcome("binary", "2026-11-22", TaskStatus.SUCCEEDED, "log-3"),
    ]
    outcome = StepOutcome(date(2026, 11, 22), "binary.resolve_forecasts", tasks)

    assert outcome.succeeded == [tasks[0], tasks[3]]
    assert outcome.failed_keys == ["2026-10-25", "2026-11-08"]


def test_a_step_without_tasks_or_keys_has_no_failed_key():
    assert StepOutcome(date(2026, 11, 22), "binary.create_question_set", []).failed_keys == []
    failed_once = StepOutcome(
        date(2026, 11, 22), "tag_questions", [TaskOutcome(None, None, TaskStatus.FAILED, "")]
    )
    assert (failed_once.succeeded, failed_once.failed_keys) == ([], [])


def test_audience_keeps_the_values_question_set_files_are_named_with():
    assert [(member.name, member.value) for member in Audience] == [
        ("LLM", "llm"),
        ("HUMAN", "human"),
    ]
