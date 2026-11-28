"""Tests for `pipeline._resolution.resolve_all`: orchestration of per-source resolution."""

from datetime import date

import numpy as np
import pandas as pd
import pytest
from pandera.errors import SchemaError, SchemaErrors

from core.types import SourceQuestionBank
from pipeline._resolution.resolve_all import resolve_all
from sources import DATASET_SOURCE_NAMES
from tests.factories import make_forecast_df, make_question_df, make_resolution_df


class _MockSource:
    """Minimal mock source that resolves all its rows to a fixed value."""

    def __init__(self, name, resolved_value=1.0, warnings=None):
        self.name = name
        self._resolved_value = resolved_value
        self._warnings = warnings or []

    def resolve(self, df, dfq, dfr, *, forecast_due_date, night):
        df["resolved_to"] = self._resolved_value
        df["resolved"] = True
        return df, self._warnings


class TestResolveAll:
    """Test resolve_all orchestration."""

    def test_missing_source_raises(self):
        df = make_forecast_df(
            [{"id": "q1", "source": "unknown", "forecast_due_date": "2025-01-01"}]
        )
        with pytest.raises(ValueError, match="not able to resolve"):
            resolve_all(
                df,
                question_bank={},
                sources={},
                forecast_due_date=date(2025, 1, 1),
                dataset_sources=DATASET_SOURCE_NAMES,
                night=date(2025, 2, 1),
            )

    def test_missing_question_bank_raises(self):
        df = make_forecast_df([{"id": "q1", "source": "test", "forecast_due_date": "2025-01-01"}])
        sources = {"test": _MockSource("test")}
        with pytest.raises(ValueError, match="question bank not found"):
            resolve_all(
                df,
                question_bank={},
                sources=sources,
                forecast_due_date=date(2025, 1, 1),
                dataset_sources=DATASET_SOURCE_NAMES,
                night=date(2025, 2, 1),
            )

    def test_empty_dfq_raises(self):
        df = make_forecast_df([{"id": "q1", "source": "test", "forecast_due_date": "2025-01-01"}])
        sources = {"test": _MockSource("test")}
        qb = {
            "test": SourceQuestionBank(
                dfq=pd.DataFrame(),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 1}]),
            )
        }
        with pytest.raises(ValueError, match="dfq empty"):
            resolve_all(
                df,
                question_bank=qb,
                sources=sources,
                forecast_due_date=date(2025, 1, 1),
                dataset_sources=DATASET_SOURCE_NAMES,
                night=date(2025, 2, 1),
            )

    def test_empty_dfr_raises(self):
        df = make_forecast_df([{"id": "q1", "source": "test", "forecast_due_date": "2025-01-01"}])
        sources = {"test": _MockSource("test")}
        qb = {"test": SourceQuestionBank(dfq=make_question_df([{"id": "q1"}]), dfr=pd.DataFrame())}
        with pytest.raises(ValueError, match="dfr empty"):
            resolve_all(
                df,
                question_bank=qb,
                sources=sources,
                forecast_due_date=date(2025, 1, 1),
                dataset_sources=DATASET_SOURCE_NAMES,
                night=date(2025, 2, 1),
            )

    def test_successful_resolution(self):
        df = make_forecast_df(
            [
                {
                    "id": "q1",
                    "source": "test",
                    "forecast_due_date": "2025-01-01",
                    "resolution_date": "2025-01-31",
                }
            ]
        )
        sources = {"test": _MockSource("test", resolved_value=0.8)}
        qb = {
            "test": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 100}]),
            )
        }

        result, _ = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert len(result) == 1
        assert result.iloc[0]["resolved_to"] == 0.8

    def test_drops_nan_resolved_to(self):
        df = make_forecast_df(
            [
                {
                    "id": "q1",
                    "source": "test",
                    "forecast_due_date": "2025-01-01",
                    "resolution_date": "2025-01-31",
                }
            ]
        )
        sources = {"test": _MockSource("test", resolved_value=np.nan)}
        qb = {
            "test": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 100}]),
            )
        }

        result, _ = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert len(result) == 0  # NaN resolved_to rows are dropped

    def test_drops_unresolved_dataset_rows(self):
        """Unresolved dataset rows are dropped."""

        class _DatasetMockSource:
            name = "fred"

            def resolve(self, df, dfq, dfr, *, forecast_due_date, night):
                # Leave rows unresolved (resolved=False)
                return df, []

        df = make_forecast_df(
            [
                {
                    "id": "q1",
                    "source": "fred",
                    "forecast_due_date": "2025-01-01",
                    "resolution_date": "2025-01-31",
                }
            ]
        )
        sources = {"fred": _DatasetMockSource()}
        qb = {
            "fred": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 100}]),
            )
        }

        result, _ = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert len(result) == 0

    def test_no_warnings_returns_empty_list(self):
        """Sources with no warnings → empty warnings list."""
        df = make_forecast_df([{"id": "q1", "source": "test", "forecast_due_date": "2025-01-01"}])
        sources = {"test": _MockSource("test")}
        qb = {
            "test": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 1}]),
            )
        }
        _, warnings = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert warnings == []

    def test_warnings_from_single_source_propagated(self):
        """Warnings from a source are returned by resolve_all."""
        df = make_forecast_df([{"id": "q1", "source": "test", "forecast_due_date": "2025-01-01"}])
        sources = {"test": _MockSource("test", warnings=["something went wrong"])}
        qb = {
            "test": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 1}]),
            )
        }
        _, warnings = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert warnings == ["something went wrong"]

    def test_warnings_from_multiple_sources_collected(self):
        """Warnings from multiple sources are combined."""
        df = make_forecast_df(
            [
                {"id": "q1", "source": "src_a", "forecast_due_date": "2025-01-01"},
                {"id": "q2", "source": "src_b", "forecast_due_date": "2025-01-01"},
            ]
        )
        sources = {
            "src_a": _MockSource("src_a", warnings=["warn A"]),
            "src_b": _MockSource("src_b", warnings=["warn B1", "warn B2"]),
        }
        qb = {
            "src_a": SourceQuestionBank(
                dfq=make_question_df([{"id": "q1"}]),
                dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 1}]),
            ),
            "src_b": SourceQuestionBank(
                dfq=make_question_df([{"id": "q2"}]),
                dfr=make_resolution_df([{"id": "q2", "date": "2025-01-01", "value": 1}]),
            ),
        }
        _, warnings = resolve_all(
            df,
            question_bank=qb,
            sources=sources,
            forecast_due_date=date(2025, 1, 1),
            dataset_sources=DATASET_SOURCE_NAMES,
            night=date(2025, 2, 1),
        )
        assert len(warnings) == 3
        assert "warn A" in warnings
        assert "warn B1" in warnings
        assert "warn B2" in warnings


def _exploded_row(**dates: object) -> pd.DataFrame:
    """One exploded row of a test source, with the dates given and the rest as resolve takes it."""
    row = {
        "id": "q1",
        "source": "test",
        "direction": (),
        "forecast_due_date": "2025-01-01",
        "resolution_date": "2025-01-31",
        **dates,
    }
    return pd.DataFrame([row])


def _resolve_test_source(df: pd.DataFrame) -> pd.DataFrame:
    """Resolve `df` through a mock source that resolves every row; return the resolved rows."""
    qb = {
        "test": SourceQuestionBank(
            dfq=make_question_df([{"id": "q1"}]),
            dfr=make_resolution_df([{"id": "q1", "date": "2025-01-01", "value": 1}]),
        )
    }
    result, _ = resolve_all(
        df,
        question_bank=qb,
        sources={"test": _MockSource("test")},
        forecast_due_date=date(2025, 1, 1),
        dataset_sources=DATASET_SOURCE_NAMES,
        night=date(2025, 2, 1),
    )
    return result


class TestResolveAllDates:
    """The two date columns of the rows `resolve_all` takes and returns."""

    @pytest.mark.parametrize("column", ["forecast_due_date", "resolution_date"])
    def test_refuses_a_date_that_cannot_be_read(self, column):
        with pytest.raises((SchemaError, SchemaErrors)):
            _resolve_test_source(_exploded_row(**{column: "not a date"}))

    def test_returns_dates_given_as_text_or_dates_as_timestamps(self):
        df = _exploded_row(forecast_due_date="2025-01-01", resolution_date=date(2025, 1, 31))

        result = _resolve_test_source(df)

        assert result["forecast_due_date"].tolist() == [pd.Timestamp("2025-01-01")]
        assert result["resolution_date"].tolist() == [pd.Timestamp("2025-01-31")]
        assert result["forecast_due_date"].dtype == "datetime64[ns]"
        assert result["resolution_date"].dtype == "datetime64[ns]"
