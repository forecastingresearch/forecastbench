"""Unit tests for the seeded samplers."""

from datetime import datetime, timezone

import numpy as np
import pandas as pd

from benchmarks.binary import binary
from rules._sampling import human_sample_questions, llm_sample_questions
from sources import MARKET_SOURCE_NAMES
from tests.factories import make_question_df

FORECAST_DATETIME = datetime(2026, 10, 13, tzinfo=timezone.utc)


class TestHumanSampleQuestions:
    @staticmethod
    def _values(n: int = 20) -> dict:
        return {"dfq": make_question_df([{"id": f"q{i}", "source": "fred"} for i in range(n)])}

    def test_deterministic_with_seeded_rng(self):
        a = human_sample_questions(self._values(), 5, random_state=0)
        b = human_sample_questions(self._values(), 5, random_state=0)
        pd.testing.assert_frame_equal(a, b)

    def test_respects_count_and_membership(self):
        out = human_sample_questions(self._values(), 5, random_state=1)
        assert len(out) == 5
        assert set(out["id"]) <= {f"q{i}" for i in range(20)}

    def test_caps_at_available(self):
        out = human_sample_questions(self._values(n=3), 10, random_state=2)
        assert len(out) == 3  # min(n_single, available)


class TestLLMDataSamplingIsSeeded:
    """The data-source LLM path (category-even ``.sample``) is reproducible under a seed."""

    @staticmethod
    def _values(n: int = 20) -> dict:
        rows = [
            {"id": f"q{i}", "source": "fred", "category": "Economics & Business"} for i in range(n)
        ]
        return {"dfq": make_question_df(rows)}

    def test_same_seed_same_sample(self):
        a = llm_sample_questions(
            self._values(),
            5,
            random_state=np.random.RandomState(0),
            forecast_datetime=FORECAST_DATETIME,
            cfg=binary.question_sampling,
            market_sources=MARKET_SOURCE_NAMES,
        )
        b = llm_sample_questions(
            self._values(),
            5,
            random_state=np.random.RandomState(0),
            forecast_datetime=FORECAST_DATETIME,
            cfg=binary.question_sampling,
            market_sources=MARKET_SOURCE_NAMES,
        )
        assert len(a) == 5
        pd.testing.assert_frame_equal(
            a.sort_values("id").reset_index(drop=True),
            b.sort_values("id").reset_index(drop=True),
        )

    def test_different_seed_can_differ(self):
        a = llm_sample_questions(
            self._values(),
            5,
            random_state=np.random.RandomState(0),
            forecast_datetime=FORECAST_DATETIME,
            cfg=binary.question_sampling,
            market_sources=MARKET_SOURCE_NAMES,
        )
        c = llm_sample_questions(
            self._values(),
            5,
            random_state=np.random.RandomState(99),
            forecast_datetime=FORECAST_DATETIME,
            cfg=binary.question_sampling,
            market_sources=MARKET_SOURCE_NAMES,
        )
        # Drawing 5 of 20, two seeds giving the same id set is vanishingly unlikely.
        assert set(a["id"]) != set(c["id"])
