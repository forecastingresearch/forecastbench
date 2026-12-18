"""Contract: resolution is fail-fast and nullification-safe for every market source.

Dataset sources have different value semantics and are covered by their own unit tests.
"""

from datetime import date

import numpy as np
import pandas as pd
import pytest

from _fb_types import SourceQuestionBank
from resolve.explode_question_set import explode_question_set
from resolve.resolve_all import resolve_all
from sources.registry import MARKET_SOURCES
from tests.factories import make_question_df, make_question_set_df, make_resolution_df

_FORECAST_DUE = date(2025, 1, 1)


def _exploded(name, ids):
    """Explode a question set for ``name``."""
    rows = [{"id": qid, "source": name, "resolution_dates": "N/A"} for qid in ids]
    return explode_question_set(make_question_set_df(rows), "2025-01-01")


@pytest.mark.parametrize("name", sorted(MARKET_SOURCES))
class TestResolveFailFast:
    """The resolve path fails loudly on missing data instead of fabricating resolutions."""

    def test_missing_resolution_for_id_raises(self, name, freeze_today):
        freeze_today(date(2025, 2, 1))
        dfq = make_question_df([{"id": "q1", "source": name}])
        # Non-empty, so the empty-bank guard passes, but without q1.
        dfr = make_resolution_df([{"id": "other", "date": "2025-01-31", "value": 0.5}])
        bank = {name: SourceQuestionBank(dfq=dfq, dfr=dfr)}
        with pytest.raises(ValueError, match="Missing resolution"):
            resolve_all(
                _exploded(name, ["q1"]),
                question_bank=bank,
                sources={name: MARKET_SOURCES[name]},
                forecast_due_date=_FORECAST_DUE,
            )

    def test_unknown_source_raises(self, name, freeze_today):
        freeze_today(date(2025, 2, 1))
        with pytest.raises(ValueError, match="not able to resolve"):
            resolve_all(
                _exploded(name, ["q1"]),
                question_bank={},
                sources={},
                forecast_due_date=_FORECAST_DUE,
            )


@pytest.mark.parametrize("name", sorted(MARKET_SOURCES))
def test_nullified_id_is_kept_and_flagged(name, freeze_today):
    """A nullified question is kept as NaN, flagged `nullified`; a normal sibling still resolves."""
    freeze_today(date(2025, 2, 1))  # yesterday == 2025-01-31, matching the resolution date
    nullified = sorted(MARKET_SOURCES[name].get_nullified_ids(as_of=_FORECAST_DUE))
    if not nullified:
        pytest.skip(f"{name} has no nullified ids as of {_FORECAST_DUE}")
    nid = nullified[0]

    dfq = make_question_df([{"id": "norm1", "source": name}, {"id": nid, "source": name}])
    # Only the non-nullified id needs a resolution row (the nullified id is removed pre-_resolve).
    dfr = make_resolution_df([{"id": "norm1", "date": "2025-01-31", "value": 0.6}])
    bank = {name: SourceQuestionBank(dfq=dfq, dfr=dfr)}

    resolved, _ = resolve_all(
        _exploded(name, ["norm1", nid]),
        question_bank=bank,
        sources={name: MARKET_SOURCES[name]},
        forecast_due_date=_FORECAST_DUE,
    )

    by_id = resolved.set_index("id")
    assert sorted(by_id.index) == sorted(["norm1", nid])
    assert bool(by_id.loc[nid, "nullified"]) is True
    assert pd.isna(by_id.loc[nid, "resolved_to"])
    assert bool(by_id.loc["norm1", "nullified"]) is False
    assert pd.notna(by_id.loc["norm1", "resolved_to"])


@pytest.mark.parametrize("name", sorted(MARKET_SOURCES))
def test_resolved_output_value_and_date_invariants(name, freeze_today):
    """Resolved values are probabilities in [0, 1] and never dated before the forecast due date.

    Nullified rows resolve to null instead: a listed question is dated by its nullification start
    date, and a market annulled by its platform by its real resolution date.
    """
    freeze_today(date(2025, 2, 1))
    source = MARKET_SOURCES[name]
    listed_id = sorted(source.get_nullified_ids(as_of=_FORECAST_DUE))[0]
    listed_date = next(
        nq.nullification_start_date for nq in source.nullified_questions if nq.id == listed_id
    )
    dfq = make_question_df(
        [
            {"id": "q1", "source": name, "resolved": False},
            {
                "id": "annulled",
                "source": name,
                "resolved": True,
                "market_info_resolution_datetime": "2025-01-14T00:00:00Z",
            },
            {"id": listed_id, "source": name, "resolved": False},
        ]
    )
    dfr = make_resolution_df(
        [
            {"id": "q1", "date": "2025-01-31", "value": 0.6},
            {"id": "annulled", "date": "2025-01-14", "value": np.nan},
        ]
    )
    bank = {name: SourceQuestionBank(dfq=dfq, dfr=dfr)}

    resolved, _ = resolve_all(
        _exploded(name, ["q1", "annulled", listed_id]),
        question_bank=bank,
        sources={name: source},
        forecast_due_date=_FORECAST_DUE,
    )

    by_id = resolved.set_index("id")
    assert sorted(by_id.index) == sorted(["q1", "annulled", listed_id])

    normal = resolved[~resolved["nullified"]]
    assert normal["id"].tolist() == ["q1"]
    assert ((normal["resolved_to"] >= 0) & (normal["resolved_to"] <= 1)).all()
    assert (pd.to_datetime(normal["resolution_date"]) >= pd.Timestamp(_FORECAST_DUE)).all()

    assert by_id.loc[["annulled", listed_id], "resolved_to"].isna().all()
    assert by_id.loc["annulled", "resolution_date"] == pd.Timestamp("2025-01-14")
    assert by_id.loc[listed_id, "resolution_date"] == pd.Timestamp(listed_date)
