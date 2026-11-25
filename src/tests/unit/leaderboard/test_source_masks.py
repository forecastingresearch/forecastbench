"""Leaderboard question categorization by source, including legacy market sources."""

import pandas as pd

from pipeline._leaderboard import get_dataset_mask, get_market_mask
from tests.factories import leaderboard_sources


def test_dataset_sources_counted():
    df = pd.DataFrame({"source": ["acled", "yfinance", "manifold", "infer"]})
    mask = get_dataset_mask(df, dataset_sources=leaderboard_sources()["dataset_sources"])
    # dataset sources True; market sources (incl. legacy infer) False
    assert mask.tolist() == [True, True, False, False]


def test_infer_counts_as_market():
    # INFER questions must still be categorized as market on the leaderboard.
    df = pd.DataFrame({"source": ["infer", "manifold", "acled"]})
    mask = get_market_mask(df, market_sources=leaderboard_sources()["market_sources"])
    assert mask.tolist() == [True, True, False]
