"""Info relevant to selecting questions."""

import math

from benchmarks.binary import binary
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES

# The sources `binary` samples questions from, with each source's share of its source type's
# target. A source that `binary` drops is no longer sampled and still resolves: the resolve step
# takes its source lists from the source catalog, `deps.sources`, which, like
# `sources/_metadata.py`, holds every source we've ever published questions for. A source's intro
# and resolution criteria come from `sources/_metadata.py` too, through the source registry.
_SAMPLING_SHARES = {
    source: {"sampling_share": share}
    for (source, _question_type), share in binary.question_sampling.shares.items()
}

FREEZE_QUESTION_MARKET_SOURCES = {
    source: config for source, config in _SAMPLING_SHARES.items() if source in MARKET_SOURCE_NAMES
}

FREEZE_QUESTION_DATA_SOURCES = {
    source: config for source, config in _SAMPLING_SHARES.items() if source in DATASET_SOURCE_NAMES
}

FREEZE_QUESTION_SOURCES = {**FREEZE_QUESTION_MARKET_SOURCES, **FREEZE_QUESTION_DATA_SOURCES}

for _sources in (FREEZE_QUESTION_MARKET_SOURCES, FREEZE_QUESTION_DATA_SOURCES):
    assert math.isclose(sum(source["sampling_share"] for source in _sources.values()), 1), (
        "sampling shares within a source type must sum to 1"
    )

DATA_SOURCES = list(FREEZE_QUESTION_DATA_SOURCES.keys())
MARKET_SOURCES = list(FREEZE_QUESTION_MARKET_SOURCES.keys())
