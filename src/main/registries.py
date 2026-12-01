"""Every benchmark and every source by name, each imported on the first lookup of its name."""

import importlib
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, cast

from core.benchmark import Benchmark

if TYPE_CHECKING:
    from sources._base import BaseSource


class LazyRegistry[T](Mapping[str, T]):
    """A mapping from name to unit whose entry is imported on the first lookup of its name.

    Each entry names `module:attribute`. A lookup imports the module once and keeps the value; a
    class is instantiated once, so a source keeps what is loaded into it. Listing the names, or
    asking whether one is registered, imports nothing; `values()` and `items()` import every entry.
    """

    def __init__(self, entries: Mapping[str, str]) -> None:
        """Register the entries.

        Args:
          entries (Mapping[str, str]): Each name's `module:attribute`, in the registry's order
        """
        self._entries = dict(entries)
        self._units: dict[str, T] = {}

    def __getitem__(self, name: str) -> T:
        """Return the unit of the name, importing its module on the first lookup.

        Raises:
          KeyError: No unit is registered under the name.
        """
        if name not in self._units:
            module, _, attribute = self._entries[name].partition(":")
            unit = getattr(importlib.import_module(module), attribute)
            self._units[name] = cast(T, unit() if isinstance(unit, type) else unit)
        return self._units[name]

    def __contains__(self, name: object) -> bool:
        """Whether a unit is registered under the name, without importing it."""
        return name in self._entries

    def __iter__(self) -> Iterator[str]:
        """Iterate over the names, in the registry's order, without importing any unit."""
        return iter(self._entries)

    def __len__(self) -> int:
        """Return how many units are registered."""
        return len(self._entries)


BENCHMARKS: LazyRegistry[Benchmark] = LazyRegistry({"binary": "benchmarks.binary:binary"})

SOURCES: LazyRegistry[BaseSource] = LazyRegistry(
    {
        "acled": "sources.acled:AcledSource",
        "dbnomics": "sources.dbnomics:DbnomicsSource",
        "fred": "sources.fred:FredSource",
        "infer": "sources.infer:InferSource",
        "kalshi": "sources.kalshi:KalshiSource",
        "manifold": "sources.manifold:ManifoldSource",
        "metaculus": "sources.metaculus:MetaculusSource",
        "polymarket": "sources.polymarket:PolymarketSource",
        "serpapi": "sources.serpapi:SerpapiSource",
        "wikipedia": "sources.wikipedia:WikipediaSource",
        "yfinance": "sources.yfinance:YfinanceSource",
    }
)
