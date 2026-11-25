"""Source metadata re-exports. Lightweight — no concrete source imports.

For source instances:
- look them up in ``main.registries.SOURCES``, which imports a source's module on first lookup
- import from the specific source module for a single source
  e.g. ``from sources.infer import InferSource``
"""

from ._metadata import (  # noqa: F401
    ALL_SOURCE_NAMES,
    DATASET_SOURCE_NAMES,
    MARKET_SOURCE_NAMES,
    SOURCE_METADATA,
)
