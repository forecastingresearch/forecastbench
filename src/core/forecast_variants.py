"""The forecast variants: the prompt a model run is given, and the forecast file it fills."""

from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class ForecastVariant:
    """ForecastBench LLM prompt and output variant."""

    key: str
    market_prompt_uses_freeze_values: bool


ZERO_SHOT = ForecastVariant(
    key="zero-shot",
    market_prompt_uses_freeze_values=False,
)
ZERO_SHOT_WITH_FREEZE_VALUES = ForecastVariant(
    key="zero-shot-with-freeze-values",
    market_prompt_uses_freeze_values=True,
)
SCRATCHPAD = ForecastVariant(
    key="scratchpad",
    market_prompt_uses_freeze_values=False,
)
SCRATCHPAD_WITH_FREEZE_VALUES = ForecastVariant(
    key="scratchpad-with-freeze-values",
    market_prompt_uses_freeze_values=True,
)
SCRATCHPAD_WITH_NEWS = ForecastVariant(
    key="scratchpad-with-news",
    market_prompt_uses_freeze_values=False,
)
SCRATCHPAD_WITH_NEWS_WITH_FREEZE_VALUES = ForecastVariant(
    key="scratchpad-with-news-with-freeze-values",
    market_prompt_uses_freeze_values=True,
)
SCRATCHPAD_WITH_SECOND_NEWS = ForecastVariant(
    key="scratchpad-with-second-news",
    market_prompt_uses_freeze_values=False,
)
SUPERFORECASTER_WITH_NEWS_1 = ForecastVariant(
    key="superforecaster-with-news-1",
    market_prompt_uses_freeze_values=False,
)
SUPERFORECASTER_WITH_NEWS_2 = ForecastVariant(
    key="superforecaster-with-news-2",
    market_prompt_uses_freeze_values=False,
)
SUPERFORECASTER_WITH_NEWS_3 = ForecastVariant(
    key="superforecaster-with-news-3",
    market_prompt_uses_freeze_values=False,
)

ALL_FORECAST_VARIANTS = (
    ZERO_SHOT,
    ZERO_SHOT_WITH_FREEZE_VALUES,
    SCRATCHPAD,
    SCRATCHPAD_WITH_FREEZE_VALUES,
    SCRATCHPAD_WITH_NEWS,
    SCRATCHPAD_WITH_NEWS_WITH_FREEZE_VALUES,
    SCRATCHPAD_WITH_SECOND_NEWS,
    SUPERFORECASTER_WITH_NEWS_1,
    SUPERFORECASTER_WITH_NEWS_2,
    SUPERFORECASTER_WITH_NEWS_3,
)
# The variants whose prompt gives the model context: freeze values, news, or both. Only these are
# scored on the leaderboards.
ALL_FORECAST_VARIANTS_WITH_CONTEXT = (
    ZERO_SHOT_WITH_FREEZE_VALUES,
    SCRATCHPAD_WITH_FREEZE_VALUES,
    SCRATCHPAD_WITH_NEWS,
    SCRATCHPAD_WITH_NEWS_WITH_FREEZE_VALUES,
    SCRATCHPAD_WITH_SECOND_NEWS,
    SUPERFORECASTER_WITH_NEWS_1,
    SUPERFORECASTER_WITH_NEWS_2,
    SUPERFORECASTER_WITH_NEWS_3,
)

ALL_FORECAST_VARIANTS_WITHOUT_CONTEXT = tuple(
    variant
    for variant in ALL_FORECAST_VARIANTS
    if variant not in ALL_FORECAST_VARIANTS_WITH_CONTEXT
)

KNOWN_FORECAST_VARIANTS_BY_KEY = {variant.key: variant for variant in ALL_FORECAST_VARIANTS}
SUPPORTED_FORECAST_VARIANT_KEYS = frozenset(KNOWN_FORECAST_VARIANTS_BY_KEY)
ALL_FORECAST_VARIANT_KEYS_WITH_CONTEXT = frozenset(
    variant.key for variant in ALL_FORECAST_VARIANTS_WITH_CONTEXT
)
ALL_FORECAST_VARIANT_KEYS_WITHOUT_CONTEXT = frozenset(
    variant.key for variant in ALL_FORECAST_VARIANTS_WITHOUT_CONTEXT
)


def active_forecast_variants(benchmark: str, keys: Sequence[str]) -> tuple[ForecastVariant, ...]:
    """Return the variants a benchmark forecasts with, in the order it lists their keys.

    Each variant is forecast once per model run and written to one file, so a variant listed twice
    would be run and paid for twice.

    Args:
      benchmark (str): The benchmark's name, for the error
      keys (Sequence[str]): The keys of its `forecasters.forecast_variants`

    Raises:
      ValueError: A key is listed twice.
      KeyError: A key names no variant.
    """
    if len(set(keys)) != len(keys):
        raise ValueError(
            f"`{benchmark}.forecasters.forecast_variants` lists a variant twice: {keys}"
        )
    return tuple(KNOWN_FORECAST_VARIANTS_BY_KEY[key] for key in keys)


def get_known_variant(key: str) -> ForecastVariant:
    """Return an active or inactive forecast variant by key."""
    try:
        return KNOWN_FORECAST_VARIANTS_BY_KEY[key]
    except KeyError as exc:
        raise KeyError(f"Unknown ForecastBench LLM forecast variant: {key}") from exc
