"""The forecasters `binary` runs on its question sets beside its models."""

from core.constants import IMPUTED_FORECASTER
from rules import dummy_forecasters

# The leaderboards and resolve know these forecasters by name.
DUMMY_FORECASTERS = {
    "Always 0.5": dummy_forecasters.always(0.5),
    "Always 1": dummy_forecasters.always(1.0),
    "Always 0": dummy_forecasters.always(0.0),
    "Random Uniform": dummy_forecasters.random,
    IMPUTED_FORECASTER: dummy_forecasters.imputed,
}
