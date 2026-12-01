from types import SimpleNamespace

from adapters._llm_identities import display_model_name
from core.forecast_variants import ZERO_SHOT, ZERO_SHOT_WITH_FREEZE_VALUES


class FakeRun:
    model_run_key = "test-model-run-variant-01"
    slug = "test-model"
    provider = SimpleNamespace(name="TestProvider")
    lab = SimpleNamespace(name="OpenAI")
    options = {}


def _run() -> FakeRun:
    return FakeRun()


def test_display_model_name_uses_variant_display_suffix():
    assert display_model_name(_run(), ZERO_SHOT) == "test-model-zero-shot"
    assert display_model_name(_run(), ZERO_SHOT_WITH_FREEZE_VALUES) == "test-model"
