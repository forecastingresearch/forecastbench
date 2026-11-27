"""Tests for strict ForecastBench LLM identities."""

from datetime import date

import pandas as pd
import pyfixest
import pytest

from adapters import _llm_identities as llm_identities
from benchmarks.binary import binary
from benchmarks.binary._leaderboards import PRELIMINARY
from core.types import SourceType
from tests.factories import leaderboard_names, leaderboard_run_values, make_leaderboard_entries
from tests.fakes import FakeBenchmarkStorage, FakeForecasterIdentities, FakeNotifier


def _import_leaderboard_main():
    from pipeline import _leaderboard as main

    return main


CANONICAL_FORECASTBENCH_LLM = {
    "organization": "ForecastBench",
    "model": "claude-opus-4-7-1024",
    "model_organization": "Anthropic",
    "model_key": "claude-opus-4-7",
    "model_run_key": "claude-opus-4-7-run-variant-01",
    "model_run_slug": "claude-opus-4-7-1024",
    "forecast_variant_key": "zero-shot",
    "uses_freeze_values": False,
    "uses_tools": False,
}
CANONICAL_FORECASTBENCH_LLM_WITH_FREEZE_VALUES = {
    "organization": "ForecastBench",
    "model": "claude-opus-4-7-1024-zero-shot-with-freeze-values",
    "model_organization": "Anthropic",
    "model_key": "claude-opus-4-7",
    "model_run_key": "claude-opus-4-7-run-variant-01",
    "model_run_slug": "claude-opus-4-7-1024",
    "forecast_variant_key": "zero-shot-with-freeze-values",
    "uses_freeze_values": True,
    "uses_tools": False,
}


def test_current_canonical_forecastbench_llm_identity_normalizes_with_keys():
    from adapters._llm_identities import normalize_llm_identity

    original = {
        **CANONICAL_FORECASTBENCH_LLM,
        "extra": {"nested": ["value"]},
    }

    normalized = normalize_llm_identity(original)

    assert normalized == {
        **original,
        "model": "claude-opus-4-7-1024-zero-shot",
        "uses_freeze_values": False,
        "uses_tools": False,
    }
    assert normalized is not original
    assert normalized["extra"] is not original["extra"]


def test_a_normalized_forecastbench_llm_identity_carries_the_identity_columns():
    from adapters._llm_identities import normalize_llm_identity
    from core.constants import LLM_IDENTITY_COLUMNS

    identity = {key: CANONICAL_FORECASTBENCH_LLM[key] for key in ("organization", "model")}
    identity.update(
        model_organization=CANONICAL_FORECASTBENCH_LLM["model_organization"],
        model_run_key=CANONICAL_FORECASTBENCH_LLM["model_run_key"],
        forecast_variant_key=CANONICAL_FORECASTBENCH_LLM["forecast_variant_key"],
    )

    normalized = normalize_llm_identity(identity)

    assert set(normalized) == {"organization", "model", "model_organization", *LLM_IDENTITY_COLUMNS}


def test_leaderboard_org_logo_lookup_uses_shared_lab_and_provider_names():
    from utils.llm.lab_registry import LABS
    from utils.llm.provider_registry import PROVIDERS

    main = _import_leaderboard_main()

    assert main.get_org_logo(LABS["MiniMax"].name) == "minimax.svg"
    assert main.get_org_logo(LABS["Moonshot"].name) == "moonshot.svg"
    assert main.get_org_logo(LABS["Google DeepMind"].name) == "deepmind.svg"
    assert main.get_org_logo(PROVIDERS["Google"].name) == "google.svg"
    # The logos are keyed by the names the registry gives the labs today.
    assert {
        lab: main.get_org_logo(LABS[lab].name)
        for lab in [
            "Anthropic",
            "DeepSeek",
            "Moonshot",
            "MiniMax",
            "Google DeepMind",
            "Meta",
            "Mistral AI",
            "OpenAI",
            "Qwen",
            "xAI",
            "Z.ai",
        ]
    } == {
        "Anthropic": "anthropic.svg",
        "DeepSeek": "deepseek.svg",
        "Moonshot": "moonshot.svg",
        "MiniMax": "minimax.svg",
        "Google DeepMind": "deepmind.svg",
        "Meta": "meta.svg",
        "Mistral AI": "mistral.svg",
        "OpenAI": "openai.svg",
        "Qwen": "qwen.svg",
        "xAI": "xai.svg",
        "Z.ai": "zai.svg",
    }


def test_leaderboard_org_logo_lookup_keeps_legacy_and_external_names():
    main = _import_leaderboard_main()

    assert main.get_org_logo("Moonshot") == "moonshot.svg"
    assert main.get_org_logo("Minimax") == "minimax.svg"
    assert main.get_org_logo("Mistral") == "mistral.svg"
    assert main.get_org_logo("Cassi-AI") == "cassi-ai.png"
    assert main.get_org_logo("Anthral Labs") == "anthral.svg"
    assert main.get_org_logo("Vaticinus") == "vaticinus.svg"
    assert main.get_org_logo("Hunchfox") == "hunchfox.svg"
    assert main.get_org_logo("Knowable") == "knowable.svg"
    assert main.get_org_logo("Outbound OS") == "outbound-os.svg"
    assert main.get_org_logo("Cenva Intelligence") == "cenva-intelligence.svg"
    assert main.get_org_logo("Quotient") == "quotient.svg"
    assert main.get_org_logo("Thinking Machines Lab") == "thinking-machines-lab.png"
    assert main.get_org_logo("PolyLedger") == "polyledger.svg"
    assert main.get_org_logo("Google Cloud") == "google-cloud.png"
    assert main.get_org_logo("yarrow") == "yarrow.png"
    assert main.get_org_logo("Agentese Labs") == "agentese-labs.svg"
    assert main.get_org_logo("PathFi") == "pathfi.svg"
    assert main.get_org_logo("Phinomial Labs") == "phinomial-labs.svg"
    assert main.get_org_logo("TRACES") == "traces.svg"
    assert main.get_org_logo("Ryso AI") == "ryso-ai.svg"
    assert main.get_org_logo("Yhat Labs") == "yhat-labs.svg"
    assert main.get_org_logo("NeuroFusion") == "neurofusion.svg"
    assert main.get_org_logo("Afterflow") == "afterflow.svg"
    assert main.get_org_logo("Valory") == "valory.png"
    assert main.get_org_logo("Gougu") == "gougu.png"
    assert main.get_org_logo("CortexAlpha") == "cortexalpha.svg"
    assert main.get_org_logo("anonymous 4") == "anonymous_4.svg"
    assert main.get_org_logo(" ANONYMOUS  07 ") == "anonymous_7.svg"
    assert main.get_org_logo("Unknown Org") == "default.svg"


def test_legacy_variant_metadata_tracks_freeze_values_not_tools():
    from adapters import _llm_identities as llm_identities
    from core import forecast_variants

    options = llm_identities.LEGACY_FORECAST_VARIANTS_BY_LABEL
    active_variants = forecast_variants.active_forecast_variants(
        binary.forecasters.forecast_variants
    )
    assert not hasattr(forecast_variants, "LEGACY_FORECAST_VARIANTS_BY_LABEL")
    assert not hasattr(llm_identities, "_LEGACY_LLM_VARIANT_OPTIONS")
    assert not hasattr(llm_identities, "_LegacyVariantOptions")
    assert not hasattr(llm_identities, "ForecastVariantMetadata")
    assert not hasattr(llm_identities, "_display_name_for_variant")
    assert options["zero shot"] is forecast_variants.ZERO_SHOT
    assert options["zero shot with freeze values"] is (
        forecast_variants.ZERO_SHOT_WITH_FREEZE_VALUES
    )
    assert options["scratchpad"] is forecast_variants.SCRATCHPAD
    assert options["scratchpad with web search"] is forecast_variants.SCRATCHPAD

    for variant in (
        "scratchpad with freeze values",
        "scratchpad with freeze values with web search",
        "scratchpad with news with freeze values",
        "zero shot with freeze values",
        "zero shot with freeze values with web search",
    ):
        assert options[variant].market_prompt_uses_freeze_values is True

    assert not hasattr(options["zero shot"], "uses_tools")
    assert not hasattr(options["zero shot with web search"], "uses_tools")
    assert options["scratchpad"] not in active_variants
    assert options["zero shot"] not in active_variants


def test_uses_tools_is_derived_from_model_run_options():
    from utils.llm import model_runs

    from adapters import _llm_identities as llm_identities
    from core.forecast_variants import ForecastVariant

    tool_run = model_runs.get_model_run("gpt-5.4-2026-03-05-run-variant-03")
    no_tool_run = model_runs.get_model_run("gpt-5.4-mini-2026-03-17-run-variant-01")

    tool_identity = llm_identities.ForecastBenchLLMIdentity(
        model_run=tool_run,
        forecast_variant=ForecastVariant(
            key="zero-shot",
            market_prompt_uses_freeze_values=False,
        ),
    )
    no_tool_identity = llm_identities.ForecastBenchLLMIdentity(
        model_run=no_tool_run,
        forecast_variant=ForecastVariant(
            key="zero-shot",
            market_prompt_uses_freeze_values=False,
        ),
    )

    assert tool_identity.uses_tools is True
    assert no_tool_identity.uses_tools is False
    assert tool_identity.as_normalized_fields()["uses_tools"] is True
    assert no_tool_identity.as_normalized_fields()["uses_tools"] is False


def test_legacy_model_run_map_is_generated_from_base_defaults_with_exact_provider_tool_rows():
    from adapters import _llm_identities as llm_identities

    assert (
        "Anthropic",
        "Claude-2.1",
    ) in llm_identities._LEGACY_LLM_BASE_MODEL_RUNS

    default_rows = llm_identities._build_default_legacy_llm_model_runs()
    assert (
        default_rows[("Anthropic", "Claude-2.1 (zero shot)")][0].model_run_key
        == "claude-2.1-run-variant-01"
    )
    assert (
        "OpenAI",
        "GPT-4o-2024-11-20 (zero shot with web search)",
    ) not in default_rows
    assert (
        llm_identities._LEGACY_LLM_MODEL_RUNS[
            (
                "OpenAI",
                "GPT-4o-2024-11-20 (zero shot with web search)",
            )
        ][0].model_run_key
        == "gpt-4o-2024-11-20-run-variant-02"
    )


def test_legacy_llm_identity_map_only_collapses_expected_model_aliases():
    from collections import defaultdict

    from adapters import _llm_identities as llm_identities

    legacy_identities_by_target = defaultdict(list)
    for legacy_identity, identity in llm_identities.LEGACY_LLM_IDENTITY_MAP.items():
        target = (identity.model_run_key, identity.forecast_variant_key)
        legacy_identities_by_target[target].append(legacy_identity)

    collisions = {
        target: sorted(legacy_identities)
        for target, legacy_identities in legacy_identities_by_target.items()
        if len(legacy_identities) > 1
    }
    expected_alias_collisions = {}
    for variant_label, forecast_variant in llm_identities.LEGACY_FORECAST_VARIANTS_BY_LABEL.items():
        if variant_label in llm_identities._LEGACY_PROVIDER_TOOL_VARIANT_LABELS:
            continue
        expected_alias_collisions[("gpt-4o-2024-05-13-run-variant-01", forecast_variant.key)] = [
            ("OpenAI", f"GPT-4o ({variant_label})"),
            ("OpenAI", f"GPT-4o-2024-05-13 ({variant_label})"),
        ]

    assert collisions == expected_alias_collisions


def test_current_identity_lookup_is_not_built_for_keyless_current_rows():
    from adapters import _llm_identities as llm_identities

    assert not hasattr(llm_identities, "identity_for_forecastbench_llm")
    assert not hasattr(llm_identities, "_build_current_llm_identity_map")
    assert not hasattr(llm_identities, "CURRENT_LLM_IDENTITY_MAP")
    with pytest.raises(KeyError, match="Unmapped ForecastBench LLM model"):
        llm_identities.normalize_llm_identity(
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
            }
        )


def test_forecastbench_llm_identity_stores_model_run_object():
    from utils.llm import model_runs

    from adapters import _llm_identities as llm_identities
    from core.forecast_variants import ForecastVariant

    model_run = model_runs.get_model_run("claude-opus-4-7-run-variant-01")
    forecast_variant = ForecastVariant(
        key="zero-shot",
        market_prompt_uses_freeze_values=False,
    )

    identity = llm_identities.ForecastBenchLLMIdentity(
        model_run=model_run,
        forecast_variant=forecast_variant,
    )

    assert identity.model_run is model_run
    assert identity.forecast_variant is forecast_variant
    assert identity.model_run_key == "claude-opus-4-7-run-variant-01"
    assert identity.model_run_slug == "claude-opus-4-7-1024"
    assert identity.display_name == "claude-opus-4-7-1024-zero-shot"
    assert identity.as_normalized_fields()["model_run_key"] == identity.model_run_key
    assert identity.as_normalized_fields()["model_run_slug"] == identity.model_run_slug


def test_forecastbench_llm_identity_exports_variant_semantics():
    from utils.llm import model_runs

    from adapters import _llm_identities as llm_identities
    from core.forecast_variants import ForecastVariant

    model_run = model_runs.get_model_run("claude-opus-4-7-run-variant-01")
    forecast_variant = ForecastVariant(
        key="zero-shot-with-freeze-values",
        market_prompt_uses_freeze_values=True,
    )

    identity = llm_identities.ForecastBenchLLMIdentity(
        model_run=model_run,
        forecast_variant=forecast_variant,
    )

    assert identity.model_run is model_run
    assert identity.forecast_variant is forecast_variant
    assert identity.forecast_variant_key == "zero-shot-with-freeze-values"
    assert identity.model_run_key == "claude-opus-4-7-run-variant-01"
    assert identity.model_key == "claude-opus-4-7"
    assert identity.display_name == "claude-opus-4-7-1024"
    assert identity.uses_freeze_values is True
    assert identity.as_normalized_fields() == {
        "model": "claude-opus-4-7-1024",
        "model_organization": "Anthropic",
        "model_key": "claude-opus-4-7",
        "model_run_key": "claude-opus-4-7-run-variant-01",
        "model_run_slug": "claude-opus-4-7-1024",
        "forecast_variant_key": "zero-shot-with-freeze-values",
        "uses_freeze_values": True,
        "uses_tools": False,
    }


def test_legacy_zero_shot_with_freeze_values_identity_normalizes_with_keys():
    from adapters._llm_identities import normalize_llm_identity

    original = {
        "organization": "ForecastBench",
        "model": "Claude-Opus-4-7 (zero shot with freeze values)",
        "model_organization": "Anthropic",
    }

    normalized = normalize_llm_identity(original)

    assert normalized == {
        "organization": "ForecastBench",
        "model": "claude-opus-4-7-1024",
        "model_organization": "Anthropic",
        "model_key": "claude-opus-4-7",
        "model_run_key": "claude-opus-4-7-run-variant-01",
        "model_run_slug": "claude-opus-4-7-1024",
        "forecast_variant_key": "zero-shot-with-freeze-values",
        "uses_freeze_values": True,
        "uses_tools": False,
    }
    assert normalized is not original


@pytest.mark.parametrize(
    ("legacy_model", "expected_forecast_variant_key"),
    [
        ("Grok-4.3 (zero shot)", "zero-shot"),
        ("Grok-4.3 (zero shot with freeze values)", "zero-shot-with-freeze-values"),
    ],
)
def test_legacy_grok_4_3_identity_normalizes_with_keys(
    legacy_model,
    expected_forecast_variant_key,
):
    from adapters._llm_identities import normalize_llm_identity

    original = {
        "organization": "ForecastBench",
        "model": legacy_model,
        "model_organization": "xAI",
    }

    expected_model = "grok-4.3"
    if expected_forecast_variant_key == "zero-shot":
        expected_model = "grok-4.3-zero-shot"

    uses_freeze_values = expected_forecast_variant_key == "zero-shot-with-freeze-values"
    assert normalize_llm_identity(original) == {
        "organization": "ForecastBench",
        "model": expected_model,
        "model_organization": "xAI",
        "model_key": "grok-4.3",
        "model_run_key": "grok-4.3-run-variant-01",
        "model_run_slug": "grok-4.3",
        "forecast_variant_key": expected_forecast_variant_key,
        "uses_freeze_values": uses_freeze_values,
        "uses_tools": False,
    }


def test_legacy_minimax_m2_7_identity_preserves_original_variant():
    from adapters._llm_identities import normalize_llm_identity

    normalized = normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "MiniMax-M2.7 (zero shot)",
            "model_organization": "Minimax",
        }
    )

    assert normalized == {
        "organization": "ForecastBench",
        "model": "minimax-m2.7-zero-shot",
        "model_organization": "MiniMax",
        "model_key": "minimax-m2.7",
        "model_run_key": "minimax-m2.7-run-variant-01",
        "model_run_slug": "minimax-m2.7",
        "forecast_variant_key": "zero-shot",
        "uses_freeze_values": False,
        "uses_tools": False,
    }


def test_legacy_news_prompt_identity_exports_variant_key_without_extra_context_column():
    from adapters._llm_identities import normalize_llm_identity

    normalized = normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "Claude-Opus-4-7 (scratchpad with news)",
            "model_organization": "Anthropic",
        }
    )

    assert normalized["forecast_variant_key"] == "scratchpad-with-news"
    assert normalized["uses_freeze_values"] is False
    assert normalized["uses_tools"] is False
    assert "uses_extra_context" not in normalized


def test_new_file_identity_uses_explicit_keys_for_display_and_semantics():
    from adapters._llm_identities import normalize_llm_identity

    normalized = normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "new-file-display-name",
            "model_organization": "Anthropic",
            "model_run_key": "claude-opus-4-7-run-variant-01",
            "forecast_variant_key": "zero-shot-with-freeze-values",
        }
    )

    assert normalized == {
        "organization": "ForecastBench",
        "model": "claude-opus-4-7-1024",
        "model_organization": "Anthropic",
        "model_key": "claude-opus-4-7",
        "model_run_key": "claude-opus-4-7-run-variant-01",
        "model_run_slug": "claude-opus-4-7-1024",
        "forecast_variant_key": "zero-shot-with-freeze-values",
        "uses_freeze_values": True,
        "uses_tools": False,
    }


def test_tournament_filter_uses_precomputed_selection_flag():
    main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                **CANONICAL_FORECASTBENCH_LLM_WITH_FREEZE_VALUES,
                "model": "flagged-for-tournament",
                "tournament_model": True,
            },
            {
                **CANONICAL_FORECASTBENCH_LLM,
                "model": "not-flagged",
                "tournament_model": False,
            },
        ]
    )

    assert main.filter_to_tournament_leaderboard_models(df)["model"].tolist() == [
        "flagged-for-tournament"
    ]


def test_tournament_filter_requires_selection_flag_column():
    main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "Claude-Opus-4-7 (zero shot with freeze values)",
                "model_organization": "Anthropic",
            }
        ]
    )

    with pytest.raises(KeyError, match="tournament_model"):
        main.filter_to_tournament_leaderboard_models(df)


def test_the_preliminary_leaderboard_leaves_out_a_forecaster_not_selected_for_the_tournament(
    monkeypatch,
):
    main = _import_leaderboard_main()
    monkeypatch.setenv("RANDOM_SEED", "1")
    monkeypatch.setenv("NUM_CPUS", "1")
    # As `get_df_info` gives them; the step adds each model's age.
    entries = make_leaderboard_entries(n_dataset=60, n_market=20).drop(
        columns="model_age_at_due_date"
    )
    entries["model"] = entries["model"].replace(
        {"Good Model": "Superforecaster median forecast", "Bad Model": "Public median forecast"}
    )
    entries["model_pk"] = "ForecastBench_ForecastBench_" + entries["model"]
    entries = entries.assign(
        model_run_key=None,
        forecastbench_llm=False,
        forecastbench_comparison_model=True,
        tournament_model=True,
    )
    # Forecasts every question perfectly, so it would rank first in every replicate it were in.
    left_out = entries[entries["model"] == "Always 0.5"].assign(
        model="without-context-llm",
        model_pk="without-context-llm",
        forecast=lambda df: df["resolved_to"],
        tournament_model=False,
    )

    rows = main.make_preliminary_leaderboard(
        leaderboard_entries=[pd.concat([entries, left_out], ignore_index=True)],
        spec=PRELIMINARY,
        run=main.LeaderboardRun(
            benchmark="binary",
            storage=FakeBenchmarkStorage(),
            notifier=FakeNotifier(),
            identities=FakeForecasterIdentities(),
            night=date(2026, 6, 1),
            n_replicates=5,
            **leaderboard_run_values(),
        ),
    )

    assert sorted(row["model"] for row in rows) == [
        "Always 0.5",
        "Imputed Forecaster",
        "Public median forecast",
        "Superforecaster median forecast",
    ]
    best = {row["model"]: row["pct_times_best_performer"] for row in rows}
    assert best["Superforecaster median forecast"] == 100.0


def test_two_way_fixed_effects_excludes_external_submission_flag_from_fit(monkeypatch):
    fitted_model_pks = []
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model_organization": "Anthropic",
                "model": "included-llm",
                "model_pk": "included-llm",
                "question_pk": "question-1",
                "brier_score": 0.25,
                "model_age_at_due_date": 1,
                "external_submission": False,
            },
            {
                "organization": "ForecastBench",
                "model_organization": "Anthropic",
                "model": "flagged-external",
                "model_pk": "flagged-external",
                "question_pk": "question-1",
                "brier_score": 0.20,
                "model_age_at_due_date": 1,
                "external_submission": True,
            },
        ]
    )

    class FakeFixedEffectsModel:
        def fixef(self):
            return {"C(question_pk)": {"question-1": 0.10}}

    def fake_feols(_formula, data):
        fitted_model_pks.extend(data["model_pk"].tolist())
        return FakeFixedEffectsModel()

    monkeypatch.setattr(pyfixest, "feols", fake_feols)

    result = binary.scoring.difficulty_adjustment(df, SourceType.DATASET)

    assert fitted_model_pks == ["included-llm"]
    assert result["model_pk"].tolist() == ["included-llm", "flagged-external"]


def test_two_way_fixed_effects_excludes_llm_crowd_comparison_models_from_fit(monkeypatch):
    fitted_model_pks = []
    crowd_models = [
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean log odds with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) median with news",
    ]
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model_organization": "Anthropic",
                "model": "included-llm",
                "model_pk": "included-llm",
                "question_pk": "question-1",
                "brier_score": 0.25,
                "model_age_at_due_date": 1,
                "external_submission": False,
            },
            *[
                {
                    "organization": "ForecastBench",
                    "model_organization": "ForecastBench",
                    "model": model,
                    "model_pk": model,
                    "question_pk": "question-1",
                    "brier_score": 0.20,
                    "model_age_at_due_date": pd.NA,
                    "external_submission": False,
                }
                for model in crowd_models
            ],
        ]
    )

    class FakeFixedEffectsModel:
        def fixef(self):
            return {"C(question_pk)": {"question-1": 0.10}}

    def fake_feols(_formula, data):
        fitted_model_pks.extend(data["model_pk"].tolist())
        return FakeFixedEffectsModel()

    monkeypatch.setattr(pyfixest, "feols", fake_feols)

    result = binary.scoring.difficulty_adjustment(df, SourceType.DATASET)

    assert fitted_model_pks == ["included-llm"]
    assert result["model_pk"].tolist() == ["included-llm", *crowd_models]


def test_unmapped_forecastbench_llm_legacy_variant_raises_key_error():
    from adapters._llm_identities import normalize_llm_identity

    with pytest.raises(
        KeyError,
        match="Unmapped ForecastBench LLM model",
    ):
        normalize_llm_identity(
            {
                "organization": "ForecastBench",
                "model": "Unmapped Model (zero shot)",
                "model_organization": "Unknown Lab",
            }
        )


def test_non_exact_forecastbench_llm_parenthetical_variant_raises_key_error():
    from adapters._llm_identities import normalize_llm_identity

    with pytest.raises(KeyError, match="Unmapped ForecastBench LLM model"):
        normalize_llm_identity(
            {
                "organization": "ForecastBench",
                "model": "Unmapped Model (zero shot but not a real variant)",
                "model_organization": "Unknown Lab",
            }
        )


@pytest.mark.parametrize("missing", ["model", "model_organization"])
def test_forecastbench_llm_without_its_display_identity_raises_key_error(missing):
    from adapters._llm_identities import normalize_llm_identity

    identity = {
        "organization": "ForecastBench",
        "model": "Claude-Opus-4-7 (zero shot)",
        "model_organization": "Anthropic",
    }
    del identity[missing]
    with pytest.raises(KeyError, match="Unmapped ForecastBench LLM model"):
        normalize_llm_identity(identity)


def test_non_forecastbench_identity_passes_through_unchanged():
    from adapters._llm_identities import normalize_llm_identity

    original = {
        "organization": "External Team",
        "model": "Claude-Opus-4-7 (zero shot with freeze values)",
        "model_organization": "Anthropic",
    }

    assert normalize_llm_identity(original) == original


@pytest.mark.parametrize(
    "legacy_model",
    [
        "Claude-Opus-4-7 (scratchpad)",
        "Claude-Opus-4-7 (scratchpad with freeze values)",
    ],
)
def test_scratchpad_legacy_variants_normalize_with_keys(legacy_model):
    from adapters._llm_identities import normalize_llm_identity

    original = {
        "organization": "ForecastBench",
        "model": legacy_model,
        "model_organization": "Anthropic",
    }

    normalized = normalize_llm_identity(original)

    expected_suffix = normalized["forecast_variant_key"]
    assert normalized["model_run_key"] == "claude-opus-4-7-run-variant-01"
    assert normalized["model_run_slug"] == "claude-opus-4-7-1024"
    assert normalized["forecast_variant_key"] in {
        "scratchpad",
        "scratchpad-with-freeze-values",
    }
    assert normalized["model"] == f"claude-opus-4-7-1024-{expected_suffix}"


def test_legacy_openai_web_search_identity_normalizes_to_web_search_model_run():
    from adapters._llm_identities import normalize_llm_identity

    original = {
        "organization": "ForecastBench",
        "model": "GPT-4o-2024-11-20 (scratchpad with freeze values with web search)",
        "model_organization": "OpenAI",
    }

    assert normalize_llm_identity(original) == {
        "organization": "ForecastBench",
        "model": "gpt-4o-2024-11-20-web-search-scratchpad-with-freeze-values",
        "model_organization": "OpenAI",
        "model_key": "gpt-4o-2024-11-20",
        "model_run_key": "gpt-4o-2024-11-20-run-variant-02",
        "model_run_slug": "gpt-4o-2024-11-20-web-search",
        "forecast_variant_key": "scratchpad-with-freeze-values",
        "uses_freeze_values": True,
        "uses_tools": True,
    }


def test_explicit_new_identity_sets_uses_tools_from_model_run_key():
    from adapters._llm_identities import normalize_llm_identity

    tool_run_normalized = normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "gpt-5.4-2026-03-05-high-web-search",
            "model_organization": "OpenAI",
            "model_run_key": "gpt-5.4-2026-03-05-run-variant-03",
            "forecast_variant_key": "zero-shot",
        }
    )
    no_tool_run_normalized = normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "gpt-5.4-mini-2026-03-17",
            "model_organization": "OpenAI",
            "model_run_key": "gpt-5.4-mini-2026-03-17-run-variant-01",
            "forecast_variant_key": "zero-shot",
        }
    )

    assert tool_run_normalized["uses_tools"] is True
    assert tool_run_normalized["model_key"] == "gpt-5.4-2026-03-05"
    assert tool_run_normalized["model_run_slug"] == "gpt-5.4-2026-03-05-high-web-search"
    assert no_tool_run_normalized["uses_tools"] is False
    assert no_tool_run_normalized["model_key"] == "gpt-5.4-mini-2026-03-17"
    assert no_tool_run_normalized["model_run_slug"] == "gpt-5.4-mini-2026-03-17"


def test_leaderboard_integration_uses_model_run_and_forecast_variant_for_model_pk():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    org_and_model = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "Claude-Opus-4-7 (zero shot with freeze values)",
            "model_organization": "Anthropic",
        }
    )

    processed = leaderboard_main.get_df_info(
        df=df,
        org_and_model=org_and_model,
        forecast_due_date="2026-05-07",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )

    assert processed is not None
    assert processed["model"].unique().tolist() == ["claude-opus-4-7-1024"]
    assert processed["model_key"].unique().tolist() == ["claude-opus-4-7"]
    assert processed["model_run_key"].unique().tolist() == ["claude-opus-4-7-run-variant-01"]
    assert processed["model_run_slug"].unique().tolist() == ["claude-opus-4-7-1024"]
    assert processed["forecast_variant_key"].unique().tolist() == ["zero-shot-with-freeze-values"]
    assert processed["uses_freeze_values"].unique().tolist() == [True]
    assert processed["uses_tools"].unique().tolist() == [False]
    assert processed["tournament_model"].unique().tolist() == [True]
    assert processed["model_pk"].unique().tolist() == [
        "ForecastBench_Anthropic_claude-opus-4-7-run-variant-01_zero-shot-with-freeze-values"
    ]


def test_set_model_pk_errors_when_forecastbench_llm_identity_columns_are_missing():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "forecastbench_llm": True,
            }
        ]
    )

    with pytest.raises(KeyError, match="model_run_key"):
        leaderboard_main.set_model_pk(df)


def test_set_model_pk_uses_forecastbench_llm_flag():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "reference-model",
                "model_organization": "Anthropic",
                "forecastbench_llm": False,
            }
        ]
    )

    processed = leaderboard_main.set_model_pk(df)

    assert processed["model_pk"].tolist() == ["ForecastBench_Anthropic_reference-model"]


def test_get_df_info_puts_external_submissions_on_the_tournament():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    processed = leaderboard_main.get_df_info(
        df=df,
        org_and_model={
            "organization": "External Team",
            "model": "external-model",
            "model_organization": "External Lab",
        },
        forecast_due_date="2026-05-07",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )

    assert processed is not None
    assert processed["external_submission"].unique().tolist() == [True]
    assert processed["forecastbench_llm"].unique().tolist() == [False]
    assert processed["tournament_model"].unique().tolist() == [True]


def test_get_df_info_handles_forecastbench_comparison_model_without_llm_identity():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    processed = leaderboard_main.get_df_info(
        df=df,
        org_and_model={
            "organization": "ForecastBench",
            "model": "Always 0.5",
            "model_organization": "ForecastBench",
        },
        forecast_due_date="2026-05-07",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )

    assert processed is not None
    assert processed["forecastbench_llm"].unique().tolist() == [False]
    assert processed["forecastbench_comparison_model"].unique().tolist() == [True]
    assert processed["tournament_model"].unique().tolist() == [True]
    assert processed["model_pk"].unique().tolist() == ["ForecastBench_ForecastBench_Always 0.5"]


def test_get_df_info_handles_llm_crowd_comparison_models_without_llm_identity(monkeypatch):
    leaderboard_main = _import_leaderboard_main()
    notifier = FakeNotifier()
    messages = notifier.warnings
    comparison_models = [
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean log odds with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean with news",
        "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) median with news",
    ]
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    for model in comparison_models:
        processed = leaderboard_main.get_df_info(
            df=df,
            org_and_model={
                "organization": "ForecastBench",
                "model": model,
                "model_organization": "ForecastBench",
            },
            forecast_due_date="2026-05-07",
            notifier=notifier,
            **leaderboard_names(),
        )

        assert processed is not None
        assert processed["forecastbench_llm"].unique().tolist() == [False]
        assert processed["forecastbench_comparison_model"].unique().tolist() == [True]
        assert processed["tournament_model"].unique().tolist() == [True]
        assert processed["model_pk"].unique().tolist() == [f"ForecastBench_ForecastBench_{model}"]

    assert messages == []


def test_get_df_info_raises_and_sends_slack_for_unclassified_forecastbench_model(monkeypatch):
    leaderboard_main = _import_leaderboard_main()
    notifier = FakeNotifier()
    messages = notifier.warnings
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    with pytest.raises(ValueError, match="Unclassified ForecastBench Model"):
        leaderboard_main.get_df_info(
            df=df,
            org_and_model={
                "organization": "ForecastBench",
                "model": "Unclassified ForecastBench Model",
                "model_organization": "ForecastBench",
            },
            forecast_due_date="2026-05-07",
            notifier=notifier,
            **leaderboard_names(),
        )

    assert len(messages) == 1
    assert "Unclassified ForecastBench Model" in messages[0]


@pytest.mark.parametrize(
    "model_run_key, model_organization",
    [
        ("claude-opus-4-7-run-variant-01", "Anthropic"),
        ("gpt-5.4-2026-03-05-run-variant-03", "OpenAI"),
    ],
)
def test_get_df_info_raises_for_forecastbench_llm_without_prompt_context(
    monkeypatch,
    model_run_key,
    model_organization,
):
    """A without-context file that slips past resolve must fail loudly, tools or not."""
    leaderboard_main = _import_leaderboard_main()
    notifier = FakeNotifier()
    messages = notifier.warnings
    org_and_model = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "display-name-in-file",
            "model_organization": model_organization,
            "model_run_key": model_run_key,
            "forecast_variant_key": "zero-shot",
        }
    )
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    with pytest.raises(ValueError, match="not classified"):
        leaderboard_main.get_df_info(
            df=df,
            org_and_model=org_and_model,
            forecast_due_date="2026-05-07",
            notifier=notifier,
            **leaderboard_names(),
        )

    assert len(messages) == 1
    assert org_and_model["model"] in messages[0]


def test_get_df_info_uses_pre_normalized_llm_identity(monkeypatch):
    leaderboard_main = _import_leaderboard_main()
    org_and_model = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "Claude-Opus-4-7 (zero shot with freeze values)",
            "model_organization": "Anthropic",
        }
    )
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    def fail_if_called(*args, **kwargs):
        raise AssertionError("identity should already be normalized")

    monkeypatch.setattr(
        llm_identities,
        "normalize_llm_identity",
        fail_if_called,
    )

    processed = leaderboard_main.get_df_info(
        df=df,
        org_and_model=org_and_model,
        forecast_due_date="2026-05-07",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )

    assert processed is not None
    assert processed["model"].unique().tolist() == ["claude-opus-4-7-1024"]
    assert processed["model_key"].unique().tolist() == ["claude-opus-4-7"]
    assert processed["model_run_key"].unique().tolist() == ["claude-opus-4-7-run-variant-01"]
    assert processed["forecast_variant_key"].unique().tolist() == ["zero-shot-with-freeze-values"]


def test_legacy_and_new_model_run_identity_share_model_pk():
    leaderboard_main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "id": "fred-question",
                "source": "fred",
                "resolved": True,
                "resolution_date": "2026-05-10",
                "imputed": False,
            }
        ]
    )

    legacy_org_and_model = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "Claude-Opus-4-7 (zero shot with freeze values)",
            "model_organization": "Anthropic",
        }
    )
    current_org_and_model = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "claude-opus-4-7-1024",
            "model_organization": "Anthropic",
            "model_run_key": "claude-opus-4-7-run-variant-01",
            "forecast_variant_key": "zero-shot-with-freeze-values",
        }
    )

    legacy = leaderboard_main.get_df_info(
        df=df,
        org_and_model=legacy_org_and_model,
        forecast_due_date="2026-05-07",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )
    current = leaderboard_main.get_df_info(
        df=df,
        org_and_model=current_org_and_model,
        forecast_due_date="2026-05-21",
        notifier=FakeNotifier(),
        **leaderboard_names(),
    )

    assert legacy is not None
    assert current is not None
    assert legacy["model"].unique().tolist() == current["model"].unique().tolist()
    assert legacy["model_run_key"].unique().tolist() == current["model_run_key"].unique().tolist()
    assert (
        legacy["forecast_variant_key"].unique().tolist()
        == current["forecast_variant_key"].unique().tolist()
    )
    assert legacy["model_pk"].unique().tolist() == current["model_pk"].unique().tolist()


def test_kimi_k2_6_release_date_uses_official_moonshot_date():
    from utils.llm import model_registry

    release_dates = model_registry.model_release_dates_by_key()

    assert release_dates["kimi-k2.6"] == date(2026, 4, 21)
    assert "kimi-k2.6†" not in release_dates


def test_grok_4_3_release_date_is_recorded_once_by_model_key():
    from utils.llm import model_registry

    release_dates = model_registry.model_release_dates_by_key()

    assert release_dates["grok-4.3"] == date(2026, 4, 17)
    assert "grok-4.3†" not in release_dates


@pytest.mark.parametrize(
    "data, expected",
    [
        (
            {
                "organization": "ForecastBench",
                "model": "Claude-Opus-4-7 (zero shot)",
                "model_organization": "Anthropic",
            },
            True,
        ),
        (
            {
                "organization": "ForecastBench",
                "model": "Claude-Opus-4-7 (scratchpad)",
                "model_organization": "Anthropic",
            },
            True,
        ),
        (
            {
                "organization": "ForecastBench",
                "model": "GPT-4o-2024-11-20 (zero shot with web search)",
                "model_organization": "OpenAI",
            },
            True,
        ),
        (
            {
                "organization": "ForecastBench",
                "model": "Claude-Opus-4-7 (zero shot with freeze values)",
                "model_organization": "Anthropic",
            },
            False,
        ),
        (CANONICAL_FORECASTBENCH_LLM, True),
        (CANONICAL_FORECASTBENCH_LLM_WITH_FREEZE_VALUES, False),
        (
            {
                "organization": "ForecastBench",
                "model": "gpt-5.4-2026-03-05-high-web-search",
                "model_organization": "OpenAI",
                "model_run_key": "gpt-5.4-2026-03-05-run-variant-03",
                "forecast_variant_key": "zero-shot",
            },
            True,
        ),
        (
            {
                "organization": "ForecastBench",
                "model": "Always 0.5",
                "model_organization": "ForecastBench",
            },
            False,
        ),
        (
            {
                "organization": "External Team",
                "model": "zero-shot",
                "model_organization": "External Lab",
            },
            False,
        ),
    ],
)
def test_is_forecastbench_llm_without_prompt_context(data, expected):
    from adapters._llm_identities import is_forecastbench_llm_without_prompt_context

    assert is_forecastbench_llm_without_prompt_context(data) is expected


def test_is_forecastbench_llm_without_prompt_context_rejects_unknown_forecastbench_llm():
    from adapters._llm_identities import is_forecastbench_llm_without_prompt_context

    with pytest.raises(KeyError, match="Unmapped ForecastBench LLM model"):
        is_forecastbench_llm_without_prompt_context(
            {
                "organization": "ForecastBench",
                "model": "Never-Registered-Model (zero shot)",
                "model_organization": "Anthropic",
            }
        )
