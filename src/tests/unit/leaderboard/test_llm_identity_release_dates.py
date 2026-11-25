"""Tests for ForecastBench model identity release-date joins."""

from datetime import date

import pandas as pd
import pytest

from adapters.llm_identities import LlmIdentities
from tests.factories import leaderboard_scoring


def _import_leaderboard_main():
    from pipeline import _leaderboard as main

    return main


CLAUDE_OPUS_ZERO_SHOT_MODEL_PK = "ForecastBench_Anthropic_claude-opus-4-7-run-variant-01_zero-shot"


def _release_dates_by_model_key() -> dict[str, date]:
    from utils.llm import model_registry

    return model_registry.model_release_dates_by_key()


def test_model_release_dates_come_from_utils_not_csv():
    release_dates = _release_dates_by_model_key()

    assert release_dates["gpt-5.4-2026-03-05"] == date(2026, 3, 5)
    assert release_dates["gemini-3.1-flash-lite"] == date(2026, 5, 7)
    assert release_dates["gpt-4-0613"] == date(2023, 6, 13)


def test_the_display_names_of_binary_s_model_runs_and_active_variants_are_unique():
    from utils.llm import model_runs

    from adapters._llm_identities import display_model_name
    from benchmarks.binary import binary
    from core.forecast_variants import active_forecast_variants

    display_names = [
        display_model_name(model_run, variant)
        for model_run in model_runs.select_model_runs(binary.models)
        for variant in active_forecast_variants(binary.name, binary.forecasters.forecast_variants)
    ]

    assert display_names
    assert len(display_names) == len(set(display_names))


def test_normalized_legacy_names_use_model_run_key_for_release_dates():
    from adapters import _llm_identities as llm_identities

    release_dates = _release_dates_by_model_key()

    legacy_zero_shot = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "GPT-4-0613 (zero shot)",
            "model_organization": "OpenAI",
        }
    )
    legacy_freeze_values = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "GPT-4-0613 (zero shot with freeze values)",
            "model_organization": "OpenAI",
        }
    )

    assert legacy_zero_shot["model_key"] == "gpt-4-0613"
    assert legacy_freeze_values["model_key"] == "gpt-4-0613"
    assert release_dates["gpt-4-0613"] == date(2023, 6, 13)
    assert "gpt-4-0613-with-freeze-values" not in release_dates
    assert "gpt-4-0613†" not in release_dates


def test_model_key_is_returned_by_normalized_identity_not_added_later():
    from adapters import _llm_identities as llm_identities

    normalized = llm_identities.normalize_llm_identity(
        {
            "organization": "ForecastBench",
            "model": "Claude-Opus-4-7 (zero shot)",
            "model_organization": "Anthropic",
        }
    )

    assert normalized["model_key"] == "claude-opus-4-7"


def test_forecastbench_model_run_keys_map_raw_legacy_current_and_tool_runs():
    from adapters import _llm_identities as llm_identities

    cases = [
        (
            "Anthropic",
            "Claude-2.1 (superforecaster with news 1)",
            "claude-2.1",
            "claude-2.1-run-variant-01",
            "superforecaster-with-news-1",
        ),
        (
            "OpenAI",
            "GPT-4o (zero shot)",
            "gpt-4o-2024-05-13",
            "gpt-4o-2024-05-13-run-variant-01",
            "zero-shot",
        ),
        (
            "OpenAI",
            "GPT-4o-2024-11-20 (zero shot with web search)",
            "gpt-4o-2024-11-20",
            "gpt-4o-2024-11-20-run-variant-02",
            "zero-shot",
        ),
        (
            "OpenAI",
            "GPT-4o-2024-11-20 (scratchpad with freeze values with web search)",
            "gpt-4o-2024-11-20",
            "gpt-4o-2024-11-20-run-variant-02",
            "scratchpad-with-freeze-values",
        ),
        (
            "OpenAI",
            "GPT-5.5-2026-04-23 (zero shot with freeze values)",
            "gpt-5.5-2026-04-23",
            "gpt-5.5-2026-04-23-run-variant-01",
            "zero-shot-with-freeze-values",
        ),
    ]

    for (
        model_organization,
        model,
        expected_model_key,
        expected_model_run_key,
        expected_forecast_variant_key,
    ) in cases:
        identity = {
            "organization": "ForecastBench",
            "model": model,
            "model_organization": model_organization,
        }

        normalized = llm_identities.normalize_llm_identity(identity)
        assert normalized["model_key"] == expected_model_key
        assert normalized["model_run_key"] == expected_model_run_key
        assert normalized["forecast_variant_key"] == expected_forecast_variant_key


def test_explicit_model_run_and_forecast_variant_keys_are_validated():
    from adapters import _llm_identities as llm_identities

    with pytest.raises(KeyError, match="Unknown LLM model_run_key"):
        llm_identities.normalize_llm_identity(
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_run_key": "not-a-real-model-run-key",
                "forecast_variant_key": "zero-shot",
            }
        )

    with pytest.raises(KeyError, match="Unknown ForecastBench LLM forecast_variant_key"):
        llm_identities.normalize_llm_identity(
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_run_key": "claude-opus-4-7-run-variant-01",
                "forecast_variant_key": "not-a-real-variant",
            }
        )


def brier_score(df: pd.DataFrame) -> pd.DataFrame:
    """Score each forecast by the Brier score the scoring rule put beside it."""
    return df


def test_score_models_keeps_reference_models_when_llm_identity_columns_exist():
    main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "Always 0.5",
                "model_organization": "ForecastBench",
                "external_submission": False,
                "forecastbench_llm": False,
                "forecastbench_comparison_model": True,
                "model_pk": "ForecastBench_Always 0.5",
                "first_forecast_due_date": "2026-05-07",
                "forecast_due_date": "2026-05-07",
                "source": "fred",
                "resolved": True,
                "forecast": 0.5,
                "resolved_to": 1,
            },
            {
                "organization": "ForecastBench",
                "model": "Always 0.5",
                "model_organization": "ForecastBench",
                "external_submission": False,
                "forecastbench_llm": False,
                "forecastbench_comparison_model": True,
                "model_pk": "ForecastBench_Always 0.5",
                "first_forecast_due_date": "2026-05-07",
                "forecast_due_date": "2026-05-07",
                "source": "manifold",
                "resolved": True,
                "forecast": 0.5,
                "resolved_to": 0,
            },
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_key": "claude-opus-4-7",
                "model_run_key": "claude-opus-4-7-run-variant-01",
                "model_run_slug": "claude-opus-4-7-1024",
                "forecast_variant_key": "zero-shot",
                "uses_freeze_values": False,
                "uses_tools": False,
                "external_submission": False,
                "forecastbench_llm": True,
                "forecastbench_comparison_model": False,
                "model_pk": CLAUDE_OPUS_ZERO_SHOT_MODEL_PK,
                "first_forecast_due_date": "2026-05-07",
                "forecast_due_date": "2026-05-07",
                "source": "fred",
                "resolved": True,
                "forecast": 0.75,
                "resolved_to": 1,
            },
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_key": "claude-opus-4-7",
                "model_run_key": "claude-opus-4-7-run-variant-01",
                "model_run_slug": "claude-opus-4-7-1024",
                "forecast_variant_key": "zero-shot",
                "uses_freeze_values": False,
                "uses_tools": False,
                "external_submission": False,
                "forecastbench_llm": True,
                "forecastbench_comparison_model": False,
                "model_pk": CLAUDE_OPUS_ZERO_SHOT_MODEL_PK,
                "first_forecast_due_date": "2026-05-07",
                "forecast_due_date": "2026-05-07",
                "source": "manifold",
                "resolved": True,
                "forecast": 0.25,
                "resolved_to": 0,
            },
        ]
    )

    df_leaderboard, _ = main.score_models(
        df=df,
        scoring_funcs=[brier_score],
        **leaderboard_scoring(),
    )

    assert set(df_leaderboard["model"]) == {"Always 0.5", "claude-opus-4-7-1024"}


def test_release_date_info_preserves_forecastbench_created_reference_models():
    main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "Always 0.5",
                "model_organization": "ForecastBench",
                "external_submission": False,
                "forecastbench_llm": False,
                "forecastbench_comparison_model": True,
                "forecast_due_date": "2026-05-07",
                "first_forecast_due_date": "2026-05-07",
            },
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_key": "claude-opus-4-7",
                "model_run_key": "claude-opus-4-7-run-variant-01",
                "forecast_variant_key": "zero-shot",
                "external_submission": False,
                "forecastbench_llm": True,
                "forecastbench_comparison_model": False,
                "forecast_due_date": "2026-05-07",
                "first_forecast_due_date": "2026-05-07",
            },
        ]
    )

    with_release_dates = main.get_model_release_date_info(
        df,
        add_model_age_at_due_date=True,
        add_model_release_date=True,
        identities=LlmIdentities(),
    )

    assert with_release_dates["model"].tolist() == [
        "Always 0.5",
        "claude-opus-4-7-1024",
    ]
    reference_row = with_release_dates[with_release_dates["model"] == "Always 0.5"].iloc[0]
    assert pd.isna(reference_row["model_release_date"])
    assert pd.isna(reference_row["model_age_at_due_date"])


def test_release_date_info_errors_when_forecastbench_llm_model_run_key_is_unknown():
    main = _import_leaderboard_main()
    df = pd.DataFrame(
        [
            {
                "organization": "ForecastBench",
                "model": "claude-opus-4-7-1024",
                "model_organization": "Anthropic",
                "model_key": "claude-opus-4-7",
                "model_run_key": "unknown-run",
                "forecast_variant_key": "zero-shot",
                "external_submission": False,
                "forecastbench_llm": True,
                "forecastbench_comparison_model": False,
                "forecast_due_date": "2026-05-07",
                "first_forecast_due_date": "2026-05-07",
            }
        ]
    )

    with pytest.raises(KeyError, match="Unknown LLM model_run_key"):
        main.get_model_release_date_info(
            df,
            add_model_age_at_due_date=True,
            add_model_release_date=True,
            identities=LlmIdentities(),
        )
