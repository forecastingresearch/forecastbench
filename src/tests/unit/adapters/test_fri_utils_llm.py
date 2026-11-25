from types import SimpleNamespace
from unittest.mock import patch

import pytest
from utils.llm import model_runs as shared_model_runs
from utils.llm.provider_registry import PROVIDERS

from adapters import fri_utils_llm


def test_providers_for_model_runs_includes_selected_and_forecast_extraction_models():
    anthropic_run = SimpleNamespace(provider=PROVIDERS["Anthropic"])

    providers = fri_utils_llm.providers_for_model_runs([anthropic_run])

    assert providers == [PROVIDERS["Anthropic"], PROVIDERS["OpenAI"]]
    assert fri_utils_llm.FORECAST_EXTRACTION_MODEL.model_run_key == "gpt-6.1-terra-run-variant-07"


def test_configure_and_validate_provider_keys_uses_shared_gcp_loader():
    selected = (shared_model_runs.get_model_run_by_slug("claude-opus-4-7-1024"),)
    forecast_extraction_run = SimpleNamespace(
        provider=PROVIDERS["OpenAI"],
        options={},
    )

    with (
        patch("adapters.fri_utils_llm.FORECAST_EXTRACTION_MODEL", forecast_extraction_run),
        patch("adapters.fri_utils_llm.configure_api_keys") as configure,
        patch("adapters.fri_utils_llm.validate_provider_keys") as validate,
        patch(
            "adapters.fri_utils_llm.get_openai_safety_identifier",
            return_value="forecastbench-safety-id",
        ),
    ):
        fri_utils_llm.configure_and_validate_provider_keys(selected)

    configure.assert_called_once_with(from_gcp=True)
    providers = validate.call_args.args[0]
    assert providers == [selected[0].provider, PROVIDERS["OpenAI"]]


def test_configure_and_validate_provider_keys_adds_project_openai_safety_identifier():
    first_openai_run = SimpleNamespace(
        provider=PROVIDERS["OpenAI"],
        options={"reasoning": {"effort": "low"}},
    )
    second_openai_run = SimpleNamespace(
        provider=PROVIDERS["OpenAI"],
        options={"safety_identifier": "stale-id"},
    )
    forecast_extraction_run = SimpleNamespace(
        provider=PROVIDERS["OpenAI"],
        options={},
    )

    with (
        patch("adapters.fri_utils_llm.FORECAST_EXTRACTION_MODEL", forecast_extraction_run),
        patch("adapters.fri_utils_llm.configure_api_keys") as configure,
        patch("adapters.fri_utils_llm.validate_provider_keys") as validate,
        patch(
            "adapters.fri_utils_llm.get_openai_safety_identifier",
            return_value="forecastbench-safety-id",
        ) as get_openai_safety_identifier,
    ):
        fri_utils_llm.configure_and_validate_provider_keys((first_openai_run, second_openai_run))

    configure.assert_called_once_with(from_gcp=True)
    get_openai_safety_identifier.assert_called_once_with()
    assert first_openai_run.options == {
        "reasoning": {"effort": "low"},
        "safety_identifier": "forecastbench-safety-id",
    }
    assert second_openai_run.options == {
        "safety_identifier": "forecastbench-safety-id",
    }
    assert forecast_extraction_run.options == {
        "safety_identifier": "forecastbench-safety-id",
    }
    assert validate.call_args.args[0] == [PROVIDERS["OpenAI"]]


def test_configure_and_validate_provider_keys_keeps_non_openai_options_unchanged():
    selected = SimpleNamespace(
        provider=PROVIDERS["Anthropic"],
        options={"max_tokens": 1024},
    )
    forecast_extraction_run = SimpleNamespace(
        provider=PROVIDERS["OpenAI"],
        options={},
    )

    with (
        patch("adapters.fri_utils_llm.FORECAST_EXTRACTION_MODEL", forecast_extraction_run),
        patch("adapters.fri_utils_llm.configure_api_keys"),
        patch("adapters.fri_utils_llm.validate_provider_keys"),
        patch(
            "adapters.fri_utils_llm.get_openai_safety_identifier",
            return_value="forecastbench-safety-id",
        ) as get_openai_safety_identifier,
    ):
        fri_utils_llm.configure_and_validate_provider_keys((selected,))

    get_openai_safety_identifier.assert_called_once_with()
    assert selected.options == {"max_tokens": 1024}
    assert forecast_extraction_run.options == {
        "safety_identifier": "forecastbench-safety-id",
    }


def test_provider_max_workers_matches_plan_exactly():
    assert fri_utils_llm.DEFAULT_PROVIDER_MAX_WORKERS == 4
    assert fri_utils_llm.PROVIDER_MAX_WORKERS == {
        PROVIDERS["OpenAI"]: 50,
        PROVIDERS["Anthropic"]: 20,
        PROVIDERS["Google"]: 50,
        PROVIDERS["xAI"]: 50,
        PROVIDERS["Moonshot AI"]: 12,
        PROVIDERS["Meta"]: 10,
        PROVIDERS["Z.ai"]: 5,
    }


def test_unknown_provider_uses_default_max_workers():
    unknown_provider_run = SimpleNamespace(provider=object())

    assert (
        fri_utils_llm.FriUtilsLLMClient(unknown_provider_run).max_workers
        == fri_utils_llm.DEFAULT_PROVIDER_MAX_WORKERS
    )


@pytest.mark.parametrize(
    "key, provider, model_id, options",
    [
        (
            "claude-3-5-sonnet-20241022-run-variant-01",
            "Anthropic",
            "claude-3-5-sonnet-20241022",
            {"max_tokens": 1024, "temperature": 0},
        ),
        (
            "gpt-6.1-terra-run-variant-07",
            "OpenAI",
            "gpt-6.1-terra",
            {"reasoning": {"mode": "standard", "effort": "low"}},
        ),
    ],
)
def test_the_client_sends_its_run_s_provider_model_id_and_options_to_the_provider_call(
    monkeypatch, key, provider, model_id, options
):
    """What reaches `utils.llm.model_registry.get_response`, the provider call of fri-utils."""
    from utils.llm import model_registry

    sent = []

    def provider_call(provider, model_id, prompt, options):
        sent.append((provider.name, model_id, prompt, options))
        return "*0.4*"

    monkeypatch.setattr(model_registry, "get_response", provider_call)
    run = shared_model_runs.get_model_run(key)
    expected = {**options, **{k: v for k, v in run.options.items() if k == "safety_identifier"}}

    assert fri_utils_llm.FriUtilsLLMClient(run).complete("Prompt\n") == "*0.4*"

    assert sent == [(provider, model_id, "Prompt\n", expected)]
