"""`FriUtilsLLMClient`: completions from one model run of the fri-utils registry, `utils.llm`."""

from collections.abc import Sequence

from utils.llm import model_runs as shared_model_runs
from utils.llm.model_registry import configure_api_keys, validate_provider_keys
from utils.llm.model_runs import ModelRun
from utils.llm.provider_registry import PROVIDERS, Provider

from .openai_safety import get_openai_safety_identifier

# The model run that reads the probabilities out of a forecast that does not parse.
FORECAST_EXTRACTION_MODEL = shared_model_runs.get_model_run("gpt-6.1-terra-run-variant-07")

# How many completions to request at once from each provider, and from any other.
DEFAULT_PROVIDER_MAX_WORKERS = 4
PROVIDER_MAX_WORKERS = {
    PROVIDERS["OpenAI"]: 50,
    PROVIDERS["Anthropic"]: 20,
    PROVIDERS["Google"]: 50,
    PROVIDERS["xAI"]: 50,
    PROVIDERS["Moonshot AI"]: 12,
    PROVIDERS["Meta"]: 10,
    PROVIDERS["Z.ai"]: 5,
}


def providers_for_model_runs(model_runs: Sequence[ModelRun]) -> list[Provider]:
    """Return unique providers required for the requested model runs."""
    providers = []
    for run in [*model_runs, FORECAST_EXTRACTION_MODEL]:
        if run.provider not in providers:
            providers.append(run.provider)
    return providers


def _configure_openai_safety_identifier(model_runs: Sequence[ModelRun]) -> None:
    """Add the project safety identifier to selected OpenAI model-run options."""
    openai_runs = [run for run in model_runs if run.provider == PROVIDERS["OpenAI"]]
    if not openai_runs:
        return

    safety_identifier = get_openai_safety_identifier()
    for run in openai_runs:
        run.options["safety_identifier"] = safety_identifier


def configure_and_validate_provider_keys(model_runs: Sequence[ModelRun]) -> None:
    """Configure provider keys from GCP and validate all required providers."""
    unique_providers = providers_for_model_runs(model_runs)
    configure_api_keys(from_gcp=True)
    _configure_openai_safety_identifier([*model_runs, FORECAST_EXTRACTION_MODEL])
    validate_provider_keys(unique_providers)


class FriUtilsLLMClient:
    """`LLMClient` on one model run of the fri-utils registry."""

    def __init__(self, model_run: ModelRun) -> None:
        """Bind the client to a model run.

        Args:
          model_run (ModelRun): The model run the completions come from, its options included
        """
        self._model_run = model_run

    @property
    def model_run(self) -> str:
        """The model run's key."""
        return self._model_run.model_run_key

    @property
    def slug(self) -> str:
        """The model run's slug."""
        return self._model_run.slug

    @property
    def lab(self) -> str:
        """The name of the lab that made the model."""
        return self._model_run.lab.name

    @property
    def provider(self) -> str:
        """The name of the API provider the completions go through."""
        return self._model_run.provider.name

    @property
    def provider_model_id(self) -> str:
        """The model's identifier at its provider."""
        return self._model_run.provider_model_id

    @property
    def max_workers(self) -> int:
        """How many completions to request at once, by the provider's entry in the table."""
        return PROVIDER_MAX_WORKERS.get(self._model_run.provider, DEFAULT_PROVIDER_MAX_WORKERS)

    def prepare(self) -> None:
        """Load every provider key from Secret Manager and check the ones the task needs.

        The task needs the providers of its model run and of `FORECAST_EXTRACTION_MODEL`; the
        OpenAI runs of the two get the project's safety identifier in their options.

        Raises:
          ValueError: A provider the task needs has no key.
        """
        configure_and_validate_provider_keys([self._model_run])

    def complete(self, prompt: str) -> str:
        """Return the model run's completion of the prompt, with the run's options.

        Args:
          prompt (str): The prompt, sent as given
        """
        return self._model_run.get_response(prompt)
