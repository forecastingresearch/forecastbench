"""`LlmIdentities`: who made a forecast file, from `adapters._llm_identities`."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any


@dataclass(frozen=True)
class LlmIdentities:
    """`ForecasterIdentities` on the fri-utils model run registry and the forecast variants."""

    def is_forecastbench_llm_without_prompt_context(self, identity: Mapping[str, Any]) -> bool:
        """Whether the file is a ForecastBench LLM run whose prompt carried no context.

        Args:
          identity (Mapping[str, Any]): The file's `organization`, `model`, `model_organization`,
            and, when it has them, `model_run_key` and `forecast_variant_key`

        Raises:
          KeyError: The file is a ForecastBench LLM run the registry does not know.
        """
        # Imported when first called: the module resolves fri-utils' model run registry and builds
        # the legacy identity maps when imported, which only the steps that read forecast files need.
        from . import _llm_identities

        return _llm_identities.is_forecastbench_llm_without_prompt_context(dict(identity))

    def read_identity(self, identity: Mapping[str, Any]) -> dict[str, Any]:
        """Return a copy of the identity, a ForecastBench LLM run's normalized by the registry.

        Args:
          identity (Mapping[str, Any]): The file's `organization`, `model`, `model_organization`,
            and, when it has them, `model_run_key` and `forecast_variant_key`

        Raises:
          KeyError: The file is a ForecastBench LLM run the registry does not know.
        """
        from . import _llm_identities

        return _llm_identities.normalize_llm_identity(dict(identity))

    def read_release_date(self, model_run_key: str) -> date:
        """Return the release date the fri-utils model run registry gives the model run.

        Args:
          model_run_key (str): The model run's key

        Raises:
          KeyError: The registry does not know the model run.
        """
        from utils.llm import model_runs

        return model_runs.get_model_run(model_run_key).release_date
