"""`LlmIdentities`: who made a forecast file, from `adapters._llm_identities`."""

from collections.abc import Mapping
from dataclasses import dataclass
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
