"""Record each completion of a model run in the run's transcript."""

from typing import Any

from core.forecast_variants import ForecastVariant
from core.protocols import BenchmarkStorage, LLMClient


class TranscriptRecordingModelRun:
    """Wrap a client so its completions are recorded."""

    def __init__(
        self,
        llm: LLMClient,
        storage: BenchmarkStorage,
        benchmark: str,
        transcript: str,
        question: dict[str, Any],
        variant: ForecastVariant,
        role: str,
        expected_forecasts: int,
    ) -> None:
        """Store the call context used when recording the client's completions.

        Args:
          llm (LLMClient): The client whose completions are recorded
          storage (BenchmarkStorage): The storage that keeps the transcript
          benchmark (str): The benchmark's name
          transcript (str): The transcript's name
          question (dict[str, Any]): The question the completion forecasts
          variant (ForecastVariant): The forecast variant
          role (str): `forecast`, or `extract` for the extraction of probabilities
          expected_forecasts (int): How many probabilities the answer should hold
        """
        self._llm = llm
        self._storage = storage
        self._benchmark = benchmark
        self._transcript = transcript
        self._question = question
        self._variant = variant
        self._role = role
        self._expected_forecasts = expected_forecasts

    def _record(self, prompt: str, response: str | None = None, error: str | None = None) -> None:
        self._storage.upsert_llm_call(
            self._benchmark,
            self._transcript,
            {
                "role": self._role,
                "variant": self._variant.key,
                "provider": self._llm.provider,
                "lab": self._llm.lab,
                "model_run_key": self._llm.model_run,
                "model_run_slug": self._llm.slug,
                "provider_model_id": self._llm.provider_model_id,
                "question_source": self._question["source"],
                "question_id": self._question["id"],
                "question_url": self._question["url"],
                "expected_forecasts": self._expected_forecasts,
                "prompt": prompt,
                "response": response,
                "error": error,
            },
        )

    def get_response(self, prompt: str) -> str:
        """Request and record one completion."""
        try:
            response = self._llm.complete(prompt)
        except Exception as exc:
            self._record(prompt, error=f"{type(exc).__name__}: {exc}")
            raise

        self._record(prompt, response=response)
        return response
