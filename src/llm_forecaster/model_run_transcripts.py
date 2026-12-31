"""Record model-run calls."""

import gzip
import json
import logging
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Any

from utils.llm.traces import TracedCallError

from llm_forecaster import fb_model_runs
from llm_forecaster.forecast_variants import ForecastVariant

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TranscriptUploadTarget:
    """Local transcript file and its remote destination name."""

    local_filename: Path
    destination_blob_name: str


class LLMCallTranscript:
    """Write LLM calls, with their traces, to a compressed JSON Lines file."""

    def __init__(self, local_filename: str | Path) -> None:
        """Create a fresh transcript file for this runner invocation."""
        self.local_filename = Path(local_filename)
        self.local_filename.parent.mkdir(parents=True, exist_ok=True)
        self.local_filename.write_bytes(gzip.compress(b""))
        self._lock = Lock()
        self._next_call_index = 1

    def record(
        self,
        role: str,
        model_run: fb_model_runs.ModelRun,
        question: dict[str, Any],
        variant: ForecastVariant,
        prompt: str,
        expected_forecasts: int,
        response: str | None = None,
        error: str | None = None,
        trace: dict[str, Any] | None = None,
        chunks: list[dict[str, Any]] | None = None,
    ) -> None:
        """Append one completed LLM call to the transcript.

        `trace` and `chunks` are the record of the call that `utils` returns. They are None when
        the call failed before reaching the provider.
        """
        provider = getattr(model_run, "provider", None)

        with self._lock:
            call_index = self._next_call_index
            self._next_call_index += 1
            record = {
                "call_index": call_index,
                "role": role,
                "variant": variant.key,
                "provider": getattr(provider, "name", str(provider)),
                "lab": model_run.lab.name,
                "model_run_key": model_run.model_run_key,
                "model_run_slug": model_run.slug,
                "provider_model_id": model_run.provider_model_id,
                "question_source": question["source"],
                "question_id": question["id"],
                "question_url": question["url"],
                "expected_forecasts": expected_forecasts,
                "prompt": prompt,
                "response": response,
                "error": error,
                "trace": trace,
                "chunks": chunks,
            }

            # Non-ASCII characters are escaped, because a streamed chunk can hold half of an emoji,
            # which cannot be written as UTF-8. The compressed lines add up to one valid .gz file.
            line = gzip.compress(f"{json.dumps(record)}\n".encode())
            with self.local_filename.open("ab") as f:
                f.write(line)


class TranscriptRecordingModelRun:
    """Wrap a model run so LLM calls are recorded."""

    def __init__(
        self,
        model_run: fb_model_runs.ModelRun,
        transcript: LLMCallTranscript,
        question: dict[str, Any],
        variant: ForecastVariant,
        role: str,
        expected_forecasts: int,
    ) -> None:
        """Store the call context used when recording wrapped model responses."""
        self._model_run = model_run
        self._transcript = transcript
        self._question = question
        self._variant = variant
        self._role = role
        self._expected_forecasts = expected_forecasts

    def __getattr__(self, name: str) -> Any:
        """Delegate model-run attributes to the wrapped model run."""
        return getattr(self._model_run, name)

    def get_response(self, prompt: str) -> str:
        """Request one model response, and record it with its trace even when the call fails."""
        try:
            response = self._model_run.get_response_with_trace(prompt)
        except TracedCallError as exc:
            # Its message is already the provider's error, such as "RuntimeError: ...".
            self._record(prompt=prompt, error=str(exc), trace=exc.trace, chunks=exc.chunks)
            raise
        except Exception as exc:
            self._record(prompt=prompt, error=f"{type(exc).__name__}: {exc}")
            raise

        self._record(
            prompt=prompt, response=response.text, trace=response.trace, chunks=response.chunks
        )
        return response.text

    def _record(self, prompt: str, **result: Any) -> None:
        """Record the result of one call with the question it was for.

        A call that cannot be recorded is logged, because a forecast is worth more than its record.
        """
        try:
            self._transcript.record(
                role=self._role,
                model_run=self._model_run,
                question=self._question,
                variant=self._variant,
                prompt=prompt,
                expected_forecasts=self._expected_forecasts,
                **result,
            )
        except Exception:
            logger.exception(f"Could not record an LLM call for question {self._question['id']}.")
