import pytest

from core.forecast_variants import ZERO_SHOT_WITH_FREEZE_VALUES
from pipeline._llm_forecasting import model_run_transcripts
from tests.fakes import FakeBenchmarkStorage, FakeLLMClient


def _recording(storage, question, answer=lambda prompt: "*0.4*"):
    return model_run_transcripts.TranscriptRecordingModelRun(
        llm=FakeLLMClient(answer),
        storage=storage,
        benchmark="binary",
        transcript="calls",
        question=question,
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        role="forecast",
        expected_forecasts=1,
    )


def test_llm_call_transcript_requires_question_url():
    storage = FakeBenchmarkStorage()
    storage.write_empty_llm_call_transcript("binary", "calls")
    recording = _recording(storage, {"id": "q1", "source": "fred"})

    with pytest.raises(KeyError, match="url"):
        recording.get_response("Prompt")

    assert recording._llm.prompts == ["Prompt"]
    assert storage.llm_call_transcripts["calls"] == []


def test_a_completion_that_fails_is_recorded_with_its_error_and_raised():
    storage = FakeBenchmarkStorage()
    storage.write_empty_llm_call_transcript("binary", "calls")

    def fail(prompt):
        raise TimeoutError("too slow")

    question = {"id": "q1", "source": "fred", "url": "https://example.com/q1"}
    with pytest.raises(TimeoutError):
        _recording(storage, question, fail).get_response("Prompt")

    [call] = storage.llm_call_transcripts["calls"]
    assert (call["prompt"], call["response"], call["error"]) == (
        "Prompt",
        None,
        "TimeoutError: too slow",
    )
