import gzip
import json
from types import SimpleNamespace

import pytest

from llm_forecaster import model_run_transcripts
from llm_forecaster.forecast_variants import ZERO_SHOT_WITH_FREEZE_VALUES


class FakeRun:
    model_run_key = "test-model-run-variant-01"
    slug = "test-model"
    provider_model_id = "test-provider-model-id"
    provider = SimpleNamespace(name="OpenAI")
    lab = SimpleNamespace(name="Test Lab")


def test_llm_call_transcript_writes_compressed_jsonl_file(tmp_path):
    path = tmp_path / "nested" / "calls.llm-calls.jsonl.gz"

    transcript = model_run_transcripts.LLMCallTranscript(path)
    transcript.record(
        role="forecast",
        model_run=FakeRun(),
        question={"id": "q1", "source": "fred", "url": "https://example.com/q1"},
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        prompt="Prompt",
        response="*0.4*",
        expected_forecasts=1,
    )

    call = json.loads(gzip.decompress(path.read_bytes()))
    assert call["call_index"] == 1
    assert call["role"] == "forecast"
    assert call["variant"] == "zero-shot-with-freeze-values"
    assert call["prompt"] == "Prompt"
    assert call["response"] == "*0.4*"
    assert call["question_url"] == "https://example.com/q1"
    assert call["expected_forecasts"] == 1


def test_llm_call_transcript_keeps_every_call_even_with_broken_characters(tmp_path):
    # A streamed chunk can end halfway through an emoji.
    path = tmp_path / "calls.llm-calls.jsonl.gz"
    chunks = [[{"chunk": "\ud83d"}, {"chunk": "\ude00"}], [{"chunk": "é"}]]

    transcript = model_run_transcripts.LLMCallTranscript(path)
    for call_chunks in chunks:
        transcript.record(
            role="forecast",
            model_run=FakeRun(),
            question={"id": "q1", "source": "fred", "url": "https://example.com/q1"},
            variant=ZERO_SHOT_WITH_FREEZE_VALUES,
            prompt="Prompt",
            response="*0.4*",
            expected_forecasts=1,
            chunks=call_chunks,
        )

    with gzip.open(path, "rt") as f:
        calls = [json.loads(line) for line in f]
    assert [call["call_index"] for call in calls] == [1, 2]
    assert [call["chunks"] for call in calls] == chunks


def test_llm_call_transcript_requires_question_url(tmp_path):
    transcript = model_run_transcripts.LLMCallTranscript(tmp_path / "calls")

    with pytest.raises(KeyError, match="url"):
        transcript.record(
            role="forecast",
            model_run=FakeRun(),
            question={"id": "q1", "source": "fred"},
            variant=ZERO_SHOT_WITH_FREEZE_VALUES,
            prompt="Prompt",
            response="*0.4*",
            expected_forecasts=1,
        )
