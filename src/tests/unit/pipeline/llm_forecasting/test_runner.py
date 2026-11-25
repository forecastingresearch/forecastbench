import json
import logging
import threading

import pytest

from adapters.gcs_storage import GcsStorage
from benchmarks.binary import binary
from core.forecast_variants import (
    ZERO_SHOT,
    ZERO_SHOT_WITH_FREEZE_VALUES,
    active_forecast_variants,
)
from core.types import ForecastFrame
from pipeline._llm_forecasting import output, runner
from pipeline._llm_forecasting.question_set import PublishedQuestionSet as QuestionSet
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES

# The variants `binary` forecasts with.
FORECAST_VARIANTS = active_forecast_variants(binary.name, binary.forecasters.forecast_variants)


class FakeRun:
    model_run = "test-model-run-variant-01"
    slug = "test-model"
    provider_model_id = "test-provider-model-id"
    lab = "Test Lab"
    provider = "OpenAI"
    max_workers = 50

    def __init__(self):
        self.prompts = []

    def prepare(self):
        pass

    def complete(self, prompt):
        self.prompts.append(prompt)
        return "*0.4*"


class FakeExtractRun(FakeRun):
    model_run = "extract-model-run-variant-01"
    slug = "extract-model"
    provider_model_id = "extract-model-id"

    def complete(self, prompt):
        self.prompts.append(prompt)
        return "[0.2, 0.3]"


class FakeMarketExtractRun(FakeRun):
    model_run = "extract-model-run-variant-01"
    slug = "extract-model"
    provider_model_id = "extract-model-id"

    def complete(self, prompt):
        self.prompts.append(prompt)
        return "[0.4]"


class BlockingRun(FakeRun):
    def __init__(self, expected_calls):
        super().__init__()
        self.max_workers = expected_calls
        self.expected_calls = expected_calls
        self.started_calls = 0
        self.lock = threading.Lock()
        self.all_started = threading.Event()

    def complete(self, prompt):
        with self.lock:
            self.prompts.append(prompt)
            self.started_calls += 1
            if self.started_calls >= self.expected_calls:
                self.all_started.set()

        if not self.all_started.wait(timeout=1):
            raise AssertionError("questions were not forecast concurrently")
        return "*0.4*"


def _model_run_calls(output_dir, llm, extraction_llm=None, is_test=True):
    """The calls of a model run on the question set due 2026-05-10, its transcript in output_dir."""
    return runner.ModelRunCalls(
        llm=llm,
        extraction_llm=extraction_llm or FakeExtractRun(),
        storage=GcsStorage(local_dir=output_dir),
        benchmark="binary",
        transcript=output.llm_call_transcript_name("2026-05-10", llm, is_test),
    )


def _started_calls(output_dir, llm, extraction_llm=None):
    """The calls of a model run whose transcript is started, for one phase of questions."""
    calls = _model_run_calls(output_dir, llm, extraction_llm)
    calls.storage.write_empty_llm_call_transcript(calls.benchmark, calls.transcript)
    return calls


def _transcript_markdown(calls):
    return (calls.storage.local_dir / f"{calls.transcript.split('/')[-1]}.llm-calls.md").read_text()


def iter_model_forecasts(
    llm, question_set, output_dir, is_test, today_date, raise_on_question_error=False
):
    """Forecast with binary's variants, the dataset and market sources of the registry."""
    return runner.iter_model_forecasts(
        _model_run_calls(output_dir, llm, is_test=is_test),
        question_set,
        FORECAST_VARIANTS,
        today_date,
        DATASET_SOURCE_NAMES,
        MARKET_SOURCE_NAMES,
        raise_on_question_error,
    )


def run_model(llm, question_set, output_dir, is_test, today_date, raise_on_question_error=False):
    return list(
        iter_model_forecasts(
            llm, question_set, output_dir, is_test, today_date, raise_on_question_error
        )
    )


def _dataset_question():
    return {
        "id": "dataset-1",
        "source": "fred",
        "url": "https://example.com/dataset-1",
        "question": "Will value rise after {forecast_due_date} by {resolution_date}?",
        "background": "Dataset background",
        "resolution_criteria": "Dataset criteria",
        "market_info_resolution_criteria": "N/A",
        "freeze_datetime": "2026-05-05",
        "freeze_datetime_value": "100",
        "freeze_datetime_value_explanation": "Latest observed value.",
        "resolution_dates": ["2026-06-01", "2026-07-01"],
    }


def _market_question():
    return {
        "id": "market-1",
        "source": "metaculus",
        "url": "https://example.com/market-1",
        "question": "Will the market question resolve true?",
        "background": "Market background",
        "resolution_criteria": "Market criteria",
        "market_info_resolution_criteria": "N/A",
        "market_info_close_datetime": "2026-06-15",
        "freeze_datetime": "2026-05-05",
        "freeze_datetime_value": "0.33",
    }


def _question_set():
    return QuestionSet(
        forecast_due_date="2026-05-10",
        question_set_filename="2026-05-10-llm.json",
        questions=[_dataset_question(), _market_question()],
    )


def _forecast_frame(rows):
    return runner._validated_forecast_frame_from_rows(rows)


def _forecast_records(forecast_frame):
    assert forecast_frame is not None
    return forecast_frame.to_dict(orient="records")


def test_prompt_rendering_helpers_are_not_cached_by_question_phase():
    dataset_prompt = runner.render_prompt(
        question=_dataset_question(),
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
    )
    market_prompt = runner.render_prompt(
        question=_market_question(),
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
    )

    assert "Dataset background" in dataset_prompt
    assert "Market background" in market_prompt
    assert "Market value on 2026-05-05" in market_prompt


def test_prompt_template_maps_cover_the_active_variants():
    assert set(runner.DATASET_PROMPTS_BY_VARIANT) == set(FORECAST_VARIANTS)
    assert set(runner.MARKET_PROMPTS_BY_VARIANT) == set(FORECAST_VARIANTS)


def test_prompt_selection_rejects_inactive_variants():
    with pytest.raises(KeyError, match="No dataset prompt template for zero-shot'$"):
        runner.render_prompt(
            question=_dataset_question(),
            forecast_due_date="2026-05-10",
            today_date="2026-05-06",
            variant=ZERO_SHOT,
            dataset_source_names=DATASET_SOURCE_NAMES,
        )
    with pytest.raises(KeyError, match="No market prompt template for zero-shot'$"):
        runner.render_prompt(
            question=_market_question(),
            forecast_due_date="2026-05-10",
            today_date="2026-05-06",
            variant=ZERO_SHOT,
            dataset_source_names=DATASET_SOURCE_NAMES,
        )


def test_question_text_template_formats_forecast_date_and_generic_resolution_date():
    question = _dataset_question()

    formatted = runner._formatted_question(
        question=question,
        forecast_due_date="2026-05-10",
        dataset_source_names=DATASET_SOURCE_NAMES,
    )

    assert formatted == (
        "Will value rise after 2026-05-10 by each of the resolution dates provided below?"
    )


def test_dataset_questions_are_forecast_concurrently_and_returned_in_order(
    monkeypatch,
    tmp_path,
):
    first_question = _dataset_question()
    first_question["resolution_dates"] = ["2026-06-01"]
    second_question = {**_dataset_question(), "id": "dataset-2"}
    second_question["resolution_dates"] = ["2026-08-01"]
    model_run = BlockingRun(expected_calls=2)

    monkeypatch.setattr(runner.parsing, "parse_dataset_forecast", lambda *args, **kwargs: [0.2])

    rows = runner._forecast_dataset_questions(
        calls=_started_calls(tmp_path, model_run),
        dataset_questions=[first_question, second_question],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    ForecastFrame.validate(rows)
    assert rows["id"].tolist() == ["dataset-1", "dataset-2"]
    assert rows["reasoning"].tolist() == ["", ""]


def test_dataset_questions_extract_unparseable_response(monkeypatch, tmp_path):
    class ProseRun(FakeRun):
        def complete(self, prompt):
            self.prompts.append(prompt)
            return "Reasoning first.\n\n*0.4*\n*0.5*"

    forecast_extraction_run = FakeExtractRun()

    rows = runner._forecast_dataset_questions(
        calls=_started_calls(tmp_path, ProseRun(), forecast_extraction_run),
        dataset_questions=[_dataset_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    ForecastFrame.validate(rows)
    assert rows["forecast"].tolist() == [0.2, 0.3]
    assert len(forecast_extraction_run.prompts) == 1
    assert "Reasoning first." in forecast_extraction_run.prompts[0]
    assert "Dataset background" not in forecast_extraction_run.prompts[0]
    assert "MODEL RESPONSE" in forecast_extraction_run.prompts[0]
    assert "Do not make a forecast." in forecast_extraction_run.prompts[0]
    assert rows["reasoning"].tolist() == ["", ""]


def test_dataset_question_empty_response_does_not_call_extraction_model(monkeypatch, tmp_path):
    class EmptyRun(FakeRun):
        def complete(self, prompt):
            self.prompts.append(prompt)
            return " \n\t"

    forecast_extraction_run = FakeExtractRun()

    rows = runner._forecast_dataset_questions(
        calls=(calls := _started_calls(tmp_path, EmptyRun(), forecast_extraction_run)),
        dataset_questions=[_dataset_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=False,
    )

    assert rows is None
    assert forecast_extraction_run.prompts == []
    transcript_text = _transcript_markdown(calls)
    assert "## Call 1: forecast" in transcript_text
    assert "extract" not in transcript_text


def test_market_questions_extract_unparseable_response(monkeypatch, tmp_path):
    class ProseRun(FakeRun):
        def complete(self, prompt):
            self.prompts.append(prompt)
            return "Answer: *0.4*"

    forecast_extraction_run = FakeMarketExtractRun()

    rows = runner._forecast_market_questions(
        calls=_started_calls(tmp_path, ProseRun(), forecast_extraction_run),
        market_questions=[_market_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    ForecastFrame.validate(rows)
    assert _forecast_records(rows) == [
        {
            "id": "market-1",
            "source": "metaculus",
            "forecast": 0.4,
            "resolution_date": None,
            "reasoning": "",
        }
    ]
    assert len(forecast_extraction_run.prompts) == 1
    assert "Answer: *0.4*" in forecast_extraction_run.prompts[0]
    assert "Market background" not in forecast_extraction_run.prompts[0]
    assert "MODEL RESPONSE" in forecast_extraction_run.prompts[0]
    assert "Do not make a forecast." in forecast_extraction_run.prompts[0]


def test_market_question_empty_response_does_not_call_extraction_model(monkeypatch, tmp_path):
    class EmptyRun(FakeRun):
        def complete(self, prompt):
            self.prompts.append(prompt)
            return " \n\t"

    forecast_extraction_run = FakeMarketExtractRun()

    rows = runner._forecast_market_questions(
        calls=(calls := _started_calls(tmp_path, EmptyRun(), forecast_extraction_run)),
        market_questions=[_market_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=False,
    )

    assert rows is None
    assert forecast_extraction_run.prompts == []
    transcript_text = _transcript_markdown(calls)
    assert "## Call 1: forecast" in transcript_text
    assert "extract" not in transcript_text


def test_dataset_questions_require_explicit_variant(tmp_path):
    with pytest.raises(TypeError, match="variant"):
        runner._forecast_dataset_questions(
            calls=_started_calls(tmp_path, FakeRun()),
            dataset_questions=[_dataset_question()],
            forecast_due_date="2026-05-10",
            today_date="2026-05-06",
            dataset_source_names=DATASET_SOURCE_NAMES,
        )


def test_market_questions_are_forecast_concurrently_and_returned_in_order(
    monkeypatch,
    tmp_path,
):
    first_question = _market_question()
    second_question = {**_market_question(), "id": "market-2"}
    model_run = BlockingRun(expected_calls=2)

    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)

    rows = runner._forecast_market_questions(
        calls=_started_calls(tmp_path, model_run),
        market_questions=[first_question, second_question],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    ForecastFrame.validate(rows)
    assert rows["id"].tolist() == ["market-1", "market-2"]
    assert rows["reasoning"].tolist() == ["", ""]


def test_questions_run_on_no_more_threads_than_the_client_allows_and_no_more_than_questions():
    model_run = FakeRun()
    model_run.max_workers = 4

    assert runner._max_workers_for_questions(llm=model_run, question_count=10) == 4
    assert runner._max_workers_for_questions(llm=model_run, question_count=3) == 3
    assert runner._max_workers_for_questions(llm=model_run, question_count=0) == 1


def test_market_parse_miss_skips_question_by_default(monkeypatch, caplog, tmp_path):
    def raise_parse_error(*args, **kwargs):
        raise ValueError("Expected 1 market forecast, got 0")

    monkeypatch.setattr(runner.parsing, "parse_market_forecast", raise_parse_error)
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    rows = runner._forecast_market_questions(
        calls=_started_calls(tmp_path, FakeRun()),
        market_questions=[_market_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
    )

    assert rows is None
    assert "LLM response before error for market-1:\n*0.4*" in caplog.text


def test_question_error_logs_empty_response_unambiguously(caplog):
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    runner._handle_question_error(
        question={"id": "empty-response-1"},
        raise_on_question_error=False,
        response="",
    )

    assert "LLM response before error for empty-response-1:\n''" in caplog.text


def test_market_parse_miss_raises_when_fail_fast(monkeypatch, caplog, tmp_path):
    def raise_parse_error(*args, **kwargs):
        raise ValueError("Expected 1 market forecast, got 0")

    monkeypatch.setattr(runner.parsing, "parse_market_forecast", raise_parse_error)
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    with pytest.raises(ValueError, match="Expected 1 market forecast, got 0"):
        runner._forecast_market_questions(
            calls=_started_calls(tmp_path, FakeRun()),
            market_questions=[_market_question()],
            forecast_due_date="2026-05-10",
            today_date="2026-05-06",
            variant=ZERO_SHOT_WITH_FREEZE_VALUES,
            dataset_source_names=DATASET_SOURCE_NAMES,
            raise_on_question_error=True,
        )

    assert "LLM response before error for market-1:\n*0.4*" in caplog.text


def test_validated_forecast_frame_from_rows_returns_none_for_empty_rows():
    assert runner._validated_forecast_frame_from_rows([]) is None


def test_run_model_logs_question_progress_by_forecast_phase(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(
        runner.parsing, "parse_dataset_forecast", lambda *args, **kwargs: [0.2, 0.3]
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)
    caplog.set_level(logging.INFO, logger=runner.logger.name)

    run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=False,
        today_date="2026-05-06",
    )

    assert [
        record.message
        for record in caplog.records
        if record.message.startswith(("LLM forecast phase ", "LLM forecast progress "))
    ] == [
        "LLM forecast phase dataset starting: 1 question(s).",
        "LLM forecast progress phase=dataset completed=1/1 question_id=dataset-1",
        "LLM forecast phase zero-shot-with-freeze-values starting: 1 question(s).",
        (
            "LLM forecast progress phase=zero-shot-with-freeze-values "
            "completed=1/1 question_id=market-1"
        ),
    ]


def test_run_model_yields_one_result_per_active_variant(monkeypatch, tmp_path):
    calls = {"dataset": 0}
    dataset_row = {
        "id": "dataset-1",
        "source": "fred",
        "forecast": 0.2,
        "resolution_date": "2026-06-01",
        "reasoning": "",
    }

    def fake_forecast_dataset_questions(*args, **kwargs):
        calls["dataset"] += 1
        return _forecast_frame([dataset_row])

    def fake_forecast_market_questions(*args, **kwargs):
        variant = kwargs["variant"]
        return _forecast_frame(
            [
                {
                    "id": variant.key,
                    "source": "metaculus",
                    "forecast": 0.4,
                    "resolution_date": None,
                    "reasoning": "",
                }
            ]
        )

    monkeypatch.setattr(runner, "_forecast_dataset_questions", fake_forecast_dataset_questions)
    monkeypatch.setattr(runner, "_forecast_market_questions", fake_forecast_market_questions)

    written_files = run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    assert [written_file.variant for written_file in written_files] == list(FORECAST_VARIANTS)
    assert calls == {"dataset": 1}
    assert _forecast_records(written_files[0].rows)[0] == dataset_row


def test_run_model_logs_successful_forecast_counts(monkeypatch, tmp_path, caplog):
    first_dataset_question = _dataset_question()
    second_dataset_question = {**_dataset_question(), "id": "dataset-2"}
    second_dataset_question["resolution_dates"] = [
        "2026-08-01",
        "2026-09-01",
        "2026-10-01",
    ]
    second_market_question = {**_market_question(), "id": "market-2"}
    question_set = QuestionSet(
        forecast_due_date="2026-05-10",
        question_set_filename="2026-05-10-llm.json",
        questions=[
            first_dataset_question,
            second_dataset_question,
            _market_question(),
            second_market_question,
        ],
    )

    def fake_forecast_dataset_questions(*args, **kwargs):
        return _forecast_frame(
            [
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "forecast": 0.2,
                    "resolution_date": "2026-06-01",
                    "reasoning": "",
                },
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "forecast": 0.3,
                    "resolution_date": "2026-07-01",
                    "reasoning": "",
                },
                {
                    "id": "dataset-2",
                    "source": "fred",
                    "forecast": 0.4,
                    "resolution_date": "2026-08-01",
                    "reasoning": "",
                },
            ]
        )

    def fake_forecast_market_questions(*args, **kwargs):
        market_question_ids = ["market-1", "market-2"]
        return _forecast_frame(
            [
                {
                    "id": question_id,
                    "source": "metaculus",
                    "forecast": 0.4,
                    "resolution_date": None,
                    "reasoning": "",
                }
                for question_id in market_question_ids
            ]
        )

    monkeypatch.setattr(runner, "_forecast_dataset_questions", fake_forecast_dataset_questions)
    monkeypatch.setattr(runner, "_forecast_market_questions", fake_forecast_market_questions)
    caplog.set_level(logging.INFO, logger=runner.logger.name)

    run_model(
        FakeRun(),
        question_set,
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    assert [
        record.message
        for record in caplog.records
        if record.message.startswith("LLM forecast success ")
    ] == [
        "LLM forecast success zero shot with freeze values: 2/2",
        "LLM forecast success dataset: 3/5",
    ]


def test_run_model_fails_when_dataset_forecasts_are_empty(
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(runner, "_forecast_dataset_questions", lambda *args, **kwargs: None)

    with pytest.raises(RuntimeError, match="No dataset forecasts were produced"):
        run_model(
            FakeRun(),
            _question_set(),
            tmp_path,
            is_test=True,
            today_date="2026-05-06",
        )


def test_run_model_fails_when_market_forecasts_are_empty(monkeypatch, tmp_path):
    monkeypatch.setattr(
        runner,
        "_forecast_dataset_questions",
        lambda *args, **kwargs: _forecast_frame(
            [
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "forecast": 0.2,
                    "resolution_date": "2026-06-01",
                    "reasoning": "",
                }
            ]
        ),
    )
    monkeypatch.setattr(
        runner,
        "_forecast_market_questions",
        lambda *args, **kwargs: None,
    )

    with pytest.raises(
        RuntimeError,
        match="No market forecasts were produced for variant zero-shot-with-freeze-values",
    ):
        run_model(
            FakeRun(),
            _question_set(),
            tmp_path,
            is_test=True,
            today_date="2026-05-06",
        )


def test_run_model_sorts_dataset_and_market_rows_before_returning(monkeypatch, tmp_path):
    def fake_forecast_dataset_questions(*args, **kwargs):
        return _forecast_frame(
            [
                {
                    "id": "b",
                    "source": "fred",
                    "forecast": 0.2,
                    "resolution_date": "2026-07-01",
                    "reasoning": "",
                },
                {
                    "id": "a",
                    "source": "acled",
                    "forecast": 0.3,
                    "resolution_date": "2026-08-01",
                    "reasoning": "",
                },
                {
                    "id": "a",
                    "source": "acled",
                    "forecast": 0.4,
                    "resolution_date": "2026-06-01",
                    "reasoning": "",
                },
            ]
        )

    def fake_forecast_market_questions(*args, **kwargs):
        return _forecast_frame(
            [
                {
                    "id": "b",
                    "source": "metaculus",
                    "forecast": 0.5,
                    "resolution_date": None,
                    "reasoning": "",
                },
                {
                    "id": "a",
                    "source": "manifold",
                    "forecast": 0.6,
                    "resolution_date": None,
                    "reasoning": "",
                },
            ]
        )

    monkeypatch.setattr(runner, "_forecast_dataset_questions", fake_forecast_dataset_questions)
    monkeypatch.setattr(runner, "_forecast_market_questions", fake_forecast_market_questions)

    written_file = run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )[0]

    assert [
        (row["source"], row["id"], row["resolution_date"])
        for row in _forecast_records(written_file.rows)
    ] == [
        ("acled", "a", "2026-06-01"),
        ("acled", "a", "2026-08-01"),
        ("fred", "b", "2026-07-01"),
        ("manifold", "a", None),
        ("metaculus", "b", None),
    ]


def test_run_model_does_not_preload_prompts(monkeypatch, tmp_path):
    def fail_render_prompt(*args, **kwargs):
        raise AssertionError("run_model should not render prompts before forecasting questions")

    def fake_forecast_dataset_questions(*args, **kwargs):
        return _forecast_frame(
            [
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "forecast": 0.1,
                    "resolution_date": "2026-06-01",
                    "reasoning": "",
                }
            ]
        )

    def fake_forecast_market_questions(*args, **kwargs):
        return _forecast_frame(
            [
                {
                    "id": "market-1",
                    "source": "metaculus",
                    "forecast": 0.4,
                    "resolution_date": None,
                    "reasoning": "",
                }
            ]
        )

    monkeypatch.setattr(runner, "render_prompt", fail_render_prompt)
    monkeypatch.setattr(runner, "_forecast_dataset_questions", fake_forecast_dataset_questions)
    monkeypatch.setattr(runner, "_forecast_market_questions", fake_forecast_market_questions)

    written_files = run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    assert [written_file.variant for written_file in written_files] == [
        ZERO_SHOT_WITH_FREEZE_VALUES,
    ]


def test_run_model_writes_test_llm_call_transcript(monkeypatch, tmp_path):
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)
    question_set = _question_set()
    question_set.questions[0]["url"] = "https://example.com/dataset-question"
    question_set.questions[1]["url"] = "https://example.com/market-question"

    run_model(
        FakeRun(),
        question_set,
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    transcript_files = list(tmp_path.glob("TEST.*.llm-calls.md"))
    assert len(transcript_files) == 1
    transcript = transcript_files[0].read_text(encoding="utf-8")

    assert transcript.startswith("# LLM Call Transcript\n")
    assert transcript.count("## Call ") == 3
    assert "## Call 1: forecast (zero-shot-with-freeze-values)" in transcript
    assert "- Model run slug: test-model" in transcript
    assert "- Model run key: test-model-run-variant-01" in transcript
    assert "- Question Source: fred" in transcript
    assert "- Question ID: dataset-1" in transcript
    assert "- Question URL: https://example.com/dataset-question" in transcript
    assert "- Question URL: https://example.com/market-question" in transcript
    assert "- Variant: zero-shot-with-freeze-values" in transcript
    assert "- Expected forecasts: 2" in transcript
    assert "- Expected forecasts: 1" in transcript
    assert "- Role:" not in transcript
    assert "- Model run slug: extract-model" in transcript
    assert "- Model run key: extract-model-run-variant-01" in transcript
    assert "### Prompt\n\n```text\n" in transcript
    assert "Dataset background" in transcript
    assert "Market value on 2026-05-05" in transcript
    assert "Extract only probabilities explicitly stated in the MODEL RESPONSE." in transcript
    assert "MODEL RESPONSE:\n```text\n*0.4*\n```" in transcript
    assert "### Response\n\n```text\n*0.4*\n```" in transcript
    assert "### Response\n\n```text\n[0.2, 0.3]\n```" in transcript

    jsonl_files = list(tmp_path.glob("TEST.*.llm-calls.jsonl"))
    assert len(jsonl_files) == 1
    records = [json.loads(line) for line in jsonl_files[0].read_text(encoding="utf-8").splitlines()]
    assert len(records) == 3
    assert records[0]["call_index"] == 1
    assert records[0]["role"] == "forecast"
    assert records[0]["variant"] == "zero-shot-with-freeze-values"
    assert records[0]["provider"] == "OpenAI"
    assert records[0]["model_run_key"] == "test-model-run-variant-01"
    assert records[0]["model_run_slug"] == "test-model"
    assert records[0]["question_source"] == "fred"
    assert records[0]["question_id"] == "dataset-1"
    assert records[0]["question_url"] == "https://example.com/dataset-question"
    assert records[0]["expected_forecasts"] == 2
    assert records[0]["prompt"]
    assert records[0]["response"] == "*0.4*"
    assert records[0]["error"] is None
    assert records[1]["expected_forecasts"] == 2
    assert records[2]["expected_forecasts"] == 1
    assert records[2]["question_url"] == "https://example.com/market-question"


def test_run_model_writes_llm_call_transcript_in_prod_mode(monkeypatch, tmp_path):
    monkeypatch.setattr(
        runner.parsing, "parse_dataset_forecast", lambda *args, **kwargs: [0.2, 0.3]
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)

    run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=False,
        today_date="2026-05-06",
    )

    transcript_files = list(tmp_path.glob("*.llm-calls.md"))
    assert len(transcript_files) == 1
    assert transcript_files[0].name == (
        "2026-05-10.ForecastBench.OpenAI.Test Lab.test-model-run-variant-01.llm-calls.md"
    )


def test_run_model_does_not_write_local_final_files(
    monkeypatch,
    tmp_path,
):
    existing_paths = [
        tmp_path / output.final_filename("2026-05-10", FakeRun(), variant, is_test=True)
        for variant in [ZERO_SHOT_WITH_FREEZE_VALUES]
    ]
    for existing_path in existing_paths:
        existing_path.write_text(f"existing {existing_path.name}", encoding="utf-8")

    monkeypatch.setattr(
        runner.parsing, "parse_dataset_forecast", lambda *args, **kwargs: [0.2, 0.3]
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)

    forecast_results = run_model(
        FakeRun(),
        _question_set(),
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    assert len(forecast_results) == 1
    for existing_path in existing_paths:
        assert existing_path.read_text(encoding="utf-8") == f"existing {existing_path.name}"
    assert list(tmp_path.glob("*.llm-calls.md")) != []


def test_run_model_fails_when_dataset_forecast_result_is_none(
    monkeypatch,
    tmp_path,
):
    monkeypatch.setattr(
        runner,
        "_forecast_dataset_questions",
        lambda *args, **kwargs: None,
    )
    monkeypatch.setattr(
        runner,
        "_forecast_market_questions",
        lambda *args, **kwargs: _forecast_frame(
            [
                {
                    "id": "market-1",
                    "source": "metaculus",
                    "forecast": 0.4,
                    "resolution_date": None,
                    "reasoning": "",
                }
            ]
        ),
    )

    with pytest.raises(RuntimeError, match="No dataset forecasts were produced"):
        run_model(
            FakeRun(),
            _question_set(),
            tmp_path,
            is_test=True,
            today_date="2026-05-06",
        )


def test_missing_required_dataset_prompt_field_skips_question_and_keeps_forecasting(
    monkeypatch,
    tmp_path,
    caplog,
):
    malformed_question = _dataset_question()
    del malformed_question["background"]
    valid_question = {**_dataset_question(), "id": "dataset-2"}
    context = QuestionSet(
        forecast_due_date="2026-05-10",
        question_set_filename="2026-05-10-llm.json",
        questions=[malformed_question, valid_question, _market_question()],
    )

    monkeypatch.setattr(
        runner.parsing,
        "parse_dataset_forecast",
        lambda *args, **kwargs: [0.2, 0.3],
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    written_files = run_model(
        FakeRun(),
        context,
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    assert "Skipping LLM forecast question after error: dataset-1" in caplog.text
    assert [written_file.variant for written_file in written_files] == [
        ZERO_SHOT_WITH_FREEZE_VALUES,
    ]
    first_result_records = [
        record for record in _forecast_records(written_files[0].rows) if record["source"] == "fred"
    ]
    assert all(row["id"] == "dataset-2" for row in first_result_records)
    assert [row["forecast"] for row in first_result_records] == [0.2, 0.3]


def test_market_question_missing_freeze_value_fails_the_run(monkeypatch, tmp_path):
    malformed_question = _market_question()
    del malformed_question["freeze_datetime_value"]
    context = QuestionSet(
        forecast_due_date="2026-05-10",
        question_set_filename="2026-05-10-llm.json",
        questions=[_dataset_question(), malformed_question],
    )

    monkeypatch.setattr(
        runner,
        "_forecast_dataset_questions",
        lambda *args, **kwargs: _forecast_frame(
            [
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "forecast": 0.2,
                    "resolution_date": "2026-06-01",
                    "reasoning": "",
                }
            ]
        ),
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)
    model_run = FakeRun()

    forecast_results = iter_model_forecasts(
        model_run,
        context,
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    with pytest.raises(
        RuntimeError,
        match="No market forecasts were produced for variant zero-shot-with-freeze-values",
    ):
        next(forecast_results)

    assert model_run.prompts == []


def test_llm_call_transcript_upload_targets_match_written_transcript_files(
    monkeypatch,
    tmp_path,
):
    context = QuestionSet(
        forecast_due_date="2026-05-10",
        question_set_filename="2026-05-10-llm.json",
        questions=[_dataset_question(), _market_question()],
    )

    monkeypatch.setattr(
        runner.parsing,
        "parse_dataset_forecast",
        lambda *args, **kwargs: [0.2, 0.3],
    )
    monkeypatch.setattr(runner.parsing, "parse_market_forecast", lambda *args, **kwargs: 0.4)

    run_model(
        FakeRun(),
        context,
        tmp_path,
        is_test=True,
        today_date="2026-05-06",
    )

    transcript = output.llm_call_transcript_name("2026-05-10", FakeRun(), is_test=True)
    assert transcript == (
        "2026-05-10/test/TEST.2026-05-10.ForecastBench.OpenAI.Test Lab.test-model-run-variant-01"
    )
    local_files = [
        tmp_path / f"{transcript.split('/')[-1]}{suffix}"
        for suffix in (".llm-calls.md", ".llm-calls.jsonl")
    ]
    assert [path.exists() for path in local_files] == [True, True]


@pytest.mark.parametrize("forecasts", [[0.2], [0.2, 0.3, 0.4]])
def test_dataset_forecast_length_mismatch_skips_whole_question_by_default(
    monkeypatch,
    caplog,
    forecasts,
    tmp_path,
):
    monkeypatch.setattr(
        runner.parsing,
        "parse_dataset_forecast",
        lambda *args, **kwargs: forecasts,
    )
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    rows = runner._forecast_dataset_questions(
        calls=_started_calls(tmp_path, FakeRun()),
        dataset_questions=[_dataset_question()],
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
    )

    assert rows is None
    assert "LLM response before error for dataset-1:\n*0.4*" in caplog.text


@pytest.mark.parametrize("forecasts", [[0.2], [0.2, 0.3, 0.4]])
def test_dataset_forecast_length_mismatch_raises_when_fail_fast(
    monkeypatch,
    caplog,
    forecasts,
    tmp_path,
):
    monkeypatch.setattr(
        runner.parsing,
        "parse_dataset_forecast",
        lambda *args, **kwargs: forecasts,
    )
    caplog.set_level(logging.ERROR, logger=runner.logger.name)

    with pytest.raises(ValueError, match="Expected 2 dataset forecasts"):
        runner._forecast_dataset_questions(
            calls=_started_calls(tmp_path, FakeRun()),
            dataset_questions=[_dataset_question()],
            forecast_due_date="2026-05-10",
            today_date="2026-05-06",
            variant=ZERO_SHOT_WITH_FREEZE_VALUES,
            dataset_source_names=DATASET_SOURCE_NAMES,
            raise_on_question_error=True,
        )

    assert "LLM response before error for dataset-1:\n*0.4*" in caplog.text


class BoundedRun(FakeRun):
    """Records how many completions are in flight at once; each waits briefly for a third."""

    def __init__(self, max_workers):
        super().__init__()
        self.max_workers = max_workers
        self.in_flight = 0
        self.peak = 0
        self.condition = threading.Condition()

    def complete(self, prompt):
        with self.condition:
            self.prompts.append(prompt)
            self.in_flight += 1
            self.peak = max(self.peak, self.in_flight)
            self.condition.notify_all()
            self.condition.wait_for(lambda: self.in_flight > self.max_workers, timeout=0.2)
            self.in_flight -= 1
        return "*0.4*"


@pytest.mark.parametrize("max_workers", [1, 2])
def test_no_more_completions_are_in_flight_than_the_client_allows(tmp_path, max_workers):
    model_run = BoundedRun(max_workers)
    questions = [{**_market_question(), "id": f"market-{i}"} for i in range(6)]

    rows = runner._forecast_market_questions(
        calls=_started_calls(tmp_path, model_run),
        market_questions=questions,
        forecast_due_date="2026-05-10",
        today_date="2026-05-06",
        variant=ZERO_SHOT_WITH_FREEZE_VALUES,
        dataset_source_names=DATASET_SOURCE_NAMES,
        raise_on_question_error=True,
    )

    assert len(rows) == 6
    assert model_run.peak == max_workers
