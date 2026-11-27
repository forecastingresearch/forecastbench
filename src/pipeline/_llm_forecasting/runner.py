"""Forecast a question set with one model run: render each prompt, complete it, parse the answer."""

import logging
from collections.abc import Callable, Collection, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Lock
from typing import Any, Final, cast

import pandas as pd
from pandera.typing import DataFrame

from core.forecast_variants import ZERO_SHOT_WITH_FREEZE_VALUES, ForecastVariant
from core.protocols import BenchmarkStorage, LLMClient
from core.types import ForecastFrame

from . import parsing, prompts
from .model_run_transcripts import TranscriptRecordingModelRun
from .question_set import PublishedQuestionSet, split_questions

logger = logging.getLogger(__name__)

DATASET_PROMPTS_BY_VARIANT: Final[dict[ForecastVariant, str]] = {
    ZERO_SHOT_WITH_FREEZE_VALUES: prompts.ZERO_SHOT_DATASET_PROMPT,
}
MARKET_PROMPTS_BY_VARIANT: Final[dict[ForecastVariant, str]] = {
    ZERO_SHOT_WITH_FREEZE_VALUES: prompts.ZERO_SHOT_MARKET_WITH_FREEZE_VALUE_PROMPT,
}


type QuestionForecastFn = Callable[[dict[str, Any]], list[dict[str, Any]]]


@dataclass(frozen=True)
class ForecastResult:
    """Validated forecast rows for one output variant."""

    variant: ForecastVariant
    rows: DataFrame[ForecastFrame]


@dataclass(frozen=True)
class ModelRunCalls:
    """What one model run's questions are forecast with, and where each call is recorded."""

    llm: LLMClient  # the run's model
    extraction_llm: LLMClient  # reads the probabilities out of an answer that does not parse
    storage: BenchmarkStorage  # keeps the transcript
    benchmark: str  # the benchmark's name
    transcript: str  # the transcript's name

    def recording(
        self,
        role: str,
        question: dict[str, Any],
        variant: ForecastVariant,
        expected_forecasts: int,
    ) -> TranscriptRecordingModelRun:
        """Return the client of the role, its completions recorded in the transcript."""
        return TranscriptRecordingModelRun(
            llm=self.llm if role == "forecast" else self.extraction_llm,
            storage=self.storage,
            benchmark=self.benchmark,
            transcript=self.transcript,
            question=question,
            variant=variant,
            role=role,
            expected_forecasts=expected_forecasts,
        )


def _formatted_question(
    question: dict[str, Any],
    forecast_due_date: str,
    dataset_source_names: Collection[str],
) -> str:
    # Only format dataset questions here, as market questions don't need extra formatting as they
    # come directly from the market source.
    if question["source"] not in dataset_source_names:
        return question["question"]

    return question["question"].format(
        forecast_due_date=forecast_due_date,
        resolution_date="each of the resolution dates provided below",
    )


def _background(question: dict[str, Any]) -> str:
    background = question["background"]
    if question["market_info_resolution_criteria"] != "N/A":
        background += "\n" + question["market_info_resolution_criteria"]
    return background


def _prompt_params(
    question: dict[str, Any],
    forecast_due_date: str,
    today_date: str,
    variant: ForecastVariant,
    dataset_source_names: Collection[str],
) -> dict[str, Any]:
    params = {
        "question": _formatted_question(
            question=question,
            forecast_due_date=forecast_due_date,
            dataset_source_names=dataset_source_names,
        ),
        "background": _background(question=question),
        "resolution_criteria": question["resolution_criteria"],
        "today_date": today_date,
    }

    if question["source"] in dataset_source_names:
        params.update(
            {
                "freeze_datetime": question["freeze_datetime"],
                "freeze_datetime_value": question["freeze_datetime_value"],
                "freeze_datetime_value_explanation": question["freeze_datetime_value_explanation"],
                "list_of_resolution_dates": question["resolution_dates"],
            }
        )
        return params

    params["resolution_date"] = question["market_info_close_datetime"]
    if variant.market_prompt_uses_freeze_values:
        params.update(
            {
                "freeze_datetime": question["freeze_datetime"],
                "freeze_datetime_value": question["freeze_datetime_value"],
            }
        )
    return params


def _prompt_template(
    question: dict[str, Any],
    variant: ForecastVariant,
    dataset_source_names: Collection[str],
) -> str:
    prompt_templates = (
        DATASET_PROMPTS_BY_VARIANT
        if question["source"] in dataset_source_names
        else MARKET_PROMPTS_BY_VARIANT
    )
    try:
        return prompt_templates[variant]
    except KeyError as exc:
        question_type = "dataset" if question["source"] in dataset_source_names else "market"
        raise KeyError(f"No {question_type} prompt template for {variant.key}") from exc


def render_prompt(
    question: dict[str, Any],
    forecast_due_date: str,
    today_date: str,
    variant: ForecastVariant,
    dataset_source_names: Collection[str],
) -> str:
    """Render the prompt for a question and variant.

    Args:
      question (dict[str, Any]): The question, as published
      forecast_due_date (str): The question set's forecast due date
      today_date (str): The date the prompt gives as today
      variant (ForecastVariant): The forecast variant, which picks the prompt
      dataset_source_names (Collection[str]): The names of the dataset sources
    """
    prompt_template = _prompt_template(
        question=question,
        variant=variant,
        dataset_source_names=dataset_source_names,
    )
    params = _prompt_params(
        question=question,
        forecast_due_date=forecast_due_date,
        today_date=today_date,
        variant=variant,
        dataset_source_names=dataset_source_names,
    )

    return prompts.render_template(
        template=prompt_template,
        params=params,
    )


def _handle_question_error(
    question: dict[str, Any],
    raise_on_question_error: bool,
    response: str | None = None,
) -> None:
    """Raise or log an exception from an individual question forecast."""
    question_id = question.get("id")
    if response is None:
        logger.exception(f"Skipping LLM forecast question after error: {question_id}")
    else:
        response_for_log = response if response.strip() else repr(response)
        logger.exception(
            f"Skipping LLM forecast question after error: {question_id}\n"
            f"LLM response before error for {question_id}:\n{response_for_log}"
        )
    if raise_on_question_error:
        raise


def _max_workers_for_questions(llm: LLMClient, question_count: int) -> int:
    """Return the bounded question-level worker count for one model run."""
    return max(1, min(question_count, llm.max_workers))


def _forecast_questions(
    llm: LLMClient,
    questions_to_forecast: list[dict[str, Any]],
    forecast_question: QuestionForecastFn,
    progress_label: str,
) -> DataFrame[ForecastFrame] | None:
    """Forecast questions concurrently while preserving input question order."""
    total_questions = len(questions_to_forecast)
    logger.info(f"LLM forecast phase {progress_label} starting: {total_questions} question(s).")
    completed_questions = 0
    progress_lock = Lock()

    def forecast_question_with_progress(question: dict[str, Any]) -> list[dict[str, Any]]:
        nonlocal completed_questions
        try:
            return forecast_question(question)
        finally:
            with progress_lock:
                completed_questions += 1
                logger.info(
                    f"LLM forecast progress phase={progress_label} "
                    f"completed={completed_questions}/{total_questions} "
                    f"question_id={question.get('id')}"
                )

    max_workers = _max_workers_for_questions(
        llm=llm,
        question_count=total_questions,
    )
    if max_workers == 1:
        question_rows = [
            forecast_question_with_progress(question) for question in questions_to_forecast
        ]
    else:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            question_rows = list(
                executor.map(forecast_question_with_progress, questions_to_forecast)
            )
    return _validated_forecast_frame_from_rows(rows=[row for rows in question_rows for row in rows])


def _forecast_dataset_questions(
    calls: ModelRunCalls,
    dataset_questions: list[dict[str, Any]],
    forecast_due_date: str,
    today_date: str,
    variant: ForecastVariant,
    dataset_source_names: Collection[str],
    raise_on_question_error: bool = False,
) -> DataFrame[ForecastFrame] | None:
    """Forecast dataset questions once and return one row per resolution date."""

    def forecast_question(question: dict[str, Any]) -> list[dict[str, Any]]:
        question_id = question["id"]
        source = question["source"]
        resolution_dates = question["resolution_dates"]
        expected_forecasts = len(resolution_dates)
        response = None
        try:
            prompt = render_prompt(
                question=question,
                forecast_due_date=forecast_due_date,
                today_date=today_date,
                variant=variant,
                dataset_source_names=dataset_source_names,
            )
            response = calls.recording(
                "forecast", question, variant, expected_forecasts
            ).get_response(prompt)
            forecasts = parsing.parse_dataset_forecast(
                response=response,
                question=question,
                forecast_extraction_model=calls.recording(
                    "extract", question, variant, expected_forecasts
                ),
            )
            if len(forecasts) != len(resolution_dates):
                raise ValueError(
                    f"Expected {len(resolution_dates)} dataset forecasts for "
                    f"{question_id}, got {len(forecasts)}"
                )
        except Exception:
            _handle_question_error(
                question=question,
                raise_on_question_error=raise_on_question_error,
                response=response,
            )
            return []
        return [
            {
                "id": question_id,
                "source": source,
                "forecast": forecast,
                "resolution_date": resolution_date,
                "reasoning": "",
            }
            for forecast, resolution_date in zip(forecasts, resolution_dates)
        ]

    return _forecast_questions(
        llm=calls.llm,
        questions_to_forecast=dataset_questions,
        forecast_question=forecast_question,
        progress_label="dataset",
    )


def _forecast_market_questions(
    calls: ModelRunCalls,
    market_questions: list[dict[str, Any]],
    forecast_due_date: str,
    today_date: str,
    variant: ForecastVariant,
    dataset_source_names: Collection[str],
    raise_on_question_error: bool = False,
) -> DataFrame[ForecastFrame] | None:
    """Forecast market questions for one variant."""

    def forecast_question(question: dict[str, Any]) -> list[dict[str, Any]]:
        question_id = question["id"]
        source = question["source"]
        expected_forecasts = 1
        response = None
        try:
            prompt = render_prompt(
                question=question,
                forecast_due_date=forecast_due_date,
                today_date=today_date,
                variant=variant,
                dataset_source_names=dataset_source_names,
            )
            response = calls.recording(
                "forecast", question, variant, expected_forecasts
            ).get_response(prompt)
            forecast = parsing.parse_market_forecast(
                response=response,
                forecast_extraction_model=calls.recording(
                    "extract", question, variant, expected_forecasts
                ),
            )
        except Exception:
            _handle_question_error(
                question=question,
                raise_on_question_error=raise_on_question_error,
                response=response,
            )
            return []
        return [
            {
                "id": question_id,
                "source": source,
                "forecast": forecast,
                "resolution_date": None,
                "reasoning": "",
            }
        ]

    return _forecast_questions(
        llm=calls.llm,
        questions_to_forecast=market_questions,
        forecast_question=forecast_question,
        progress_label=variant.key,
    )


def _validated_forecast_frame_from_rows(
    rows: Sequence[dict[str, Any]],
) -> DataFrame[ForecastFrame] | None:
    if not rows:
        return None
    frame = pd.DataFrame(rows, columns=list(ForecastFrame.to_schema().columns))
    return ForecastFrame.validate(frame)


def _sorted_forecast_rows(rows: DataFrame[ForecastFrame]) -> DataFrame[ForecastFrame]:
    sorted_frame = (
        rows.assign(_resolution_date_sort=rows["resolution_date"].fillna(""))
        .sort_values(
            by=["source", "id", "_resolution_date_sort"],
            kind="mergesort",
        )
        .drop(columns=["_resolution_date_sort"])
        .reset_index(drop=True)
    )
    return sorted_frame


def _expected_dataset_forecast_count(dataset_questions: list[dict[str, Any]]) -> int:
    """Return the total dataset forecast rows expected across all horizons."""
    return sum(len(question["resolution_dates"]) for question in dataset_questions)


def _forecast_summary_label(label: str) -> str:
    """Return the compact human-readable label used in final runner logs."""
    return label.replace("-", " ")


def _log_forecast_success_counts(
    variants: Sequence[ForecastVariant],
    market_success_counts: dict[ForecastVariant, int],
    market_expected_count: int,
    dataset_success_count: int,
    dataset_expected_count: int,
) -> None:
    """Log final successful forecast counts by market variant and dataset rows."""
    for variant in variants:
        summary_label = _forecast_summary_label(label=variant.key)
        logger.info(
            f"LLM forecast success {summary_label}: "
            f"{market_success_counts[variant]}/{market_expected_count}"
        )

    logger.info(f"LLM forecast success dataset: {dataset_success_count}/{dataset_expected_count}")


def iter_model_forecasts(
    calls: ModelRunCalls,
    question_set: PublishedQuestionSet,
    variants: Sequence[ForecastVariant],
    today_date: str,
    dataset_source_names: Collection[str],
    market_source_names: Collection[str],
    raise_on_question_error: bool = False,
) -> Iterator[ForecastResult]:
    """Forecast the question set with one model run and yield its rows, variant by variant.

    The transcript is started empty once the questions are split, and every call is recorded in it.

    Args:
      calls (ModelRunCalls): The clients the questions are forecast with, and the transcript
      question_set (PublishedQuestionSet): The question set, as published
      variants (Sequence[ForecastVariant]): The variants to forecast with, in order
      today_date (str): The date the prompts give as today
      dataset_source_names (Collection[str]): The names of the dataset sources
      market_source_names (Collection[str]): The names of the market sources
      raise_on_question_error (bool): Raise a question's error instead of skipping the question

    Raises:
      ValueError: A question's source is neither a dataset nor a market source.
      RuntimeError: A variant has no dataset forecast or no market forecast.
    """
    dataset_questions, market_questions = split_questions(
        question_set.questions, dataset_source_names, market_source_names
    )
    dataset_expected_count = _expected_dataset_forecast_count(dataset_questions=dataset_questions)
    market_expected_count = len(market_questions)
    market_success_counts = {}
    dataset_success_count = 0
    local_filename = calls.storage.write_empty_llm_call_transcript(
        calls.benchmark, calls.transcript
    )
    logger.info(f"Writing LLM call transcript to {local_filename}.")

    for variant in variants:
        dataset_rows = _forecast_dataset_questions(
            calls=calls,
            dataset_questions=dataset_questions,
            forecast_due_date=question_set.forecast_due_date,
            today_date=today_date,
            variant=variant,
            dataset_source_names=dataset_source_names,
            raise_on_question_error=raise_on_question_error,
        )
        if dataset_rows is None or dataset_rows.empty:
            raise RuntimeError("No dataset forecasts were produced.")
        dataset_success_count = len(dataset_rows)

        market_rows = _forecast_market_questions(
            calls=calls,
            market_questions=market_questions,
            forecast_due_date=question_set.forecast_due_date,
            today_date=today_date,
            variant=variant,
            dataset_source_names=dataset_source_names,
            raise_on_question_error=raise_on_question_error,
        )
        if market_rows is None or market_rows.empty:
            raise RuntimeError(f"No market forecasts were produced for variant {variant.key}.")
        market_success_counts[variant] = len(market_rows)
        # Both parts are `ForecastFrame` rows; the stubs drop the schema type through `pd.concat`.
        rows = _sorted_forecast_rows(
            rows=cast(
                DataFrame[ForecastFrame],
                pd.concat([dataset_rows, market_rows], ignore_index=True),
            )
        )
        forecast_result = ForecastResult(variant=variant, rows=rows)
        logger.info(
            f"Generated LLM forecasts variant={variant.key} rows={len(forecast_result.rows)}"
        )
        yield forecast_result

    _log_forecast_success_counts(
        variants=variants,
        market_success_counts=market_success_counts,
        market_expected_count=market_expected_count,
        dataset_success_count=dataset_success_count,
        dataset_expected_count=dataset_expected_count,
    )
