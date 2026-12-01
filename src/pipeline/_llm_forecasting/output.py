"""What one model run's forecasts are stored as: the forecast file, its name, the transcript's name."""

from collections.abc import Mapping, Sequence
from typing import Any

import pandas as pd
from pandera.typing import DataFrame

from core.constants import BENCHMARK_NAME
from core.forecast_variants import ForecastVariant
from core.protocols import BenchmarkStorage, LLMClient
from core.run_mode import RunMode
from core.types import ForecastFrame

# The prefix of every file a test run writes.
TEST_FILE_PREFIX = RunMode.TEST.output_file_prefix


def forecast_file_model_name(llm: LLMClient, variant: ForecastVariant) -> str:
    """Return the model name stored in forecast files and filenames."""
    return f"{llm.slug}-{variant.key}"


def final_filename(
    forecast_due_date: str,
    llm: LLMClient,
    variant: ForecastVariant,
    is_test: bool,
) -> str:
    """Return the final forecast filename."""
    filename = (
        f"{forecast_due_date}.{BENCHMARK_NAME}."
        f"{llm.provider}.{llm.lab}."
        f"{llm.model_run}-{variant.key}.json"
    )
    if is_test:
        return f"{TEST_FILE_PREFIX}{filename}"
    return filename


def destination_blob_name(
    forecast_due_date: str,
    llm: LLMClient,
    variant: ForecastVariant,
    is_test: bool,
) -> str:
    """Return the name of a final forecast file as the forecast sets name it."""
    return f"{forecast_due_date}/{final_filename(forecast_due_date, llm, variant, is_test)}"


def llm_call_transcript_base_filename(
    forecast_due_date: str,
    llm: LLMClient,
    is_test: bool,
) -> str:
    """Return the transcript filename stem shared by all transcript formats."""
    filename = f"{forecast_due_date}.{BENCHMARK_NAME}.{llm.provider}.{llm.lab}.{llm.model_run}"
    if is_test:
        return f"{TEST_FILE_PREFIX}{filename}"
    return filename


def llm_call_transcript_name(
    forecast_due_date: str,
    llm: LLMClient,
    is_test: bool,
) -> str:
    """Return the name of the run's transcript as the transcripts name it, by run mode."""
    run_mode = "test" if is_test else "prod"
    base_filename = llm_call_transcript_base_filename(forecast_due_date, llm, is_test)
    return f"{forecast_due_date}/{run_mode}/{base_filename}"


def forecast_file_data(
    forecast_due_date: str,
    question_set_filename: str,
    llm: LLMClient,
    variant: ForecastVariant,
    rows: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    """Return a ForecastBench LLM forecast file using the current identity schema."""
    return {
        "organization": BENCHMARK_NAME,
        "model": forecast_file_model_name(llm, variant),
        "model_organization": llm.lab,
        "model_run_key": llm.model_run,
        "model_run_slug": llm.slug,
        "forecast_variant_key": variant.key,
        "question_set": question_set_filename,
        "forecast_due_date": forecast_due_date,
        "forecasts": rows,
    }


def forecast_rows_to_records(rows: DataFrame[ForecastFrame]) -> list[dict[str, Any]]:
    """Return validated forecast rows as the records of a forecast file, a missing value as None."""
    validated_rows = ForecastFrame.validate(rows)
    object_rows = validated_rows.astype(object)
    # `pandas` takes None as `other`; the stubs' overloads of `where` leave it out.
    return object_rows.where(pd.notnull(object_rows), None).to_dict(orient="records")  # type: ignore[call-overload]


def all_stored_message(
    storage: BenchmarkStorage, benchmark: str, filenames: list[str]
) -> str | None:
    """Return a warning message only if every one of the run's final forecast files is stored.

    The files are looked up in order, and none after the first that is missing.
    """
    existing_file_messages = []
    for filename in filenames:
        if not storage.forecast_file_exists(benchmark, filename):
            return None
        existing_file_messages.append(f"Remote forecast file already exists: {filename}")

    return f"All final forecast files already exist: {'; '.join(existing_file_messages)}"
