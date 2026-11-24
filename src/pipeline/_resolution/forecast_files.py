"""Resolve one forecast file against the resolutions of the question set it forecasts."""

import json

import pandas as pd

from ._impute import impute_missing_forecasts
from ._prepare import check_and_prepare_forecast_file, set_resolution_dates

# Fields of a current forecast file that its processed file keeps when it has them.
FORECAST_FILE_METADATA_FIELDS = [
    "model_run_key",
    "model_run_slug",
    "forecast_variant_key",
]


def process_forecast_file(
    file_data: dict,
    question_resolutions: pd.DataFrame,
    valid_resolution_dates: list[str],
    market_sources: list[str],
    dataset_sources: list[str],
) -> dict:
    """Check the file's forecasts, join them to the resolutions, and impute the missing ones.

    Args:
      file_data (dict): The forecast file, its forecasts as `df`
      question_resolutions (pd.DataFrame): The resolutions of the question set it forecasts
      valid_resolution_dates (list[str]): The resolution dates that question set asks about
      market_sources (list[str]): The names of the market sources
      dataset_sources (list[str]): The names of the dataset sources

    Returns:
      processed (dict): The processed forecast file, in the key order it is written in

    Raises:
      ValueError: The file forecasts a dataset question twice on one date.
    """
    # A forecast file the storage returns has every field the job requires.
    organization = file_data["organization"]
    model = file_data["model"]
    model_organization = file_data["model_organization"]
    question_set_filename = file_data["question_set"]
    leaderboard_eligible = file_data.get("leaderboard_eligible", True)
    forecast_due_date = question_set_filename[:10]
    df = file_data["df"]
    if "direction" not in df:
        df["direction"] = None

    df = check_and_prepare_forecast_file(
        df=df,
        forecast_due_date=forecast_due_date,
        organization=organization,
        valid_resolution_dates=valid_resolution_dates,
        market_sources=market_sources,
        dataset_sources=dataset_sources,
    )

    df = set_resolution_dates(
        df=df,
        df_question_resolutions=question_resolutions,
        market_sources=market_sources,
        dataset_sources=dataset_sources,
    )

    df = impute_missing_forecasts(
        df=df,
        organization=organization,
        model_organization=model_organization,
        model=model,
        market_sources=market_sources,
    )

    processed = {
        "organization": organization,
        "model": model,
        "model_organization": model_organization,
        "forecast_due_date": forecast_due_date,
        "question_set": question_set_filename,
        "leaderboard_eligible": leaderboard_eligible,
        "forecasts": json.loads(df.to_json(orient="records", date_format="iso")),
    }
    for field in FORECAST_FILE_METADATA_FIELDS:
        if field in file_data:
            processed[field] = file_data[field]
    return processed
