"""The values two components share and neither owns."""

from datetime import datetime, timedelta

# The organization FRI's own forecast files name, and the model organization of its comparison
# forecasters, such as the Imputed Forecaster.
BENCHMARK_NAME = "ForecastBench"

# The model of FRI's dummy forecaster that forecasts nothing, as its stored and published files
# name it, so a new value parts it from every round already stored. Resolve imputes its missing
# market forecasts from the market value on the forecast due date; `binary` names it as the
# forecaster its difficulty adjustment takes the market question effects from.
IMPUTED_FORECASTER = "Imputed Forecaster"

# The forecasters FRI no longer runs, by organization, model organization and model. Their forecast
# files and processed files stay in the buckets as last written: resolve leaves their forecast
# files unresolved and the leaderboards leave their processed files out.
RETIRED_FORECASTERS = frozenset({(BENCHMARK_NAME, BENCHMARK_NAME, "Naive Forecaster")})

# The fields a ForecastBench LLM run's identity carries besides its organization, model and model
# organization, as the forecaster identities fill them in.
LLM_IDENTITY_COLUMNS = (
    "model_key",
    "model_run_key",
    "model_run_slug",
    "forecast_variant_key",
    "uses_freeze_values",
    "uses_tools",
)

# A market source mints no market that closes within this many days of the fetch, so a market can
# still be published. A source cannot read a benchmark's `freeze_window_days`, which it equals.
PUBLICATION_LEAD_DAYS = 10

BENCHMARK_EMAIL = "forecastbench@forecastingresearch.org"
BENCHMARK_URL = "https://www.forecastbench.org"
BENCHMARK_USER_AGENT = f"{BENCHMARK_NAME}Bot/0.0 ({BENCHMARK_URL}; {BENCHMARK_EMAIL})"

BENCHMARK_START_YEAR = 2024
BENCHMARK_START_MONTH = 5
BENCHMARK_START_DAY = 1
BENCHMARK_START_DATE = f"{BENCHMARK_START_YEAR}-{BENCHMARK_START_MONTH}-{BENCHMARK_START_DAY}"
BENCHMARK_START_DATE_DATETIME = datetime.strptime(BENCHMARK_START_DATE, "%Y-%m-%d")
BENCHMARK_START_DATE_DATETIME_DATE = BENCHMARK_START_DATE_DATETIME.date()

parsed_date = datetime.strptime(BENCHMARK_START_DATE + " 00:00", "%Y-%m-%d %H:%M")
BENCHMARK_START_DATE_EPOCHTIME = int(parsed_date.timestamp())
BENCHMARK_START_DATE_EPOCHTIME_MS = BENCHMARK_START_DATE_EPOCHTIME * 1000

QUESTION_BANK_DATA_STORAGE_START_DATETIME = BENCHMARK_START_DATE_DATETIME - timedelta(days=360)
QUESTION_BANK_DATA_STORAGE_START_DATE = QUESTION_BANK_DATA_STORAGE_START_DATETIME.date()

FORECAST_HORIZONS_IN_DAYS = [7, 30, 90, 180, 365]

QUESTION_FILE_COLUMN_DTYPE = {
    "id": str,
    "question": str,
    "background": str,
    "url": str,
    "resolved": bool,
    "forecast_horizons": object,
    "freeze_datetime_value": str,
    "freeze_datetime_value_explanation": str,
    "market_info_resolution_criteria": str,
    "market_info_open_datetime": str,
    "market_info_close_datetime": str,
    "market_info_resolution_datetime": str,
}
QUESTION_FILE_COLUMNS = list(QUESTION_FILE_COLUMN_DTYPE.keys())

RESOLUTION_FILE_COLUMN_DTYPE = {
    "id": str,
    "date": str,
}

# value is not included in dytpe because it's of type ANY
RESOLUTION_FILE_COLUMNS = list(RESOLUTION_FILE_COLUMN_DTYPE.keys()) + ["value"]

META_DATA_FILENAME = "question_metadata.jsonl"

QUESTION_CATEGORIES = [
    "Science & Tech",
    "Healthcare & Biology",
    "Economics & Business",
    "Environment & Energy",
    "Politics & Governance",
    "Arts & Recreation",
    "Security & Defense",
    "Sports",
    "Other",
]
