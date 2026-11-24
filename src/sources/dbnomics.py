"""DBnomics question source."""

from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from functools import partial
from io import StringIO
from threading import Lock
from typing import Any, ClassVar

import backoff
import numpy as np
import pandas as pd
import pandera.pandas as pa
import requests
from pandera.typing import DataFrame
from urllib3.exceptions import InvalidHeader
from urllib3.util import Retry

from _fb_types import UpdateResult
from _schemas import DbnomicsFetchFrame, QuestionFrame, ResolutionFrame
from helpers import constants, data_utils, dates

from ._dataset import DatasetSource
from .dbnomics_questions import ECB_QUESTIONS, METEOFRANCE_STATIONS

logger = logging.getLogger(__name__)

_BASE_URL = "https://api.db.nomics.world/v22/series/"
_PROVIDER_NAMES = {
    "ECB": "European Central Bank",
    "meteofrance": "Météo-France",
}

# Some dataseries with regular updates have large numbers of NA values during periods in which
# data is not being reported. _OBSERVATIONS_WITHOUT_DATA detects these quiet periods and excludes
# the series from being formed into a question during them (since it's unclear if we'll be able to
# resolve them and the freeze values become increasingly irrelevant).
_OBSERVATIONS_WITHOUT_DATA = 10

# Allow a weekly observation plus three days for publication/ingestion delays.
MAX_OBSERVATION_AGE_DAYS = 10
_ECB_MAX_ATTEMPTS = 3

_QUESTION_TEMPLATES = {
    "meteofrance": (
        "What is the probability that the daily average temperature at the French weather station "
        "at {station} will be higher on {resolution_date} than on {forecast_due_date}?"
    ),
    "ecb": (
        "What is the probability that the value of the European Central Bank time series "
        "“{question_subject}” on {resolution_date} will exceed its value on {forecast_due_date}? "
        "If no observation is available for a date (e.g., it falls on a weekend or holiday), the "
        "most recent prior observation is used for that date."
    ),
}

_VALUE_EXPLANATIONS = {
    "meteofrance": (
        "The latest value published as of the question-set freeze date for the daily average "
        "temperature at the French weather station at {station}."
    ),
    "ecb": (
        "The latest value published as of the question-set freeze date for "
        "“{question_subject}” in the European Central Bank’s “{dataset_name}” dataset."
    ),
}


def _create_meteofrance_questions(stations: list[dict]) -> list[dict]:
    """Convert station data into the question config consumed by fetch and update.

    Args:
        stations (list[dict]): MeteoFrance station entries with ``id`` and ``station``.
    """
    questions = []
    for item in stations:
        station_id = item["id"]
        station = item["station"]
        question_text = _QUESTION_TEMPLATES["meteofrance"].replace("{station}", station)
        explanation = _VALUE_EXPLANATIONS["meteofrance"].format(station=station)
        questions.append(
            {
                "id": f"meteofrance/TEMPERATURE/celsius.{station_id}.D",
                "question_text": question_text,
                "freeze_datetime_value_explanation": explanation,
                "fill_missing_dates": False,
            }
        )
    return questions


def _create_ecb_questions(series: list[dict[str, str]]) -> list[dict]:
    """Convert curated ECB series into the question config consumed by fetch and update.

    Args:
        series (list[dict[str, str]]): ECB series IDs and question metadata.
    """
    questions = []
    for item in series:
        question_text = _QUESTION_TEMPLATES["ecb"].replace(
            "{question_subject}", item["question_subject"]
        )
        explanation = _VALUE_EXPLANATIONS["ecb"].format(
            question_subject=item["question_subject"],
            dataset_name=item["dataset_name"],
        )
        questions.append(
            {
                "id": item["id"],
                "dataset_name": item["dataset_name"],
                "series_name": item["question_subject"],
                "question_text": question_text,
                "freeze_datetime_value_explanation": explanation,
                "fill_missing_dates": True,
            }
        )
    return questions


DBNOMICS_QUESTIONS = _create_meteofrance_questions(METEOFRANCE_STATIONS) + _create_ecb_questions(
    ECB_QUESTIONS
)


class _UnconfirmedEcbObservation(ValueError):
    """The ECB returned just one usable observation and the mirror supplied no history."""


class DbnomicsSource(DatasetSource):
    """DBnomics economic data source."""

    name: ClassVar[str] = "dbnomics"
    question_types: ClassVar[frozenset[str]] = frozenset(_PROVIDER_NAMES)

    def __init__(self) -> None:
        """Initialize the source and its per-update freshness warnings."""
        super().__init__()
        self.freshness_warnings: list[str] = []
        self._ecb_retry_at = 0.0
        self._ecb_retry_lock = Lock()

    # ------------------------------------------------------------------
    # Public: fetch
    # ------------------------------------------------------------------

    @pa.check_types
    def fetch(self, **kwargs: Any) -> DataFrame[DbnomicsFetchFrame]:
        """Fetch DBnomics series data from the API."""
        # Compute 'today' once and thread it to every series call so a run straddling midnight
        # uses one consistent upper bound across all of its requests.
        today = dates.get_date_today()
        logger.info("Downloading DBnomics data.")

        frames = []
        ecb_questions = []
        for row in DBNOMICS_QUESTIONS:
            if row["id"].startswith("ECB/"):
                ecb_questions.append(row)
                continue
            new_rows = self._call_endpoint(id=row["id"], today=today)
            if new_rows is not None:
                frames.append(new_rows)

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = pool.map(partial(self._fetch_ecb_question, today=today), ecb_questions)
            frames.extend(frame for frame in results if frame is not None)

        if not frames:
            raise RuntimeError("No DBnomics series returned usable observations.")

        df = pd.concat(frames, ignore_index=True)
        df["period"] = df["period"].astype(str)
        return df

    # ------------------------------------------------------------------
    # Public: update
    # ------------------------------------------------------------------

    @pa.check_types
    def update(
        self,
        dfq: DataFrame[QuestionFrame],
        dff: DataFrame[DbnomicsFetchFrame],
        *,
        saved_ecb: dict[str, pd.DataFrame] | None = None,
        only_ids: set[str] | None = None,
        **kwargs: Any,
    ) -> UpdateResult:
        """Process fetched data into updated questions and resolution files.

        Args:
            dfq (DataFrame[QuestionFrame]): Existing questions.
            dff (DataFrame[DbnomicsFetchFrame]): Freshly fetched data.
            saved_ecb (dict | None): Saved daily resolutions for ECB-only series with gaps.
            only_ids (set | None): On retry, process only series deferred from this fetch.
        """
        # Reproduce the legacy FETCH_COLUMN_DTYPE read: id/period/value are strings. Without this
        # the value column would be inferred as floats and resolution files would store JSON
        # numbers instead of the strings ("NA"/"12.3") the legacy job wrote.
        dff = dff.copy()
        dff[["id", "period", "value"]] = dff[["id", "period", "value"]].astype(str)

        yesterday = dates.get_date_yesterday()
        today = dates.get_date_today()
        self.freshness_warnings = []
        resolution_files: dict[str, pd.DataFrame] = {}

        new_series = None
        for row in DBNOMICS_QUESTIONS:
            id = row["id"].replace("/", "_")
            if only_ids is not None and id not in only_ids:
                continue
            df_series = dff[dff["id"] == id]
            if df_series.empty:
                warning = f"{row['id']}: no fetched observations"
                logger.warning(warning)
                self.freshness_warnings.append(warning)
                dfq.loc[dfq["id"] == id, "resolved"] = True
                continue

            df_series = df_series.sort_values("period")

            values = df_series[["id", "period", "value"]]
            calendar = values
            if saved_ecb and id in saved_ecb:
                bound = df_series["ecb_history_before"].dropna()
                values, calendar = self._restore_ecb_history(
                    values, saved_ecb[id], bound.loc[bound.ne("")].iloc[0], yesterday
                )
            fill_through = yesterday if row["fill_missing_dates"] else None
            resolution_files[id] = self._build_resolution_df(calendar, fill_through=fill_through)

            provider_name = df_series["provider_name"].iloc[0]
            dataset_name = df_series["dataset_name"].iloc[0]
            series_name = df_series["series_name"].iloc[0]
            question = row["question_text"]
            url = f"https://db.nomics.world/{row['id']}"
            background = (
                f"The history of {dataset_name} - {series_name} from {provider_name} is available "
                f"at {url}."
            )
            freeze_datetime_value_explanation = row["freeze_datetime_value_explanation"]
            series_values = values["value"]

            valid_periods = values.loc[series_values != "NA", "period"]
            latest = date.fromisoformat(valid_periods.iloc[-1]) if not valid_periods.empty else None
            if latest is None or (today - latest).days > MAX_OBSERVATION_AGE_DAYS:
                # Clear the stale tail, including values carried forward by earlier updates.
                resolution_df = resolution_files[id]
                if latest is None:
                    resolution_df["value"] = "N/A"
                else:
                    resolution_df.loc[resolution_df["date"] > latest.isoformat(), "value"] = "N/A"
                warning = f"{row['id']}: latest non-missing observation {latest or 'unavailable'}"
                logger.warning(warning)
                self.freshness_warnings.append(warning)
                # Curation excludes resolved rows; keep history for already-issued questions.
                dfq.loc[dfq["id"] == id, "resolved"] = True
                continue

            if (series_values.tail(_OBSERVATIONS_WITHOUT_DATA) != "NA").any():
                freeze_datetime_value = float(series_values[series_values != "NA"].iloc[-1])
                new_row = {
                    "id": id,
                    "question": question,
                    "background": background,
                    "market_info_resolution_criteria": "N/A",
                    "market_info_open_datetime": "N/A",
                    "market_info_close_datetime": "N/A",
                    "url": url,
                    "market_info_resolution_datetime": "N/A",
                    "resolved": False,
                    "forecast_horizons": constants.FORECAST_HORIZONS_IN_DAYS,
                    "freeze_datetime_value": freeze_datetime_value,
                    "freeze_datetime_value_explanation": freeze_datetime_value_explanation,
                }
                new_row = pd.DataFrame([new_row])
                if id not in dfq["id"].tolist():
                    new_series = (
                        new_row
                        if new_series is None
                        else pd.concat([new_series, new_row], ignore_index=True)
                    )
                else:
                    dfq.loc[dfq["id"] == id, "freeze_datetime_value"] = freeze_datetime_value
                    dfq.loc[dfq["id"] == id, "resolved"] = False
                    dfq.loc[dfq["id"] == id, "url"] = url
                    dfq.loc[dfq["id"] == id, "background"] = background
            else:
                dfq.loc[dfq["id"] == id, "resolved"] = True

        if new_series is not None:
            dfq = pd.concat([dfq, new_series])

        logger.info(f"Found {len(dfq):,} questions of {len(DBNOMICS_QUESTIONS):,} possible.")

        return UpdateResult(dfq=dfq, resolution_files=resolution_files)

    # ------------------------------------------------------------------
    # Public: sampling
    # ------------------------------------------------------------------

    def get_question_types(self, dfq: pd.DataFrame) -> pd.Series:
        """Return each question's DBnomics provider code, e.g. ``meteofrance``.

        Question ids are the series codes ``<provider>/<dataset>/<series>`` with ``/`` replaced
        by ``_``, so the provider is the part before the first ``_``.

        Args:
          dfq (pd.DataFrame): DBnomics questions
        """
        return dfq["id"].str.split("_", n=1).str[0]

    # ------------------------------------------------------------------
    # Private: API calls
    # ------------------------------------------------------------------

    def _fetch_ecb_question(self, row: dict, today: date) -> pd.DataFrame | None:
        """Use the publisher's full series when the mirror has no observation from yesterday."""
        try:
            mirror = self._call_endpoint(id=row["id"], today=today)
        except (AttributeError, KeyError, IndexError, TypeError, ValueError) as exc:
            logger.warning(f"Unusable DBnomics series {row['id']}: {exc}")
            mirror = None
        observed_dates: set[date] = set()
        if mirror is not None:
            mirror = mirror.fillna(
                {"dataset_name": row["dataset_name"], "series_name": row["series_name"]}
            )
            observed_dates = set(mirror.loc[mirror["value"].ne("NA"), "period"])
            if observed_dates and max(observed_dates) >= today - timedelta(days=1):
                return mirror
            row = {
                **row,
                "dataset_name": mirror["dataset_name"].iat[0],
                "series_name": mirror["series_name"].iat[0],
            }

        try:
            publisher = self._fetch_ecb_series(row, today, observed_dates)
        except (requests.RequestException, ValueError) as exc:
            logger.warning(f"ECB fallback failed for {row['id']}: {exc}")
            return None if isinstance(exc, _UnconfirmedEcbObservation) else mirror
        if publisher is not None and not observed_dates:
            # Mark this series once. Prior dates may survive only in its saved resolution file.
            first_observation = publisher.index[publisher["value"].ne("NA")][0]
            publisher.at[first_observation, "ecb_history_before"] = today.isoformat()
        return publisher if publisher is not None else mirror

    @backoff.on_exception(
        backoff.expo, (requests.RequestException, ValueError), max_tries=_ECB_MAX_ATTEMPTS
    )
    def _fetch_ecb_series(
        self, row: dict, today: date, observed_dates: set[date]
    ) -> pd.DataFrame | None:
        """Fetch one exact ECB series for ForecastBench's retained observation window."""
        _, dataset, key = row["id"].split("/")
        start = constants.QUESTION_BANK_DATA_STORAGE_START_DATE
        # A server-requested pause applies to both workers, including the next series.
        while True:
            with self._ecb_retry_lock:
                remaining = self._ecb_retry_at - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(remaining)
        response = requests.get(
            f"https://data-api.ecb.europa.eu/service/data/{dataset}/{key}",
            params={
                "startPeriod": start.isoformat(),
                "endPeriod": (today - timedelta(days=1)).isoformat(),
                "format": "csvdata",
                "detail": "dataonly",
            },
            timeout=(3, 10),
        )
        if response.status_code >= 400 and (retry_after := response.headers.get("Retry-After")):
            try:
                delay = Retry().parse_retry_after(retry_after)
            except InvalidHeader:
                logger.warning(f"Ignoring invalid ECB Retry-After header: {retry_after!r}")
            else:
                with self._ecb_retry_lock:
                    self._ecb_retry_at = max(self._ecb_retry_at, time.monotonic() + delay)
        if 400 <= response.status_code < 500 and response.status_code not in (408, 429):
            logger.info(f"No ECB data for {row['id']} (HTTP {response.status_code})")
            return None
        response.raise_for_status()
        data = pd.read_csv(
            StringIO(response.text), usecols=["KEY", "TIME_PERIOD", "OBS_VALUE"], dtype=str
        )
        data = data.loc[data["KEY"] == f"{dataset}.{key}"].copy()
        data["period"] = pd.to_datetime(data["TIME_PERIOD"], format="%Y-%m-%d").dt.date
        data = data.loc[data["period"].between(start, today, inclusive="left")]
        if data["period"].duplicated().any():
            raise ValueError("duplicate observation dates")
        # Match DBnomics' ECB converter, which parses the source string with float().
        values = data["OBS_VALUE"].map(float)
        publisher_dates = set(data.loc[values.notna(), "period"])
        if not publisher_dates:
            raise ValueError("no usable observations for the requested ECB series and date range")
        if np.isinf(values).any():
            raise ValueError("non-finite ECB observation")
        if not observed_dates and len(publisher_dates) == 1:
            raise _UnconfirmedEcbObservation(
                "only one ECB observation and no usable DBnomics history"
            )
        if missing := observed_dates - publisher_dates:
            raise ValueError(f"ECB response lacks values for {len(missing)} DBnomics dates")
        return pd.DataFrame(
            {
                "id": row["id"].replace("/", "_"),
                "period": data["period"],
                "value": values.astype(object).where(values.notna(), "NA"),
                "provider_name": _PROVIDER_NAMES["ECB"],
                "dataset_name": row["dataset_name"],
                "series_name": row["series_name"],
            }
        )

    @backoff.on_exception(
        backoff.expo,
        requests.exceptions.RequestException,
        max_time=300,
        on_backoff=data_utils.print_error_info_handler,
    )
    def _call_endpoint(self, id: str, today: date) -> pd.DataFrame | None:
        """Fetch a single DBnomics series and return its observation rows (or None if empty).

        Args:
            id (str): DBnomics series ID (with ``/`` separators).
            today (date): Exclusive upper bound for observation periods.
        """
        logger.info(f"Calling DBnomics for series {id}")
        endpoint = _BASE_URL + id
        # metadata=0 omits large provider and dataset metadata objects that would otherwise bloat
        # every response; the series document still contains the compact labels used below.
        params = {"observations": 1, "metadata": 0}
        is_ecb = id.startswith("ECB/")
        try:
            response = requests.get(url=endpoint, params=params, timeout=(10, 60))
            response.raise_for_status()
            data = response.json()
        except requests.RequestException as exc:
            if is_ecb:
                logger.warning(f"DBnomics request failed for {id}, trying the ECB: {exc}")
                return None
            if isinstance(exc, requests.HTTPError):
                logger.error("Request to DBnomics API endpoint failed.")
            raise
        docs = data.get("series", {}).get("docs", [{}])[0]
        if is_ecb:
            _, dataset, key = id.split("/")
            if (
                docs.get("provider_code") != "ECB"
                or docs.get("dataset_code", dataset) != dataset
                or docs.get("series_code", key) != key
                or not isinstance(docs.get("period"), list)
                or not isinstance(docs.get("value"), list)
            ):
                return None
        id_safe = id.replace("/", "_")
        df = pd.DataFrame(
            {
                "id": id_safe,
                "period": docs.get("period"),
                "value": docs.get("value"),
                "provider_name": _PROVIDER_NAMES[docs.get("provider_code")],
                "dataset_name": docs.get("dataset_name"),
                "series_name": docs.get("series_name"),
            }
        )
        df["period"] = pd.to_datetime(df["period"]).dt.date
        if is_ecb:
            numeric = pd.to_numeric(df["value"], errors="coerce")
            df["value"] = df["value"].where(np.isfinite(numeric), "NA")
        # Filter to record start date and beyond.
        df = df[
            (df["period"] >= constants.QUESTION_BANK_DATA_STORAGE_START_DATE)
            & (df["period"] < today)
        ].reset_index(drop=True)
        if is_ecb and df["period"].duplicated().any():
            raise ValueError("duplicate DBnomics observation dates")
        return df if not df.empty else None

    # ------------------------------------------------------------------
    # Private: resolution dataframe building
    # ------------------------------------------------------------------

    @staticmethod
    def _restore_ecb_history(
        observations: pd.DataFrame, saved: pd.DataFrame, raw_before: str, yesterday: date
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Recover observation dates and retain settled daily values from before raw coverage."""
        saved = saved.rename(columns={"date": "period"}).sort_values("period")
        saved = saved.loc[
            saved["period"].between(
                constants.QUESTION_BANK_DATA_STORAGE_START_DATE.isoformat(), yesterday.isoformat()
            )
        ]
        reported = observations.loc[observations["value"].ne("NA"), "period"]
        numeric = saved["value"].replace("N/A", np.nan).astype(float)
        # A change proves an observation occurred. Equal daily values can be weekend carries.
        changed = numeric.notna() & numeric.ne(numeric.shift())
        missing = ~saved["period"].isin(reported)
        restored = pd.concat([saved.loc[missing & changed], observations])
        restored = restored.drop_duplicates("period").sort_values("period")
        # Beyond the last evidenced observation, only the normal freshness rule can extend a value.
        # Within legacy history, equal observations and carries can be indistinguishable.
        settled = saved.loc[missing & saved["period"].lt(raw_before)]
        settled = settled.loc[settled["value"].ne("N/A") | settled["period"].lt(reported.min())]
        settled = settled.replace({"value": {"N/A": "NA"}})
        calendar = pd.concat([settled, restored]).drop_duplicates("period").sort_values("period")
        return restored, calendar

    @staticmethod
    def _build_resolution_df(
        df: pd.DataFrame, fill_through: date | None = None
    ) -> DataFrame[ResolutionFrame]:
        """Build a resolution DataFrame ([id, date, value]) for a single series.

        Args:
            df (pd.DataFrame): Fetched rows for this series.
            fill_through (date | None): If set, carry observations forward through this date.
        """
        df = df[["id", "period", "value"]].rename(columns={"period": "date"})
        if fill_through is not None:
            df["date"] = pd.to_datetime(df["date"])
            # Match other dataset sources by treating the provider's missing-value sentinel as
            # missing before expanding to calendar dates and carrying the latest value forward.
            df["value"] = df["value"].replace("NA", pd.NA)
            dates_to_fill = pd.date_range(df["date"].min(), fill_through, freq="D")
            df = df.set_index("date").reindex(dates_to_fill).ffill()
            df["value"] = df["value"].fillna("NA")
            df.index.name = "date"
            df = df.reset_index()
            df["date"] = df["date"].dt.strftime("%Y-%m-%d")
        df = df.astype(dtype=constants.RESOLUTION_FILE_COLUMN_DTYPE)
        df["value"] = df["value"].replace("NA", "N/A")
        return df
