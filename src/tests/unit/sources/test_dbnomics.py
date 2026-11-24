"""Tests for DbnomicsSource: fetch and update logic."""

import json
from collections import Counter
from datetime import UTC, date, datetime
from unittest.mock import Mock, patch

import pandas as pd
import pytest
import requests

from helpers import constants
from helpers import dbnomics as dbnomics_helper
from sources.dbnomics import DBNOMICS_QUESTIONS, DbnomicsSource
from tests.factories import (
    make_dbnomics_api_response,
    make_dbnomics_fetch_df,
    make_forecast_df,
    make_question_df,
)

# A small stand-in for DBNOMICS_QUESTIONS so update tests don't need every series present.
_TEST_QUESTIONS = [
    {
        "id": "meteofrance/TEMPERATURE/celsius.07005.D",
        "question_text": (
            "What is the probability that the daily average temperature at the French weather "
            "station at Abbeville will be higher on {resolution_date} than on {forecast_due_date}?"
        ),
        "freeze_datetime_value_explanation": (
            "The latest value published as of the question-set freeze date for the daily average "
            "temperature at the French weather station at Abbeville."
        ),
        "fill_missing_dates": False,
    }
]
_RAW_ID = "meteofrance/TEMPERATURE/celsius.07005.D"
_SAFE_ID = "meteofrance_TEMPERATURE_celsius.07005.D"
_ECB_ID = "ECB/CISS/D.U2.Z0Z.4F.EC.SS_FXN.CON"
_ECB_KEY = _ECB_ID.removeprefix("ECB/").replace("/", ".")
_ECB_QUESTION = next(row for row in DBNOMICS_QUESTIONS if row["id"] == _ECB_ID)


def _empty_dfq():
    """Return an empty question bank with the canonical columns (so dfq['id'] exists)."""
    return pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS)


# ---------------------------------------------------------------------------
# Backwards-compat shim
# ---------------------------------------------------------------------------


class TestHelperShim:
    """The helpers/dbnomics.py shim still exposes identity for question_curation."""

    def test_exposes_intro_and_criteria(self):
        assert isinstance(dbnomics_helper.SOURCE_INTRO, str) and dbnomics_helper.SOURCE_INTRO
        assert (
            isinstance(dbnomics_helper.RESOLUTION_CRITERIA, str)
            and dbnomics_helper.RESOLUTION_CRITERIA
        )


# ---------------------------------------------------------------------------
# Curated series configuration
# ---------------------------------------------------------------------------


class TestSeriesConfiguration:
    """The production configuration includes every curated ECB series and MétéoFrance."""

    def test_all_curated_series_are_present_once(self):
        ecb_questions = [row for row in DBNOMICS_QUESTIONS if row["id"].startswith("ECB/")]

        assert len(ecb_questions) == 458
        assert len({row["id"] for row in ecb_questions}) == 458
        assert Counter(row["id"].split("/")[1] for row in ecb_questions) == {
            "CISS": 32,
            "EST": 13,
            "EXR": 200,
            "FM": 6,
            "ILM": 7,
            "YC": 200,
        }
        assert all(row["fill_missing_dates"] for row in ecb_questions)
        assert len(DBNOMICS_QUESTIONS) == 458 + 53

    def test_ecb_question_states_the_latest_available_value_policy(self):
        row = next(row for row in DBNOMICS_QUESTIONS if row["id"] == "ECB/EXR/D.USD.EUR.SP00.A")

        assert row["question_text"] == (
            "What is the probability that the value of the European Central Bank time series "
            "“US dollar per euro spot exchange rate” on {resolution_date} will exceed its value "
            "on {forecast_due_date}? If no observation is available for a date (e.g., it falls on "
            "a weekend or holiday), the most recent prior observation is used for that date."
        )
        assert row["freeze_datetime_value_explanation"] == (
            "The latest value published as of the question-set freeze date for “US dollar "
            "per euro spot exchange rate” in the European Central Bank’s “Exchange Rates” dataset."
        )


# ---------------------------------------------------------------------------
# _call_endpoint
# ---------------------------------------------------------------------------


class TestCallEndpoint:
    """Single-series API call: id safe-ification + date-window filtering."""

    def test_safe_ids_and_window_filter(self, dbnomics_source):
        today = date(2026, 1, 15)
        resp = Mock()
        resp.ok = True
        resp.json.return_value = make_dbnomics_api_response(
            [
                ("2025-01-01", 5.0),  # in window -> keep
                ("2026-01-14", 7.0),  # yesterday -> keep
                ("2026-01-15", 9.0),  # today -> dropped (period < today)
                ("2026-01-20", 9.0),  # future -> dropped
            ]
        )
        with patch("sources.dbnomics.requests.get", return_value=resp):
            df = dbnomics_source._call_endpoint(id=_RAW_ID, today=today)

        assert df["id"].unique().tolist() == [_SAFE_ID]
        assert set(df["period"]) == {date(2025, 1, 1), date(2026, 1, 14)}

    def test_omits_repeated_metadata_and_keeps_provider_names(self, dbnomics_source):
        provider_names = {
            "ECB": "European Central Bank",
            "meteofrance": "Météo-France",
        }
        for provider_code, provider_name in provider_names.items():
            resp = Mock()
            resp.ok = True
            resp.json.return_value = make_dbnomics_api_response(
                [("2026-01-14", 7.0)], provider_code=provider_code
            )

            with patch("sources.dbnomics.requests.get", return_value=resp) as mocked:
                df = dbnomics_source._call_endpoint(id=_RAW_ID, today=date(2026, 1, 15))

            assert mocked.call_args.kwargs["params"] == {
                "observations": 1,
                "metadata": 0,
            }
            assert "Authorization" not in mocked.call_args.kwargs.get("headers", {})
            assert mocked.call_args.kwargs["timeout"] == (10, 60)
            assert df["provider_name"].unique().tolist() == [provider_name]

    def test_returns_none_when_window_empty(self, dbnomics_source):
        today = date(2026, 1, 15)
        resp = Mock()
        resp.ok = True
        resp.json.return_value = make_dbnomics_api_response([("2026-01-20", 9.0)])
        with patch("sources.dbnomics.requests.get", return_value=resp):
            df = dbnomics_source._call_endpoint(id=_RAW_ID, today=today)

        assert df is None


# ---------------------------------------------------------------------------
# fetch
# ---------------------------------------------------------------------------


class TestFetch:
    """fetch() threads a single 'today' and concatenates per-series frames."""

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_concatenates_and_casts_period_to_str(self, dbnomics_source, freeze_today):
        freeze_today(date(2026, 1, 15))
        fake = pd.DataFrame(
            {
                "id": _SAFE_ID,
                "period": [date(2026, 1, 13), date(2026, 1, 14)],
                "value": [5.0, 6.0],
                "provider_name": "MeteoFrance",
                "dataset_name": "Temperature",
                "series_name": "Abbeville",
            }
        )
        with patch.object(DbnomicsSource, "_call_endpoint", return_value=fake) as mocked:
            dff = dbnomics_source.fetch()

        # today computed once on the surface and threaded down.
        assert mocked.call_args.kwargs["today"] == date(2026, 1, 15)
        assert dff["period"].tolist() == ["2026-01-13", "2026-01-14"]
        assert dff["id"].tolist() == [_SAFE_ID, _SAFE_ID]

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{"id": "series/one"}, {"id": "series/empty"}, {"id": "series/two"}],
    )
    def test_returns_rows_from_nonempty_series_in_source_order(self, dbnomics_source, freeze_today):
        """Skip empty endpoint results without changing source order."""
        freeze_today(date(2026, 1, 15))
        first = make_dbnomics_fetch_df(
            [{"id": "series_one", "period": date(2026, 1, 13), "value": 5.0}]
        )
        second = make_dbnomics_fetch_df(
            [{"id": "series_two", "period": date(2026, 1, 14), "value": 6.0}]
        )

        with patch.object(DbnomicsSource, "_call_endpoint", side_effect=[first, None, second]):
            dff = dbnomics_source.fetch()

        assert dff["id"].tolist() == ["series_one", "series_two"]
        assert dff["period"].tolist() == ["2026-01-13", "2026-01-14"]

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{"id": "series/one"}, {"id": "series/two"}],
    )
    def test_raises_clear_error_when_all_series_are_empty(self, dbnomics_source, freeze_today):
        """Fail the fetch rather than producing an empty output file."""
        freeze_today(date(2026, 1, 15))

        with patch.object(DbnomicsSource, "_call_endpoint", return_value=None):
            with pytest.raises(
                RuntimeError, match="No DBnomics series returned usable observations"
            ):
                dbnomics_source.fetch()


# ---------------------------------------------------------------------------
# ECB fallback
# ---------------------------------------------------------------------------


@patch("sources.dbnomics.DBNOMICS_QUESTIONS", [_ECB_QUESTION])
class TestEcbFallback:
    def test_yesterdays_zero_is_a_fresh_observation(self, dbnomics_source, freeze_today):
        freeze_today(date(2026, 11, 24))
        mirror = Mock(json=lambda: make_dbnomics_api_response([("2026-11-23", 0)], "ECB"))
        with patch("sources.dbnomics.requests.get", side_effect=[mirror]):
            fetched = dbnomics_source.fetch()
        assert fetched.set_index("period")["value"].to_dict() == {"2026-11-23": 0}

    @pytest.mark.parametrize("mirror_state", ["two days old", "all missing", "empty", "timeout"])
    def test_publisher_replaces_the_full_series(self, dbnomics_source, freeze_today, mirror_state):
        freeze_today(date(2026, 11, 24))
        mirror_rows = {
            "two days old": [("2026-11-21", 1), ("2026-11-22", 2), ("2026-11-23", "NA")],
            "all missing": [("2026-11-23", "NA")],
        }
        published = {"2026-10-22": 4.5, "2026-11-21": 1.5, "2026-11-22": 2.5, "2026-11-23": 0.0}

        def get(url, params, **kwargs):
            if url.endswith(_ECB_ID):
                if mirror_state == "timeout":
                    raise requests.Timeout()
                if mirror_state == "empty":
                    return Mock(json=lambda: {"series": {"docs": []}})
                return Mock(
                    json=lambda: make_dbnomics_api_response(
                        mirror_rows[mirror_state],
                        "ECB",
                        "Mirror dataset",
                        "Full mirror series name",
                    )
                )
            assert url.endswith("/CISS/" + _ECB_ID.split("/")[-1])
            rows = [
                f"{_ECB_KEY},{day},{value}"
                for day, value in published.items()
                if params["startPeriod"] <= day <= params["endPeriod"]
            ]
            return Mock(status_code=200, text="KEY,TIME_PERIOD,OBS_VALUE\n" + "\n".join(rows))

        with patch("sources.dbnomics.requests.get", side_effect=get):
            fetched = dbnomics_source.fetch()
        safe_id = _ECB_ID.replace("/", "_")
        assert set(fetched["id"]) == {safe_id}
        assert fetched.set_index("period")["value"].to_dict() == published
        result = dbnomics_source.update(_empty_dfq(), fetched)
        assert result.dfq["id"].tolist() == [safe_id]
        assert float(result.dfq.iloc[0]["freeze_datetime_value"]) == 0.0
        if mirror_state in mirror_rows:
            assert "Mirror dataset - Full mirror series name" in result.dfq.iloc[0]["background"]
        history = result.resolution_files[safe_id].set_index("date")["value"]
        assert float(history.at["2026-11-22"]) == 2.5

    @pytest.mark.parametrize("key,day", [(_ECB_KEY, "2026-11-18"), ("CISS.other", "2026-11-23")])
    def test_publisher_must_supply_the_requested_series_and_not_regress(
        self, dbnomics_source, freeze_today, key, day
    ):
        freeze_today(date(2026, 11, 24))
        mirror = Mock(json=lambda: make_dbnomics_api_response([("2026-11-22", 2.0)], "ECB"))
        publisher = Mock(status_code=200, text=f"KEY,TIME_PERIOD,OBS_VALUE\n{key},{day},30")
        with (
            patch(
                "sources.dbnomics.requests.get",
                side_effect=[mirror, publisher, publisher, publisher],
            ),
            patch("time.sleep"),
        ):
            fetched = dbnomics_source.fetch()
        assert fetched.set_index("period")["value"].to_dict() == {"2026-11-22": 2.0}

    @pytest.mark.parametrize(
        "unusable",
        [
            None,
            (204, ""),
            (200, "KEY,TIME_PERIOD,OBS_VALUE\n"),
            (200, "KEY,TIME_PERIOD,OBS_VALUE\nCISS.other,2026-11-23,7"),
            (200, f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-24,7"),
            (200, f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-23,"),
        ],
        ids=[
            "partial-history",
            "empty",
            "header-only",
            "wrong-series",
            "outside-window",
            "missing-value",
        ],
    )
    @pytest.mark.parametrize("recovers", [True, False])
    def test_unusable_ecb_response_retries_without_losing_known_values(
        self, dbnomics_source, freeze_today, recovers, unusable
    ):
        freeze_today(date(2026, 11, 24))
        history = {"2026-11-19": 0.0, "2026-11-20": 2.0}
        mirror = Mock(json=lambda: make_dbnomics_api_response(list(history.items()), "ECB"))
        header = "KEY,TIME_PERIOD,OBS_VALUE\n"
        newest = f"{_ECB_KEY},2026-11-23,3.5\n"
        partial = Mock(status_code=200, text=header + newest)
        # The second response spans the whole window but still omits an observation.
        with_gap = Mock(status_code=200, text=header + f"{_ECB_KEY},2026-11-19,0\n" + newest)
        complete = Mock(status_code=200, text=with_gap.text + f"{_ECB_KEY},2026-11-20,2.5\n")
        if unusable is not None:
            status, body = unusable
            partial = with_gap = Mock(status_code=status, text=body)
        with (
            patch(
                "sources.dbnomics.requests.get",
                side_effect=[mirror, partial, with_gap, complete if recovers else partial],
            ) as request,
            patch("time.sleep"),
        ):
            fetched = dbnomics_source.fetch()
        assert request.call_count == 4  # One DBnomics request and three ECB attempts.
        expected = {**history, "2026-11-20": 2.5, "2026-11-23": 3.5} if recovers else history
        assert fetched.set_index("period")["value"].to_dict() == expected

    @pytest.mark.parametrize(
        "status,retry_after", [(429, "120"), (503, "Sun, 29 Nov 2026 00:02:00 GMT")]
    )
    def test_publisher_waits_until_retry_after(
        self, dbnomics_source, freeze_today, monkeypatch, status, retry_after
    ):
        freeze_today(date(2026, 11, 24))
        now = datetime(2026, 11, 29, tzinfo=UTC).timestamp()
        elapsed = 0.0
        request_times = []
        limited = requests.Response()
        limited.status_code = status
        limited.headers["Retry-After"] = retry_after

        def sleep(seconds: float) -> None:
            nonlocal elapsed
            elapsed += seconds

        def get(url: str, **kwargs) -> requests.Response | Mock:
            if url.endswith(_ECB_ID):
                return Mock(json=lambda: make_dbnomics_api_response([], "ECB"))
            request_times.append(elapsed)
            if len(request_times) == 1:
                return limited
            return Mock(
                status_code=200,
                text=f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-20,6\n{_ECB_KEY},2026-11-23,7",
            )

        monkeypatch.setattr("time.time", lambda: now + elapsed)
        monkeypatch.setattr("sources.dbnomics.time", Mock(monotonic=lambda: elapsed, sleep=sleep))
        monkeypatch.setattr("time.sleep", sleep)
        monkeypatch.setattr("sources.dbnomics.requests.get", get)
        assert dbnomics_source.fetch()["value"].tolist() == [6.0, 7.0]
        assert len(request_times) == 2
        assert request_times[1] - request_times[0] >= 120

    def test_both_feeds_store_the_same_precision(self, freeze_today, local_bucket):
        from orchestration.func_dbnomics_fetch.main import driver as fetch

        freeze_today(date(2026, 11, 24))
        value = "0.010856566137866619"
        fresh = Mock(json=lambda: make_dbnomics_api_response([("2026-11-23", float(value))], "ECB"))
        empty = Mock(json=lambda: {"series": {"docs": []}})
        publisher = Mock(
            status_code=200,
            text=f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-20,0\n{_ECB_KEY},2026-11-23,{value}",
        )
        path = local_bucket.question_bank_dir() / "dbnomics_fetch.jsonl"
        with patch("sources.dbnomics.requests.get", side_effect=[fresh, empty, publisher]):
            fetch(None)
            mirror = json.loads(path.read_text(encoding="utf-8"))["value"]
            fetch(None)
        records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        assert (
            next(r["value"] for r in records if r["period"] == "2026-11-23")
            == mirror
            == float(value)
        )

    @pytest.mark.parametrize("status", [404, 503])
    def test_ecb_outage_keeps_missing_values_reported_by_dbnomics(
        self, dbnomics_source, freeze_today, status
    ):
        freeze_today(date(2026, 11, 24))
        mirror = Mock(json=lambda: make_dbnomics_api_response([("2026-11-20", "NA")], "ECB"))
        unavailable = requests.Response()
        unavailable.status_code = status
        with (
            patch("sources.dbnomics.requests.get", side_effect=[mirror] + [unavailable] * 3),
            patch("time.sleep"),
        ):
            fetched = dbnomics_source.fetch()
        assert fetched.set_index("period")["value"].to_dict() == {"2026-11-20": "NA"}


@pytest.mark.parametrize(
    "raw_days",
    [(18, 19, 20), (18, 19, 20, 21), (18, 20), ()],
    ids=["carried-value", "repeated-observation", "gap-in-raw-history", "resolution-only"],
)
def test_ecb_only_dates_extend_saved_resolution_history(
    dbnomics_source, local_bucket, freeze_today, monkeypatch, raw_days
):
    from orchestration.func_dbnomics_fetch.main import driver as fetch
    from orchestration.func_dbnomics_update.main import driver as update

    freeze_today(date(2026, 11, 24))
    monkeypatch.setattr("sources.dbnomics.DBNOMICS_QUESTIONS", [_ECB_QUESTION])
    safe_id = _ECB_ID.replace("/", "_")
    history = [
        {"id": safe_id, "date": f"2026-11-{day}", "value": str(value)}
        for day, value in [(18, 0.0), (19, 1.5), (20, 2.0)]
    ]
    if 21 in raw_days:
        history.append({"id": safe_id, "date": "2026-11-21", "value": "2.0"})
    local_bucket.seed_resolution_file("dbnomics", safe_id, history)
    raw_periods = {f"2026-11-{day}" for day in raw_days}
    if raw_days:
        records = [
            {"id": safe_id, "period": r["date"], "value": float(r["value"])}
            for r in history
            if r["date"] in raw_periods
        ]
        local_bucket.seed_fetch("dbnomics", make_dbnomics_fetch_df(records).to_dict("records"))
    local_bucket.seed_questions("dbnomics", make_question_df([{"id": safe_id}]).to_dict("records"))
    publisher = Mock(
        status_code=200,
        text=f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-22,3\n{_ECB_KEY},2026-11-23,4",
    )
    with patch("sources.dbnomics.requests.get", side_effect=[requests.Timeout(), publisher]):
        fetch(None)
        update(None)

    saved = local_bucket.read_resolution_file("dbnomics", safe_id)
    expected = {
        "2026-11-18": 0.0,
        "2026-11-19": 1.5,
        "2026-11-20": 2.0,
        "2026-11-21": 2.0,
        "2026-11-22": 3.0,
        "2026-11-23": 4.0,
    }
    assert saved.set_index("date", verify_integrity=True)["value"].to_dict() == expected
    if raw_days:
        fetched = local_bucket.read_fetch("dbnomics").set_index("period", verify_integrity=True)
        assert fetched["value"].to_dict() == {
            day: expected[day] for day in raw_periods | {"2026-11-22", "2026-11-23"}
        }
    saved["date"] = pd.to_datetime(saved["date"])
    forecast = make_forecast_df(
        [
            {
                "id": safe_id,
                "source": "dbnomics",
                "forecast_due_date": "2026-11-19",
                "resolution_date": "2026-11-23",
            }
        ]
    )
    resolved, _ = dbnomics_source.resolve(
        forecast,
        local_bucket.read_questions("dbnomics"),
        saved,
        forecast_due_date=date(2026, 11, 19),
    )
    assert resolved.iloc[0]["resolved_to"] == 1

    # The following night the ECB revises one old date and omits the rest again.
    freeze_today(date(2026, 11, 25))
    publisher.text = f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-20,7\n{_ECB_KEY},2026-11-24,5"
    with patch("sources.dbnomics.requests.get", side_effect=[requests.Timeout(), publisher]):
        fetch(None)
        update(None)
    following = local_bucket.read_resolution_file("dbnomics", safe_id)
    # The revision carries into Nov 21 only when the old raw data establishes it was a gap.
    assert following.set_index("date", verify_integrity=True)["value"].to_dict() == {
        **expected,
        "2026-11-20": 7.0,
        "2026-11-21": 7.0 if raw_days and 21 not in raw_days else 2.0,
        "2026-11-24": 5.0,
    }


@patch("sources.dbnomics.DBNOMICS_QUESTIONS", [_ECB_QUESTION])
def test_saved_carries_do_not_survive_a_stale_ecb_response(local_bucket, freeze_today):
    from orchestration.func_dbnomics_fetch.main import driver as fetch
    from orchestration.func_dbnomics_update.main import driver as update

    freeze_today(date(2026, 11, 24))
    safe_id = _ECB_ID.replace("/", "_")
    local_bucket.seed_questions("dbnomics", make_question_df([{"id": safe_id}]).to_dict("records"))
    local_bucket.seed_resolution_file(
        "dbnomics",
        safe_id,
        [{"id": safe_id, "date": f"2026-11-{day}", "value": "2.0"} for day in range(11, 23)],
    )
    publisher = Mock(
        status_code=200,
        text=f"KEY,TIME_PERIOD,OBS_VALUE\n{_ECB_KEY},2026-11-10,1\n{_ECB_KEY},2026-11-11,2",
    )
    with (
        patch("sources.dbnomics.requests.get", side_effect=[requests.Timeout(), publisher]),
        patch("orchestration.func_dbnomics_update.main._alert_stale_series"),
    ):
        fetch(None)
        update(None)
    values = local_bucket.read_resolution_file("dbnomics", safe_id).set_index("date")["value"]
    assert float(values.at["2026-11-11"]) == 2.0
    assert values.loc["2026-11-12":].eq("N/A").all()


@pytest.mark.parametrize(
    "mirror_times_out,recovers",
    [(True, False), (False, False), (True, True)],
    ids=["timeout", "only-missing-values", "complete-on-third-attempt"],
)
def test_single_ecb_observation_without_a_usable_mirror(
    local_bucket, freeze_today, monkeypatch, mirror_times_out, recovers
):
    from orchestration.func_dbnomics_fetch.main import driver as fetch
    from orchestration.func_dbnomics_update.main import driver as update

    freeze_today(date(2026, 11, 24))
    monkeypatch.setattr("sources.dbnomics.DBNOMICS_QUESTIONS", [_ECB_QUESTION, *_TEST_QUESTIONS])
    monkeypatch.setattr("orchestration.func_dbnomics_update.main._alert_stale_series", Mock())
    safe_id = _ECB_ID.replace("/", "_")
    history = [{"id": safe_id, "date": f"2026-11-{day}", "value": str(day)} for day in (18, 19, 20)]
    local_bucket.seed_resolution_file("dbnomics", safe_id, history)
    previous = local_bucket.read_resolution_file("dbnomics", safe_id)
    local_bucket.seed_questions("dbnomics", make_question_df([{"id": safe_id}]).to_dict("records"))
    newest = f"{_ECB_KEY},2026-11-23,4"
    partial = newest if mirror_times_out else f"{_ECB_KEY},2026-11-20,\n{newest}"
    full = [f"{_ECB_KEY},{r['date']},{r['value']}" for r in history] + [newest]
    responses = iter([partial, partial, "\n".join(full) if recovers else partial])

    def get(url: str, **kwargs) -> Mock:
        if url.endswith(_RAW_ID):
            return Mock(json=lambda: make_dbnomics_api_response([("2026-11-23", 5.0)]))
        if url.endswith(_ECB_ID):
            if mirror_times_out:
                raise requests.Timeout()
            return Mock(json=lambda: make_dbnomics_api_response([("2026-11-20", "NA")], "ECB"))
        return Mock(status_code=200, text=f"KEY,TIME_PERIOD,OBS_VALUE\n{next(responses)}")

    with patch("sources.dbnomics.requests.get", side_effect=get), patch("time.sleep"):
        fetch(None)
        update(None)

    saved = local_bucket.read_resolution_file("dbnomics", safe_id)
    questions = local_bucket.read_questions("dbnomics").set_index("id")
    assert not questions.at[_SAFE_ID, "resolved"]
    if recovers:
        values = saved.set_index("date")["value"]
        assert values.loc[previous["date"]].tolist() == previous["value"].tolist()
        assert values.at["2026-11-23"] == 4
        assert not questions.at[safe_id, "resolved"]
    else:
        pd.testing.assert_frame_equal(saved, previous)
        assert questions.at[safe_id, "resolved"]


@pytest.mark.parametrize("exchange_rate_recovers", [True, False], ids=["partial", "total"])
def test_publisher_outage_retries_then_keeps_tonights_mirror_and_continues(
    dbnomics_source, freeze_today, local_bucket, exchange_rate_recovers
):
    from orchestration.func_dbnomics_fetch.main import driver as fetch

    freeze_today(date(2026, 11, 24))
    safe_id = _ECB_ID.replace("/", "_")
    other = next(row for row in DBNOMICS_QUESTIONS if row["id"] == "ECB/EXR/D.USD.EUR.SP00.A")
    other_safe_id = other["id"].replace("/", "_")
    local_bucket.seed_fetch(
        "dbnomics",
        make_dbnomics_fetch_df([{"id": safe_id, "period": "2026-11-20", "value": 3.0}]).to_dict(
            "records"
        ),
    )
    publisher_calls = Counter()
    unavailable = requests.Response()
    unavailable.status_code = 503

    def get(url, **kwargs):
        if "api.db.nomics.world" in url:
            provider = "meteofrance" if url.endswith(_RAW_ID) else "ECB"
            return Mock(json=lambda: make_dbnomics_api_response([("2026-11-14", 1.0)], provider))
        publisher_calls[url] += 1
        if url.endswith("/" + _ECB_ID.removeprefix("ECB/")):
            return unavailable
        assert url.endswith("/EXR/D.USD.EUR.SP00.A")
        if publisher_calls[url] == 1:
            raise requests.Timeout()
        if not exchange_rate_recovers:
            return unavailable
        return Mock(
            status_code=200,
            text=(
                "KEY,TIME_PERIOD,OBS_VALUE\nEXR.D.USD.EUR.SP00.A,2026-11-14,1.0\n"
                "EXR.D.USD.EUR.SP00.A,2026-11-23,2.0"
            ),
        )

    with (
        patch("sources.dbnomics.DBNOMICS_QUESTIONS", [_ECB_QUESTION, other, *_TEST_QUESTIONS]),
        patch("sources.dbnomics.requests.get", side_effect=get),
        patch("time.sleep"),
    ):
        fetch(None)
        saved = local_bucket.read_fetch("dbnomics")
        expected = {
            (safe_id, "2026-11-14"): 1.0,
            (other_safe_id, "2026-11-14"): 1.0,
            (_SAFE_ID, "2026-11-14"): 1.0,
        }
        if exchange_rate_recovers:
            expected[(other_safe_id, "2026-11-23")] = 2.0
        assert saved.set_index(["id", "period"])["value"].to_dict() == expected
        assert sorted(publisher_calls.values()) == ([2, 3] if exchange_rate_recovers else [3, 3])
        result = dbnomics_source.update(_empty_dfq(), saved)
        assert set(result.dfq["id"]) == {safe_id, other_safe_id, _SAFE_ID}


# ---------------------------------------------------------------------------
# update
# ---------------------------------------------------------------------------


class TestUpdate:
    """update() builds resolution files for every series and upserts questions."""

    @pytest.mark.parametrize("age,excluded", [(7, False), (10, False), (11, True)])
    @pytest.mark.parametrize("existing", [False, True])
    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_freshness_controls_new_and_existing_question_eligibility(
        self, dbnomics_source, freeze_today, age, excluded, existing
    ):
        """A real observation within ten days permits curation, including after recovery."""
        freeze_today(date(2026, 1, 15))
        dfq = make_question_df([{"id": _SAFE_ID, "resolved": True}]) if existing else _empty_dfq()
        dff = make_dbnomics_fetch_df(
            [{"id": _SAFE_ID, "period": f"2026-01-{15 - age:02d}", "value": 6.0}]
        )

        result = dbnomics_source.update(dfq, dff)

        eligible = result.dfq.loc[~result.dfq["resolved"], "id"].tolist()
        assert (_SAFE_ID not in eligible) == excluded
        assert bool(dbnomics_source.freshness_warnings) == excluded
        assert _SAFE_ID in result.resolution_files

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{**_TEST_QUESTIONS[0], "fill_missing_dates": True}],
    )
    def test_recent_missing_rows_and_forward_fill_do_not_hide_staleness(
        self, dbnomics_source, freeze_today
    ):
        """Use the last real observation, regardless of row order or filled resolution dates."""
        freeze_today(date(2026, 1, 15))
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-14", "value": "NA"},
                {"id": _SAFE_ID, "period": "2026-01-01", "value": 6.0},
            ]
        )
        dfq = make_question_df([{"id": _SAFE_ID}])

        result = dbnomics_source.update(dfq, dff)

        assert result.dfq.iloc[0]["resolved"]
        assert "2026-01-01" in dbnomics_source.freshness_warnings[0]
        assert result.resolution_files[_SAFE_ID]["date"].iloc[-1] == "2026-01-14"
        values = result.resolution_files[_SAFE_ID].set_index("date")["value"]
        assert float(values.loc["2026-01-01"]) == 6.0
        assert (values.loc["2026-01-02":] == "N/A").all()

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{**_TEST_QUESTIONS[0], "fill_missing_dates": True}],
    )
    def test_stale_tail_is_cleared_and_recovers_when_observations_resume(
        self, dbnomics_source, freeze_today
    ):
        """The eleventh stale day clears prior carry-forward; fresh data restores resolution."""
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-01", "value": 5.0},
                {"id": _SAFE_ID, "period": "2026-01-02", "value": 6.0},
            ]
        )
        dfq = make_question_df([{"id": _SAFE_ID}])
        forecast = make_forecast_df(
            [
                {
                    "id": _SAFE_ID,
                    "source": "dbnomics",
                    "forecast_due_date": "2026-01-02",
                    "resolution_date": "2026-01-09",
                }
            ]
        )
        for today, stale in [(date(2026, 1, 12), False), (date(2026, 1, 13), True)]:
            freeze_today(today)
            result = dbnomics_source.update(dfq, dff)
            dfq = result.dfq
            history = result.resolution_files[_SAFE_ID]
            values = history.set_index("date")["value"]
            assert float(values.loc["2026-01-01"]) == 5.0
            assert float(values.loc["2026-01-02"]) == 6.0
            assert bool(dfq.iloc[0]["resolved"]) == stale
            if stale:
                assert (values.loc["2026-01-03":] == "N/A").all()
            else:
                assert (values.loc["2026-01-03":].astype(float) == 6.0).all()
            history = history.copy()
            history["date"] = pd.to_datetime(history["date"])
            resolved, _ = dbnomics_source.resolve(
                forecast.copy(), dfq, history, forecast_due_date=date(2026, 1, 2)
            )
            if stale:
                assert pd.isna(resolved.iloc[0]["resolved_to"])
            else:
                assert resolved.iloc[0]["resolved_to"] == 0.0

        resumed = pd.concat(
            [dff, make_dbnomics_fetch_df([{"id": _SAFE_ID, "period": "2026-01-12", "value": 7.0}])],
            ignore_index=True,
        )
        result = dbnomics_source.update(dfq, resumed)
        values = result.resolution_files[_SAFE_ID].set_index("date")["value"]
        assert not result.dfq.iloc[0]["resolved"]
        assert float(values.loc["2026-01-09"]) == 6.0
        assert float(values.loc["2026-01-12"]) == 7.0

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{**_TEST_QUESTIONS[0], "fill_missing_dates": True}],
    )
    def test_all_missing_history_remains_unavailable(self, dbnomics_source, freeze_today):
        """A series without any valid observations cannot acquire resolution values."""
        freeze_today(date(2026, 1, 15))
        dff = make_dbnomics_fetch_df([{"id": _SAFE_ID, "period": "2026-01-01", "value": "NA"}])
        result = dbnomics_source.update(make_question_df([{"id": _SAFE_ID}]), dff)
        assert result.dfq.iloc[0]["resolved"]
        assert (result.resolution_files[_SAFE_ID]["value"] == "N/A").all()

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_recovery_clears_warnings_and_reenables_existing_question(
        self, dbnomics_source, freeze_today
    ):
        """A previously stale series becomes eligible again when observations resume."""
        freeze_today(date(2026, 1, 15))
        dfq = make_question_df([{"id": _SAFE_ID}])
        stale = make_dbnomics_fetch_df([{"id": _SAFE_ID, "period": "2026-01-01", "value": 6.0}])
        result = dbnomics_source.update(dfq, stale)
        assert result.dfq.iloc[0]["resolved"]
        fresh = make_dbnomics_fetch_df([{"id": _SAFE_ID, "period": "2026-01-14", "value": 6.0}])

        result = dbnomics_source.update(result.dfq, fresh)

        assert not result.dfq.iloc[0]["resolved"]
        assert dbnomics_source.freshness_warnings == []

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_new_question_inserted_with_resolution_file(self, dbnomics_source, freeze_today):
        freeze_today(date(2026, 1, 15))
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-13", "value": 5.0},
                {"id": _SAFE_ID, "period": "2026-01-14", "value": 6.0},
            ]
        )
        result = dbnomics_source.update(_empty_dfq(), dff)

        assert _SAFE_ID in result.dfq["id"].tolist()
        row = result.dfq[result.dfq["id"] == _SAFE_ID].iloc[0]
        assert not row["resolved"]
        assert row["url"] == f"https://db.nomics.world/{_RAW_ID}"
        assert row["freeze_datetime_value"] == "6.0"

        assert _SAFE_ID in result.resolution_files
        rf = result.resolution_files[_SAFE_ID]
        assert list(rf.columns) == ["id", "date", "value"]

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_existing_question_updated_in_place(self, dbnomics_source, freeze_today):
        freeze_today(date(2026, 1, 15))
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-13", "value": 5.0},
                {"id": _SAFE_ID, "period": "2026-01-14", "value": 6.0},
            ]
        )
        dfq = make_question_df([{"id": _SAFE_ID, "freeze_datetime_value": "stale"}])

        result = dbnomics_source.update(dfq, dff)

        # No duplicate row; freeze value refreshed to the last non-NA value. The QuestionFrame
        # contract coerces freeze_datetime_value to a string on update() output (downstream always
        # reads it back as str), so the float 6.0 surfaces as "6.0".
        assert (result.dfq["id"] == _SAFE_ID).sum() == 1
        row = result.dfq[result.dfq["id"] == _SAFE_ID].iloc[0]
        assert row["freeze_datetime_value"] == "6.0"

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [
            {
                **_TEST_QUESTIONS[0],
                "id": "meteofrance/TEMPERATURE/celsius.07015.D",
            },
            _TEST_QUESTIONS[0],
        ],
    )
    def test_missing_series_is_preserved_while_available_series_is_processed(
        self, dbnomics_source, freeze_today
    ):
        """Exclude a missing series from curation while preserving its history."""
        freeze_today(date(2026, 1, 15))
        missing_id = "meteofrance_TEMPERATURE_celsius.07015.D"
        dfq = make_question_df([{"id": missing_id, "freeze_datetime_value": "stale"}])
        dff = make_dbnomics_fetch_df([{"id": _SAFE_ID, "period": "2026-01-14", "value": 6.0}])

        result = dbnomics_source.update(dfq, dff)

        missing_row = result.dfq[result.dfq["id"] == missing_id].iloc[0]
        assert missing_row["freeze_datetime_value"] == "stale"
        assert missing_row["resolved"]
        assert any("no fetched observations" in w for w in dbnomics_source.freshness_warnings)
        assert missing_id not in result.resolution_files
        assert _SAFE_ID in result.dfq["id"].tolist()
        assert _SAFE_ID in result.resolution_files

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_all_na_window_skipped_from_questions_but_resolution_built(
        self, dbnomics_source, freeze_today
    ):
        freeze_today(date(2026, 1, 15))
        # 11 consecutive "NA"s: the last 10 are all NA -> series is not minted into a question.
        rows = [{"id": _SAFE_ID, "period": f"2026-01-{d:02d}", "value": "NA"} for d in range(1, 12)]
        dff = make_dbnomics_fetch_df(rows)

        result = dbnomics_source.update(_empty_dfq(), dff)

        assert _SAFE_ID not in result.dfq["id"].tolist()
        assert _SAFE_ID in result.resolution_files  # resolution file still written

    @patch("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
    def test_resolution_file_na_to_not_available_and_values_are_strings(
        self, dbnomics_source, freeze_today
    ):
        freeze_today(date(2026, 1, 15))
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-13", "value": "NA"},
                {"id": _SAFE_ID, "period": "2026-01-14", "value": 6.0},
            ]
        )

        result = dbnomics_source.update(_empty_dfq(), dff)
        values = result.resolution_files[_SAFE_ID]["value"].tolist()

        assert "N/A" in values  # "NA" rewritten
        assert "NA" not in values
        assert "6.0" in values  # numeric value preserved as a string (legacy parity)

    @patch(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [{**_TEST_QUESTIONS[0], "fill_missing_dates": True}],
    )
    def test_values_are_carried_forward_over_omitted_and_unavailable_dates(
        self, dbnomics_source, freeze_today
    ):
        freeze_today(date(2026, 1, 13))
        dff = make_dbnomics_fetch_df(
            [
                {"id": _SAFE_ID, "period": "2026-01-09", "value": "5.0"},
                {"id": _SAFE_ID, "period": "2026-01-11", "value": "NA"},
                {"id": _SAFE_ID, "period": "2026-01-12", "value": "6.0"},
            ]
        )

        result = dbnomics_source.update(_empty_dfq(), dff)
        resolution = result.resolution_files[_SAFE_ID].set_index("date")

        assert resolution.loc["2026-01-10", "value"] == "5.0"
        assert resolution.loc["2026-01-11", "value"] == "5.0"
        assert resolution.loc["2026-01-12", "value"] == "6.0"


class TestFreshnessAlert:
    """The update job reports stale series after persisting the exclusion."""

    def test_alert_is_aggregated_and_bounded(self):
        from orchestration.func_dbnomics_update import main

        slack = Mock()
        warnings = [f"series-{i}: latest non-missing observation 2026-01-01" for i in range(25)]
        with patch.object(main, "import_module", return_value=slack):
            main._alert_stale_series(warnings)
        slack.send_message.assert_called_once()
        message = slack.send_message.call_args.kwargs["message"]
        assert "25 series excluded" in message
        assert "10 days" in message
        assert "series-0:" in message and "series-19:" in message
        assert "5 more" in message

    def test_no_alert_for_fresh_series(self):
        from orchestration.func_dbnomics_update import main

        with patch.object(main, "import_module") as load:
            main._alert_stale_series([])
        load.assert_not_called()

    def test_notification_failure_does_not_abort_update(self):
        from orchestration.func_dbnomics_update import main

        with patch.object(main, "import_module", side_effect=RuntimeError("Slack unavailable")):
            main._alert_stale_series(["series: no fetched observations"])

    def test_driver_uploads_before_alerting(self, local_bucket, freeze_today, monkeypatch):
        from orchestration.func_dbnomics_update import main

        freeze_today(date(2026, 11, 24))
        monkeypatch.setattr("sources.dbnomics.DBNOMICS_QUESTIONS", _TEST_QUESTIONS)
        local_bucket.seed_questions(
            "dbnomics", make_question_df([{"id": _SAFE_ID}]).to_dict("records")
        )
        local_bucket.seed_fetch(
            "dbnomics",
            make_dbnomics_fetch_df(
                [{"id": _SAFE_ID, "period": "2026-11-01", "value": 3.0}]
            ).to_dict("records"),
        )

        def check_published(warnings: list[str]) -> None:
            assert warnings
            assert local_bucket.read_questions("dbnomics").iloc[0]["resolved"]
            assert not local_bucket.read_resolution_file("dbnomics", _SAFE_ID).empty

        with patch.object(main, "_alert_stale_series", side_effect=check_published) as alert:
            main.driver(None)
        alert.assert_called_once()
