"""Exercise DBnomics recovery through its two nightly jobs and the forecast resolver."""

import json
import subprocess
import sys
from datetime import date
from pathlib import Path
from shutil import copy2
from threading import Event, Thread
from unittest.mock import Mock

import pandas as pd
import pytest
from google.api_core.exceptions import ServiceUnavailable
from utils import gcp

from orchestration import _io
from orchestration.func_dbnomics_fetch.main import driver as fetch
from orchestration.func_dbnomics_update.main import driver as update
from sources.dbnomics import DBNOMICS_QUESTIONS, DbnomicsSource
from tests.factories import make_forecast_df, make_question_df

WEATHER, RATE, AFFECTED = [
    next(row["id"].replace("/", "_") for row in DBNOMICS_QUESTIONS if row["id"].startswith(prefix))
    for prefix in ("meteofrance/", "ECB/EXR/", "ECB/CISS/")
]


@pytest.fixture
def bank(local_bucket, freeze_today, monkeypatch):
    freeze_today(date(2026, 11, 25))
    ids = {WEATHER, RATE, AFFECTED}
    monkeypatch.setattr(
        "sources.dbnomics.DBNOMICS_QUESTIONS",
        [row for row in DBNOMICS_QUESTIONS if row["id"].replace("/", "_") in ids],
    )
    monkeypatch.setattr("orchestration.func_dbnomics_update.main._alert_stale_series", Mock())
    local_bucket.seed_questions(
        "dbnomics", make_question_df([{"id": i} for i in sorted(ids)]).to_dict("records")
    )
    return local_bucket


def observations(series_id, samples, cutoff=""):
    return [
        {
            "id": series_id,
            "period": f"2026-11-{day:02}",
            "value": value,
            "series_name": series_id,
            "provider_name": "test",
            "dataset_name": "test",
            "ecb_history_before": cutoff if index == 0 else "",
        }
        for index, (day, value) in enumerate(samples)
    ]


def serve(monkeypatch, rows):
    monkeypatch.setattr(DbnomicsSource, "fetch", lambda self: pd.DataFrame(rows, dtype=object))


def score(series_id, due, end):
    data = _io._build_question_bank(["dbnomics"])["dbnomics"]
    forecast = make_forecast_df(
        [
            {
                "source": "dbnomics",
                "id": series_id,
                "forecast_due_date": due,
                "resolution_date": end,
            }
        ]
    )
    resolved, _ = DbnomicsSource().resolve(
        forecast, data.dfq, data.dfr, forecast_due_date=date.fromisoformat(due)
    )
    return resolved.iloc[0]["resolved_to"]


def block_read(monkeypatch, filename):
    original = gcp.storage.download

    def download(*args, **kwargs):
        if kwargs.get("filename") == filename:
            raise ServiceUnavailable("storage read failed after retries")
        return original(*args, **kwargs)

    monkeypatch.setattr(gcp.storage, "download", download)


def test_restore_before_filling_and_leave_weather_rows_alone(bank, monkeypatch):
    bank.seed_resolution_file(
        "dbnomics",
        AFFECTED,
        [
            {"id": AFFECTED, "date": f"2026-11-{day}", "value": str(value)}
            for day, value in [(18, 1), (19, 1), (20, 2), (21, 2), (22, 2), (23, 4)]
        ],
    )
    serve(
        monkeypatch,
        [
            *observations(AFFECTED, [(18, 1), (20, 2)], "2026-11-25"),
            *observations(WEATHER, [(24, 4), (24, 9)]),
            *observations(RATE, [(24, 1)]),
        ],
    )
    fetch(None)
    update(None)
    values = bank.read_resolution_file("dbnomics", AFFECTED).set_index("date")["value"]
    assert values.loc[["2026-11-23", "2026-11-24"]].tolist() == [4, 4]
    freeze = bank.read_questions("dbnomics").set_index("id")["freeze_datetime_value"]
    assert float(freeze.at[AFFECTED]) == 4
    assert score(AFFECTED, "2026-11-20", "2026-11-24") == 1
    assert bank.read_resolution_file("dbnomics", WEATHER)["value"].tolist() == [4, 9]
    assert float(freeze.at[WEATHER]) == 9


@pytest.mark.parametrize("unavailable", ["dbnomics_fetch.jsonl", f"dbnomics/{AFFECTED}.jsonl"])
def test_storage_outage_isolates_and_retries_only_the_affected_series(
    bank, monkeypatch, unavailable
):
    raw = bank.seed_fetch("dbnomics", observations(AFFECTED, [(18, 8)]))
    saved = bank.seed_resolution_file(
        "dbnomics", AFFECTED, [{"id": AFFECTED, "date": "2026-11-18", "value": "8"}]
    )
    previous_raw, previous_resolution = raw.read_bytes(), saved.read_bytes()
    serve(
        monkeypatch,
        [
            *observations(AFFECTED, [(23, 4), (24, 5)], "2026-11-25"),
            *observations(WEATHER, [(24, 6)]),
            *observations(RATE, [(22, "NA"), (23, 1.0000000000000002), (24, 1.0000000000000004)]),
        ],
    )
    with monkeypatch.context() as outage:
        block_read(outage, unavailable)
        fetch(None)
        update(None)
        if unavailable == "dbnomics_fetch.jsonl":
            assert raw.read_bytes() == previous_raw
        assert saved.read_bytes() == previous_resolution
        assert bank.read_questions("dbnomics").set_index("id").at[AFFECTED, "resolved"]
        assert bank.read_resolution_file("dbnomics", WEATHER)["value"].tolist() == [6]
        assert score(RATE, "2026-11-23", "2026-11-24") == 0
    with monkeypatch.context() as retry:
        original = gcp.storage.upload

        def upload(*args, **kwargs):
            assert kwargs.get("filename") not in {
                f"dbnomics/{WEATHER}.jsonl",
                f"dbnomics/{RATE}.jsonl",
            }
            return original(*args, **kwargs)

        retry.setattr(gcp.storage, "upload", upload)
        update(None)
        update(None)
    values = bank.read_resolution_file("dbnomics", AFFECTED).set_index("date")["value"]
    assert values.loc[["2026-11-18", "2026-11-23", "2026-11-24"]].tolist() == [8, 4, 5]
    assert not bank.read_questions("dbnomics").set_index("id").at[AFFECTED, "resolved"]
    assert score(RATE, "2026-11-23", "2026-11-24") == 0


def test_late_fetch_and_update_cannot_replay_an_old_batch(bank, freeze_today, monkeypatch):
    old = [
        *observations(AFFECTED, [(23, 4), (24, 6)], "2026-11-25"),
        *observations(RATE, [(23, 4), (24, 6)]),
        *observations(WEATHER, [(24, 6)]),
    ]
    new = [row for i in (AFFECTED, RATE, WEATHER) for row in observations(i, [(24, 6), (25, 9)])]
    serve(monkeypatch, old)
    with monkeypatch.context() as outage:
        block_read(outage, "dbnomics_fetch.jsonl")
        fetch(None)
        update(None)

    entered, release = Event(), Event()
    errors = []

    def slow_fetch(self):
        entered.set()
        if not release.wait(20):
            raise AssertionError("newer run did not publish")
        return pd.DataFrame(old)

    def delayed():
        try:
            fetch(None)
        except Exception as exc:
            errors.append(exc)

    monkeypatch.setattr(DbnomicsSource, "fetch", slow_fetch)
    thread = Thread(target=delayed)
    thread.start()
    try:
        assert entered.wait(20)
        freeze_today(date(2026, 11, 26))
        serve(monkeypatch, new)
        fetch(None)
        update(None)
    finally:
        release.set()
        thread.join(20)
    assert not thread.is_alive() and not errors
    update(None)
    for series_id in (WEATHER, RATE):
        values = bank.read_resolution_file("dbnomics", series_id).set_index("date")["value"]
        assert values.at["2026-11-25"] == 9
    assert score(RATE, "2026-11-24", "2026-11-25") == 1
    assert not list(bank.question_bank_dir().glob("dbnomics-recovery/*.jsonl.gz"))


@pytest.mark.parametrize("upload_finished", [False, True])
def test_interrupted_snapshot_replacement_resumes_the_committed_data(
    bank, monkeypatch, upload_finished
):
    bank.seed_fetch("dbnomics", observations(AFFECTED, [(18, 8)]))
    first = [
        *observations(AFFECTED, [(22, 4), (23, 5)], "2026-11-25"),
        *observations(WEATHER, [(24, 6)]),
        *observations(RATE, [(24, 6)]),
    ]
    with monkeypatch.context() as outage:
        block_read(outage, "dbnomics_fetch.jsonl")
        serve(outage, first)
        fetch(None)
        update(None)
    latest = [
        *observations(AFFECTED, [(23, 7), (24, 9)], "2026-11-25"),
        *observations(WEATHER, [(24, 9)]),
        *observations(RATE, [(24, 9)]),
    ]
    serve(monkeypatch, latest)
    upload = gcp.storage.upload

    def interrupt(*args, **kwargs):
        if kwargs["local_filename"].endswith("/dbnomics_fetch.jsonl"):
            if upload_finished:
                upload(*args, **kwargs)
            raise RuntimeError("interrupted snapshot replacement")
        return upload(*args, **kwargs)

    with monkeypatch.context() as interruption:
        interruption.setattr(gcp.storage, "upload", interrupt)
        with pytest.raises(RuntimeError, match="interrupted snapshot replacement"):
            fetch(None)
    update(None)
    expected = 9 if upload_finished else 6
    assert bank.read_resolution_file("dbnomics", WEATHER).iloc[-1]["value"] == expected
    fetch(None)
    update(None)
    values = bank.read_resolution_file("dbnomics", AFFECTED).set_index("date")["value"]
    assert values.loc[["2026-11-18", "2026-11-22", "2026-11-23", "2026-11-24"]].tolist() == [
        8,
        4,
        7,
        9,
    ]


def test_packaged_jobs_can_recover_using_the_default_entry_points(bank, tmp_path):
    repo = Path(__file__).resolve().parents[3]
    bank.seed_fetch("dbnomics", observations(AFFECTED, [(18, 8)]))
    rows = [
        *observations(AFFECTED, [(23, 4), (24, 5)], "2026-11-25"),
        *observations(RATE, [(24, 6)]),
        *observations(WEATHER, [(24, 6)]),
    ]
    fixture = tmp_path / "feed.json"
    fixture.write_text(json.dumps(rows), encoding="utf-8")
    for job in ("fetch", "update"):
        work = tmp_path / job
        work.mkdir()
        for file in ("main.py", "requirements.txt", "Makefile"):
            copy2(repo / "src" / "orchestration" / f"func_dbnomics_{job}" / file, work / file)
        subprocess.run(
            ["make", "-f", "-", "bundle", f"ROOT_DIR={repo.as_posix()}/", "UPLOAD_DIR=package"],
            input="include Makefile\nbundle: main.py requirements.txt\n\t$(stage-orchestration-upload)\n",
            cwd=work,
            text=True,
            check=True,
            capture_output=True,
        )
    # Isolated interpreters have the deployment bundle and installed dependencies on sys.path.
    program = """
import json, os, runpy, sys
from datetime import date
from unittest.mock import Mock
sys.path.insert(0, os.getcwd())
import pandas as pd
from google.api_core.exceptions import ServiceUnavailable
from helpers import dates
from sources import dbnomics
from utils import gcp
with open(sys.argv[1], encoding="utf-8") as feed:
    frame = pd.DataFrame(json.load(feed))
ids = set(frame["id"])
dbnomics.DBNOMICS_QUESTIONS = [q for q in dbnomics.DBNOMICS_QUESTIONS if q["id"].replace("/", "_") in ids]
dbnomics.DbnomicsSource.fetch = lambda self: frame
dates.get_date_today = lambda: date(2026, 11, 25)
sys.modules["helpers.slack"] = Mock()
download = gcp.storage.download
def read(*args, **kwargs):
    if sys.argv[2] == "outage" and kwargs.get("filename") == "dbnomics_fetch.jsonl":
        raise ServiceUnavailable("unreadable previous snapshot")
    return download(*args, **kwargs)
gcp.storage.download = read
runpy.run_path("main.py", run_name="__main__")
"""
    for job, mode in (("fetch", "outage"), ("update", "outage"), ("update", "recovered")):
        subprocess.run(
            [sys.executable, "-I", "-c", program, str(fixture), mode],
            cwd=tmp_path / job / "package",
            check=True,
        )
        if job == "update":
            assert bank.read_resolution_file("dbnomics", WEATHER).iloc[-1]["value"] == 6
    values = bank.read_resolution_file("dbnomics", AFFECTED).set_index("date")["value"]
    assert values.loc[["2026-11-18", "2026-11-24"]].tolist() == [8, 5]
