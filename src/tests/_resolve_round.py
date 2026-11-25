"""One resolve round on the local bucket fixture, shared by the resolve tests.

`seed_round` writes a question bank of every source, the round's forecast files and the files of
two other rounds to a `LocalBucket`, and returns the round's question sets as the datasets
repository publishes them. `serve_question_sets` serves those over the raw GitHub URLs the job
reads, through the opener `urllib.request.urlopen` uses, so the job's own reader runs.

The round is due `DUE` and resolved on `TODAY`. Its question set holds market and dataset
questions, resolved and open, nullified ones, combination questions in the old format (`id` a
list of two ids), a market that resolved to a value other than 0 or 1, and dataset dates that
have no value yet. Its forecast files hold an external forecaster, one with missing forecasts, the
Imputed Forecaster, the retired Naive Forecaster, whose file the job leaves unresolved, a
ForecastBench LLM with and one without prompt context, a human forecast file, and two files the
job cannot read.
"""

import email.message
import io
import json
import urllib.error
import urllib.request
import urllib.response
from datetime import date, timedelta
from urllib.parse import unquote

from sources import SOURCE_METADATA
from tests._harness.buckets import LocalBucket
from tests.factories import make_acled_fetch_df, make_question_df

DUE = "2025-03-02"
TODAY = date(2025, 4, 15)
EARLIER_ROUND = "2025-02-16"
RECENT_ROUND = "2025-04-13"  # younger than ten days on `TODAY`

MARKET_SOURCES_IN_SET = ["infer", "kalshi", "manifold", "metaculus", "polymarket"]
DATASET_SOURCES_IN_SET = ["dbnomics", "fred"]
DATASET_RESOLUTION_DATES = ["2025-03-09", "2025-04-01", "2025-05-31", "2025-08-29", "2026-02-27"]
COMBO_DIRECTIONS = [[1, 1], [1, -1], [-1, 1], [-1, -1]]
RAW_BASE_URL = (
    "https://raw.githubusercontent.com/forecastingresearch/forecastbench-datasets"
    "/refs/heads/main/datasets/question_sets"
)

# A ForecastBench LLM run in the model run registry, and its forecast variants.
LLM_RUN = {
    "model_run_key": "gpt-5-mini-2025-08-07-run-variant-01",
    "model_run_slug": "gpt-5-mini-2025-08-07",
    "model_organization": "OpenAI",
}


def _dates(start: date, end: date) -> list[date]:
    return [start + timedelta(days=d) for d in range((end - start).days + 1)]


def _market_questions(source: str, n: int) -> tuple[list[dict], dict[str, list[dict]]]:
    """Return a market source's question rows and the resolution series of each id.

    By `i % 6`: open; resolved Yes on 2025-03-20; resolved No on 2025-03-25; open; resolved
    before the due date, which the source nullifies; open with no value on the due date.
    """
    yesterday = TODAY - timedelta(days=1)
    rows, series = [], {}
    ids = [f"{source}-{i}" for i in range(n)]
    if source == "infer":
        ids[-1] = sorted(q.id for q in SOURCE_METADATA["infer"]["nullified_questions"])[0]
    for i, qid in enumerate(ids):
        kind = i % 6
        start = date(2025, 3, 5) if kind == 5 else date(2025, 2, 20)
        end, final = yesterday, None
        resolution = "N/A"
        if kind == 1:
            end, final, resolution = date(2025, 3, 20), 1.0, "2025-03-20T00:00:00Z"
        elif kind == 2:
            end, final, resolution = date(2025, 3, 25), 0.0, "2025-03-25T00:00:00Z"
        elif kind == 4:
            end, final, resolution = date(2025, 2, 27), 1.0, "2025-02-27T00:00:00Z"
        values = [
            {"id": qid, "date": d.isoformat(), "value": round(((i * 7 + k) % 90 + 5) / 100, 2)}
            for k, d in enumerate(_dates(start, end))
        ]
        if final is not None:
            values[-1]["value"] = final
        series[qid] = values
        rows.append(
            {
                "id": qid,
                "question": f"Will {source} market {i} resolve Yes?",
                "url": f"https://example.com/{source}/{i}",
                "resolved": final is not None,
                "market_info_open_datetime": "2025-01-01T00:00:00Z",
                "market_info_close_datetime": (
                    resolution if final is not None else "2026-01-01T00:00:00Z"
                ),
                "market_info_resolution_datetime": resolution,
            }
        )
    if source == "metaculus":
        # Resolved to a value other than 0 or 1: the source warns, and leaves it unresolved.
        qid = "metaculus-odd"
        values = [
            {"id": qid, "date": d.isoformat(), "value": 0.4}
            for d in _dates(date(2025, 2, 20), date(2025, 3, 18))
        ]
        values[-1]["value"] = 0.5
        series[qid] = values
        rows.append(
            {
                "id": qid,
                "question": "Will the odd market resolve Yes?",
                "url": "https://example.com/metaculus/odd",
                "resolved": True,
                "market_info_open_datetime": "2025-01-01T00:00:00Z",
                "market_info_close_datetime": "2025-03-18T00:00:00Z",
                "market_info_resolution_datetime": "2025-03-18T00:00:00Z",
            }
        )
    return rows, series


def _dataset_questions(source: str, n: int) -> tuple[list[dict], dict[str, list[dict]]]:
    """Return a dataset source's question rows and the resolution series of each id.

    By `i % 3`: rising, falling, and a series with no value on 2025-04-01. FRED's last question
    is `AMERIBOR`, which is nullified.
    """
    rows, series = [], {}
    ids = [f"{source.upper()}{i}" for i in range(n)]
    if source == "fred":
        ids[-1] = "AMERIBOR"
    for i, qid in enumerate(ids):
        kind = i % 3
        values = []
        for k, d in enumerate(_dates(date(2025, 2, 20), TODAY - timedelta(days=1))):
            if kind == 2 and d == date(2025, 4, 1):
                continue
            step = k if kind != 1 else -k
            values.append({"id": qid, "date": d.isoformat(), "value": 100 + i + step * 0.5})
        series[qid] = values
        rows.append(
            {
                "id": qid,
                "question": f"Will {source} series {i} rise?",
                "url": f"https://example.com/{source}/{i}",
                "forecast_horizons": [7, 30, 90, 180, 365],
            }
        )
    return rows, series


def _question_set_row(question: dict, source: str, resolution_dates: object) -> dict:
    return {
        "id": question["id"],
        "source": source,
        "question": question["question"],
        "resolution_criteria": "Resolves as the source says.",
        "background": "N/A",
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "market_info_resolution_criteria": "N/A",
        "url": question["url"],
        "freeze_datetime": "2025-02-20T00:00:00+00:00",
        "freeze_datetime_value": "0.5",
        "freeze_datetime_value_explanation": "The value at the freeze.",
        "source_intro": "N/A",
        "resolution_dates": resolution_dates,
    }


def _forecast_value(k: int) -> float:
    return round(0.05 + (k * 37 % 90) / 100, 2)


def _forecasts(questions: list[dict], skip_every: int = 0, markets: bool = True) -> list[dict]:
    """One forecast per market question and direction, one per dataset question and date."""
    rows = []
    for k, question in enumerate(questions):
        is_market = question["source"] in MARKET_SOURCES_IN_SET
        if is_market and not markets:
            continue
        directions = COMBO_DIRECTIONS if isinstance(question["id"], list) else [None]
        dates_ = [None] if is_market else question["resolution_dates"]
        for direction in directions:
            for resolution_date in dates_:
                n = len(rows)
                if skip_every and n % skip_every == 0:
                    rows.append(None)
                    continue
                row = {
                    "id": question["id"],
                    "source": question["source"],
                    "forecast": _forecast_value(n + k),
                    "resolution_date": resolution_date,
                    "reasoning": f"Reasoning {n}.",
                }
                if direction is not None:
                    row["direction"] = direction
                rows.append(row)
    return [row for row in rows if row is not None]


def _forecast_file(question_set: str, forecasts: list[dict], **identity: object) -> dict:
    return {
        "organization": identity.pop("organization"),
        "model": identity.pop("model"),
        "model_organization": identity.pop("model_organization"),
        **identity,
        "question_set": question_set,
        "forecast_due_date": question_set[:10],
        "forecasts": forecasts,
    }


def seed_round(bucket: LocalBucket, n: int = 8, n_external: int = 0) -> dict[str, bytes]:
    """Write the bank, the round's forecast files and two other rounds to the bucket.

    Args:
      bucket (LocalBucket): The local bucket fixture
      n (int): Questions per source in the question set
      n_external (int): More external forecast files, each a copy of the first with its own name

    Returns:
      question_sets (dict[str, bytes]): The round's published question set files by name
    """
    llm, human = [], []
    for source in MARKET_SOURCES_IN_SET:
        rows, series = _market_questions(source, n)
        bucket.seed_questions(source, make_question_df(rows).to_dict("records"))
        for qid, values in series.items():
            bucket.seed_resolution_file(source, qid, values)
        llm += [_question_set_row(row, source, "N/A") for row in rows]
        human += [_question_set_row(row, source, "N/A") for row in rows[: n // 2]]
        if source == "metaculus":
            for pair in ((0, 1), (1, 2), (2, 3)):
                combo = {
                    "id": [rows[pair[0]]["id"], rows[pair[1]]["id"]],
                    "question": f"Both {pair}?",
                    "url": "N/A",
                }
                llm.append(_question_set_row(combo, source, "N/A"))
    for source in DATASET_SOURCES_IN_SET:
        rows, series = _dataset_questions(source, n)
        bucket.seed_questions(source, make_question_df(rows).to_dict("records"))
        for qid, values in series.items():
            bucket.seed_resolution_file(source, qid, values)
        llm += [_question_set_row(row, source, DATASET_RESOLUTION_DATES) for row in rows]
        human += [
            _question_set_row(row, source, DATASET_RESOLUTION_DATES) for row in rows[: n // 2]
        ]
        if source == "fred":
            combo = {"id": [rows[0]["id"], rows[1]["id"]], "question": "Both?", "url": "N/A"}
            llm.append(_question_set_row(combo, source, DATASET_RESOLUTION_DATES))

    # Sources the round does not ask about: the job loads every source's bank all the same.
    bucket.seed_questions("acled", make_question_df([{"id": "acled-0"}]).to_dict("records"))
    bucket.seed_fetch(
        "acled",
        make_acled_fetch_df(
            [
                {"event_id_cnty": "SOM1", "event_date": "2025-03-01"},
                {"event_id_cnty": "SOM2", "event_date": "2025-03-02"},
            ]
        ).to_dict("records"),
    )
    for source in ("serpapi", "wikipedia", "yfinance"):
        bucket.seed_questions(source, make_question_df([{"id": f"{source}-0"}]).to_dict("records"))
        bucket.seed_resolution_file(
            source, f"{source}-0", [{"id": f"{source}-0", "date": "2025-03-01", "value": 1.0}]
        )

    question_sets = {
        f"{DUE}-llm.json": {"forecast_due_date": DUE, "question_set": f"{DUE}-llm.json"},
        f"{DUE}-human.json": {"forecast_due_date": DUE, "question_set": f"{DUE}-human.json"},
    }
    question_sets[f"{DUE}-llm.json"]["questions"] = llm
    question_sets[f"{DUE}-human.json"]["questions"] = human

    llm_set, human_set = f"{DUE}-llm.json", f"{DUE}-human.json"
    external = _forecasts(llm)
    external += [
        {"id": "x", "source": "unknown", "forecast": 0.5, "resolution_date": None},
        {"id": llm[0]["id"], "source": llm[0]["source"], "forecast": 1.5},
        {
            "id": "FRED0",
            "source": "FRED",
            "forecast": 0.3,
            "resolution_date": "2025-03-10T00:00:00",
        },
    ]
    files = {
        "Broken.invalid-json": "{not json",
        "Broken.missing-fields": {"organization": "Broken", "forecasts": [{"id": "a"}]},
        "OrgA.model-a": _forecast_file(
            llm_set, external, organization="OrgA", model="Model A", model_organization="OrgA"
        ),
        "OrgB.model-b": _forecast_file(
            llm_set,
            _forecasts(llm, skip_every=3),
            organization="OrgB",
            model="Model B",
            model_organization="OrgB",
            leaderboard_eligible=False,
        ),
        "ForecastBench.imputed": _forecast_file(
            llm_set,
            _forecasts(llm, markets=False),
            organization="ForecastBench",
            model="Imputed Forecaster",
            model_organization="ForecastBench",
        ),
        "ForecastBench.naive": _forecast_file(
            llm_set,
            _forecasts(llm, markets=False),
            organization="ForecastBench",
            model="Naive Forecaster",
            model_organization="ForecastBench",
        ),
        "ForecastBench.superforecaster": _forecast_file(
            human_set,
            _forecasts(human, skip_every=5),
            organization="ForecastBench",
            model="Superforecaster median forecast",
            model_organization="ForecastBench",
        ),
    }
    for variant in ("zero-shot", "zero-shot-with-freeze-values"):
        files[f"ForecastBench.gpt-5-mini-2025-08-07-{variant}"] = _forecast_file(
            llm_set,
            _forecasts(llm, skip_every=7),
            organization="ForecastBench",
            model=f"gpt-5-mini-2025-08-07-{variant}",
            model_organization=LLM_RUN["model_organization"],
            model_run_key=LLM_RUN["model_run_key"],
            model_run_slug=LLM_RUN["model_run_slug"],
            forecast_variant_key=variant,
        )
    for k in range(n_external):
        files[f"OrgC{k:03d}.model"] = _forecast_file(
            llm_set,
            _forecasts(llm, skip_every=11 + k % 5),
            organization=f"OrgC{k:03d}",
            model="Model C",
            model_organization=f"OrgC{k:03d}",
        )
    for name, content in files.items():
        path = (
            bucket.root / bucket.bucket_names["FORECAST_SETS_BUCKET"] / DUE / f"{DUE}.{name}.json"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content if isinstance(content, str) else json.dumps(content, indent=4))
    bucket.seed_forecast_set(DUE, f"TEST.{DUE}.OrgA.test.json", files["OrgA.model-a"])
    for other in (EARLIER_ROUND, RECENT_ROUND):
        bucket.seed_forecast_set(
            other,
            f"{other}.OrgA.model-a.json",
            _forecast_file(
                f"{other}-llm.json",
                [],
                organization="OrgA",
                model="Model A",
                model_organization="OrgA",
            ),
        )

    return {
        name: json.dumps(content, indent=4, ensure_ascii=False).encode()
        for name, content in question_sets.items()
    }


class _RawQuestionSets(urllib.request.BaseHandler):
    """Serve the published question set files at their raw GitHub URLs; 404 for any other."""

    handler_order = 100  # ahead of the default HTTPS handler, which would reach the network

    def __init__(self, files: dict[str, bytes]) -> None:
        self.files = files

    def https_open(self, request: urllib.request.Request) -> urllib.response.addinfourl:
        url = request.full_url
        name = unquote(url.removeprefix(f"{RAW_BASE_URL}/"))
        if not url.startswith(f"{RAW_BASE_URL}/") or name not in self.files:
            raise urllib.error.HTTPError(url, 404, "Not Found", email.message.Message(), None)
        response = urllib.response.addinfourl(
            io.BytesIO(self.files[name]), email.message.Message(), url, 200
        )
        response.msg = "OK"
        return response


def serve_question_sets(files: dict[str, bytes]) -> urllib.request.OpenerDirector:
    """Return an opener that serves the files; `urllib.request.install_opener` puts it in use."""
    return urllib.request.build_opener(_RawQuestionSets(files))
