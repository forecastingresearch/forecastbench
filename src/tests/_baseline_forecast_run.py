"""One forecast due date of the baseline forecasters job.

`question_set_files` returns the LLM question set due `DUE` and the `latest-llm.json` pointer to
it, as the datasets repository serves them; `tests._resolve_round.serve_question_sets` serves them
over the raw GitHub URLs the job reads.

The set holds market questions of four market sources, one a combination question in the old
format (`id` a list of two ids), and dataset questions of every dataset source, with one and with
several resolution dates: an ACLED question, a yfinance pair, two SerpApi series and a Wikipedia
page. Its rows are in no order the job keeps.
"""

import hashlib
import json
from datetime import date, timedelta

DUE = "2026-05-10"
TODAY = date(2026, 5, 10)

ACLED_ID = hashlib.sha256(b"acled-somalia-battles").hexdigest()
WIKIPEDIA_ID = hashlib.sha256(b"wikipedia-fide-elo").hexdigest()


def _after_due(days: int) -> str:
    return (TODAY + timedelta(days=days)).isoformat()


# (id, source, resolution dates or "N/A"), in the order of the published set.
QUESTIONS: list[tuple[object, str, object]] = [
    ("p1", "polymarket", "N/A"),
    ("GDPC1", "fred", [_after_due(7), _after_due(30)]),
    ("k1", "kalshi", "N/A"),
    ("ECB_FM_X", "dbnomics", [_after_due(7), _after_due(30), _after_due(90)]),
    ("m1", "metaculus", "N/A"),
    (["m1", "m2"], "metaculus", "N/A"),
    (ACLED_ID, "acled", [_after_due(7)]),
    ("s1", "serpapi", [_after_due(7), _after_due(30)]),
    ("s_short", "serpapi", [_after_due(7)]),
    (WIKIPEDIA_ID, "wikipedia", [_after_due(30)]),
    ("AAPL_MSFT", "yfinance", [_after_due(7), _after_due(90)]),
    ("k2", "kalshi", "N/A"),
    ("mf1", "manifold", "N/A"),
]


def _question_set_row(qid: object, source: str, resolution_dates: object) -> dict:
    return {
        "id": qid,
        "source": source,
        "question": f"Will {qid} resolve Yes?",
        "resolution_criteria": "Resolves as the source says.",
        "background": "N/A",
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "market_info_resolution_criteria": "N/A",
        "url": "https://example.com",
        "freeze_datetime": "2026-04-30T00:00:00+00:00",
        "freeze_datetime_value": "0.5",
        "freeze_datetime_value_explanation": "The value at the freeze.",
        "source_intro": "N/A",
        "resolution_dates": resolution_dates,
    }


def question_set_files(questions: list[tuple[object, str, object]] | None = None) -> dict:
    """Return the published question set due `DUE` and the `latest-llm.json` pointer to it.

    Args:
      questions (list | None): (id, source, resolution dates) of each question; `QUESTIONS` when
        None
    """
    rows = [_question_set_row(*q) for q in (QUESTIONS if questions is None else questions)]
    question_set = {
        "forecast_due_date": DUE,
        "question_set": f"{DUE}-llm.json",
        "questions": rows,
    }
    return {
        "latest-llm.json": f"{DUE}-llm.json".encode(),
        f"{DUE}-llm.json": json.dumps(question_set, indent=4, ensure_ascii=False).encode(),
    }
