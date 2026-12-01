"""One LLM forecast task on a fixture question set, with every model answer scripted.

`QUESTION_SET` is a published LLM question set, due `DUE`, with dataset and market questions from
several sources. `ScriptedModel` stands in for the provider call of fri-utils,
`utils.llm.model_registry.get_response`, which every model run's `get_response` reaches, so the job
builds and logs each request as it would against a provider. It answers each question from
`ANSWERS`: an answer that parses, one the extraction model has to repair, one whose extraction
fails, one whose extraction call raises, an empty one, and a call that raises.

The questions are forecast on threads, and the transcript numbers each call in the order the
calls finish. `ScriptedModel` holds each call back until every question before it has been logged
as done, through `ProgressTurnstile`, a logging handler, so the calls finish in question order and
the transcript's bytes are fixed. The code under test is not changed for that.
"""

import json
import logging
import re
import threading
from datetime import date

DUE = "2026-05-10"
TODAY = date(2026, 5, 10)
EXTRACTION_PROMPT_START = "\nYou are extracting probabilities from text."

_RESOLUTION_DATES = ["2026-05-17", "2026-06-09", "2026-08-08", "2026-11-06", "2027-05-10"]


def _dataset_question(source: str, qid: str, background: str) -> dict:
    return {
        "id": qid,
        "source": source,
        "question": f"Will [{qid}] be higher on {{resolution_date}} than on {{forecast_due_date}}?",
        "resolution_criteria": f"Resolves to the value {source} publishes.",
        "background": background,
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "market_info_resolution_criteria": "N/A",
        "url": f"https://example.com/{source}/{qid}",
        "freeze_datetime": "2026-04-30T00:00:00+00:00",
        "freeze_datetime_value": "101.5",
        "freeze_datetime_value_explanation": f"The latest value of {qid}.",
        "source_intro": f"{source} publishes a series.",
        "resolution_dates": _RESOLUTION_DATES[:2] if source == "fred" else _RESOLUTION_DATES,
    }


def _market_question(source: str, qid: str, criteria: str) -> dict:
    return {
        "id": qid,
        "source": source,
        "question": f"Will [{qid}] resolve Yes?",
        "resolution_criteria": "Resolves as the market does.",
        "background": f"A market on {source}.",
        "market_info_open_datetime": "2026-03-01T00:00:00+00:00",
        "market_info_close_datetime": "2026-07-01T00:00:00+00:00",
        "market_info_resolution_criteria": criteria,
        "url": f"https://example.com/{source}/{qid}",
        "freeze_datetime": "2026-04-30T00:00:00+00:00",
        "freeze_datetime_value": "0.37",
        "freeze_datetime_value_explanation": "The market's price.",
        "source_intro": f"{source} is a prediction market.",
        "resolution_dates": "N/A",
    }


DATASET_QUESTIONS = [
    _dataset_question("fred", "fred-clean", "A series of the Fed, café prices included."),
    _dataset_question("acled", "acled-repaired", "Conflict events."),
    _dataset_question("dbnomics", "dbnomics-unparsed", "A statistics series."),
    _dataset_question("yfinance", "yfinance-call-raises", "A stock's close."),
    _dataset_question("wikipedia", "wikipedia-empty", "A page's table."),
]
MARKET_QUESTIONS = [
    _market_question("metaculus", "metaculus-clean", "N/A"),
    _market_question("polymarket", "polymarket-repaired", "Resolves on the UMA oracle."),
    _market_question("kalshi", "kalshi-extraction-raises", "N/A"),
    _market_question("manifold", "manifold-empty", "N/A"),
    _market_question("infer", "infer-call-raises", "N/A"),
    _market_question("kalshi", "kalshi-clean", "Settles on the exchange's rule."),
]
# Markets first, as a published set is ordered, so the test mode's cut takes from both halves.
QUESTION_SET = {
    "forecast_due_date": DUE,
    "question_set": f"{DUE}-llm.json",
    "questions": [*MARKET_QUESTIONS, *DATASET_QUESTIONS],
}

# Each question's answer: the forecast model's, then the extraction model's. An exception is
# raised by the call; None means the call is not expected.
ANSWERS: dict[str, tuple[object, object]] = {
    "fred-clean": ("*0.11* *0.12*", None),
    "acled-repaired": (
        "[acled-repaired] My forecasts: 0.21, then 0.22, 0.23, 0.24 and 0.25.",
        "[0.21, 0.22, 0.23, 0.24, 0.25]",
    ),
    "dbnomics-unparsed": ("[dbnomics-unparsed] I would rather not say.", "I cannot tell."),
    "yfinance-call-raises": (RuntimeError("the provider is down"), None),
    "wikipedia-empty": ("", None),
    "metaculus-clean": ("*0.42*", None),
    "polymarket-repaired": ("[polymarket-repaired] ```\nabout 0.61\n```", "[0.61]"),
    "kalshi-extraction-raises": (
        "[kalshi-extraction-raises] Hard to say.",
        TimeoutError("the extraction timed out"),
    ),
    "manifold-empty": ("   ", None),
    "infer-call-raises": (ConnectionError("connection reset"), None),
    "kalshi-clean": ("*0.05*", None),
}

_QUESTION_ID = re.compile(r"\[([a-z]+-[a-z-]+)\]")


def question_set_bytes(question_set: dict) -> bytes:
    """Return a question set as the datasets repository publishes it."""
    return json.dumps(question_set, indent=4, ensure_ascii=False).encode()


def completion_order(questions: list[dict], source_types: dict[str, str]) -> list[str]:
    """Return the ids in the order the task finishes them: the dataset questions, then the markets."""
    dataset = [q["id"] for q in questions if source_types[q["source"]] == "dataset"]
    market = [q["id"] for q in questions if source_types[q["source"]] == "market"]
    return dataset + market


class ProgressTurnstile(logging.Handler):
    """Let the calls of one question at a time through, in the order given.

    A question is done when the task logs its progress line, which it does after the question's
    last call is recorded, whatever happened to it.
    """

    def __init__(self, order: list[str]) -> None:
        super().__init__(level=logging.INFO)
        self.order = order
        self.position = 0
        self.condition = threading.Condition()
        self.timed_out: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if not message.startswith("LLM forecast progress "):
            return
        question_id = message.rsplit("question_id=", 1)[1]
        with self.condition:
            if self.position < len(self.order) and self.order[self.position] == question_id:
                self.position += 1
                self.condition.notify_all()

    def wait_for(self, question_id: str) -> None:
        with self.condition:
            ready = self.condition.wait_for(
                lambda: (
                    self.position < len(self.order) and self.order[self.position] == question_id
                ),
                timeout=10,
            )
            if not ready:
                self.timed_out.append(question_id)


class ScriptedModel:
    """`utils.llm.model_registry.get_response`, answering from `ANSWERS` and recording each call."""

    def __init__(self, turnstile: ProgressTurnstile) -> None:
        self.turnstile = turnstile
        self.calls: list[dict] = []
        self._lock = threading.Lock()

    def __call__(self, provider, model_id, prompt, options=None) -> str:
        question_id = _QUESTION_ID.search(prompt).group(1)
        self.turnstile.wait_for(question_id)
        role = "extract" if prompt.startswith(EXTRACTION_PROMPT_START) else "forecast"
        with self._lock:
            self.calls.append(
                {
                    "provider": provider.name,
                    "model_id": model_id,
                    "role": role,
                    "question_id": question_id,
                    "prompt": prompt,
                    "options": json.loads(json.dumps(options, sort_keys=True)),
                }
            )
        answer = ANSWERS[question_id][0 if role == "forecast" else 1]
        if answer is None:
            raise AssertionError(f"Unexpected {role} call for {question_id}")
        if isinstance(answer, Exception):
            raise answer
        return answer
