"""`ForecastingBenchmark.run_llm_forecasts` on the fakes.

The question set due 2026-05-10 holds two fred series and three metaculus markets; it is
forecast on that night. The model answers from a script by question; the extraction model too.
"""

import logging
import re
from collections.abc import Callable
from datetime import date
from typing import Any

import pytest

from benchmarks.binary import binary
from core.protocols import Deps
from core.run_mode import RunMode
from core.stage import Task
from core.types import SourceType
from tests.factories import make_question_set_file
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLLMClient,
    FakeNotifier,
)

DUE = "2026-05-10"
NIGHT = date.fromisoformat(DUE)
STEM = f"{DUE}.ForecastBench.FakeProvider.FakeLab.fake-model-run-variant-01"
FINAL = f"{DUE}/{STEM}-zero-shot-with-freeze-values.json"
TRANSCRIPT = f"{DUE}/prod/{STEM}"
SOURCE_TYPES = {"fred": SourceType.DATASET, "metaculus": SourceType.MARKET}


def question(qid: str, source: str) -> dict:
    dataset = source == "fred"
    return {
        "id": qid,
        "source": source,
        "question": f"Will [{qid}] rise by {{resolution_date}} after {{forecast_due_date}}?"
        if dataset
        else f"Will [{qid}] resolve Yes?",
        "resolution_criteria": "Criteria.",
        "background": "Background.",
        "market_info_open_datetime": "N/A" if dataset else "2026-01-01",
        "market_info_close_datetime": "N/A" if dataset else "2026-07-01",
        "market_info_resolution_criteria": "N/A",
        "url": f"https://example.com/{qid}",
        "freeze_datetime": "2026-04-30",
        "freeze_datetime_value": "1.5",
        "freeze_datetime_value_explanation": "The value.",
        "source_intro": "Intro.",
        "resolution_dates": ["2026-05-17", "2026-06-09"] if dataset else "N/A",
    }


QUESTIONS = [
    question("m1", "metaculus"),
    question("f1", "fred"),
    question("m2", "metaculus"),
    question("f2", "fred"),
    question("m3", "metaculus"),
]
# The forecast model's answers by question; an exception is the call's failure.
ANSWERS: dict[str, str | Exception] = {
    "f1": "*0.1* *0.2*",
    "f2": "[f2] about 0.3 then 0.4",
    "m1": "*0.5*",
    "m2": RuntimeError("down"),
    "m3": "[m3] say 0.6",
}
EXTRACTIONS = {"f2": "[0.3, 0.4]", "m3": "[0.6]"}


def _question_id(prompt: str) -> str:
    match = re.search(r"\[([a-z0-9]+)\]", prompt)
    assert match is not None
    return match.group(1)


def forecast_answer(prompt: str) -> str:
    answer = ANSWERS[_question_id(prompt)]
    if isinstance(answer, Exception):
        raise answer
    return answer


def extraction_answer(prompt: str) -> str:
    return EXTRACTIONS[_question_id(prompt)]


@pytest.fixture()
def run(monkeypatch):
    """Return a function that runs the step on a fresh set of fakes, and returns them."""
    monkeypatch.setenv("TEST_OR_PROD", "PROD")

    def _run(
        questions: list[dict] = QUESTIONS,
        night: date = NIGHT,
        published: date | None = NIGHT,
        **llm_options: Any,
    ) -> tuple[Deps, Callable[[], None]]:
        storage = FakeBenchmarkStorage()
        for audience in ("llm", "human"):
            storage.question_set_files[("binary", f"{DUE}-{audience}.json")] = (
                make_question_set_file(DUE, audience, questions)
            )
        if published is not None:
            # Released on that due date, as `publish_question_set` stages a set.
            storage.published_question_sets[("binary", published)] = storage.question_set_files[
                ("binary", f"{DUE}-llm.json")
            ]
        deps = Deps(
            benchmark_storage=storage,
            datasets_repository=FakeDatasetsRepository(),
            notifier=FakeNotifier(),
            forecaster_identities=FakeForecasterIdentities(),
            sources={},
            llm=FakeLLMClient(forecast_answer, **llm_options),
            extraction_llm=FakeLLMClient(
                extraction_answer, model_run="extract-run-variant-01", slug="extract"
            ),
            source_types=SOURCE_TYPES,
        )
        task = Task(night=night, stage="binary.run_llm_forecasts", unit=binary, key="fake")
        return deps, lambda: binary.run_llm_forecasts(task, deps)

    return _run


def test_the_step_stores_one_forecast_file_of_every_question_that_was_forecast(run):
    deps, step = run()

    step()

    assert list(deps.benchmark_storage.forecast_files) == [FINAL]
    stored = deps.benchmark_storage.forecast_files[FINAL]
    assert {key: value for key, value in stored.items() if key != "forecasts"} == {
        "organization": "ForecastBench",
        "model": "fake-model-zero-shot-with-freeze-values",
        "model_organization": "FakeLab",
        "model_run_key": "fake-model-run-variant-01",
        "model_run_slug": "fake-model",
        "forecast_variant_key": "zero-shot-with-freeze-values",
        "question_set": f"{DUE}-llm.json",
        "forecast_due_date": DUE,
    }
    assert [
        (row["id"], row["resolution_date"], row["forecast"]) for row in stored["forecasts"]
    ] == [
        ("f1", "2026-05-17", 0.1),
        ("f1", "2026-06-09", 0.2),
        ("f2", "2026-05-17", 0.3),
        ("f2", "2026-06-09", 0.4),
        ("m1", None, 0.5),
        ("m3", None, 0.6),
    ]


def test_only_the_answers_that_do_not_parse_go_to_the_extraction_model(run):
    deps, step = run()

    step()

    assert sorted(_question_id(p) for p in deps.extraction_llm.prompts) == ["f2", "m3"]
    assert sorted(_question_id(p) for p in deps.llm.prompts) == ["f1", "f2", "m1", "m2", "m3"]


def test_the_prompts_give_the_night_as_today_and_as_the_set_s_due_date_in_dataset_questions(run):
    deps, step = run()

    step()

    for prompt in deps.llm.prompts:
        assert "Today's Date: 2026-05-10" in prompt
    f1 = next(p for p in deps.llm.prompts if "[f1]" in p)
    assert "Will [f1] rise by each of the resolution dates provided below after 2026-05-10?" in f1


def test_every_call_is_recorded_in_the_transcript_which_is_stored_at_the_end(run):
    deps, step = run()

    step()

    calls = deps.benchmark_storage.stored_llm_call_transcripts[TRANSCRIPT]
    assert [(c["call_index"], c["role"], c["question_id"]) for c in calls] == [
        (1, "forecast", "f1"),
        (2, "forecast", "f2"),
        (3, "extract", "f2"),
        (4, "forecast", "m1"),
        (5, "forecast", "m2"),
        (6, "forecast", "m3"),
        (7, "extract", "m3"),
    ]
    failed = calls[4]
    assert (failed["response"], failed["error"]) == (None, "RuntimeError: down")
    assert (calls[2]["model_run_key"], calls[2]["model_run_slug"]) == (
        "extract-run-variant-01",
        "extract",
    )


def test_each_call_is_recorded_with_the_model_run_that_answered_it(run):
    """A run's lab and its provider differ for many model runs, so each is recorded as itself."""
    deps, step = run()

    step()

    calls = deps.benchmark_storage.stored_llm_call_transcripts[TRANSCRIPT]
    identity = ["provider", "lab", "model_run_key", "model_run_slug", "provider_model_id"]
    assert {(c["role"], *(c[key] for key in identity)) for c in calls} == {
        (
            "forecast",
            "FakeProvider",
            "FakeLab",
            "fake-model-run-variant-01",
            "fake-model",
            "fake-model-id",
        ),
        (
            "extract",
            "FakeProvider",
            "FakeLab",
            "extract-run-variant-01",
            "extract",
            "fake-model-id",
        ),
    }


def test_a_run_whose_files_are_all_stored_stops_before_the_keys_and_calls_nothing(run, caplog):
    deps, step = run()
    deps.benchmark_storage.forecast_files[FINAL] = {"stored": True}

    with caplog.at_level(logging.WARNING):
        step()

    assert deps.benchmark_storage.forecast_files == {FINAL: {"stored": True}}
    assert deps.llm.prepared == 0
    assert deps.llm.prompts == []
    assert deps.benchmark_storage.llm_call_transcripts == {}
    assert caplog.messages[-1] == (
        "All final forecast files already exist: Remote forecast file already exists: "
        f"{FINAL}. Exiting LLM forecast run without overwriting."
    )


def test_the_keys_are_set_up_once_and_a_missing_key_stops_the_run_before_any_call(run):
    deps, step = run(missing_keys=("FakeProvider",))

    with pytest.raises(ValueError, match="FakeProvider"):
        step()

    assert deps.llm.prepared == 1
    assert deps.llm.prompts == []
    assert deps.benchmark_storage.llm_call_transcripts == {}


@pytest.mark.parametrize("test_or_prod", ["TEST", "prod-ish", None])
def test_a_test_run_forecasts_two_questions_of_each_type_and_names_its_files_so(
    run, monkeypatch, test_or_prod
):
    if test_or_prod is None:
        monkeypatch.delenv("TEST_OR_PROD")
    else:
        monkeypatch.setenv("TEST_OR_PROD", test_or_prod)
    deps, step = run()

    step()

    test_final = f"{DUE}/TEST.{STEM}-zero-shot-with-freeze-values.json"
    assert list(deps.benchmark_storage.forecast_files) == [test_final]
    assert sorted(_question_id(p) for p in deps.llm.prompts) == ["f1", "f2", "m1", "m2"]
    assert list(deps.benchmark_storage.stored_llm_call_transcripts) == [f"{DUE}/test/TEST.{STEM}"]


def test_a_prod_run_is_named_in_any_case(run, monkeypatch):
    monkeypatch.setenv("TEST_OR_PROD", "Prod")
    deps, step = run()

    step()

    assert list(deps.benchmark_storage.forecast_files) == [FINAL]


def test_a_variant_without_a_market_forecast_fails_and_its_transcript_is_stored(run):
    markets_fail = [q for q in QUESTIONS if q["id"] in ("f1", "m2")]
    deps, step = run(questions=markets_fail)

    with pytest.raises(RuntimeError, match="No market forecasts"):
        step()

    assert deps.benchmark_storage.forecast_files == {}
    calls = deps.benchmark_storage.stored_llm_call_transcripts[TRANSCRIPT]
    assert [c["question_id"] for c in calls] == ["f1", "m2"]


def test_a_question_of_an_unknown_source_fails_after_the_keys_with_no_transcript(run):
    deps, step = run(questions=[*QUESTIONS, question("x1", "elsewhere")])

    with pytest.raises(ValueError, match="Unknown question sources: elsewhere"):
        step()

    assert deps.llm.prepared == 1
    assert deps.benchmark_storage.stored_llm_call_transcripts == {}


def test_a_question_set_published_and_missing_from_storage_on_the_night_fails_the_run(run):
    deps, step = run(night=date(2026, 5, 12), published=date(2026, 5, 12))

    with pytest.raises(FileNotFoundError, match="2026-05-12-llm.json"):
        step()

    assert deps.llm.prepared == 0
    assert deps.benchmark_storage.forecast_files == {}


@pytest.mark.parametrize(
    "test_or_prod",
    [None, "", "TEST", "test", "DEV", "PROD", "prod", "Prod", "PrOd", " PROD", "PROD\n"],
)
def test_the_step_reads_the_run_mode_as_the_entry_point_logs_it(run, monkeypatch, test_or_prod):
    """The entry point logs the run mode `core.run_mode` reads; the step names its files by it."""
    if test_or_prod is None:
        monkeypatch.delenv("TEST_OR_PROD")
    else:
        monkeypatch.setenv("TEST_OR_PROD", test_or_prod)
    deps, step = run()

    step()

    test_final = f"{DUE}/TEST.{STEM}-zero-shot-with-freeze-values.json"
    expected = test_final if RunMode.from_string(test_or_prod).is_test else FINAL
    assert list(deps.benchmark_storage.forecast_files) == [expected]


@pytest.mark.parametrize(
    "published", [None, date(2026, 4, 26)], ids=["not published", "another set published"]
)
def test_a_set_not_published_on_the_night_is_not_forecast_and_nothing_is_set_up(
    run, caplog, published
):
    """The set is stored and was not released on its due date: the step stops before anything."""
    deps, step = run(published=published)

    with caplog.at_level(logging.INFO):
        step()

    assert deps.benchmark_storage.forecast_files == {}
    assert deps.benchmark_storage.llm_call_transcripts == {}
    assert deps.benchmark_storage.stored_llm_call_transcripts == {}
    assert deps.llm.prepared == 0
    assert deps.llm.prompts == [] and deps.extraction_llm.prompts == []
    assert deps.notifier.warnings == []
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [
        (
            "WARNING",
            "The binary question set due 2026-05-10 was not published; no LLM forecasts are made.",
        )
    ]


def test_a_set_not_published_is_not_read(run):
    """Without its files in storage, a read would fail; the step returns before one."""
    deps, step = run(published=None)
    deps.benchmark_storage.question_set_files.clear()

    step()

    assert deps.benchmark_storage.forecast_files == {}
