import json
import logging
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from main import smoke_test
from tests.factories import make_question_set_file, make_question_set_row


def test_select_model_runs_defaults_to_all():
    runs = [
        SimpleNamespace(model_run_key="a-run-variant-01", slug="a"),
        SimpleNamespace(model_run_key="b-run-variant-01", slug="b"),
    ]
    assert smoke_test.select_model_runs(runs, None) == runs


def test_select_model_runs_selects_by_model_run_key():
    selected_run = SimpleNamespace(model_run_key="b-run-variant-01", slug="b")
    runs = [
        SimpleNamespace(model_run_key="a-run-variant-01", slug="a"),
        selected_run,
    ]

    assert smoke_test.select_model_runs(runs, ["b-run-variant-01"]) == [selected_run]


def test_select_model_runs_resolves_explicit_keys_from_available_registry():
    configured_runs = [SimpleNamespace(model_run_key="a-run-variant-01", slug="a")]
    requested_run = SimpleNamespace(model_run_key="c-run-variant-03", slug="c")
    available_runs = [*configured_runs, requested_run]

    assert smoke_test.select_model_runs(
        configured_runs,
        ["c-run-variant-03"],
        available_model_runs=available_runs,
    ) == [requested_run]


def test_select_model_runs_rejects_slug_values():
    runs = [SimpleNamespace(model_run_key="a-run-variant-01", slug="a")]
    with pytest.raises(ValueError, match="Unknown model run key"):
        smoke_test.select_model_runs(runs, ["a"])


def test_select_model_runs_rejects_missing_key():
    runs = [SimpleNamespace(model_run_key="a-run-variant-01", slug="a")]
    with pytest.raises(ValueError, match="missing-run-variant-01"):
        smoke_test.select_model_runs(runs, ["missing-run-variant-01"])


def test_select_questions_takes_deterministic_dataset_and_market_prefixes():
    questions = [
        {"id": "market-b", "source": "metaculus"},
        {"id": "dataset-b", "source": "fred"},
        {"id": "market-a", "source": "manifold"},
        {"id": "dataset-a", "source": "acled"},
        {"id": "dataset-c", "source": "wikipedia"},
        {"id": "market-c", "source": "polymarket"},
    ]

    selected = smoke_test.select_questions(questions, sample_size=2)

    assert selected == [
        {"id": "dataset-a", "source": "acled"},
        {"id": "dataset-b", "source": "fred"},
        {"id": "market-a", "source": "manifold"},
        {"id": "market-b", "source": "metaculus"},
    ]


def test_select_questions_rejects_invalid_or_empty_selection():
    with pytest.raises(ValueError, match="at least 1"):
        smoke_test.select_questions([{"id": "a", "source": "fred"}], sample_size=0)

    with pytest.raises(ValueError, match="No questions selected"):
        smoke_test.select_questions([], sample_size=1)


def test_exit_code_for_results_fails_on_empty_or_any_failure():
    assert smoke_test.exit_code_for_results([]) == 1
    assert smoke_test.exit_code_for_results([SimpleNamespace(status=smoke_test.PASS)]) == 0
    assert smoke_test.exit_code_for_results([SimpleNamespace(status=smoke_test.FAIL)]) == 1


def test_run_smoke_test_continues_after_model_failure(monkeypatch):
    model_runs = [
        SimpleNamespace(
            slug="bad",
            lab=SimpleNamespace(name="Lab"),
            provider=SimpleNamespace(name="Provider"),
        ),
        SimpleNamespace(
            slug="good",
            lab=SimpleNamespace(name="Lab"),
            provider=SimpleNamespace(name="Provider"),
        ),
    ]
    questions = [{"id": "q1", "source": "manifold"}]
    run_calls = []

    def run_one(**kwargs):
        run_calls.append(kwargs)
        if kwargs["model_run"].slug == "bad":
            raise RuntimeError("provider unavailable")
        return [
            SimpleNamespace(
                local_filename="/tmp/smoke/good.json",
                rows=[{"id": "q1", "forecast": 0.5}],
            )
        ]

    monkeypatch.setattr(smoke_test, "_forecast_model_run", run_one)

    smoke_run = smoke_test.run_smoke_test(
        model_runs=model_runs,
        question_set=SimpleNamespace(
            forecast_due_date="2026-05-10",
            question_set_filename="2026-05-10-llm.json",
            questions=questions,
        ),
        output_dir="/tmp/smoke",
    )

    assert [result.status for result in smoke_run.results] == [smoke_test.FAIL, smoke_test.PASS]
    assert smoke_run.forecast_file_paths == ["/tmp/smoke/good.json"]
    assert [
        {
            "model_run": call["model_run"].slug,
            "output_dir": call["output_dir"],
            "is_test": call["is_test"],
            "raise_on_question_error": call["raise_on_question_error"],
        }
        for call in run_calls
    ] == [
        {
            "model_run": "bad",
            "output_dir": "/tmp/smoke",
            "is_test": True,
            "raise_on_question_error": False,
        },
        {
            "model_run": "good",
            "output_dir": "/tmp/smoke",
            "is_test": True,
            "raise_on_question_error": False,
        },
    ]


def test_run_smoke_test_writes_partial_files_and_reports_incomplete_rows(monkeypatch):
    model_run = SimpleNamespace(
        slug="partial",
        lab=SimpleNamespace(name="Lab"),
        provider=SimpleNamespace(name="Provider"),
    )
    run_calls = []

    def run_one(**kwargs):
        run_calls.append(kwargs)
        return [
            SimpleNamespace(
                local_filename="/tmp/smoke/partial.json",
                rows=[
                    {"id": "dataset-1", "forecast": 0.2, "resolution_date": "2026-06-14"},
                    {"id": "market-1", "forecast": 0.4, "resolution_date": None},
                ],
            )
        ]

    monkeypatch.setattr(smoke_test, "_forecast_model_run", run_one)

    smoke_run = smoke_test.run_smoke_test(
        model_runs=[model_run],
        question_set=SimpleNamespace(
            forecast_due_date="2026-05-10",
            question_set_filename="2026-05-10-llm.json",
            questions=[
                {
                    "id": "dataset-1",
                    "source": "fred",
                    "resolution_dates": ["2026-06-14", "2026-07-07"],
                },
                {"id": "market-1", "source": "manifold"},
            ],
        ),
        output_dir="/tmp/smoke",
    )

    assert run_calls[0]["raise_on_question_error"] is False
    assert smoke_run.forecast_file_paths == ["/tmp/smoke/partial.json"]
    assert smoke_run.results[0].status == smoke_test.FAIL
    assert smoke_run.results[0].error_type == "PartialForecast"
    assert smoke_run.results[0].error_message == (
        "Expected 3 rows per forecast file; /tmp/smoke/partial.json has 2."
    )


def test_expected_rows_per_forecast_file_counts_market_questions_once():
    question_set = SimpleNamespace(
        questions=[
            {
                "id": "dataset-1",
                "source": "fred",
                "resolution_dates": ["2026-06-14", "2026-07-07"],
            },
            {
                "id": "market-1",
                "source": "manifold",
                "resolution_dates": ["2026-06-14", "2026-07-07", "2026-09-05"],
            },
        ]
    )

    assert smoke_test._expected_rows_per_forecast_file(question_set) == 3


def test_run_smoke_test_records_runtime_timing(monkeypatch):
    model_run = SimpleNamespace(
        slug="timed",
        lab=SimpleNamespace(name="Lab"),
        provider=SimpleNamespace(name="Provider"),
    )
    clock_values = iter([10.0, 12.5])

    def run_one(**kwargs):
        assert "timing_recorder" not in kwargs
        return [
            SimpleNamespace(
                local_filename="/tmp/smoke/timed.json",
                rows=[{"id": "q1", "forecast": 0.5}],
            )
        ]

    monkeypatch.setattr(smoke_test, "_forecast_model_run", run_one)
    monkeypatch.setattr(smoke_test, "perf_counter", lambda: next(clock_values))

    smoke_run = smoke_test.run_smoke_test(
        model_runs=[model_run],
        question_set=SimpleNamespace(
            forecast_due_date="2026-05-10",
            question_set_filename="2026-05-10-llm.json",
            questions=[{"id": "q1", "source": "manifold"}],
        ),
        output_dir="/tmp/smoke",
    )

    assert smoke_run.results[0].runtime_seconds == 2.5


def test_run_smoke_test_marks_empty_returned_rows_as_failure(monkeypatch):
    model_run = SimpleNamespace(
        slug="empty",
        lab=SimpleNamespace(name="Lab"),
        provider=SimpleNamespace(name="Provider"),
    )

    monkeypatch.setattr(
        smoke_test,
        "_forecast_model_run",
        lambda **kwargs: [SimpleNamespace(local_filename="/tmp/smoke/empty.json", rows=[])],
    )

    smoke_run = smoke_test.run_smoke_test(
        model_runs=[model_run],
        question_set=SimpleNamespace(
            forecast_due_date="2026-05-10",
            question_set_filename="2026-05-10-llm.json",
            questions=[{"id": "q1", "source": "manifold"}],
        ),
        output_dir="/tmp/smoke",
    )

    assert smoke_run.results[0].status == smoke_test.FAIL
    assert smoke_run.results[0].error_type == "EmptyForecast"
    assert smoke_run.forecast_file_paths == ["/tmp/smoke/empty.json"]


def test_log_results_includes_runtime_timing(caplog):
    caplog.set_level(logging.INFO, logger=smoke_test.__name__)

    smoke_test._log_results(
        smoke_test.SmokeRun(
            results=[
                smoke_test.SmokeResult(
                    model_name="timed",
                    lab="Lab",
                    provider="Provider",
                    status=smoke_test.PASS,
                    error_type="",
                    error_message="",
                    runtime_seconds=1.2345,
                )
            ],
            forecast_file_paths=["/tmp/smoke/timed.json"],
        )
    )

    assert [record.message for record in caplog.records] == [
        "model=timed lab=Lab provider=Provider status=PASS error_type= error=",
        "timing model=timed runtime_seconds=1.234",
    ]


SET_QUESTIONS = [
    make_question_set_row("dataset-2", "fred", ["2026-06-14"]),
    make_question_set_row("market-2", "metaculus", "N/A"),
    make_question_set_row("dataset-1", "acled", ["2026-06-14"]),
    make_question_set_row("market-1", "manifold", "N/A"),
    make_question_set_row("dataset-3", "wikipedia", ["2026-06-14"]),
    make_question_set_row("market-3", "polymarket", "N/A"),
]


STORED_SETS = {
    "2026-04-26": SET_QUESTIONS[:2],
    "2026-05-10": SET_QUESTIONS,
    "2026-05-24": SET_QUESTIONS[2:4],
}


@pytest.fixture(params=["bucket", "local"])
def stored_question_sets(request, monkeypatch, tmp_path):
    """Store the sets due 2026-04-26, 2026-05-10 and 2026-05-24, and return `main`'s flags.

    In the question sets bucket, or, with `--run-locally`, in the current folder, under the
    names the bucket gives them. The last set created, due 2026-05-24, is also the latest copy.
    """
    if request.param == "bucket":
        store = request.getfixturevalue("local_bucket").seed_question_set
        flags = []
    else:
        monkeypatch.chdir(tmp_path)

        def store(filename, payload):
            (tmp_path / filename).write_text(json.dumps(payload))

        flags = ["--run-locally"]

    for due, questions in STORED_SETS.items():
        for audience in ("llm", "human"):
            content = json.loads(make_question_set_file(due, audience, questions))
            store(f"{due}-{audience}.json", content)
            if due == "2026-05-24":
                store(f"latest-{audience}.json", content)
    return flags


def run_main(monkeypatch, args: list[str]) -> tuple[int, dict]:
    """Run `main` with the command line arguments, up to the model runs, which are stand-ins."""
    calls = {}
    selected_run = SimpleNamespace(
        model_run_key="b-run-variant-01",
        slug="b-slug",
        lab=SimpleNamespace(name="Lab B"),
        provider=SimpleNamespace(name="Provider B"),
    )
    configured_runs = [
        SimpleNamespace(
            model_run_key="a-run-variant-01",
            slug="a-slug",
            lab=SimpleNamespace(name="Lab A"),
            provider=SimpleNamespace(name="Provider A"),
        ),
    ]

    def configure_provider_keys(selected_runs):
        calls["configured"] = list(selected_runs)

    def run_smoke(model_runs, question_set, output_dir=smoke_test.SMOKE_OUTPUT_DIR):
        calls["smoke"] = (list(model_runs), question_set, output_dir)
        return smoke_test.SmokeRun(
            results=[
                smoke_test.SmokeResult(
                    model_name="b",
                    lab="Lab B",
                    provider="Provider B",
                    status=smoke_test.FAIL,
                    error_type="RuntimeError",
                    error_message="failed",
                )
            ],
            forecast_file_paths=["/tmp/smoke/b.json"],
        )

    monkeypatch.delenv("FORECAST_DUE_DATE", raising=False)
    monkeypatch.setattr(
        smoke_test.sys,
        "argv",
        ["smoke_test.py", "--model-run", "b-run-variant-01", "--sample-size", "2", *args],
    )
    monkeypatch.setattr(smoke_test, "_get_configured_model_runs", lambda: configured_runs)
    monkeypatch.setattr(
        smoke_test,
        "_get_llm_client_module",
        lambda: SimpleNamespace(configure_and_validate_provider_keys=configure_provider_keys),
    )
    monkeypatch.setattr(
        smoke_test,
        "_get_shared_model_runs_module",
        lambda: SimpleNamespace(MODEL_RUNS=[*configured_runs, selected_run]),
    )
    monkeypatch.setattr(smoke_test, "run_smoke_test", run_smoke)
    monkeypatch.setattr(
        smoke_test, "_new_output_dir", lambda: Path(smoke_test.SMOKE_OUTPUT_DIR) / "run-1"
    )

    with pytest.raises(SystemExit) as exc_info:
        smoke_test.main()

    assert calls["configured"] == [selected_run]
    selected_model_runs, _question_set, output_dir = calls["smoke"]
    assert selected_model_runs == [selected_run]
    assert output_dir == Path(smoke_test.SMOKE_OUTPUT_DIR) / "run-1"
    return exc_info.value.code, calls


@pytest.mark.parametrize("today", [date(2026, 5, 10), date(2026, 5, 17)], ids=str)
def test_main_without_a_due_date_samples_the_newest_set_due_by_today(
    monkeypatch, stored_question_sets, freeze_today, today
):
    """Never the set due 2026-05-24, which is not published yet, though it is the latest copy."""
    freeze_today(today)

    code, calls = run_main(monkeypatch, stored_question_sets)

    assert code == 1
    _model_runs, question_set, _output_dir = calls["smoke"]
    assert question_set.forecast_due_date == "2026-05-10"
    assert question_set.question_set_filename == "2026-05-10-llm.json"
    assert question_set.questions == [
        SET_QUESTIONS[2],
        SET_QUESTIONS[0],
        SET_QUESTIONS[3],
        SET_QUESTIONS[1],
    ]


def test_main_with_a_due_date_samples_that_question_set_though_it_is_due_later(
    monkeypatch, stored_question_sets, freeze_today
):
    freeze_today(date(2026, 5, 17))

    code, calls = run_main(
        monkeypatch, ["--forecast-due-date", "2026-05-24", *stored_question_sets]
    )

    assert code == 1
    _model_runs, question_set, _output_dir = calls["smoke"]
    assert question_set.forecast_due_date == "2026-05-24"
    assert question_set.question_set_filename == "2026-05-24-llm.json"
    assert question_set.questions == SET_QUESTIONS[2:4]


def test_main_without_a_due_date_fails_when_no_set_is_due_by_today(
    monkeypatch, stored_question_sets, freeze_today
):
    freeze_today(date(2026, 4, 25))
    monkeypatch.delenv("FORECAST_DUE_DATE", raising=False)
    monkeypatch.setattr(smoke_test.sys, "argv", ["smoke_test.py", *stored_question_sets])

    with pytest.raises(ValueError, match="due on 2026-04-25 or earlier.*--forecast-due-date"):
        smoke_test.main()


def test_the_command_line_path_forecasts_through_the_job_s_code_and_writes_only_locally(
    monkeypatch, tmp_path, freeze_today
):
    """`main()` through the real imports, on a local question set of one dataset and one market.

    The provider call of fri-utils, `utils.llm.model_registry.get_response`, answers from a
    script, and the secrets are dummies. No bucket is set up: an upload would build the GCS
    client, which the suite's guard refuses.
    """
    from utils.llm import model_registry
    from utils.llm import model_runs as shared_model_runs

    from adapters import openai_safety

    freeze_today(date(2026, 5, 10))
    question = {
        "resolution_criteria": "Criteria.",
        "background": "Background.",
        "freeze_datetime": "2026-04-30",
        "freeze_datetime_value": "0.5",
        "freeze_datetime_value_explanation": "The value.",
    }
    questions = [
        make_question_set_row(
            "d1",
            "fred",
            ["2026-06-01"],
            **question,
            question="Will d1 rise by {resolution_date} after {forecast_due_date}?",
            url="https://example.com/d1",
        ),
        make_question_set_row(
            "m1",
            "metaculus",
            "N/A",
            **question,
            question="Will m1 resolve Yes?",
            url="https://example.com/m1",
            market_info_close_datetime="2026-07-01",
        ),
    ]
    for audience in ("llm", "human"):
        (tmp_path / f"2026-05-10-{audience}.json").write_bytes(
            make_question_set_file("2026-05-10", audience, questions)
        )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(smoke_test, "SMOKE_OUTPUT_DIR", str(tmp_path / "out"))
    sent = []

    def provider_call(provider, model_id, prompt, options):
        sent.append((provider.name, model_id))
        if prompt.startswith("\nYou are extracting probabilities"):
            return "[0.6]"
        return "*0.3*" if "Will d1" in prompt else "about 0.6"

    extraction = shared_model_runs.get_model_run("gpt-6.1-terra-run-variant-07")
    saved_options = dict(extraction.options)
    monkeypatch.setattr(model_registry, "get_response", provider_call)
    monkeypatch.setattr(model_registry, "_PROVIDER_API_KEYS", {})
    monkeypatch.setattr(model_registry, "get_secret", lambda name, *a, **k: f"fake-{name}")
    monkeypatch.setattr(openai_safety, "get_secret", lambda name, *a, **k: f"fake-{name}")
    openai_safety.get_openai_safety_identifier.cache_clear()
    monkeypatch.setattr(
        smoke_test.sys,
        "argv",
        [
            "smoke_test",
            "--forecast-due-date",
            "2026-05-10",
            "--run-locally",
            "--sample-size",
            "1",
            "--model-run",
            "claude-3-5-sonnet-20241022-run-variant-01",
        ],
    )

    try:
        with pytest.raises(SystemExit) as exit_info:
            smoke_test.main()
    finally:
        extraction.options.clear()
        extraction.options.update(saved_options)
        openai_safety.get_openai_safety_identifier.cache_clear()

    assert exit_info.value.code == 0
    assert sorted(sent) == [
        ("Anthropic", "claude-3-5-sonnet-20241022"),
        ("Anthropic", "claude-3-5-sonnet-20241022"),
        ("OpenAI", "gpt-6.1-terra"),
    ]
    [output_dir] = (tmp_path / "out").iterdir()
    stem = "TEST.2026-05-10.ForecastBench.Anthropic.Anthropic.claude-3-5-sonnet-20241022-run-variant-01"
    assert sorted(path.name for path in output_dir.iterdir()) == [
        f"{stem}-zero-shot-with-freeze-values.json",
        f"{stem}.llm-calls.jsonl",
        f"{stem}.llm-calls.md",
    ]
    written = json.loads((output_dir / f"{stem}-zero-shot-with-freeze-values.json").read_text())
    assert written["question_set"] == "2026-05-10-llm.json"
    assert [(row["id"], row["forecast"]) for row in written["forecasts"]] == [
        ("d1", 0.3),
        ("m1", 0.6),
    ]
