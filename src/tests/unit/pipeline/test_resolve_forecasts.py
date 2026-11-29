"""`ForecastingBenchmark.resolve_forecasts` on the fakes, with the registered sources.

The round is due 2025-01-01. Its LLM question set has two metaculus markets, one resolved, a third
that resolved to 0.5, a combination of the first two, and two fred series; its human set one of
each.
"""

import dataclasses
import json
import logging
from datetime import date, timedelta

import pandas as pd
import pytest

from benchmarks.binary import binary
from core import dates
from core.protocols import Deps
from core.stage import Task
from core.types import Output, SourceQuestionBank, SourceType
from main.registries import SOURCES
from pipeline.forecasting import QuestionSetNotResolvedError
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES
from tests.factories import (
    make_question_df,
    make_question_set_file,
    make_question_set_row,
    make_resolution_df,
    make_run_settings,
)
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

DUE = "2025-01-01"
NIGHT = date(2025, 2, 1)
FRED_DATES = ["2025-01-08", "2025-01-31", "2025-04-01"]
LLM_SET = [
    make_question_set_row("m1", "metaculus", "N/A"),
    make_question_set_row("m2", "metaculus", "N/A"),
    make_question_set_row("m-odd", "metaculus", "N/A"),
    make_question_set_row(["m1", "m2"], "metaculus", "N/A"),
    make_question_set_row("f1", "fred", FRED_DATES),
    make_question_set_row("f2", "fred", FRED_DATES),
]
HUMAN_SET = [LLM_SET[0], LLM_SET[4]]
ODD_MARKET_WARNING = (
    "`metaculus` question m-odd resolved to 0.5 (not 0 or 1). Resolving to NaN for now. Check to "
    "ensure data pulled correctly.\nhttps://example.com/m-odd\n"
)


def question_bank() -> dict[str, SourceQuestionBank]:
    """m1 open at 0.6 on the due date; m2 resolved Yes; fred's f2 has no value on 2025-01-31."""
    metaculus = make_question_df(
        [
            {"id": "m1", "resolved": False, "url": "https://example.com/m1"},
            {
                "id": "m2",
                "resolved": True,
                "url": "https://example.com/m2",
                "market_info_resolution_datetime": "2025-01-20T00:00:00Z",
            },
            {
                "id": "m-odd",
                "resolved": True,
                "url": "https://example.com/m-odd",
                "market_info_resolution_datetime": "2025-01-20T00:00:00Z",
            },
        ]
    )
    market_rows = [
        {"id": "m1", "date": "2024-12-31", "value": 0.55},
        {"id": "m1", "date": "2025-01-01", "value": 0.6},
        {"id": "m1", "date": "2025-01-31", "value": 0.7},
        {"id": "m2", "date": "2025-01-01", "value": 0.3},
        {"id": "m2", "date": "2025-01-20", "value": 1.0},
        {"id": "m-odd", "date": "2025-01-01", "value": 0.4},
        {"id": "m-odd", "date": "2025-01-20", "value": 0.5},
    ]
    fred_rows = [
        {"id": "f1", "date": "2025-01-01", "value": 100},
        {"id": "f1", "date": "2025-01-08", "value": 110},
        {"id": "f1", "date": "2025-01-31", "value": 90},
        {"id": "f2", "date": "2025-01-01", "value": 5},
        {"id": "f2", "date": "2025-01-08", "value": 6},
    ]
    return {
        "metaculus": SourceQuestionBank(dfq=metaculus, dfr=make_resolution_df(market_rows)),
        "fred": SourceQuestionBank(
            dfq=make_question_df([{"id": "f1"}, {"id": "f2"}]), dfr=make_resolution_df(fred_rows)
        ),
    }


def forecasts(questions: list[dict], skip: set[str] = frozenset()) -> list[dict]:
    rows = []
    for question in questions:
        if str(question["id"]) in skip:
            continue
        if question["source"] == "fred":
            rows += [
                {"id": question["id"], "source": "fred", "forecast": 0.6, "resolution_date": d}
                for d in FRED_DATES
            ]
        elif isinstance(question["id"], list):
            rows += [
                {"id": question["id"], "source": "metaculus", "forecast": 0.2, "direction": d}
                for d in ([1, 1], [1, -1], [-1, 1], [-1, -1])
            ]
        else:
            rows.append({"id": question["id"], "source": "metaculus", "forecast": 0.8})
    return rows


def forecast_file(organization: str, model: str, model_organization: str, **fields) -> dict:
    return {
        "organization": organization,
        "model": model,
        "model_organization": model_organization,
        "question_set": f"{DUE}-llm.json",
        "forecasts": forecasts(LLM_SET),
    } | fields


EXTERNAL = forecast_file("OrgB", "Model B", "OrgB")
WITHOUT_CONTEXT = forecast_file("ForecastBench", "gpt-zero-shot", "OpenAI")
IMPUTED = forecast_file(
    "ForecastBench",
    "Imputed Forecaster",
    "ForecastBench",
    forecasts=forecasts(LLM_SET, skip={"m1"}),
)
# A retired forecaster's file, which a round may still hold: it sorts first in its round.
NAIVE_FILE = f"{DUE}/{DUE}.0.naive-forecaster.json"
NAIVE = forecast_file(
    "ForecastBench",
    "Naive Forecaster",
    "ForecastBench",
    forecasts=forecasts(LLM_SET, skip={"m1"}),
)
HUMAN = forecast_file(
    "ForecastBench",
    "Superforecaster median forecast",
    "ForecastBench",
    question_set=f"{DUE}-human.json",
    forecasts=forecasts(HUMAN_SET),
)


@pytest.fixture()
def round_deps():
    """Return the `Deps` of the round: its files, a file that cannot be read and another round."""
    storage = FakeBenchmarkStorage()
    storage.question_bank = question_bank()
    storage.forecast_files = {
        f"{DUE}/{DUE}.A.broken.json": None,
        f"{DUE}/{DUE}.B.external.json": EXTERNAL,
        f"{DUE}/{DUE}.C.without-context.json": WITHOUT_CONTEXT,
        f"{DUE}/{DUE}.D.imputed.json": IMPUTED,
        f"{DUE}/{DUE}.E.human.json": HUMAN,
        "2025-01-15/2025-01-15.B.external.json": EXTERNAL,
    }
    store_question_set(storage, LLM_SET, HUMAN_SET)
    identities = FakeForecasterIdentities()
    identities.without_prompt_context[("ForecastBench", "gpt-zero-shot", "OpenAI")] = True
    return Deps(
        storage,
        FakeDatasetsRepository(),
        FakeNotifier(),
        identities,
        SOURCES,
        run_settings=make_run_settings(),
    )


def store_question_set(storage: FakeBenchmarkStorage, llm: list[dict], human: list[dict]) -> None:
    """Store the round's question set, due `DUE`, as the question sets bucket holds it."""
    for audience, questions in (("llm", llm), ("human", human)):
        storage.question_set_files[("binary", f"{DUE}-{audience}.json")] = make_question_set_file(
            DUE, audience, questions
        )


def resolve(deps: Deps, night: date = NIGHT) -> None:
    task = Task(night=night, stage="binary.resolve_forecasts", unit=binary, key=DUE)
    binary.resolve_forecasts(task, deps)


def processed_rows(deps: Deps, name: str) -> dict[tuple, dict]:
    processed = deps.benchmark_storage.processed_forecast_files[("binary", f"{DUE}/{DUE}.{name}")]
    return {
        (
            tuple(row["id"]) if isinstance(row["id"], list) else row["id"],
            tuple(row["direction"]),
            row["resolution_date"][:10],
        ): row
        for row in processed["forecasts"]
    }


def test_the_registered_sources_name_the_market_and_dataset_sources_of_the_source_metadata():
    """The step reads the source types from the catalog; the job took the names from metadata."""
    by_type = {
        source_type: sorted(n for n, s in SOURCES.items() if s.source_type is source_type)
        for source_type in (SourceType.MARKET, SourceType.DATASET)
    }

    assert by_type == {
        SourceType.MARKET: MARKET_SOURCE_NAMES,
        SourceType.DATASET: DATASET_SOURCE_NAMES,
    }


def test_resolve_forecasts_stores_one_processed_file_per_file_it_resolves(round_deps):
    resolve(round_deps)

    assert sorted(round_deps.benchmark_storage.processed_forecast_files) == [
        ("binary", f"{DUE}/{DUE}.B.external.json"),
        ("binary", f"{DUE}/{DUE}.D.imputed.json"),
        ("binary", f"{DUE}/{DUE}.E.human.json"),
    ]
    processed = round_deps.benchmark_storage.processed_forecast_files[
        ("binary", f"{DUE}/{DUE}.B.external.json")
    ]
    assert {key: value for key, value in processed.items() if key != "forecasts"} == {
        "organization": "OrgB",
        "model": "Model B",
        "model_organization": "OrgB",
        "forecast_due_date": DUE,
        "question_set": f"{DUE}-llm.json",
        "leaderboard_eligible": True,
    }


def test_resolve_forecasts_resolves_markets_datasets_and_combinations(round_deps):
    resolve(round_deps)

    rows = processed_rows(round_deps, "B.external.json")
    assert rows[("m1", (), "2025-01-31")]["resolved_to"] == 0.7
    assert rows[("m1", (), "2025-01-31")]["resolved"] is False
    assert rows[("m2", (), "2025-01-20")]["resolved_to"] == 1.0
    assert rows[("f1", (), "2025-01-08")]["resolved_to"] == 1.0
    assert rows[("f1", (), "2025-01-31")]["resolved_to"] == 0.0
    # m2 resolved Yes, so the direction "m1 Yes, m2 No" resolved No on the day m2 did.
    assert rows[(("m1", "m2"), (1, -1), "2025-01-20")]["resolved_to"] == 0.0
    assert rows[(("m1", "m2"), (1, -1), "2025-01-20")]["resolved"] is True
    # A dataset date with no value, a date after the night, and the odd market are not resolved.
    assert ("f2", (), "2025-01-31") not in rows
    assert not [key for key in rows if key[2] == "2025-04-01" or key[0] == "m-odd"]


def test_resolve_forecasts_imputes_the_imputed_forecaster_s_markets_from_the_due_date(round_deps):
    resolve(round_deps)

    rows = processed_rows(round_deps, "D.imputed.json")
    assert rows[("m1", (), "2025-01-31")]["imputed"] is True
    assert rows[("m1", (), "2025-01-31")]["forecast"] == 0.6
    assert rows[("f1", (), "2025-01-08")]["imputed"] is False


def test_resolve_forecasts_resolves_a_human_file_on_the_human_set(round_deps):
    resolve(round_deps)

    assert {key[0] for key in processed_rows(round_deps, "E.human.json")} == {"m1", "f1"}


def test_resolve_forecasts_releases_the_llm_set_s_resolutions_once(round_deps):
    resolve(round_deps)

    (key,) = round_deps.benchmark_storage.resolution_set_releases
    question_set, resolutions = round_deps.benchmark_storage.resolution_sets[key]
    assert key == ("binary", date(2025, 1, 1))
    assert question_set == f"{DUE}-llm.json"
    assert set(resolutions["id"]) == {"m1", "m2", ("m1", "m2"), "f1", "f2"}
    assert (resolutions["resolution_date"] < pd.Timestamp(NIGHT)).all()


def test_resolve_forecasts_tells_a_person_of_each_unreadable_file_and_odd_market_in_order(
    round_deps,
):
    resolve(round_deps)

    assert round_deps.notifier.warnings == [
        f"*FORECAST FILE SKIPPED*\nProblem processing {DUE}/{DUE}.A.broken.json. Invalid JSON.",
        ODD_MARKET_WARNING,
    ]


def test_resolve_forecasts_skips_a_forecastbench_llm_run_without_prompt_context(round_deps, caplog):
    with caplog.at_level(logging.INFO, logger="pipeline.forecasting"):
        resolve(round_deps)

    skipped = f"{DUE}/{DUE}.C.without-context.json"
    assert ("binary", skipped) not in round_deps.benchmark_storage.processed_forecast_files
    messages = [record.getMessage() for record in caplog.records]
    assert (
        messages.index(
            f"Skipping {skipped}: ForecastBench LLM forecasts without prompt "
            "context are not resolved."
        )
        == messages.index(f"Resolving {skipped}") + 1
    )


def test_resolve_forecasts_leaves_a_retired_forecaster_s_file_and_its_processed_file_alone(
    round_deps, caplog
):
    """Nothing new includes the Naive Forecaster, and its processed file stays as last written."""
    round_deps.benchmark_storage.forecast_files[NAIVE_FILE] = NAIVE
    last_written = {"model": "Naive Forecaster", "forecasts": [{"id": "m1", "forecast": 0.4}]}
    round_deps.benchmark_storage.processed_forecast_files[("binary", NAIVE_FILE)] = last_written

    with caplog.at_level(logging.INFO, logger="pipeline.forecasting"):
        resolve(round_deps)

    assert round_deps.benchmark_storage.processed_forecast_files[("binary", NAIVE_FILE)] == {
        "model": "Naive Forecaster",
        "forecasts": [{"id": "m1", "forecast": 0.4}],
    }
    # The skip is the last record of the file, before the next file's.
    messages = [record.getMessage() for record in caplog.records]
    next_file = next(m for m in messages if m.startswith("Resolving ") and NAIVE_FILE not in m)
    assert (
        messages.index(
            f"Skipping {NAIVE_FILE}: Naive Forecaster is retired and its forecasts are no "
            "longer resolved."
        )
        == messages.index(next_file) - 1
    )


def test_resolve_forecasts_resolves_a_round_led_by_a_retired_forecaster_s_file_as_without_it(
    round_deps,
):
    """A skipped file does not hold up the round: the others and the resolution set are the same."""

    def outputs() -> tuple[dict, tuple[str, str]]:
        storage = round_deps.benchmark_storage
        processed = {
            name: json.dumps(content, sort_keys=True, default=str)
            for name, content in storage.processed_forecast_files.items()
        }
        ((question_set, resolutions),) = storage.resolution_sets.values()
        released = (question_set, resolutions.to_json(orient="records", date_format="iso"))
        result = (processed, released)
        storage.processed_forecast_files.clear()
        storage.resolution_sets.clear()
        storage.resolution_set_releases.clear()
        round_deps.notifier.warnings.clear()
        return result

    resolve(round_deps)
    without_it = outputs()
    round_deps.benchmark_storage.forecast_files[NAIVE_FILE] = NAIVE
    assert round_deps.benchmark_storage.read_forecast_file_names("binary", DUE)[0] == NAIVE_FILE

    resolve(round_deps)

    assert outputs() == without_it


def test_resolve_forecasts_releases_the_resolution_set_of_a_round_whose_only_file_is_retired(
    round_deps,
):
    """The retired file still resolves the round, as any file did; nothing is stored for it."""
    round_deps.benchmark_storage.forecast_files = {
        f"{DUE}/{DUE}.A.broken.json": None,
        NAIVE_FILE: NAIVE,
    }

    resolve(round_deps)

    assert round_deps.benchmark_storage.processed_forecast_files == {}
    assert round_deps.benchmark_storage.resolution_set_releases == [("binary", date(2025, 1, 1))]
    question_set, resolutions = round_deps.benchmark_storage.resolution_sets[
        ("binary", date(2025, 1, 1))
    ]
    assert question_set == f"{DUE}-llm.json"
    assert set(resolutions["id"]) == {"m1", "m2", ("m1", "m2"), "f1", "f2"}


def test_resolve_forecasts_tells_a_person_in_the_files_order_when_a_retired_file_leads(
    round_deps,
):
    """The retired file sorts first: the round is resolved at it, so the odd market comes first."""
    round_deps.benchmark_storage.forecast_files[NAIVE_FILE] = NAIVE

    resolve(round_deps)

    assert round_deps.notifier.warnings == [
        ODD_MARKET_WARNING,
        f"*FORECAST FILE SKIPPED*\nProblem processing {DUE}/{DUE}.A.broken.json. Invalid JSON.",
    ]


@pytest.mark.parametrize(
    "identity",
    [
        {"organization": "OrgX", "model": {"name": "X"}, "model_organization": "OrgX"},
        {"organization": ["OrgX"], "model": "X", "model_organization": "OrgX"},
        {"organization": "OrgX", "model": "X", "model_organization": ["OrgX"]},
    ],
)
def test_resolve_forecasts_resolves_a_file_whose_identity_holds_a_json_list_or_object(
    round_deps, identity
):
    """Such a file names no retired forecaster; it is resolved and stored as any other."""
    odd = f"{DUE}/{DUE}.X.odd.json"
    round_deps.benchmark_storage.forecast_files[odd] = forecast_file(**identity)

    resolve(round_deps)

    processed = round_deps.benchmark_storage.processed_forecast_files[("binary", odd)]
    assert {key: processed[key] for key in identity} == identity


def test_resolve_forecasts_resolves_only_the_dates_before_the_night(round_deps):
    resolve(round_deps, night=date(2025, 1, 31))

    _question_set, resolutions = round_deps.benchmark_storage.resolution_sets[
        ("binary", date(2025, 1, 1))
    ]
    fred = resolutions[resolutions["source"] == "fred"]
    assert set(fred["resolution_date"]) == {pd.Timestamp("2025-01-08")}


def test_resolve_forecasts_on_a_past_night_resolves_open_markets_as_of_that_night(
    round_deps, freeze_today
):
    """A rerun resolves an open market to its value on the day before the night, not the clock's."""
    freeze_today(NIGHT + timedelta(days=30))

    resolve(round_deps)

    rows = processed_rows(round_deps, "B.external.json")
    assert rows[("m1", (), "2025-01-31")]["resolved_to"] == 0.7
    assert rows[("m1", (), "2025-01-31")]["resolved"] is False
    assert not [key for key in rows if key[2] >= NIGHT.isoformat()]


def test_resolve_forecasts_on_the_clock_s_night_resolves_open_markets_to_the_clock_s_yesterday(
    round_deps, freeze_today
):
    """The orchestrator names the night from the clock's UTC date when `NIGHT` is unset."""
    freeze_today(NIGHT)

    resolve(round_deps, night=dates.get_date_today())

    rows = processed_rows(round_deps, "B.external.json")
    assert rows[("m1", (), dates.get_date_yesterday().isoformat())]["resolved_to"] == 0.7


def test_resolve_forecasts_fails_when_a_question_set_cannot_be_resolved(round_deps):
    del round_deps.benchmark_storage.question_bank["fred"]

    with pytest.raises(QuestionSetNotResolvedError) as error:
        resolve(round_deps)

    assert str(error.value) == "Error in `resolve_all()`: fred: question bank not found."
    assert isinstance(error.value.__cause__, ValueError)
    assert round_deps.benchmark_storage.processed_forecast_files == {}
    assert round_deps.benchmark_storage.resolution_sets == {}


@pytest.mark.parametrize("missing", ["llm", "human"])
def test_resolve_forecasts_fails_naming_a_question_set_file_missing_from_storage(
    round_deps, missing
):
    """A missing file is no set that cannot be resolved: the error leaves the step as it is."""
    del round_deps.benchmark_storage.question_set_files[("binary", f"{DUE}-{missing}.json")]

    with pytest.raises(FileNotFoundError, match=f"{DUE}-{missing}.json"):
        resolve(round_deps)

    assert round_deps.benchmark_storage.processed_forecast_files == {}
    assert round_deps.benchmark_storage.resolution_sets == {}


@pytest.mark.parametrize(
    "content",
    [b"[]", b'{"forecast_due_date": "2025-01-01", "question_set": "2025-01-01-llm.json"}'],
    ids=["a list", "no questions"],
)
def test_resolve_forecasts_fails_on_a_question_set_that_holds_no_questions(round_deps, content):
    round_deps.benchmark_storage.question_set_files[("binary", f"{DUE}-llm.json")] = content

    with pytest.raises(QuestionSetNotResolvedError) as error:
        resolve(round_deps)

    assert str(error.value) == f"Question set {DUE}-llm.json holds no questions."
    assert isinstance(error.value.__cause__, ValueError)
    assert round_deps.benchmark_storage.processed_forecast_files == {}


def test_resolve_forecasts_fails_on_an_llm_set_that_resolves_to_no_rows(round_deps):
    """fred's f2 has no value on its date and the market resolved to 0.5; the person is told."""
    questions = [LLM_SET[2], make_question_set_row("f2", "fred", ["2025-01-31"])]
    store_question_set(round_deps.benchmark_storage, questions, questions)

    with pytest.raises(QuestionSetNotResolvedError) as error:
        resolve(round_deps)

    assert str(error.value) == f"The LLM question set due {DUE} resolved to no rows."
    assert isinstance(error.value.__cause__, ValueError)
    assert round_deps.benchmark_storage.processed_forecast_files == {}
    assert round_deps.benchmark_storage.resolution_sets == {}
    assert round_deps.notifier.warnings[-1] == ODD_MARKET_WARNING


def test_resolve_forecasts_fails_on_a_human_set_that_resolves_to_no_rows(round_deps):
    """Its one question is the LLM set's market that resolved to 0.5, which is dropped."""
    store_question_set(round_deps.benchmark_storage, LLM_SET, [LLM_SET[2]])
    files = round_deps.benchmark_storage.forecast_files
    files[f"{DUE}/{DUE}.E.human.json"] = HUMAN | {"forecasts": forecasts([LLM_SET[2]])}

    with pytest.raises(QuestionSetNotResolvedError) as error:
        resolve(round_deps)

    assert str(error.value) == f"The human question set due {DUE} resolved to no rows."
    assert isinstance(error.value.__cause__, ValueError)
    assert ("binary", f"{DUE}/{DUE}.E.human.json") not in (
        round_deps.benchmark_storage.processed_forecast_files
    )


def test_resolve_forecasts_logs_totals_over_every_resolution_date(round_deps, caplog):
    """fred's f1 resolved on two dates and f2 on one; each market and the combination count once."""
    with caplog.at_level(logging.INFO, logger="pipeline"):
        resolve(round_deps)

    totals = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("TOTAL questions")
    ]
    assert totals == ["TOTAL questions: 6", "TOTAL questions: 3"]


def test_a_round_forecast_on_the_llm_set_only_is_resolved(round_deps):
    del round_deps.benchmark_storage.forecast_files[f"{DUE}/{DUE}.E.human.json"]

    resolve(round_deps)

    assert ("binary", f"{DUE}/{DUE}.B.external.json") in (
        round_deps.benchmark_storage.processed_forecast_files
    )
    assert ("binary", f"{DUE}/{DUE}.E.human.json") not in (
        round_deps.benchmark_storage.processed_forecast_files
    )


def test_a_file_s_forecasts_on_dates_its_own_set_does_not_ask_are_dropped_before_any_check(
    round_deps,
):
    """The human set's dates rule the human file, even on a date the LLM set asks about.

    The human file forecasts f1 twice on a date only the LLM set asks (on f2). Those rows are
    dropped as invalid dates, so they are no duplicate, and the file is resolved.
    """
    llm_only_date = "2025-01-20"
    llm = [
        make_question_set_row("f2", "fred", [*FRED_DATES, llm_only_date])
        if question["id"] == "f2"
        else question
        for question in LLM_SET
    ]
    store_question_set(round_deps.benchmark_storage, llm, HUMAN_SET)
    extra = {"id": "f1", "source": "fred", "forecast": 0.6, "resolution_date": llm_only_date}
    human = round_deps.benchmark_storage.forecast_files[f"{DUE}/{DUE}.E.human.json"]
    human["forecasts"] = [*human["forecasts"], extra, extra]

    resolve(round_deps)

    rows = processed_rows(round_deps, "E.human.json")
    assert {date_ for (qid, _, date_) in rows if qid == "f1"} == {"2025-01-08", "2025-01-31"}


def test_resolve_forecasts_fails_on_a_file_that_forecasts_a_dataset_question_twice(round_deps):
    duplicated = EXTERNAL | {"forecasts": EXTERNAL["forecasts"] + EXTERNAL["forecasts"][-1:]}
    round_deps.benchmark_storage.forecast_files[f"{DUE}/{DUE}.B.external.json"] = duplicated

    with pytest.raises(ValueError, match="Duplicate Rows encountered in OrgB forecast file."):
        resolve(round_deps)

    # The resolution set was released before the file was checked.
    assert round_deps.benchmark_storage.resolution_sets


def test_resolve_forecasts_fails_on_a_forecastbench_llm_run_it_does_not_know(round_deps):
    del round_deps.forecaster_identities.without_prompt_context[
        ("ForecastBench", "gpt-zero-shot", "OpenAI")
    ]

    with pytest.raises(KeyError):
        resolve(round_deps)

    assert list(round_deps.benchmark_storage.processed_forecast_files) == [
        ("binary", f"{DUE}/{DUE}.B.external.json")
    ]


def test_resolve_forecasts_logs_the_sources_of_each_type_in_name_order(caplog):
    """The breakdown lists the sources as the job always did, whatever the catalog's order."""
    questions = [
        make_question_set_row("k1", "kalshi", "N/A"),
        make_question_set_row("m1", "metaculus", "N/A"),
        make_question_set_row("d1", "dbnomics", FRED_DATES),
        make_question_set_row("f1", "fred", FRED_DATES),
    ]
    storage = FakeBenchmarkStorage()
    storage.question_bank = {
        question["source"]: SourceQuestionBank(
            dfq=make_question_df([{"id": question["id"]}]),
            dfr=make_resolution_df(
                [
                    {"id": question["id"], "date": day, "value": value}
                    for day, value in (
                        ("2025-01-01", 0.4),
                        ("2025-01-08", 0.5),
                        ("2025-01-31", 0.6),
                    )
                ]
            ),
        )
        for question in questions
    }
    rows = [
        {"id": question["id"], "source": question["source"], "forecast": 0.5, "resolution_date": d}
        for question in questions
        for d in (FRED_DATES if question["source"] in ("dbnomics", "fred") else [None])
    ]
    storage.forecast_files = {
        f"{DUE}/{DUE}.B.external.json": forecast_file("OrgB", "Model B", "OrgB", forecasts=rows)
    }
    store_question_set(storage, questions, questions)
    reversed_catalog = {name: SOURCES[name] for name in sorted(SOURCES, reverse=True)}
    deps = Deps(
        storage,
        FakeDatasetsRepository(),
        FakeNotifier(),
        FakeForecasterIdentities(),
        reversed_catalog,
        run_settings=make_run_settings(),
    )

    with caplog.at_level(logging.INFO, logger="pipeline"):
        resolve(deps)

    listed = [
        record.getMessage().split()[1]
        for record in caplog.records
        if record.getMessage().startswith(" * ")
    ]
    assert listed == ["dbnomics", "fred", "kalshi", "metaculus"]


def test_resolve_forecasts_resolves_a_round_whose_folder_name_is_not_zero_padded(round_deps):
    """The round reaches the storage as its folder is named; the files name the due date."""
    files = round_deps.benchmark_storage.forecast_files
    files["2025-1-01/2025-01-01.B.external.json"] = files.pop(f"{DUE}/{DUE}.B.external.json")
    task = Task(night=NIGHT, stage="binary.resolve_forecasts", unit=binary, key="2025-1-01")

    binary.resolve_forecasts(task, round_deps)

    assert list(round_deps.benchmark_storage.processed_forecast_files) == [
        ("binary", "2025-1-01/2025-01-01.B.external.json")
    ]


def test_a_round_less_than_ten_days_old_is_not_resolved_and_nothing_is_read(
    round_deps, monkeypatch
):
    storage = round_deps.benchmark_storage
    storage.question_bank = None  # reading it would fail

    def no_listing(name, round_name):
        raise AssertionError("The round's forecast files were listed.")

    monkeypatch.setattr(storage, "read_forecast_file_names", no_listing)

    resolve(round_deps, night=date(2025, 1, 10))

    assert storage.processed_forecast_files == {}
    assert storage.resolution_sets == {}
    assert round_deps.notifier.warnings == []


def test_a_round_is_resolved_from_the_night_it_is_ten_days_old(round_deps):
    resolve(round_deps, night=date(2025, 1, 11))

    assert ("binary", date(2025, 1, 1)) in round_deps.benchmark_storage.resolution_sets
    assert round_deps.benchmark_storage.processed_forecast_files


@pytest.mark.parametrize("night,resolved", [(date(2025, 1, 10), False), (date(2025, 1, 11), True)])
def test_the_age_of_a_round_whose_folder_name_is_not_zero_padded_is_counted_from_its_date(
    round_deps, night, resolved
):
    files = round_deps.benchmark_storage.forecast_files
    files["2025-1-01/2025-01-01.B.external.json"] = files.pop(f"{DUE}/{DUE}.B.external.json")
    task = Task(night=night, stage="binary.resolve_forecasts", unit=binary, key="2025-1-01")

    binary.resolve_forecasts(task, round_deps)

    assert bool(round_deps.benchmark_storage.processed_forecast_files) is resolved


def test_resolve_forecasts_releases_the_resolution_set_when_the_benchmark_publishes_them(
    round_deps,
):
    assert Output.RESOLUTION_SETS in binary.publication.published_outputs

    resolve(round_deps)

    assert list(round_deps.benchmark_storage.resolution_sets) == [("binary", date(2025, 1, 1))]


def test_resolve_forecasts_releases_no_resolution_set_when_the_benchmark_does_not_publish_them(
    round_deps,
):
    """The round is still resolved and its processed files stored."""
    benchmark = dataclasses.replace(
        binary,
        publication=dataclasses.replace(
            binary.publication, published_outputs={Output.QUESTION_SETS}
        ),
    )
    task = Task(night=NIGHT, stage="binary.resolve_forecasts", unit=benchmark, key=DUE)

    benchmark.resolve_forecasts(task, round_deps)

    assert round_deps.benchmark_storage.resolution_sets == {}
    assert sorted(round_deps.benchmark_storage.processed_forecast_files) == [
        ("binary", f"{DUE}/{DUE}.B.external.json"),
        ("binary", f"{DUE}/{DUE}.D.imputed.json"),
        ("binary", f"{DUE}/{DUE}.E.human.json"),
    ]
