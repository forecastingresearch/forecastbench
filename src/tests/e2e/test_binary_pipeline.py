"""End-to-end: the orchestrator runs `binary`'s steps over three nights, each on what the last wrote.

`run_night` walks one round, due `DUE`, on the nightly graph with a smaller copy of `binary` and
the two sources of a small fixture bank. A launcher runs every task of a step from the image in
this process, as the worker reads it from the launch's environment, on one `FakeBenchmarkStorage`,
one `FakeDatasetsRepository` and one `FakeNotifier`. Today's jobs the graph launches, the fetches,
the updates, the metadata jobs, the compressions and the website, run nothing and succeed: the bank,
seeded before the first night, stands for what they write.

- `CURATION_NIGHT`, ten days before `DUE`: `create_question_set` draws the set.
- `DUE`: `publish_question_set` publishes it, and the two forecast steps forecast it.
- `RESOLUTION_NIGHT`, ten days after `DUE`: `resolve_forecasts` resolves the round, both
  leaderboards score it, and `push_datasets` sends what they staged.

Before the last night the test writes what no step of the graph writes: the markets resolved, as a
source's update job records them, and the two human baselines' forecast files, as the submission
system stores them. `compute_leaderboards` fails on the first two nights, which hold no processed
file; every other step of those nights succeeds.

The test holds the hand-offs: each step finds what the step before it wrote, or what the
orchestrator stored of it. It checks no value of a forecast or a score, which the golden files and
the per-step tests hold.
"""

import ast
import json
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import replace
from datetime import date, timedelta

import pandas as pd

from adapters.data_utils import get_forecast_filename
from adapters.llm_identities import LlmIdentities
from benchmarks.binary import binary
from core.constants import BENCHMARK_NAME
from core.forecast_variants import active_forecast_variants
from core.protocols import Deps
from core.run_mode import RunMode
from core.stage import Task
from core.types import (
    Audience,
    Output,
    QuestionSet,
    QuestionType,
    RunSettings,
    SourceQuestionBank,
    SourceType,
    TaskStatus,
    question_set_filename,
)
from main import legacy_stages, worker
from main.launcher import Launch, TaskResult
from main.legacy_stages import LEGACY_ONCE_STAGES, LEGACY_SOURCE_STAGES
from main.orchestrator import build_graph, run_night
from main.registries import SOURCES
from pipeline.global_stages import CLOSING_STAGES
from pipeline.splits import models
from rules.forecast_set_filters import (
    at_least_days_old,
    leaderboard_eligible,
    max_imputed_pct,
    min_resolved_questions,
)
from tests.factories import make_question_df
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLLMClient,
    FakeNotifier,
)

DUE = date(2026, 4, 26)  # a publication day of `binary`
CURATION_NIGHT = DUE - timedelta(days=10)
RESOLUTION_NIGHT = DUE + timedelta(days=10)
# Every market of the bank resolves between the due date and `RESOLUTION_NIGHT`.
MARKETS_RESOLVE = DUE + timedelta(days=5)
# The questions of the LLM set resolved on `RESOLUTION_NIGHT`: every market, and every dataset
# question at its first horizon.
RESOLVED_MARKET_QUESTIONS = 4
RESOLVED_DATASET_QUESTIONS = 4

# The forecast set filters of `binary`'s leaderboards, which keep the round as `RESOLUTION_NIGHT`
# has it: ten days old, with its resolved questions.
SMALL_FILTERS = {
    "tournament": [
        at_least_days_old(10),
        min_resolved_questions(
            market=RESOLVED_MARKET_QUESTIONS, dataset=RESOLVED_DATASET_QUESTIONS
        ),
        leaderboard_eligible,
        max_imputed_pct(5),
    ],
    "preliminary": [
        min_resolved_questions(dataset=RESOLVED_DATASET_QUESTIONS),
        leaderboard_eligible,
        max_imputed_pct(5),
    ],
}
# `binary` sampling the two fixture sources, each its source type's whole share, in small sets,
# with its leaderboards on `SMALL_FILTERS`. Two model runs: a dataset question's difficulty is
# estimated without the comparison forecasters, so with one run the round is left off the boards.
SMALL_BINARY = replace(
    binary,
    models=binary.models[:2],
    leaderboards=[
        replace(spec, forecast_set_filters=SMALL_FILTERS[spec.name]) for spec in binary.leaderboards
    ],
    # As few replicates as a local run bootstraps.
    scoring=replace(binary.scoring, n_bootstrap_replicates=5),
    question_sampling=replace(
        binary.question_sampling,
        shares={("polymarket", QuestionType.BINARY): 1.0, ("fred", QuestionType.BINARY): 1.0},
        question_set_sizes={
            Audience.LLM: {SourceType.MARKET: 4, SourceType.DATASET: 4},
            Audience.HUMAN: {SourceType.MARKET: 2, SourceType.DATASET: 2},
        },
    ),
)
FIXTURE_SOURCES = {name: SOURCES[name] for name in ("polymarket", "fred")}
QUESTIONS_PER_SOURCE = 6
# The forecast file of each forecaster `binary` runs, by its model run and variant, or its name.
FORECASTERS = Counter(
    [
        *((name, None) for name in SMALL_BINARY.forecasters.dummy_forecasters),
        *(
            (model_run, variant.key)
            for model_run in SMALL_BINARY.models
            for variant in active_forecast_variants(SMALL_BINARY.forecasters.forecast_variants)
        ),
    ]
)


def forecaster(forecast_file: dict) -> tuple[str, str | None]:
    """Return who made a forecast file: its model run and variant, or its name."""
    if "model_run_key" in forecast_file:
        return forecast_file["model_run_key"], forecast_file["forecast_variant_key"]
    return forecast_file["model"], None


def identities() -> FakeForecasterIdentities:
    """Return the identities of `SMALL_BINARY`'s model runs, as the model run registry has them."""
    fake, registry = FakeForecasterIdentities(), LlmIdentities()
    for model_run, variant in FORECASTERS:
        if variant is None:
            continue
        identity = {
            "organization": BENCHMARK_NAME,
            "model": "",
            "model_organization": "",
            "model_run_key": model_run,
            "forecast_variant_key": variant,
        }
        key = fake.key(identity)
        fake.without_prompt_context[key] = registry.is_forecastbench_llm_without_prompt_context(
            identity
        )
        fake.identities[key] = registry.read_identity(identity)
        fake.release_dates[model_run] = registry.read_release_date(model_run)
    return fake


def fixture_bank() -> FakeBenchmarkStorage:
    """Return a storage holding the fixture bank: every question eligible on `CURATION_NIGHT`."""
    close = f"{DUE + timedelta(days=60)}T00:00:00+00:00"
    markets = [
        {
            "id": f"polymarket-{i}",
            "source": "polymarket",
            "question": f"Will market {i} resolve Yes?",
            "url": f"https://example.com/polymarket-{i}",
            "freeze_datetime_value": f"{0.15 + 0.12 * i:.2f}",
            "market_info_close_datetime": close,
        }
        for i in range(QUESTIONS_PER_SOURCE)
    ]
    series = [
        {
            "id": f"fred-{i}",
            "source": "fred",
            "question": f"Will series {i} rise?",
            "url": f"https://example.com/fred-{i}",
            "freeze_datetime_value": str(100 + i),
            "forecast_horizons": [7, 30],
        }
        for i in range(QUESTIONS_PER_SOURCE)
    ]
    storage = FakeBenchmarkStorage()
    storage.questions = {
        "polymarket": make_question_df(markets),
        "fred": make_question_df(series),
    }
    storage.shared_metadata = pd.DataFrame(
        [
            {
                "source": row["source"],
                "id": row["id"],
                "category": category,
                "valid_question": True,
                "english": True,
            }
            for rows, category in (
                (markets, "Politics & Governance"),
                (series, "Economics & Business"),
            )
            for row in rows
        ]
    )
    storage.current_through = dict.fromkeys(FIXTURE_SOURCES, CURATION_NIGHT)
    # A value every day from before the draw up to `RESOLUTION_NIGHT`: a series that rises, and a
    # market price that turns to the market's outcome when it resolves.
    days = pd.date_range(CURATION_NIGHT - timedelta(days=5), RESOLUTION_NIGHT - timedelta(days=1))
    resolved = pd.Timestamp(MARKETS_RESOLVE)
    storage.question_bank = {
        "polymarket": SourceQuestionBank(
            dfq=storage.questions["polymarket"],
            dfr=pd.DataFrame(
                [
                    {
                        "id": f"polymarket-{i}",
                        "date": day,
                        "value": i % 2 if day >= resolved else 0.5,
                    }
                    for i in range(QUESTIONS_PER_SOURCE)
                    for day in days
                ]
            ),
        ),
        "fred": SourceQuestionBank(
            dfq=storage.questions["fred"],
            dfr=pd.DataFrame(
                [
                    {"id": f"fred-{i}", "date": day, "value": float(n)}
                    for i in range(QUESTIONS_PER_SOURCE)
                    for n, day in enumerate(days)
                ]
            ),
        ),
    }
    return storage


def resolve_markets(storage: FakeBenchmarkStorage) -> None:
    """Mark every market of the bank resolved on `MARKETS_RESOLVE`, as a source's update writes it."""
    dfq = storage.questions["polymarket"].assign(
        resolved=True, market_info_resolution_datetime=f"{MARKETS_RESOLVE}T00:00:00+00:00"
    )
    storage.questions["polymarket"] = dfq
    assert storage.question_bank is not None
    storage.question_bank["polymarket"] = SourceQuestionBank(
        dfq=dfq, dfr=storage.question_bank["polymarket"].dfr
    )


def human_baseline(question_set: QuestionSet, model: str) -> dict:
    """Return a human baseline's forecast file on every row of the human set, as one is submitted."""
    return {
        "organization": BENCHMARK_NAME,
        "model": model,
        "model_organization": BENCHMARK_NAME,
        "question_set": question_set_filename(question_set.forecast_due_date, Audience.HUMAN),
        "forecast_due_date": question_set.forecast_due_date.isoformat(),
        "forecasts": [
            {"id": row.id, "source": row.source, "forecast": 0.5, "resolution_date": day}
            for row in question_set.human.itertuples()
            for day in (row.resolution_dates if isinstance(row.resolution_dates, list) else [None])
        ],
    }


def answer(prompt: str) -> str:
    """Answer a forecast prompt in the form the parser reads: one probability per date asked."""
    match = re.search(r"^Question resolution dates: (.+)$", prompt, flags=re.MULTILINE)
    dates = ast.literal_eval(match.group(1)) if match else [None]
    return " ".join("*0.5*" for _ in dates)


def no_extraction(prompt: str) -> str:
    raise AssertionError("Every answer parses, so the extraction model is never asked.")


class InProcessLauncher:
    """`Launcher` that runs each task of a step from the image at once, on the shared `Deps`.

    The task is read from the launch's environment by the worker's own parser. A launch of one of
    today's jobs runs nothing, and its one task succeeds. The error of each task that fails is
    kept, by its night, its step's graph name and its index.
    """

    def __init__(self, deps: Deps) -> None:
        self.deps = deps
        self.errors: dict[tuple[date, str, int], BaseException] = {}
        self._results: dict[str, list[TaskResult]] = {}

    def task_deps(self, task: Task, stage: worker.AnyStage) -> Deps:
        """Return the shared `Deps`, with the LLM clients bound to the task's model run if split."""
        if stage.split is not models:
            return self.deps
        assert task.key is not None
        return replace(
            self.deps,
            llm=FakeLLMClient(answer, model_run=task.key),
            extraction_llm=FakeLLMClient(no_extraction),
        )

    def start(self, launch: Launch) -> str:
        handle = f"{launch.job}#{len(self._results)}"
        results = []
        for index in range(launch.task_count):
            status = TaskStatus.SUCCEEDED
            if "STAGE" in launch.env:
                try:
                    task, stage = worker.read_task(
                        {**launch.env, "CLOUD_RUN_TASK_INDEX": str(index)}
                    )
                    stage.run(task, self.task_deps(task, stage))
                except Exception as error:
                    when = date.fromisoformat(launch.env["NIGHT"])
                    self.errors[(when, launch.env["STAGE"], index)] = error
                    status = TaskStatus.FAILED
            results.append(TaskResult(index, status, ""))
        self._results[handle] = results
        return handle

    def results(self, execution: str) -> list[TaskResult] | None:
        return self._results[execution]

    def errors_of(self, night: date, step: str | None = None) -> dict[str, BaseException]:
        """Return the error of each task that failed on the night, of one step or of every step."""
        return {
            f"{failed_step}[{index}]": error
            for (when, failed_step, index), error in self.errors.items()
            if when == night and step in (None, failed_step)
        }


def test_each_step_of_binary_runs_on_what_the_step_before_wrote(monkeypatch) -> None:
    # The worker and the graph's reports read the registry, which production builds the graph from.
    monkeypatch.setattr(worker, "BENCHMARKS", {"binary": SMALL_BINARY})
    monkeypatch.setattr(legacy_stages, "BENCHMARKS", {"binary": SMALL_BINARY})
    storage, repository, notifier = fixture_bank(), FakeDatasetsRepository(), FakeNotifier()
    deps = Deps(
        benchmark_storage=storage,
        datasets_repository=repository,
        notifier=notifier,
        forecaster_identities=identities(),
        sources=FIXTURE_SOURCES,
        # Not a local run, so the leaderboards need the outcome the orchestrator stores of the
        # night's resolve; a production run, whose forecast files resolve reads.
        run_settings=RunSettings(
            random_seed=0, running_locally=False, run_mode=RunMode.PROD, num_cpus=1
        ),
        source_types=worker.SOURCE_TYPES,
    )
    graph = build_graph(
        {"binary": SMALL_BINARY},
        CLOSING_STAGES,
        LEGACY_SOURCE_STAGES,
        LEGACY_ONCE_STAGES,
        FIXTURE_SOURCES,
    )
    launcher = InProcessLauncher(deps)

    def night(when: date) -> bool:
        return run_night(when, graph, launcher, deps, sleep=lambda seconds: None)

    def succeeded(when: date, step: str) -> list[str | None]:
        """Return the keys of the step's tasks, which the orchestrator stored as all succeeded."""
        outcome = storage.read_step_outcome(when, step)
        assert outcome is not None, f"The orchestrator stored no outcome of {step} on {when}."
        assert all(task.status is TaskStatus.SUCCEEDED for task in outcome.tasks), (
            f"{step} failed on {when}: {launcher.errors_of(when, step)}"
        )
        return [task.key for task in outcome.tasks]

    def failed(when: date) -> set[str]:
        """Return the steps the orchestrator stored a task of on the night that did not succeed."""
        return {
            step
            for (stored_on, step), outcome in storage.step_outcomes.items()
            if stored_on == when
            and any(task.status is not TaskStatus.SUCCEEDED for task in outcome.tasks)
        }

    def round_files(files: Iterable[str]) -> list[str]:
        return sorted(name for name in files if name.startswith(f"{DUE}/"))

    # The curation night: the set due `DUE` is drawn from the bank.
    night(CURATION_NIGHT)
    assert succeeded(CURATION_NIGHT, "binary.create_question_set") == [None]
    drawn = storage.read_question_set("binary", DUE)
    assert not drawn.llm.empty and not drawn.human.empty, "create_question_set drew an empty set"
    assert failed(CURATION_NIGHT) <= {"binary.compute_leaderboards"}, launcher.errors_of(
        CURATION_NIGHT
    )
    llm_set = storage.question_set_files[("binary", question_set_filename(DUE, Audience.LLM))]

    # The forecast steps' tasks of the due date, started before the set is published, forecast
    # nothing: they read the record `publish_question_set` stages.
    for step in ("binary.run_llm_forecasts", "binary.run_baseline_forecasts"):
        for planned in graph[step].plan(DUE, deps):
            launcher.start(planned.launch)
    assert not launcher.errors_of(DUE), (
        "The forecast steps failed before the set was published, rather than returning: "
        f"{launcher.errors_of(DUE)}"
    )
    assert not round_files(storage.forecast_files), (
        "The forecast steps forecast a set publish_question_set had not staged as released"
    )

    # The due date: the set drawn is published, and the forecast steps forecast it.
    night(DUE)
    assert succeeded(DUE, "binary.publish_question_set") == [None]
    assert failed(DUE) <= {"binary.compute_leaderboards"}, launcher.errors_of(DUE)
    assert repository.question_sets.get(("binary", DUE)) == llm_set, (
        "publish_question_set did not push the set create_question_set drew"
    )
    assert storage.published_question_sets.get(("binary", DUE)) == llm_set, (
        "publish_question_set did not stage as released the set create_question_set drew"
    )
    forecast_files = {
        name: storage.forecast_files[name] for name in round_files(storage.forecast_files)
    }
    assert Counter(forecaster(content) for content in forecast_files.values()) == FORECASTERS, (
        "The forecast steps did not each forecast the published set: "
        f"{launcher.errors_of(DUE, 'binary.run_llm_forecasts')}, "
        f"{launcher.errors_of(DUE, 'binary.run_baseline_forecasts')}"
    )
    published_questions = set(zip(drawn.llm["source"], drawn.llm["id"]))
    for name, content in forecast_files.items():
        assert content["question_set"] == question_set_filename(DUE, Audience.LLM), name
        assert {
            (row["source"], row["id"]) for row in content["forecasts"]
        } == published_questions, f"{name} does not forecast the questions of the published set"

    # The markets resolve, as the source's update writes it on a night after the due date.
    resolve_markets(storage)
    # The human baselines' files, which the submission system writes beside the forecast steps'.
    for model in SMALL_BINARY.scoring.human_baselines:
        storage.write_forecast_file(
            "binary",
            f"{DUE}/{get_forecast_filename(DUE.isoformat(), model)}",
            human_baseline(drawn, model),
        )

    # Ten days after the due date: the round is resolved, scored and pushed.
    assert not repository.releases, "push_datasets sent a release before anything was staged"
    clean = night(RESOLUTION_NIGHT)
    assert succeeded(RESOLUTION_NIGHT, "binary.resolve_forecasts") == [DUE.isoformat()], (
        "resolve_forecasts did not resolve the one round the forecast steps wrote"
    )
    processed_files, _rounds = storage.read_processed_forecast_file_names("binary")
    assert round_files(processed_files) == round_files(storage.forecast_files), (
        "resolve_forecasts did not process every forecast file of the round"
    )
    released, resolutions = storage.resolution_sets.get(("binary", DUE), ("", pd.DataFrame()))
    assert released == question_set_filename(DUE, Audience.LLM), (
        "resolve_forecasts did not release the resolutions of the published set"
    )
    assert set(zip(resolutions.get("source", []), resolutions.get("id", []))) == (
        published_questions
    ), "The resolution set resolve_forecasts released does not hold the published set's questions"

    leaderboards = [spec.name for spec in SMALL_BINARY.leaderboards]
    assert Counter(succeeded(RESOLUTION_NIGHT, "binary.compute_leaderboards")) == Counter(
        leaderboards
    ), "compute_leaderboards did not run one task per leaderboard"
    llm_models = {
        deps.forecaster_identities.read_identity(content)["model"]
        for content in forecast_files.values()
        if "model_run_key" in content
    }
    # The fields in which a row counts the questions it is scored on.
    count_fields = ("n_market", "n_dataset")
    for name in leaderboards:
        document = json.loads(
            storage.release_files[("binary", f"leaderboards/json/leaderboard_{name}.json")]
        )
        assert ("binary", f"leaderboards/csv/leaderboard_{name}.csv") in storage.release_files, (
            f"compute_leaderboards staged no CSV beside the {name} leaderboard"
        )
        rows = {row["model"]: row for row in document["rows"]}
        assert llm_models <= set(rows), (
            f"The {name} leaderboard does not list the model runs whose files resolve processed"
        )
        for model in llm_models:
            counted = [rows[model][field] for field in count_fields if field in rows[model]]
            assert counted and all(count > 0 for count in counted), (
                f"The {name} leaderboard does not score {model} on the round's resolved questions: "
                f"{notifier.warnings}"
            )
        assert document["computed_for"] == RESOLUTION_NIGHT.isoformat(), (
            f"The {name} leaderboard does not record the night the orchestrator ran it on"
        )
        assert document["failed_rounds"] == [], (
            f"The {name} leaderboard does not record the resolve outcome the orchestrator stored"
        )

    # The push sends what the steps staged, and no question set.
    assert len(repository.releases) == 1, "push_datasets did not send one release on the night"
    (pushed,) = repository.releases
    staged = {kind: files for kind, files in storage.read_release_files().items() if files}
    assert pushed == staged, "push_datasets did not send what the steps staged"
    assert f"{DUE}_resolution_set.json" in pushed.get(Output.RESOLUTION_SETS, {}), (
        "push_datasets did not send the round's resolution set"
    )
    assert {
        f"{folder}/leaderboard_{name}.{folder}"
        for name in leaderboards
        for folder in ("json", "csv")
    } <= set(pushed.get(Output.LEADERBOARDS, {})), "push_datasets did not send both leaderboards"
    assert Output.QUESTION_SETS not in pushed, "push_datasets sent a question set"
    assert clean, f"A step failed on {RESOLUTION_NIGHT}: {launcher.errors_of(RESOLUTION_NIGHT)}"
