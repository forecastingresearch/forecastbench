"""In-memory implementations of the protocols in `core.protocols`, for the stage tests.

Each keeps its data in dicts keyed as the protocol's methods are, which a test fills or reads.
`tests/contract/test_adapter_contracts.py` holds each fake to the contract of the adapter it
stands in for.
"""

import json
import posixpath
import re
from collections.abc import Callable, Mapping
from datetime import date, datetime
from threading import Lock
from typing import Any

import pandas as pd
from pandera.typing import DataFrame

from adapters import data_utils
from core.constants import BENCHMARK_NAME
from core.run_mode import RunMode
from core.types import (
    Audience,
    MetadataFrame,
    Output,
    QuestionBank,
    QuestionSet,
    StepOutcome,
    TaskStatus,
    UnreadableForecastFileError,
    question_set_filename,
)
from main.launcher import Launch, TaskResult


class FakeBenchmarkStorage:
    """`BenchmarkStorage` in memory."""

    def __init__(self) -> None:
        # The shared metadata of the bank; None, as a bank without the file, until a test stores it.
        self.shared_metadata: pd.DataFrame | None = None
        # Each source's question bank, by source name. A source missing here has no question file.
        self.questions: dict[str, pd.DataFrame] = {}
        # The question set files, by benchmark name and file name, `<due date>-<audience>.json`:
        # both files of each set written, or a file a test stores.
        self.question_set_files: dict[tuple[str, str], bytes] = {}
        # The due date of each benchmark's latest set of each audience.
        self.latest_question_sets: dict[tuple[str, Audience], date] = {}
        # The LLM sets staged as released, by benchmark name and due date: the file's bytes.
        self.published_question_sets: dict[tuple[str, date], bytes] = {}
        # Every source's questions and resolution values; None, as a bank that cannot be read.
        self.question_bank: QuestionBank | None = None
        # The forecast files by name, `<due date>/<file>`; None for a file that cannot be read.
        self.forecast_files: dict[str, dict | None] = {}
        # The resolution sets written, by benchmark name and due date: the question set's name and
        # the resolutions.
        self.resolution_sets: dict[tuple[str, date], tuple[str, pd.DataFrame]] = {}
        # Each release of a resolution set, by benchmark name and due date, in order.
        self.resolution_set_releases: list[tuple[str, date]] = []
        # The processed forecast files, by benchmark name and file name, `<round>/<file>`: each file
        # written, or the JSON a test stores; None for a file that is not JSON.
        self.processed_forecast_files: dict[tuple[str, str], Any] = {}
        # The files of the public release, by benchmark name and path, and each write, in order. A
        # leaderboard output is staged at the path the adapter gives it.
        self.release_files: dict[tuple[str, str], str] = {}
        self.release_writes: list[tuple[str, str]] = []
        # The calls of each transcript started, by name, each with its number, in order.
        self.llm_call_transcripts: dict[str, list[dict]] = {}
        # Each transcript as it was stored, by name.
        self.stored_llm_call_transcripts: dict[str, list[dict]] = {}
        self._transcript_lock = Lock()
        # The night each source is current through, by source name.
        self.current_through: dict[str, date] = {}
        # The outcome of each step, by night and graph name.
        self.step_outcomes: dict[tuple[date, str], StepOutcome] = {}
        # Each benchmark's own metadata table, by benchmark name.
        self.benchmark_metadata: dict[str, pd.DataFrame] = {}

    # A missing file fails with the `ValueError` the adapter's JSON reader raises.
    def read_shared_metadata(self) -> DataFrame[MetadataFrame]:
        if self.shared_metadata is None:
            raise ValueError("The question bank holds no metadata file.")
        columns = list(MetadataFrame.to_schema().columns)
        return MetadataFrame.validate(self.shared_metadata.reindex(columns=columns, fill_value=""))

    def read_questions(self, sources: list[str]) -> dict[str, pd.DataFrame]:
        missing = [name for name in sources if name not in self.questions]
        if missing:
            raise ValueError(f"The question bank holds no question file of {missing}.")
        return {name: self.questions[name] for name in sources}

    def read_current_through(self, sources: list[str]) -> dict[str, date]:
        return {
            name: self.current_through[name] for name in sources if name in self.current_through
        }

    # An empty table comes back with no columns, as the adapter's file of no lines does.
    def read_benchmark_metadata(self, name: str) -> pd.DataFrame:
        table = self.benchmark_metadata.get(name, pd.DataFrame())
        return pd.DataFrame() if table.empty else table.copy()

    def write_benchmark_metadata(self, name: str, table: pd.DataFrame) -> None:
        self.benchmark_metadata[name] = table.copy()

    def write_question_set(self, question_set: QuestionSet) -> None:
        for audience in Audience:
            filename = question_set_filename(question_set.forecast_due_date, audience)
            self.question_set_files[(question_set.benchmark, filename)] = question_set.serialize(
                audience
            )
            self.latest_question_sets[(question_set.benchmark, audience)] = (
                question_set.forecast_due_date
            )

    # A missing file fails with the adapter's `FileNotFoundError`, the LLM file's first.
    def read_question_set(self, name: str, due_date: date) -> QuestionSet:
        files = {}
        for audience in Audience:
            filename = question_set_filename(due_date, audience)
            if (name, filename) not in self.question_set_files:
                raise FileNotFoundError(f"Question set {filename} not found.")
            files[audience] = self.question_set_files[(name, filename)]
        return QuestionSet.parse(
            name, due_date, llm=files[Audience.LLM], human=files[Audience.HUMAN]
        )

    def write_published_question_set(self, question_set: QuestionSet) -> None:
        key = (question_set.benchmark, question_set.forecast_due_date)
        self.published_question_sets[key] = question_set.serialize(Audience.LLM)

    def is_published(self, name: str, due_date: date) -> bool:
        return (name, due_date) in self.published_question_sets

    # A bank that cannot be read fails with the `ValueError` the adapter raises.
    def read_question_bank(self, night: date) -> QuestionBank:
        if self.question_bank is None:
            raise ValueError("The question bank cannot be read.")
        return self.question_bank

    # A folder not named for a date fails with a `ValueError`, as the adapter's listing does.
    def read_forecast_rounds(self, name: str) -> list[str]:
        test_run = RunMode.TEST.output_file_prefix
        rounds = set()
        for filename in self.forecast_files:
            if "/" not in filename or not filename.endswith(".json"):
                continue
            if posixpath.basename(filename).startswith(test_run):
                continue
            folder = filename.split("/", 1)[0]
            datetime.strptime(folder, "%Y-%m-%d")
            rounds.add(folder)
        return sorted(rounds)

    def read_forecast_file_names(self, name: str, round_name: str) -> list[str]:
        test_run = RunMode.TEST.output_file_prefix
        return sorted(
            f
            for f in self.forecast_files
            if f.startswith(round_name) and not f.split("/")[-1].startswith(test_run)
        )

    def read_forecast_file(self, name: str, filename: str) -> dict:
        content = self.forecast_files[filename]
        if content is None:
            raise UnreadableForecastFileError(f"Problem processing {filename}. Invalid JSON.")
        forecasts = pd.DataFrame(content["forecasts"]).drop(columns="reasoning", errors="ignore")
        return {**content, "df": forecasts}

    def write_resolution_set(
        self, name: str, due_date: date, question_set: str, resolutions: pd.DataFrame
    ) -> None:
        self.resolution_sets[(name, due_date)] = (question_set, resolutions)
        self.resolution_set_releases.append((name, due_date))

    def write_processed_forecast_file(self, name: str, filename: str, processed: dict) -> None:
        self.processed_forecast_files[(name, filename)] = processed

    # As the adapter lists the bucket: JSON files in folders named for dates, no test run's.
    def read_processed_forecast_file_names(self, name: str) -> tuple[list[str], list[str]]:
        test_run = RunMode.TEST.output_file_prefix
        files = sorted(
            filename
            for benchmark, filename in self.processed_forecast_files
            if benchmark == name
            and filename.endswith(".json")
            and "/" in filename
            and not posixpath.basename(filename).startswith(test_run)
        )
        rounds = sorted({filename.split("/")[0] for filename in files})
        for round_name in rounds:
            try:
                datetime.strptime(round_name, "%Y-%m-%d")
            except ValueError:
                raise ValueError(f"Problem with file organization: {round_name}")
        return files, rounds

    def read_processed_forecast_files(self, name: str) -> "FakeProcessedForecastFiles":
        return FakeProcessedForecastFiles(self, name)

    def _write_release(self, name: str, path: str, content: str) -> None:
        self.release_files[(name, path)] = content
        self.release_writes.append((name, path))

    def write_leaderboard(self, name: str, leaderboard: str, document: str) -> None:
        self._write_release(name, f"leaderboards/json/leaderboard_{leaderboard}.json", document)

    def write_leaderboard_csv(self, name: str, leaderboard: str, table: str) -> None:
        self._write_release(name, f"leaderboards/csv/leaderboard_{leaderboard}.csv", table)

    def write_question_fixed_effects(self, name: str, fixed_effects: str) -> None:
        self._write_release(
            name,
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json",
            fixed_effects,
        )

    def write_parity_dates(self, name: str, parity_dates: str) -> None:
        self._write_release(
            name, "simulated_llm_parity/parity_dates.tournament_leaderboard.json", parity_dates
        )

    # The kinds in the adapter's order, each kind's files by key, sorted as its listing is.
    def read_release_files(self) -> dict[Output, dict[str, bytes]]:
        files: dict[Output, dict[str, bytes]] = {
            Output.RESOLUTION_SETS: {},
            Output.LEADERBOARDS: {},
            Output.QUESTION_FIXED_EFFECTS: {},
            Output.PARITY_DATES: {},
        }
        for (_name, due_date), (question_set, resolutions) in sorted(self.resolution_sets.items()):
            content = {
                "forecast_due_date": due_date.isoformat(),
                "question_set": question_set,
                "resolutions": resolutions.to_dict(orient="records"),
            }
            files[Output.RESOLUTION_SETS][f"{due_date.isoformat()}_resolution_set.json"] = (
                json.dumps(content, default=str, indent=4).encode()
            )
        # The folder each kind's files are staged in, and the folder its keys name them under.
        kinds = {
            "leaderboards/csv/": (Output.LEADERBOARDS, "csv/"),
            "leaderboards/json/": (Output.LEADERBOARDS, "json/"),
            "question-fixed-effects/": (Output.QUESTION_FIXED_EFFECTS, ""),
            "simulated_llm_parity/": (Output.PARITY_DATES, ""),
        }
        for (_name, path), text in sorted(self.release_files.items(), key=lambda item: item[0][1]):
            for folder, (kind, key_folder) in kinds.items():
                if path.startswith(folder):
                    files[kind][f"{key_folder}{posixpath.basename(path)}"] = text.encode("utf-8")
        return files

    def read_step_outcome(self, night: date, step: str) -> StepOutcome | None:
        return self.step_outcomes.get((night, step))

    def write_step_outcome(self, outcome: StepOutcome) -> None:
        self.step_outcomes[(outcome.night, outcome.step)] = outcome

    def forecast_file_exists(self, name: str, filename: str) -> bool:
        return filename in self.forecast_files

    # A snapshot, as the adapter's JSON file is: a later change to the caller's dict is not stored.
    def write_forecast_file(self, name: str, filename: str, forecast_file: dict) -> str:
        self.forecast_files[filename] = json.loads(json.dumps(forecast_file))
        return f"<memory>/{posixpath.basename(filename)}"

    # Named as the adapter names it, and a snapshot as its file is.
    def write_baseline_forecast_file(self, name: str, forecast_file: dict) -> None:
        due_date = forecast_file["forecast_due_date"]
        filename = data_utils.get_forecast_filename(due_date, forecast_file["model"])
        self.forecast_files[f"{due_date}/{filename}"] = json.loads(json.dumps(forecast_file))

    def write_empty_llm_call_transcript(self, name: str, transcript: str) -> str:
        self.llm_call_transcripts[transcript] = []
        return f"<memory>/{posixpath.basename(transcript)}.llm-calls.md"

    def upsert_llm_call(self, name: str, transcript: str, call: Mapping[str, Any]) -> None:
        with self._transcript_lock:
            calls = self.llm_call_transcripts[transcript]
            calls.append({"call_index": len(calls) + 1, **call})

    # A transcript never started is skipped, as the adapter skips one it keeps no copy of.
    def write_llm_call_transcript(self, name: str, transcript: str) -> None:
        if transcript in self.llm_call_transcripts:
            self.stored_llm_call_transcripts[transcript] = list(
                self.llm_call_transcripts[transcript]
            )


class FakeProcessedForecastFiles:
    """`ProcessedForecastFiles` over the files a `FakeBenchmarkStorage` holds."""

    def __init__(self, storage: FakeBenchmarkStorage, name: str) -> None:
        self.storage = storage
        self.name = name

    def read_processed_forecast_file(self, filename: str) -> dict:
        if (self.name, filename) not in self.storage.processed_forecast_files:
            raise FileNotFoundError(f"No processed forecast file {filename} of {self.name}.")
        content = self.storage.processed_forecast_files[(self.name, filename)]
        reason = self._unreadable(filename, content)
        if reason:
            raise UnreadableForecastFileError(f"Problem processing {filename}. {reason}")
        forecasts = pd.DataFrame(content["forecasts"]).drop(columns="reasoning", errors="ignore")
        return {**content, "df": forecasts}

    # What the adapter's reader rejects, in its order.
    @staticmethod
    def _unreadable(filename: str, content: Any) -> str | None:
        if content is None:
            return "Invalid JSON."
        if not content or not isinstance(content, dict):
            return "Can't load JSON."
        required = ("organization", "model", "model_organization", "question_set", "forecasts")
        if not all(content.get(field) for field in required):
            return "Missing required fields."
        question_set = content["question_set"]
        if not isinstance(question_set, str):
            return "`question_set` is not a string."
        match = re.fullmatch(r"(\d{4}-\d{2}-\d{2})-(llm|human)\.json", question_set)
        if not match:
            return f"Issue with question set filename: {question_set}"
        if posixpath.basename(filename)[:10] != match.group(1):
            return f"Forecast filename date does not match `question_set`: {question_set}"
        if pd.DataFrame(content["forecasts"]).empty:
            return "Couldn't load forecasts as df."
        return None

    # Named as the adapter names a file of the benchmark's own forecasters.
    def read_processed_baseline_forecast_file(self, round_name: str, model: str) -> dict:
        filename = data_utils.get_forecast_filename(round_name, model)
        return self.read_processed_forecast_file(f"{round_name}/{filename}")


class FakeDatasetsRepository:
    """`DatasetsRepository` in memory."""

    def __init__(self) -> None:
        # The published question set files, by benchmark name and forecast due date.
        self.question_sets: dict[tuple[str, date], bytes] = {}
        # The due date of each benchmark's latest published question set.
        self.latest_question_sets: dict[str, date] = {}
        # Each release pushed, one commit each: its files by kind and path under the kind's folder.
        self.releases: list[dict[Output, dict[str, bytes]]] = []
        # What a question set's push raises, as a push that cannot happen does; None: it succeeds.
        self.failure: BaseException | None = None

    # A release with no file is no commit, as the adapter pushes none.
    def write_release(self, files: Mapping[Output, Mapping[str, bytes]]) -> None:
        if any(files.values()):
            self.releases.append({kind: dict(named) for kind, named in files.items() if named})

    def write_question_set(self, question_set: QuestionSet) -> None:
        if self.failure is not None:
            raise self.failure
        name, due_date = question_set.benchmark, question_set.forecast_due_date
        self.question_sets[(name, due_date)] = question_set.serialize(Audience.LLM)
        self.latest_question_sets[name] = due_date


class FakeNotifier:
    """`Notifier` in memory."""

    def __init__(self) -> None:
        # The warnings posted, in order.
        self.warnings: list[str] = []

    def warn(self, message: str) -> None:
        self.warnings.append(message)


class FakeForecasterIdentities:
    """`ForecasterIdentities` in memory."""

    def __init__(self) -> None:
        # Whether each known ForecastBench LLM run, by `key`, is one without prompt context. Any
        # other ForecastBench LLM run is unknown.
        self.without_prompt_context: dict[tuple[Any, ...], bool] = {}
        # The fields each known ForecastBench LLM run's identity takes, by `key`.
        self.identities: dict[tuple[Any, ...], dict[str, Any]] = {}
        # The release date of each known model run, by its key.
        self.release_dates: dict[str, date] = {}

    # As the registry reads a file: by its model run and forecast variant when it names both, by
    # its organization, display name and model organization otherwise, as a legacy file.
    @staticmethod
    def key(identity: Mapping[str, Any]) -> tuple[Any, ...]:
        """Return the key under which a ForecastBench LLM run's file is known."""
        model_run_key = identity.get("model_run_key")
        forecast_variant_key = identity.get("forecast_variant_key")
        if isinstance(model_run_key, str) and isinstance(forecast_variant_key, str):
            return (model_run_key, forecast_variant_key)
        return (identity["organization"], identity["model"], identity["model_organization"])

    # As the registry: another organization's file, or one of FRI's comparison forecasters, is
    # not a ForecastBench LLM run, known or not.
    def is_forecastbench_llm_without_prompt_context(self, identity: Mapping[str, Any]) -> bool:
        if (
            identity["organization"] != BENCHMARK_NAME
            or identity["model_organization"] == BENCHMARK_NAME
        ):
            return False
        return self.without_prompt_context[self.key(identity)]

    def read_identity(self, identity: Mapping[str, Any]) -> dict[str, Any]:
        if (
            identity["organization"] != BENCHMARK_NAME
            or identity["model_organization"] == BENCHMARK_NAME
        ):
            return dict(identity)
        return {**identity, **self.identities[self.key(identity)]}

    def read_release_date(self, model_run_key: str) -> date:
        return self.release_dates[model_run_key]


class FakeLLMClient:
    """`LLMClient` that answers from a script, a function of the prompt."""

    def __init__(
        self,
        answer: Callable[[str], str],
        model_run: str = "fake-model-run-variant-01",
        slug: str = "fake-model",
        lab: str = "FakeLab",
        provider: str = "FakeProvider",
        provider_model_id: str = "fake-model-id",
        max_workers: int = 1,
        missing_keys: tuple[str, ...] = (),
    ) -> None:
        # The answer to each prompt; an exception it raises is the call's failure.
        self.answer = answer
        self.model_run = model_run
        self.slug = slug
        self.lab = lab
        self.provider = provider
        self.provider_model_id = provider_model_id
        self.max_workers = max_workers
        # The providers whose keys `prepare` finds missing.
        self.missing_keys = missing_keys
        # The prompts completed, in the order asked, and how often `prepare` was called.
        self.prompts: list[str] = []
        self.prepared = 0
        self._lock = Lock()

    # As fri-utils: the missing providers in one error, sorted.
    def prepare(self) -> None:
        self.prepared += 1
        if self.missing_keys:
            raise ValueError(
                "API keys not configured for the following providers: "
                f"{', '.join(sorted(self.missing_keys))}. "
                "Call configure_api_keys() or configure_api_keys(from_gcp=True) to set them."
            )

    def complete(self, prompt: str) -> str:
        with self._lock:
            self.prompts.append(prompt)
        return self.answer(prompt)


class FakeLauncher:
    """`Launcher` in memory: records each launch, and ends each execution as the test scripts it.

    An execution ends at once unless `hold` names its job, or holds every job; a held execution
    runs until `release` ends it. A task ends as `failing` or `cancelled` name it, by job and
    index, and succeeds otherwise. A job in `cannot_start` fails to start.
    """

    def __init__(self) -> None:
        self.launches: list[Launch] = []
        self.failing: dict[str, set[int]] = {}
        self.cancelled: dict[str, set[int]] = {}
        self.cannot_start: set[str] = set()
        # The jobs whose executions run until released; True for every job.
        self.hold: set[str] | bool = set()
        self._executions: dict[str, Launch] = {}
        self._released: set[str] = set()

    def start(self, launch: Launch) -> str:
        if launch.job in self.cannot_start:
            raise RuntimeError(f"{launch.job} cannot start")
        handle = f"{launch.job}#{len(self.launches)}"
        self.launches.append(launch)
        self._executions[handle] = launch
        return handle

    def running(self) -> list[str]:
        """The handles of the executions that have not ended."""
        return [handle for handle in self._executions if not self._has_ended(handle)]

    def release(self) -> None:
        """End every execution started so far."""
        self._released |= set(self._executions)

    def _has_ended(self, handle: str) -> bool:
        job = self._executions[handle].job
        held = self.hold is True or (self.hold is not False and job in self.hold)
        return not held or handle in self._released

    def results(self, execution: str) -> list[TaskResult] | None:
        if not self._has_ended(execution):
            return None
        job = self._executions[execution].job
        results = []
        for index in range(self._executions[execution].task_count):
            if index in self.cancelled.get(job, set()):
                status = TaskStatus.CANCELLED
            elif index in self.failing.get(job, set()):
                status = TaskStatus.FAILED
            else:
                status = TaskStatus.SUCCEEDED
            results.append(TaskResult(index, status, f"https://logs/{execution}/{index}"))
        return results
