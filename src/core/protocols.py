"""The interfaces policy code depends on: the `Source` protocol, the protocols out of policy, `Deps`."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, ClassVar, Protocol

import pandas as pd
from pandera.typing import DataFrame

from .types import (
    MetadataFrame,
    Output,
    QuestionBank,
    QuestionFrame,
    QuestionSet,
    ResolveReadyFrame,
    RunSettings,
    SourceType,
    StepOutcome,
    Table,
)


class Source(Protocol):
    """What the stages and the orchestrator know about a source. `sources/_base.py` implements it."""

    name: ClassVar[str]
    source_type: ClassVar[SourceType]
    source_intro: ClassVar[str]  # what a question set tells forecasters about the source
    # The criteria of the source's questions, with `{url}` for the question's URL; empty when each
    # question carries its own.
    resolution_criteria: ClassVar[str]
    # The nights the source is fetched and updated on, a `core.plugins.Cadence`; None: every night.
    # Not a `ClassVar`, which would type a callable as a method of the source.
    cadence: Callable[[date], bool] | None

    def resolve(
        self,
        df: DataFrame[ResolveReadyFrame],
        dfq: DataFrame[QuestionFrame],
        dfr: pd.DataFrame,
        *,
        forecast_due_date: date,
        night: date,
    ) -> tuple[DataFrame[ResolveReadyFrame], list[str]]:
        """Resolve this source's rows of df. Returns the resolved rows and warnings for a person.

        An open market resolves to its value on the day before the night.
        """

    def get_nullified_ids(self) -> set[str]:
        """Return the ids of the source's nullified questions, which are never sampled."""

    def is_retired(self, dfq: pd.DataFrame) -> pd.Series:
        """Flag the questions of dfq the source keeps out of new question sets, aligned with dfq."""


class ProcessedForecastFiles(Protocol):
    """A benchmark's processed forecast files, as its resolve step stored them, read one by one."""

    def read_processed_forecast_file(self, filename: str) -> dict:
        """Return one processed forecast file: its fields as stored, and its forecasts as `df`.

        Args:
          filename (str): The file's name, `<round>/<file>`, as
            `BenchmarkStorage.read_processed_forecast_file_names` lists it

        Raises:
          FileNotFoundError: No file of that name is stored.
          UnreadableForecastFileError: The file cannot be read; the message says why.
        """

    def read_processed_baseline_forecast_file(self, round_name: str, model: str) -> dict:
        """Return the processed file of one of the benchmark's own forecasters for a round.

        The file is named as the benchmark names its own forecasters' files, by the round and the
        forecaster, and is read as `read_processed_forecast_file` reads one.

        Args:
          round_name (str): The round's folder name, its forecast due date, such as `2026-05-10`
          model (str): The forecaster, such as `Always 0.5`

        Raises:
          FileNotFoundError: The round has no file of that forecaster.
          UnreadableForecastFileError: The file cannot be read; the message says why.
        """


class BenchmarkStorage(Protocol):
    """What the benchmark stages read and write: the bank in, the benchmark's own sets out."""

    def read_shared_metadata(self) -> DataFrame[MetadataFrame]:
        """Return the validity, category and language of every question in the bank.

        The bank must hold the metadata file; an empty one gives an empty frame.
        """

    def read_questions(self, sources: list[str]) -> dict[str, pd.DataFrame]:
        """Return each named source's questions, as its question bank holds them.

        Every named source must have a question file; a source whose file holds no question gets
        an empty frame.

        Args:
          sources (list[str]): The source names, in the order of the returned mapping
        """

    def read_current_through(self, sources: list[str]) -> dict[str, date]:
        """Return the night each named source is current through.

        A source the storage knows no such night of is left out.

        Args:
          sources (list[str]): The source names, in the order of the returned mapping
        """

    def read_benchmark_metadata(self, name: str) -> Table:
        """Return the benchmark's own metadata table, or an empty table when none is stored.

        An empty table, stored or not, has no columns.

        Args:
          name (str): The benchmark's name
        """

    def write_benchmark_metadata(self, name: str, table: Table) -> None:
        """Store the benchmark's own metadata table in place of any stored before.

        Args:
          name (str): The benchmark's name
          table (Table): The table
        """

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Store both sets of a question set under its benchmark and due date.

        Each set is also stored as the benchmark's latest set of its audience.

        Args:
          question_set (QuestionSet): The question set
        """

    def read_question_set(self, name: str, due_date: date) -> QuestionSet:
        """Return the benchmark's question set for one forecast due date, both audiences.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set

        Raises:
          FileNotFoundError: The benchmark has no LLM or no human set for the due date.
          ValueError: A set's file is not UTF-8 JSON, holds no list of questions, or names another
            due date or file.
          pandera.errors.SchemaError: A set's questions do not fit `QuestionSetFrame`, an empty
            list of questions among them.
        """

    def write_published_question_set(self, question_set: QuestionSet) -> None:
        """Stage a released LLM question set in the benchmark's public release.

        The file is the one `QuestionSet.serialize` writes, the one the datasets repository
        publishes. It is the record `is_published` reads, so it is staged only once the set is
        released.

        Args:
          question_set (QuestionSet): The question set
        """

    def is_published(self, name: str, due_date: date) -> bool:
        """Whether `publish_question_set` released the benchmark's set for the due date.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set
        """

    def read_question_bank(self, night: date) -> QuestionBank:
        """Return every source's questions and resolution values, for resolving forecasts.

        Args:
          night (date): The night the bank must be current for

        Raises:
          ValueError: The question file of a market source was not updated on the night, or a
            source has no question or resolution file.
        """

    def read_forecast_rounds(self, name: str) -> list[str]:
        """Return the benchmark's rounds: the folders its forecast files are submitted in, sorted.

        A folder is named for its round's forecast due date, which need not be zero-padded, such
        as `2025-3-02`. Only a folder that holds a JSON file other than a test run's is a round.

        Args:
          name (str): The benchmark's name

        Raises:
          ValueError: A folder that holds such a file is not named for a date.
        """

    def read_forecast_file_names(self, name: str, round_name: str) -> list[str]:
        """Return the names of the forecast files submitted for one round, in order.

        A file that is a test run's is left out. After this call each named file can be read.

        Args:
          name (str): The benchmark's name
          round_name (str): The round's forecast due date as the forecast sets name it, which
            need not be zero-padded, such as `2025-3-02`
        """

    def read_forecast_file(self, name: str, filename: str) -> dict:
        """Return one forecast file: its fields as submitted, and its forecasts as `df`.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name, as `read_forecast_file_names` returns it

        Raises:
          UnreadableForecastFileError: The file cannot be resolved; the message says why.
        """

    def write_resolution_set(
        self, name: str, due_date: date, question_set: str, resolutions: pd.DataFrame
    ) -> None:
        """Release what each question of a round's question set resolved to.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the round
          question_set (str): The name of the question set file the resolutions are for
          resolutions (pd.DataFrame): One row per question, direction and resolution date
        """

    def write_processed_forecast_file(self, name: str, filename: str, processed: dict) -> None:
        """Store one forecast file with its forecasts resolved, under the forecast file's name.

        Args:
          name (str): The benchmark's name
          filename (str): The forecast file's name, as `read_forecast_file_names` returns it
          processed (dict): The processed forecast file, written as JSON in the key order given
        """

    def read_processed_forecast_file_names(self, name: str) -> tuple[list[str], list[str]]:
        """Return the names of the benchmark's processed forecast files, and the rounds they are in.

        A file is named `<round>/<file>`, in a folder named for its round's forecast due date. Only
        JSON files are listed; a test run's file, and a file outside a round's folder, is left out.

        Args:
          name (str): The benchmark's name

        Returns:
          tuple[list[str], list[str]]: The files, sorted, and the rounds, sorted

        Raises:
          ValueError: A folder is not named for a date.
        """

    def read_processed_forecast_files(self, name: str) -> ProcessedForecastFiles:
        """Return the benchmark's processed forecast files, to read one by one.

        Where the files are not at hand, they are fetched now, all of them.

        Args:
          name (str): The benchmark's name
        """

    def write_leaderboard(self, name: str, leaderboard: str, document: str) -> None:
        """Stage one leaderboard's document in the benchmark's public release, in place of the last.

        The website shows it, and the datasets repository publishes it beside the leaderboard's CSV.

        Args:
          name (str): The benchmark's name
          leaderboard (str): The leaderboard, as its spec names it, such as `tournament`
          document (str): The document as JSON, written as UTF-8 text as given
        """

    def write_leaderboard_csv(self, name: str, leaderboard: str, table: str) -> None:
        """Stage one leaderboard as the CSV the datasets repository publishes, in place of the last.

        Args:
          name (str): The benchmark's name
          leaderboard (str): The leaderboard, as its spec names it, such as `tournament`
          table (str): The CSV, written as UTF-8 text as given
        """

    def write_question_fixed_effects(self, name: str, fixed_effects: str) -> None:
        """Stage the benchmark's question fixed effects, as JSON records, in place of the last.

        Args:
          name (str): The benchmark's name
          fixed_effects (str): One record per question, written as UTF-8 text as given
        """

    def write_parity_dates(self, name: str, parity_dates: str) -> None:
        """Stage the benchmark's parity dates, as JSON, in place of the last.

        Args:
          name (str): The benchmark's name
          parity_dates (str): The dates, written as UTF-8 text as given
        """

    def read_release_files(self) -> dict[Output, dict[str, bytes]]:
        """Return every file staged for the datasets repository, by kind, as stored.

        The kinds are the resolution sets, the leaderboards, the question fixed effects and the
        parity dates, in that order; each kind holds its files, in the order they are listed, with
        every kind's files of every benchmark. A file's key is its path under its kind's folder:
        its name, except for a leaderboard, which has two files, its CSV,
        `csv/leaderboard_<name>.csv`, and its document, `json/leaderboard_<name>.json`. A staged
        question set is not returned: `publish_question_set` pushes each one itself.
        """

    def read_step_outcome(self, night: date, step: str) -> StepOutcome | None:
        """Return how each task of a step ended on a night, as the orchestrator recorded it.

        Args:
          night (date): The night
          step (str): The step's graph name, such as `binary.resolve_forecasts`

        Returns:
          StepOutcome | None: The outcome, or None when none is recorded, as before the step ends
        """

    def write_step_outcome(self, outcome: StepOutcome) -> None:
        """Record how each task of a step ended on a night, in place of any record of it.

        Args:
          outcome (StepOutcome): The outcome, under its night and step
        """

    def forecast_file_exists(self, name: str, filename: str) -> bool:
        """Whether a forecast file is stored under the name.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name as the forecast sets name it, `<due date>/<file>`
        """

    def write_forecast_file(self, name: str, filename: str, forecast_file: dict) -> str:
        """Store one forecast file under its name, in place of any stored under it.

        Args:
          name (str): The benchmark's name
          filename (str): The file's name as the forecast sets name it, `<due date>/<file>`
          forecast_file (dict): The forecast file, written as JSON in the key order given, with
            its `forecast_variant_key` and its `forecasts`

        Returns:
          str: Where the run keeps its own copy of the file, for its log
        """

    def write_baseline_forecast_file(self, name: str, forecast_file: dict) -> None:
        """Store one of the benchmark's own baseline forecast files, in place of any of its name.

        The file is named for its `forecast_due_date` and its `model`, as the forecast sets name a
        file of the benchmark's own forecasters, such as
        `2026-05-10/2026-05-10.ForecastBench.always-0.5.json`.

        Args:
          name (str): The benchmark's name
          forecast_file (dict): The forecast file, written as JSON in the key order given, with
            its `forecast_due_date`, its `model` and its `forecasts`
        """

    def write_empty_llm_call_transcript(self, name: str, transcript: str) -> str:
        """Start the transcript of one model run's LLM calls, with no call in it.

        It takes the place of any transcript kept under the name. The calls `upsert_llm_call` adds
        to it are stored by `write_llm_call_transcript`.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name, `<due date>/<run mode>/<file stem>`

        Returns:
          str: Where the run keeps its own copy of the transcript, for its log
        """

    def upsert_llm_call(self, name: str, transcript: str, call: Mapping[str, Any]) -> None:
        """Add one finished LLM call to a transcript, numbered in the order the calls are added.

        Calls may be added from several threads at once.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name, as `write_empty_llm_call_transcript` got it
          call (Mapping[str, Any]): `role`, `variant`, `provider`, `lab`, `model_run_key`,
            `model_run_slug`, `provider_model_id`, `question_source`, `question_id`,
            `question_url`, `expected_forecasts`, `prompt`, `response` and `error`, in that order
        """

    def write_llm_call_transcript(self, name: str, transcript: str) -> None:
        """Store a transcript with the calls added to it.

        A transcript the run keeps no copy of is skipped. A failure to store it is logged and not
        raised: the transcript records the run and is not its output.

        Args:
          name (str): The benchmark's name
          transcript (str): The transcript's name, as `write_empty_llm_call_transcript` got it
        """


class DatasetsRepository(Protocol):
    """The `forecastbench-datasets` repository, where a benchmark's releases are published."""

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Publish a benchmark's LLM question set, also as its latest set.

        The file is the one `QuestionSet.serialize` writes. One commit, pushed to the repository
        and to its mirrors. A push that cannot happen, as without the repository's key, or that
        fails, raises or exits, and the set is not published. A deployment may be set to push
        nothing; the set is then not pushed and nothing fails.

        Args:
          question_set (QuestionSet): The question set
        """

    def write_release(self, files: Mapping[Output, Mapping[str, bytes]]) -> None:
        """Publish the night's release: every file given, in its kind's folder, in one commit.

        One commit, pushed to the repository and to its mirrors. Nothing is pushed when no file
        is given. A push that cannot happen, as without the repository's key, or that fails,
        raises or exits, and nothing is published. A deployment may be set to push nothing; the
        files are then not pushed and nothing fails.

        Args:
          files (Mapping[Output, Mapping[str, bytes]]): Each kind's files by their paths under
            its folder, as `BenchmarkStorage.read_release_files` returns them, published as given,
            in the order given
        """


class Notifier(Protocol):
    """Tells a person something a step found."""

    def warn(self, message: str) -> None:
        """Post a warning a person reads, such as a market that resolved to neither 0 nor 1.

        Args:
          message (str): The warning, as the person reads it
        """


class ForecasterIdentities(Protocol):
    """Who made a forecast file, from the model run registry and the forecast variants."""

    def is_forecastbench_llm_without_prompt_context(self, identity: Mapping[str, Any]) -> bool:
        """Whether the file is a ForecastBench LLM run whose prompt carried no context.

        Those runs are neither resolved nor scored. External forecasters and FRI's comparison
        forecasters are not.

        Args:
          identity (Mapping[str, Any]): The file's `organization`, `model`, `model_organization`,
            and, when it has them, `model_run_key` and `forecast_variant_key`

        Raises:
          KeyError: The file is a ForecastBench LLM run the registry does not know.
        """

    def read_identity(self, identity: Mapping[str, Any]) -> dict[str, Any]:
        """Return a copy of a file's identity, a ForecastBench LLM run's in its current form.

        A ForecastBench LLM run gets its current `model` and `model_organization` and the fields
        of `core.constants.LLM_IDENTITY_COLUMNS`, whether its file names it by its model run and
        forecast variant or by a legacy display name. Any other identity is returned as given.

        Args:
          identity (Mapping[str, Any]): The file's `organization`, `model`, `model_organization`,
            and, when it has them, `model_run_key` and `forecast_variant_key`

        Raises:
          KeyError: The file is a ForecastBench LLM run the registry does not know.
        """

    def read_release_date(self, model_run_key: str) -> date:
        """Return the release date of the model a ForecastBench model run calls.

        Args:
          model_run_key (str): The model run's key

        Raises:
          KeyError: The registry does not know the model run.
        """


class LLMClient(Protocol):
    """Completions from one fri-utils model run, the one the entry point binds the client to."""

    @property
    def model_run(self) -> str:
        """The model run's key."""

    @property
    def slug(self) -> str:
        """The model run's slug."""

    @property
    def lab(self) -> str:
        """The name of the lab that made the model."""

    @property
    def provider(self) -> str:
        """The name of the API provider the completions go through."""

    @property
    def provider_model_id(self) -> str:
        """The model's identifier at its provider."""

    @property
    def max_workers(self) -> int:
        """How many completions to request at once, at most."""

    def prepare(self) -> None:
        """Set up the provider keys the task's completions need, and check them.

        Called once, before the first completion.

        Raises:
          ValueError: A provider the task needs has no key.
        """

    def complete(self, prompt: str) -> str:
        """Return one completion of the prompt by the bound model run, with its options.

        Args:
          prompt (str): The prompt, sent as given
        """


@dataclass(frozen=True)
class Deps:
    """One adapter per protocol, carried whole into every stage.

    A protocol joins with the first stage that calls it. A field with a default is built only by
    the jobs whose stage calls it.
    """

    benchmark_storage: BenchmarkStorage
    datasets_repository: DatasetsRepository
    notifier: Notifier
    forecaster_identities: ForecasterIdentities
    sources: Mapping[str, Source]  # the registered sources by name
    run_settings: RunSettings  # read from the environment once, by the worker
    llm: LLMClient | None = None  # bound to the task's model run
    # Bound to the model run that reads the probabilities out of an answer that does not parse.
    extraction_llm: LLMClient | None = None
    # Each source's type by name, for a job that cannot load every source.
    source_types: Mapping[str, SourceType] | None = None
