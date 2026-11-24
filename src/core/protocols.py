"""The interfaces policy code depends on: the `Source` protocol, the protocols out of policy, `Deps`."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, ClassVar, Protocol

import pandas as pd
from pandera.typing import DataFrame

from .types import (
    MetadataFrame,
    QuestionBank,
    QuestionFrame,
    QuestionSet,
    ResolveReadyFrame,
    SourceType,
    StepOutcome,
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
    ) -> tuple[DataFrame[ResolveReadyFrame], list[str]]:
        """Resolve this source's rows of df. Returns the resolved rows and warnings for a person."""

    def get_nullified_ids(self) -> set[str]:
        """Return the ids of the source's nullified questions, which are never sampled."""

    def is_retired(self, dfq: pd.DataFrame) -> pd.Series:
        """Flag the questions of dfq the source keeps out of new question sets, aligned with dfq."""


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

    def write_question_set(self, question_set: QuestionSet) -> None:
        """Store both sets of a question set under its benchmark and due date.

        Each set is also stored as the benchmark's latest set of its audience.

        Args:
          question_set (QuestionSet): The question set
        """

    def read_llm_question_set_file(self, name: str, due_date: date) -> bytes:
        """Return the benchmark's LLM question set for a forecast due date, as stored.

        The bytes are the file participants download, so publishing them changes nothing.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set

        Raises:
          FileNotFoundError: The benchmark has no LLM question set for the due date.
        """

    def read_question_bank(self, night: date) -> QuestionBank:
        """Return every source's questions and resolution values, for resolving forecasts.

        Args:
          night (date): The night the bank must be current for

        Raises:
          ValueError: The question file of a market source was not updated on the night, or a
            source has no question or resolution file.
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

    def read_step_outcome(self, night: date, step: str) -> StepOutcome | None:
        """Return how each task of a step ended on a night, as the orchestrator recorded it.

        Args:
          night (date): The night
          step (str): The step's graph name, such as `binary.resolve_forecasts`

        Returns:
          StepOutcome | None: The outcome, or None when none is recorded, as before the step ends
        """


class DatasetsRepository(Protocol):
    """The `forecastbench-datasets` repository, where a benchmark's releases are published."""

    def write_question_set(self, name: str, due_date: date, content: bytes) -> None:
        """Publish the benchmark's LLM question set for a due date, also as its latest set.

        One commit, pushed to the repository and to its mirrors.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set
          content (bytes): The question set file, published as given
        """

    def read_question_set(self, name: str, question_set: str) -> pd.DataFrame:
        """Return the questions of a published question set, one row per question.

        A combination question's `id` is a tuple of its two ids.

        Args:
          name (str): The benchmark's name
          question_set (str): The question set file's name, such as `2026-10-25-llm.json`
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
