"""The interfaces policy code depends on: the `Source` protocol, the protocols out of policy, `Deps`."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from typing import ClassVar, Protocol

import pandas as pd
from pandera.typing import DataFrame

from .types import MetadataFrame, QuestionSet, SourceType, StepOutcome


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


@dataclass(frozen=True)
class Deps:
    """One adapter per protocol, carried whole into every stage.

    A protocol joins with the first stage that calls it. A field with a default is built only by
    the jobs whose stage calls it.
    """

    benchmark_storage: BenchmarkStorage
    datasets_repository: DatasetsRepository
    sources: Mapping[str, Source]  # the registered sources by name
