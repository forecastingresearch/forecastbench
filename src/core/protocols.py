"""The interfaces policy code depends on: the `Source` protocol, the protocols out of policy, `Deps`."""

from dataclasses import dataclass
from datetime import date
from typing import Protocol


class BenchmarkStorage(Protocol):
    """What the benchmark stages read and write: the bank in, the benchmark's own sets out."""

    def read_llm_question_set_file(self, name: str, due_date: date) -> bytes:
        """Return the benchmark's LLM question set for a forecast due date, as stored.

        The bytes are the file participants download, so publishing them changes nothing.

        Args:
          name (str): The benchmark's name
          due_date (date): The forecast due date of the question set

        Raises:
          FileNotFoundError: The benchmark has no LLM question set for the due date.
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
