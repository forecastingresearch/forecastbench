"""The registries: every benchmark and every source by name, imported on first lookup."""

import dataclasses
import math
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import pytest

import benchmarks.binary
from core.benchmark import QuestionSamplingConfig
from core.types import Audience, QuestionType, SourceType
from main.registries import BENCHMARKS, SOURCES, LazyRegistry
from pipeline.forecasting import ForecastingBenchmark
from sources import ALL_SOURCE_NAMES

SRC = Path(__file__).resolve().parents[3]


def test_binary_is_the_one_benchmark_and_its_entry_is_the_benchmark_s_instance() -> None:
    assert list(BENCHMARKS) == ["binary"]
    assert BENCHMARKS["binary"] is benchmarks.binary.binary


def test_every_source_is_registered_in_name_order_as_an_instance_of_its_class() -> None:
    assert list(SOURCES) == ALL_SOURCE_NAMES
    for name, source in SOURCES.items():
        assert source.name == name


def assert_sampling_fits_the_sources(sampling: QuestionSamplingConfig) -> None:
    """Assert that the shares fit the registered sources and the sizes name their source types."""
    totals: dict[SourceType, float] = defaultdict(float)
    for (source, _question_type), share in sampling.shares.items():
        assert source in SOURCES, f"shares names the unregistered source {source!r}"
        totals[SOURCES[source].source_type] += share
    for source_type, total in totals.items():
        assert math.isclose(total, 1), (
            f"the shares of the {source_type.name} sources sum to {total}"
        )
    assert sampling.question_set_sizes[Audience.LLM].keys() == totals.keys()


def assert_the_human_set_fits_in_the_llm_set(sampling: QuestionSamplingConfig) -> None:
    """Assert that the human set is sized for the LLM set's source types, each type smaller."""
    llm = sampling.question_set_sizes[Audience.LLM]
    human = sampling.question_set_sizes[Audience.HUMAN]
    assert human.keys() == llm.keys(), "the audiences' sizes name different source types"
    for source_type, size in human.items():
        assert size < llm[source_type], (
            f"the human {source_type.name} size {size} is not smaller than the LLM size"
        )


def test_every_benchmark_s_sampling_fits_the_sources_and_its_human_set_the_llm_set() -> None:
    """Shares fit the sources and the sizes; the human set, drawn from the LLM set, is smaller."""
    sampled = [
        benchmark.question_sampling
        for benchmark in BENCHMARKS.values()
        if isinstance(benchmark, ForecastingBenchmark)
    ]

    assert sampled
    for sampling in sampled:
        assert_sampling_fits_the_sources(sampling)
        assert_the_human_set_fits_in_the_llm_set(sampling)


def test_the_sampling_check_rejects_shares_that_do_not_sum_to_one() -> None:
    sampling = benchmarks.binary.binary.question_sampling
    planted = dataclasses.replace(
        sampling, shares=sampling.shares | {("fred", QuestionType.BINARY): 0.3}
    )

    with pytest.raises(AssertionError, match="DATASET sources sum to"):
        assert_sampling_fits_the_sources(planted)


def test_the_sampling_check_rejects_a_human_size_that_is_not_smaller_than_the_llm_size() -> None:
    sampling = benchmarks.binary.binary.question_sampling
    sizes = sampling.question_set_sizes
    planted = dataclasses.replace(
        sampling,
        question_set_sizes=sizes | {Audience.HUMAN: dict(sizes[Audience.LLM])},
    )

    with pytest.raises(AssertionError, match="not smaller than the LLM size"):
        assert_the_human_set_fits_in_the_llm_set(planted)


def test_a_unit_is_imported_once_and_every_lookup_returns_it() -> None:
    assert SOURCES["acled"] is SOURCES["acled"]
    assert BENCHMARKS["binary"] is BENCHMARKS["binary"]


def test_a_name_that_is_not_registered_is_not_found() -> None:
    assert "naive" not in SOURCES
    with pytest.raises(KeyError):
        SOURCES["naive"]


def test_an_attribute_that_is_no_class_is_the_unit_itself() -> None:
    registry: LazyRegistry[object] = LazyRegistry({"sep": "os:sep", "path": "pathlib:PurePath"})

    assert registry["sep"] == "/"
    assert type(registry["path"]).__name__ == "PurePosixPath"


def test_listing_the_names_imports_no_unit() -> None:
    """A task imports its own unit's module only: the names come without the modules."""
    code = (
        "import sys\n"
        "from main.registries import BENCHMARKS, SOURCES\n"
        "names = list(SOURCES) + list(BENCHMARKS)\n"
        "assert 'acled' in SOURCES and len(SOURCES) == 11\n"
        "print(sorted(m for m in sys.modules if m.startswith(('sources.', 'benchmarks'))))\n"
    )
    loaded = subprocess.check_output(
        [sys.executable, "-I", "-c", f"import sys; sys.path.insert(0, {str(SRC)!r})\n{code}"],
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert loaded.strip() == "[]"


def test_a_lookup_imports_that_unit_s_module_and_no_other_source() -> None:
    code = (
        "import sys\n"
        "from main.registries import SOURCES\n"
        "SOURCES['fred']\n"
        "print([name for name in SOURCES if f'sources.{name}' in sys.modules])\n"
    )
    loaded = subprocess.check_output(
        [sys.executable, "-I", "-c", f"import sys; sys.path.insert(0, {str(SRC)!r})\n{code}"],
        text=True,
        env={"PATH": "/usr/bin:/bin"},
    )

    assert loaded.strip() == "['fred']"
