"""The baseline forecasts step on the worker's adapters: the source types of its dummy files."""

import dataclasses
from datetime import date

from benchmarks.binary import binary
from core.stage import Task
from core.types import SourceType
from main import worker
from sources import DATASET_SOURCE_NAMES, SOURCE_METADATA
from tests.factories import make_question_set_file, make_question_set_row
from tests.fakes import FakeBenchmarkStorage, FakeDatasetsRepository


def test_the_dummy_files_type_and_order_every_source_as_the_sources_do():
    """The worker loads no source for the step; its dummy files still type each one as it says.

    A market question has one row and no resolution date, and the dataset sources' rows come last
    in the order of `DATASET_SOURCE_NAMES`.
    """
    names = sorted(SOURCE_METADATA, reverse=True)
    questions = [
        make_question_set_row(
            f"q-{name}",
            name,
            (
                ["2026-05-17"]
                if SOURCE_METADATA[name]["source_type"] is SourceType.DATASET
                else "N/A"
            ),
        )
        for name in names
    ]
    storage = FakeBenchmarkStorage()
    for audience in ("llm", "human"):
        storage.question_set_files[("binary", f"2026-05-10-{audience}.json")] = (
            make_question_set_file("2026-05-10", audience, questions)
        )
    storage.published_question_sets[("binary", date(2026, 5, 10))] = storage.question_set_files[
        ("binary", "2026-05-10-llm.json")
    ]
    deps = dataclasses.replace(
        worker.deps_without_model_runs(),
        benchmark_storage=storage,
        datasets_repository=FakeDatasetsRepository(),
    )
    task = Task(
        night=date(2026, 5, 10), stage="binary.run_baseline_forecasts", unit=binary, key=None
    )

    binary.run_baseline_forecasts(task, deps)

    markets = sorted(
        name
        for name in SOURCE_METADATA
        if SOURCE_METADATA[name]["source_type"] is not SourceType.DATASET
    )
    expected = [(f"q-{name}", name, None) for name in markets] + [
        (f"q-{name}", name, "2026-05-17") for name in DATASET_SOURCE_NAMES
    ]
    for forecast_file in storage.forecast_files.values():
        rows = [(r["id"], r["source"], r["resolution_date"]) for r in forecast_file["forecasts"]]
        assert rows == expected
    assert len(storage.forecast_files) == len(binary.forecasters.dummy_forecasters)
