"""The global stages of phase 1, each one of today's jobs, launched by its name.

Until the source phase gives the source stages and the closing stages functions the worker runs,
each of these stages launches one of today's Cloud Run jobs, which keeps its own Makefile, image
and size. A row goes when its stage function exists.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import date

import pandas as pd
from tabulate import tabulate

from adapters import env
from core.protocols import Deps, Source
from core.stage import EVERY_BENCHMARK
from main.registries import BENCHMARKS
from pipeline.forecasting import ForecastingBenchmark
from pipeline.global_stages import source_cadence
from sources import SOURCE_METADATA

HOUR = 3600


@dataclass(frozen=True)
class LegacyJob:
    """One of today's Cloud Run jobs, as a task of a stage launches it."""

    name: str  # the job's name
    timeout: int  # of its one task, in seconds: what the job is launched with today
    env: Mapping[str, str] = field(default_factory=dict)  # overrides of the job's environment


@dataclass(frozen=True)
class LegacyStage[U: Source | None]:
    """A global stage whose task, one per unit, is one execution of one of today's jobs."""

    needs: list[str]  # global stages, or `EVERY_BENCHMARK`
    job: Callable[[U], LegacyJob]  # the job a unit's task launches
    runs_when: Callable[[U, date], bool] | None = None  # None: every night
    # What the orchestrator posts when the stage has ended, however it ended.
    report: Callable[[Deps], str] | None = None


def is_fetched(source: Source, night: date) -> bool:
    """Whether the source is fetched on the night: a source we still fetch, on its cadence."""
    return bool(SOURCE_METADATA[source.name]["run_fetch"]) and source_cadence(source, night)


def is_updated(source: Source, night: date) -> bool:
    """Whether the source is updated on the night: a source we still update, on its cadence."""
    return bool(SOURCE_METADATA[source.name]["run_update"]) and source_cadence(source, night)


def question_bank_summary(deps: Deps) -> str:
    """Return the table of unresolved questions, and the valid ones, of each sampled source.

    The sources are those the registered forecasting benchmarks sample; a source that only
    resolves gets no fresh metadata, so its counts would be stale. A question is valid when the
    shared metadata says so, which a row the tag job wrote and the validate job did not yet does
    not. The last row is the total.

    Args:
      deps (Deps): The storage the bank is read from
    """
    sampled = sorted(
        {
            name
            for benchmark in BENCHMARKS.values()
            if isinstance(benchmark, ForecastingBenchmark)
            for name in benchmark.required_question_types()
        }
    )
    dfmeta = deps.benchmark_storage.read_shared_metadata()[["id", "source", "valid_question"]]
    rows = []
    for source, dfq in deps.benchmark_storage.read_questions(sampled).items():
        dfq = dfq[["id", "resolved"]]
        dfq = dfq[~dfq["resolved"]].reset_index(drop=True)
        dfq["source"] = source
        dfq["id"] = dfq["id"].astype(str)
        valid = pd.merge(dfq, dfmeta, how="inner", on=["id", "source"])
        valid = valid[valid["valid_question"].eq(True)]
        rows.append({"source": source, "N unresolved": len(dfq), "N valid unresolved": len(valid)})
    df = pd.DataFrame(rows)
    total = {
        column: df[column].sum() if pd.api.types.is_numeric_dtype(df[column]) else "Total"
        for column in df.columns
    }
    df = pd.concat([df, pd.DataFrame([total])], ignore_index=True)
    for column in df.select_dtypes(include=["number"]).columns:
        df[column] = df[column].map(lambda x: f"{x:,}")
    # `tabulate` reads a frame as a table; its stubs' iterable of rows does not admit one.
    table = tabulate(df, headers="keys", tablefmt="psql", showindex=False)  # type: ignore[arg-type]
    return f"```{table}```"


def compression(bucket_variable: str, hours: int) -> Callable[[None], LegacyJob]:
    """Return the job that compresses one bucket, named by its variable in `adapters.env`."""

    def job(_unit: None) -> LegacyJob:
        return LegacyJob(
            "nightly-bucket-compression",
            hours * HOUR,
            {"BUCKET_TO_COMPRESS": getattr(env, bucket_variable)},
        )

    return job


# One task per source fetched or updated on the night. A source's update job is the only job
# that writes its question file and its resolution series, so the metadata jobs wait for it.
LEGACY_SOURCE_STAGES: Mapping[str, LegacyStage[Source]] = {
    "fetch": LegacyStage(
        needs=[],
        job=lambda source: LegacyJob(f"func-data-{source.name}-fetch", 3 * HOUR),
        runs_when=is_fetched,
    ),
    "update_resolution_series": LegacyStage(
        needs=["fetch"],
        job=lambda source: LegacyJob(f"func-data-{source.name}-update-questions", 3 * HOUR),
        runs_when=is_updated,
    ),
}

# The stages that run once a night: the metadata jobs, the three bucket compressions, and the
# website, which copies two of the compressed buckets.
LEGACY_ONCE_STAGES: Mapping[str, LegacyStage[None]] = {
    "compress_forecast_sets": LegacyStage(needs=[], job=compression("FORECAST_SETS_BUCKET", 1)),
    "tag_questions": LegacyStage(
        needs=["update_resolution_series"],
        job=lambda _unit: LegacyJob("func-metadata-tag-questions", HOUR),
    ),
    "shared_metadata": LegacyStage(
        needs=["tag_questions"],
        job=lambda _unit: LegacyJob("func-metadata-validate-questions", HOUR),
        report=question_bank_summary,
    ),
    "compress_question_bank": LegacyStage(
        needs=["shared_metadata"], job=compression("QUESTION_BANK_BUCKET", 2)
    ),
    "compress_processed_forecast_sets": LegacyStage(
        needs=[EVERY_BENCHMARK], job=compression("PROCESSED_FORECAST_SETS_BUCKET", 1)
    ),
    "build_website": LegacyStage(
        needs=[EVERY_BENCHMARK, "compress_forecast_sets", "compress_processed_forecast_sets"],
        job=lambda _unit: LegacyJob("func-website", HOUR),
    ),
}
