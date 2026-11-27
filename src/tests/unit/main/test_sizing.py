"""Every step runs at the size its job ran at before the one image replaced the jobs.

The memory, the CPUs, the retries, the mounts and the service account are those of the `gcloud`
command of the job's Makefile; the timeout is the one the nightly worker, or for the LLM forecasts
the LLM manager, launched the job with, which overrode the Makefile's.
"""

import pytest

from benchmarks.binary import binary
from main.sizing import ORCHESTRATOR, Access, Resources, ServiceAccount, Store, size_of
from pipeline.global_stages import CLOSING_STAGES

# Each step's jobs and what each ran on. `--parallelism 1`, which the single-task jobs and the two
# leaderboard jobs said, limits nothing: the one definition of the leaderboards runs both its tasks
# at once, as the nightly worker started both jobs at once. Resolve limited its tasks to fifty.
TODAY_S_JOBS = {
    "create_question_set": {"func-question-set-create": Resources("2Gi", "1h")},
    "publish_question_set": {"func-question-set-publish": Resources("4Gi", "1h")},
    "run_llm_forecasts": {
        "func-llm-forecaster-worker": Resources(
            "16Gi", "24h", cpus=4, mounts={Store.FORECAST_SETS: Access.WRITE}
        )
    },
    "run_baseline_forecasts": {
        "func-baseline-naive-and-dummy-forecasters": Resources(
            "8Gi", "2h", cpus=2, mounts={Store.QUESTION_BANK: Access.READ}
        )
    },
    "resolve_forecasts": {
        "func-resolve-forecasts": Resources(
            "8Gi",
            "3h",
            cpus=2,
            parallelism=50,
            mounts={Store.FORECAST_SETS: Access.READ, Store.QUESTION_BANK: Access.READ},
        )
    },
    "compute_leaderboards": {
        job: Resources(
            "32Gi",
            "6h",
            cpus=8,
            mounts={
                Store.PROCESSED_FORECAST_SETS: Access.READ,
                Store.WORKSPACE: Access.WRITE,
                Store.PUBLIC_RELEASE: Access.WRITE,
            },
            service_account=ServiceAccount.WORKFLOW,
        )
        for job in ("func-leaderboard-tournament", "func-leaderboard-preliminary")
    },
    "push_datasets": {"func-push-datasets-to-git": Resources("8Gi", "1h", cpus=2)},
}

# The steps no job of today runs, each at the size the design's sizing sketch gives it.
NEW_STEPS = {"build_benchmark_metadata": Resources("2Gi", "30m")}


@pytest.mark.parametrize("step", list(NEW_STEPS))
def test_a_step_no_job_runs_today_runs_at_the_design_s_size(step):
    assert size_of(f"binary.{step}") == NEW_STEPS[step]


@pytest.mark.parametrize("step", list(TODAY_S_JOBS))
def test_a_step_runs_at_the_size_of_its_job_today(step):
    resources = size_of(f"binary.{step}" if step in binary.pipeline else step)

    for job, today in TODAY_S_JOBS[step].items():
        assert resources == today, job
        # The mounts in the order they were mounted.
        assert list(resources.mounts.items()) == list(today.mounts.items()), job


def test_every_step_of_the_graph_has_a_size_and_every_size_a_step():
    steps = [f"binary.{name}" for name in binary.pipeline] + list(CLOSING_STAGES)

    sized = {step: size_of(step) for step in steps}

    assert all(isinstance(resources, Resources) for resources in sized.values())
    assert sorted(step.rpartition(".")[2] for step in steps) == sorted([*TODAY_S_JOBS, *NEW_STEPS])


def test_a_step_without_a_size_has_none():
    with pytest.raises(KeyError):
        size_of("binary.no_such_step")


def test_the_orchestrator_runs_at_the_nightly_manager_s_size():
    """The nightly manager's job, as its Makefile deployed it before it went."""
    assert ORCHESTRATOR == Resources(
        "2Gi", "12h", cpus=1, parallelism=1, max_retries=0, service_account=ServiceAccount.WORKFLOW
    )
