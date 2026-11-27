"""The size of every job the one image runs: what each step runs on, outside the policy boundary.

The stages say what runs and when; this table says on what. The global stages that launch today's
jobs are sized by `main.legacy_stages` and those jobs' Makefiles, not here.
"""

from dataclasses import dataclass, field
from enum import Enum, auto


class Store(Enum):
    """A data store a job can mount: one bucket today."""

    QUESTION_BANK = auto()
    FORECAST_SETS = auto()
    PROCESSED_FORECAST_SETS = auto()
    PUBLIC_RELEASE = auto()
    WORKSPACE = auto()


class Access(Enum):
    """How a job mounts a store."""

    READ = auto()  # read only
    WRITE = auto()  # read and write


class ServiceAccount(Enum):
    """The service account a job runs as."""

    QUESTION_BANK = auto()
    WORKFLOW = auto()


@dataclass(frozen=True)
class Resources:
    """What one job runs on."""

    memory: str  # such as "8Gi"
    timeout: str  # of one task, such as "3h"
    cpus: int = 1
    parallelism: int | None = None  # tasks of one execution at once; None: every task at once
    max_retries: int = 0
    # The stores the job mounts, in the order they are mounted.
    mounts: dict[Store, Access] = field(default_factory=dict)
    service_account: ServiceAccount = ServiceAccount.QUESTION_BANK


# By step name: a benchmark step's size for every benchmark that runs it, and a closing stage's.
BY_STEP: dict[str, Resources] = {
    "build_benchmark_metadata": Resources("2Gi", "30m"),
    "create_question_set": Resources("2Gi", "1h"),
    "publish_question_set": Resources("4Gi", "1h"),
    "run_llm_forecasts": Resources(
        "16Gi", "24h", cpus=4, mounts={Store.FORECAST_SETS: Access.WRITE}
    ),
    "run_baseline_forecasts": Resources(
        "8Gi", "2h", cpus=2, mounts={Store.QUESTION_BANK: Access.READ}
    ),
    "resolve_forecasts": Resources(
        "8Gi",
        "3h",
        cpus=2,
        parallelism=50,
        mounts={Store.FORECAST_SETS: Access.READ, Store.QUESTION_BANK: Access.READ},
    ),
    "compute_leaderboards": Resources(
        "32Gi",
        "6h",
        cpus=8,
        mounts={
            Store.PROCESSED_FORECAST_SETS: Access.READ,
            Store.WORKSPACE: Access.WRITE,
            Store.PUBLIC_RELEASE: Access.WRITE,
        },
        service_account=ServiceAccount.WORKFLOW,
    ),
    "push_datasets": Resources("8Gi", "1h", cpus=2),
}


# The nightly orchestrator's own job. It awaits every step but the detached ones, so its timeout
# need not cover a forecast task's.
ORCHESTRATOR = Resources("2Gi", "12h", parallelism=1, service_account=ServiceAccount.WORKFLOW)


def size_of(graph_name: str) -> Resources:
    """Return what a step runs on, by the name of the step its graph name ends in.

    Args:
      graph_name (str): `<benchmark>.<step>`, or the name of a closing stage

    Raises:
      KeyError: The step has no size.
    """
    return BY_STEP[graph_name.rpartition(".")[2]]
