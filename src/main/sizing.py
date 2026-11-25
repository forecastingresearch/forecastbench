"""The size of every job: what each step runs on, outside the policy boundary.

The stages say what runs and when; this table says on what. Every size is the one the step's job
runs with on `main`: the memory, the CPUs, the mounts and the service account of its Makefile, and
the timeout the nightly worker, or for the LLM forecasts the LLM manager, launches it with. The
orchestrator runs at the nightly manager's size.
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

    QUESTION_BANK = auto()  # the question bank's, which every job but the leaderboards runs as
    WORKFLOW = auto()  # the nightly workflow's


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


# By step name, for every benchmark that runs the step.
BY_STEP: dict[str, Resources] = {
    "create_question_set": Resources("2Gi", "1h"),
    "publish_question_set": Resources("4Gi", "1h"),
    "run_llm_forecasts": Resources(
        "16Gi", "24h", cpus=4, mounts={Store.FORECAST_SETS: Access.WRITE}
    ),
    "run_baseline_forecasts": Resources(
        "8Gi", "2h", cpus=2, mounts={Store.QUESTION_BANK: Access.READ}
    ),
    # Fifty rounds resolve at once.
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


# The nightly orchestrator's own job: the nightly manager's, whose launches and waits it takes over.
ORCHESTRATOR = Resources("2Gi", "12h", parallelism=1, service_account=ServiceAccount.WORKFLOW)


def size_of(graph_name: str) -> Resources:
    """Return what a step runs on, by the name of the step its graph name ends in.

    Args:
      graph_name (str): `<benchmark>.<step>`, or the name of a closing stage

    Raises:
      KeyError: The step has no size.
    """
    return BY_STEP[graph_name.rpartition(".")[2]]
