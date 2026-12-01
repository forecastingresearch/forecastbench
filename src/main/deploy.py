"""The job definitions of the graph's steps, from the graph and the sizes, and their deploy.

One image runs every step. Each step of every registered benchmark, and each closing stage, gets
one Cloud Run job definition from that image, named after its graph name and sized by
`main.sizing`; so does the nightly orchestrator, `nightly-orchestrator`, which runs
`python3 -m main.orchestrator` from it. The deployment's values come from the environment the root
`Makefile` exports from `variables.mk`.

The image is tagged with the commit of the checkout it is built from, and every definition runs it
by that tag, so a job that was not deployed keeps the image it had. A checkout whose files in the
image differ from its commit deploys nothing.

`python -m main.deploy --print` prints the image, its build and every definition as one JSON
document; it reads the commit with `git` and runs nothing else. Without `--print`, it stages the
image's files in a temporary folder of its own, builds the image from it once, removes it, and
deploys every definition from the image; the first command that fails stops it.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from main.registries import BENCHMARKS
from main.sizing import ORCHESTRATOR, Access, Resources, ServiceAccount, Store, size_of
from pipeline.global_stages import CLOSING_STAGES

ROOT = Path(__file__).resolve().parents[2]
# What the print mode names as the folder the build reads; each deploy makes its own.
STAGING_IN_PRINT = "<staging folder>"

# The orchestrator's job, and the command it runs in the image in place of the worker's.
ORCHESTRATOR_JOB = "nightly-orchestrator"
ORCHESTRATOR_COMMAND = ["python3", "-m", "main.orchestrator"]

# What Cloud Run accepts as a job name: lowercase letters, digits and dashes, no dash at either
# end, 63 characters at most.
JOB_NAME = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")

# The variable of each store's bucket and of each service account.
BUCKET_VARIABLES = {
    Store.QUESTION_BANK: "QUESTION_BANK_BUCKET",
    Store.FORECAST_SETS: "FORECAST_SETS_BUCKET",
    Store.PROCESSED_FORECAST_SETS: "PROCESSED_FORECAST_SETS_BUCKET",
    Store.PUBLIC_RELEASE: "PUBLIC_RELEASE_BUCKET",
    Store.WORKSPACE: "WORKSPACE_BUCKET",
}
SERVICE_ACCOUNT_VARIABLES = {
    ServiceAccount.QUESTION_BANK: "QUESTION_BANK_BUCKET_SERVICE_ACCOUNT",
    ServiceAccount.WORKFLOW: "WORKFLOW_SERVICE_ACCOUNT",
}


def job_name(graph_name: str) -> str:
    """Return the Cloud Run job name of a step: its graph name in the form Cloud Run accepts.

    An underscore becomes a dash and the dot after a benchmark two dashes:
    `binary.resolve_forecasts` is `binary--resolve-forecasts`.

    Args:
      graph_name (str): `<benchmark>.<step>`, or the name of a closing stage
    """
    return graph_name.replace("_", "-").replace(".", "--")


@dataclass(frozen=True)
class DeployConfig:
    """What a deployment sets: where it runs, as whom, on which buckets, with which environment."""

    project: str
    region: str
    service_accounts: dict[ServiceAccount, str]
    buckets: dict[Store, str]
    bucket_mount_point: str
    # Every job's environment, `NAME=value` pairs separated by commas.
    default_env: str
    build_env: str  # `prod` for production
    tag: str  # the image's tag, `Checkout.tag` of the checkout it is built from

    @classmethod
    def from_env(cls, environ: Mapping[str, str], tag: str) -> "DeployConfig":
        """Return the deployment the environment describes, of the image with the given tag.

        Args:
          environ (Mapping[str, str]): The environment the root `Makefile` exports
          tag (str): The image's tag

        Raises:
          ValueError: A variable the deployment needs is not set, or is empty.
        """

        def required(name: str) -> str:
            if not environ.get(name):
                raise ValueError(f"{name} must be set to deploy the jobs.")
            return environ[name]

        return cls(
            project=required("CLOUD_PROJECT"),
            region=required("CLOUD_DEPLOY_REGION"),
            service_accounts={
                account: required(name) for account, name in SERVICE_ACCOUNT_VARIABLES.items()
            },
            buckets={store: required(name) for store, name in BUCKET_VARIABLES.items()},
            bucket_mount_point=required("BUCKET_MOUNT_POINT"),
            default_env=required("DEFAULT_CLOUD_FUNCTION_ENV_VARS"),
            build_env=required("BUILD_ENV"),
            tag=tag,
        )

    @property
    def repository(self) -> str:
        """Where the image is pushed: beside the images `--source` deploys build."""
        return f"{self.region}-docker.pkg.dev/{self.project}/cloud-run-source-deploy/forecastbench"

    @property
    def image(self) -> str:
        """The one image every definition runs, by its tag."""
        return f"{self.repository}:{self.tag}"


@dataclass(frozen=True)
class Mount:
    """One bucket a job mounts."""

    bucket: str
    path: str
    readonly: bool


@dataclass(frozen=True)
class JobDefinition:
    """The Cloud Run job of one step, or of the orchestrator."""

    name: str  # the job's name, `job_name` of the step
    stage: str | None  # the step's graph name, what a task's `STAGE` holds; None: the orchestrator
    resources: Resources
    service_account: str
    env: dict[str, str]  # the job's environment; the orchestrator adds the task's
    mounts: list[Mount]
    image: str
    command: list[str] | None = None  # what the job runs in the image; None: the worker


def graph_names() -> list[str]:
    """Return the graph name of every step: each registered benchmark's, then the closing stages."""
    return [
        f"{name}.{step}" for name, benchmark in BENCHMARKS.items() for step in benchmark.pipeline
    ] + list(CLOSING_STAGES)


def job_definitions(config: DeployConfig) -> Iterator[JobDefinition]:
    """Yield the job definition of every step of the graph, then the orchestrator's.

    Each job's environment is the deployment's, with `NUM_CPUS`, the job's CPUs, and
    `TEST_OR_PROD`, `PROD` for a `prod` build and `TEST` for any other.

    Args:
      config (DeployConfig): The deployment

    Raises:
      ValueError: A job's name is not one Cloud Run accepts, or two jobs share a name.
    """
    default_env = dict(pair.split("=", 1) for pair in config.default_env.split(","))
    test_or_prod = "PROD" if config.build_env == "prod" else "TEST"
    names: set[str] = set()
    jobs: list[tuple[str, str | None, Resources]] = [
        (job_name(stage), stage, size_of(stage)) for stage in graph_names()
    ]
    jobs.append((ORCHESTRATOR_JOB, None, ORCHESTRATOR))
    for name, stage, resources in jobs:
        if not JOB_NAME.fullmatch(name):
            raise ValueError(f"{name!r}, the job of {stage}, is not a name Cloud Run accepts.")
        if name in names:
            raise ValueError(f"Two steps have the job name {name!r}.")
        names.add(name)
        env = {**default_env, "NUM_CPUS": str(resources.cpus), "TEST_OR_PROD": test_or_prod}
        yield JobDefinition(
            name=name,
            stage=stage,
            resources=resources,
            service_account=config.service_accounts[resources.service_account],
            env=env,
            mounts=[
                Mount(
                    bucket=config.buckets[store],
                    path=f"{config.bucket_mount_point}/{config.buckets[store]}",
                    readonly=access is Access.READ,
                )
                for store, access in resources.mounts.items()
            ],
            image=config.image,
            command=ORCHESTRATOR_COMMAND if stage is None else None,
        )


def build_command(config: DeployConfig, staging: Path | str) -> list[str]:
    """Return the command that builds the image from the files staged in a folder."""
    return [
        "gcloud",
        "builds",
        "submit",
        str(staging),
        "--tag",
        config.image,
        "--project",
        config.project,
    ]


def deploy_command(config: DeployConfig, definition: JobDefinition) -> list[str]:
    """Return the command that deploys one job definition from the image."""
    resources = definition.resources
    command = [
        "gcloud",
        "run",
        "jobs",
        "deploy",
        definition.name,
        "--image",
        definition.image,
        "--project",
        config.project,
        "--region",
        config.region,
        "--tasks",
        "1",
        "--task-timeout",
        resources.timeout,
        "--memory",
        resources.memory,
        "--cpu",
        str(resources.cpus),
        "--max-retries",
        str(resources.max_retries),
    ]
    if resources.parallelism is not None:
        command += ["--parallelism", str(resources.parallelism)]
    if definition.command is not None:
        program, *args = definition.command
        # One token: an argument that starts with a dash would otherwise be read as a flag.
        command += ["--command", program, f"--args={','.join(args)}"]
    for mount in definition.mounts:
        readonly = "true" if mount.readonly else "false"
        command += [
            "--add-volume",
            f"name={mount.bucket},type=cloud-storage,bucket={mount.bucket},readonly={readonly}",
            "--add-volume-mount",
            f"volume={mount.bucket},mount-path={mount.path}",
        ]
    return command + [
        "--service-account",
        definition.service_account,
        "--set-env-vars",
        ",".join(f"{name}={value}" for name, value in definition.env.items()),
    ]


# The files of the checkout's root that the image holds, beside those of `src/`.
ROOT_FILES = ("requirements.txt", "requirements.runtime.txt", "Dockerfile")


def in_image(path: str) -> bool:
    """Return whether the image holds a file of the checkout, by its path from the checkout's root.

    It holds every file of `src/` but the tests, the website and any staging folder, and the
    files of `ROOT_FILES`.
    """
    parts = PurePosixPath(path).parts
    if len(parts) == 1:
        return parts[0] in ROOT_FILES
    return parts[0] == "src" and not (
        parts[1] in ("tests", "www.forecastbench.org")
        or any(part.startswith("upload") or part == "__pycache__" for part in parts[1:])
    )


def image_files() -> dict[str, Path]:
    """Return the files the image holds, by their path in it.

    The files of `src/` that `in_image` names, at the image's root, then the files of
    `ROOT_FILES` and the `.gcloudignore` of the jobs.
    """
    src = ROOT / "src"
    files = {}
    for path in sorted(src.rglob("*")):
        if path.is_dir() or not in_image(path.relative_to(ROOT).as_posix()):
            continue
        files[path.relative_to(src).as_posix()] = path
    for name in ROOT_FILES:
        files[name] = ROOT / name
    files[".gcloudignore"] = src / "helpers" / ".gcloudignore"
    return files


# The characters of the commit an image's tag keeps: enough that no two commits of the repository
# share one, few enough to read at a glance in the console.
TAG_LENGTH = 12


@dataclass(frozen=True)
class Checkout:
    """The commit a checkout is at, and the files the image holds that differ from it."""

    commit: str
    changed: list[str]  # paths from the checkout's root, sorted

    @property
    def tag(self) -> str:
        """The tag of the image built from the checkout: the start of its commit."""
        return self.commit[:TAG_LENGTH]


# What a legacy job's Makefile renders into its own folder from tracked files, and leaves there.
RENDERED_BY_LEGACY_DEPLOYS = (".gcloudignore", "Dockerfile")


def read_checkout(root: Path) -> Checkout:
    """Return the commit of the checkout at a folder and the image's files that differ from it.

    A file differs from the commit when it is changed, deleted, new or ignored by git: the image
    is staged from the files on disk, whatever git holds. The ignored files of
    `RENDERED_BY_LEGACY_DEPLOYS` do not, since the legacy deploys write them from the commit's
    files and `make deploy` runs those before it deploys the image.

    Args:
      root (Path): The checkout's root

    Raises:
      ValueError: The folder is not the root of a git checkout, the checkout has no commit, or
        git could not read it.
    """

    def git(*args: str) -> subprocess.CompletedProcess[str]:
        # Without optional locks, `status` leaves the index as it is.
        return subprocess.run(
            ["git", "--no-optional-locks", "-C", str(root), *args], capture_output=True, text=True
        )

    toplevel = git("rev-parse", "--show-toplevel")
    if toplevel.returncode != 0 or Path(toplevel.stdout.strip()).resolve() != root.resolve():
        raise ValueError(
            f"{root} is not the root of a git checkout: the image is tagged with its commit. "
            f"{toplevel.stderr.strip()}".strip()
        )
    head = git("rev-parse", "--verify", "--quiet", "HEAD^{commit}")
    if head.returncode != 0:
        raise ValueError(f"{root} has no commit to tag the image with.")
    status = git(
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--ignored=matching",
        "--no-renames",
        "--",
        "src",
        *ROOT_FILES,
    )
    if status.returncode != 0:
        raise ValueError(f"git could not read the files of {root}: {status.stderr.strip()}")
    # One entry per path, `XY <path>`; `!!` is a file git ignores.
    changed = [
        entry[3:]
        for entry in status.stdout.split("\0")
        if entry
        and not (
            entry.startswith("!! ") and PurePosixPath(entry[3:]).name in RENDERED_BY_LEGACY_DEPLOYS
        )
    ]
    return Checkout(
        commit=head.stdout.strip(), changed=sorted(path for path in changed if in_image(path))
    )


def stage_image(staging: Path) -> None:
    """Copy the image's files into an empty folder."""
    for name, source in image_files().items():
        destination = staging / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)


def plan(config: DeployConfig, definitions: list[JobDefinition]) -> dict:
    """Return the image, its build and every definition, with its deploy command, as JSON data."""
    return {
        "image": config.image,
        "build": build_command(config, STAGING_IN_PRINT),
        "definitions": [
            {
                "name": definition.name,
                "stage": definition.stage,
                "command": definition.command,
                "memory": definition.resources.memory,
                "cpus": definition.resources.cpus,
                "timeout": definition.resources.timeout,
                "parallelism": definition.resources.parallelism,
                "max_retries": definition.resources.max_retries,
                "service_account": definition.service_account,
                "env": definition.env,
                "mounts": [
                    {"bucket": mount.bucket, "path": mount.path, "readonly": mount.readonly}
                    for mount in definition.mounts
                ],
                "deploy": deploy_command(config, definition),
            }
            for definition in definitions
        ],
    }


def main(argv: list[str] | None = None) -> None:
    """Deploy the image and every job definition, or with `--print` print them.

    Raises:
      ValueError: The repository is not a git checkout git can read, or a file the image holds
        differs from its commit; the environment lacks a variable; or a job's name is not valid
        or not unique. Nothing ran.
      FileNotFoundError: There is no `git` program. Nothing ran.
      subprocess.CalledProcessError: The build or a deploy failed; nothing after it ran.
    """
    parser = argparse.ArgumentParser(prog="python -m main.deploy", description=__doc__)
    parser.add_argument(
        "--print", action="store_true", help="print the definitions as JSON and deploy nothing"
    )
    args = parser.parse_args(argv)
    checkout = read_checkout(ROOT)
    config = DeployConfig.from_env(os.environ, checkout.tag)
    definitions = list(job_definitions(config))
    changed = ", ".join(checkout.changed[:10]) + (", ..." if len(checkout.changed) > 10 else "")
    refusal = (
        f"The image would be tagged {checkout.tag}, but these files it holds differ from that "
        f"commit: {changed}. Commit or remove them."
    )
    if args.print:
        if checkout.changed:
            sys.stderr.write(f"A deploy from this checkout would refuse. {refusal}\n")
        json.dump(plan(config, definitions), sys.stdout, indent=2)
        sys.stdout.write("\n")
        return
    if checkout.changed:
        raise ValueError(refusal)
    # Outside the repository, so two deploys from one checkout never share their files.
    with tempfile.TemporaryDirectory(prefix="forecastbench-image-") as staging:
        stage_image(Path(staging))
        subprocess.run(build_command(config, staging), check=True)
    for definition in definitions:
        subprocess.run(deploy_command(config, definition), check=True)


if __name__ == "__main__":
    main()
