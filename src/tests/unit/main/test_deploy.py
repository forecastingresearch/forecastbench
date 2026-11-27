"""The job definitions: one per step of the graph, named and sized as the design and `main` say.

Each definition's `gcloud` command is held, flag by flag, to the command its job's Makefile ran
under the same environment before the one image replaced the jobs, with every difference written
out.
"""

import argparse
import dataclasses
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from benchmarks.binary import binary
from main import deploy, orchestrator, worker
from main.deploy import DeployConfig, JobDefinition, job_definitions, job_name
from main.legacy_stages import LEGACY_ONCE_STAGES, LEGACY_SOURCE_STAGES
from main.registries import BENCHMARKS, SOURCES
from main.sizing import Store
from pipeline.global_stages import CLOSING_STAGES

ROOT = Path(__file__).resolve().parents[4]

ENVIRONMENT = {
    "CLOUD_PROJECT": "project",
    "CLOUD_DEPLOY_REGION": "region",
    "QUESTION_BANK_BUCKET_SERVICE_ACCOUNT": "bank-account",
    "WORKFLOW_SERVICE_ACCOUNT": "workflow-account",
    "QUESTION_BANK_BUCKET": "bank",
    "FORECAST_SETS_BUCKET": "forecast-sets",
    "PROCESSED_FORECAST_SETS_BUCKET": "processed",
    "PUBLIC_RELEASE_BUCKET": "release",
    "WORKSPACE_BUCKET": "workspace",
    "BUCKET_MOUNT_POINT": "/mnt",
    "DEFAULT_CLOUD_FUNCTION_ENV_VARS": "CLOUD_PROJECT=project,RUNNING_LOCALLY=0",
    "BUILD_ENV": "prod",
}
COMMIT = "0123456789abcdef0123456789abcdef01234567"
CONFIG = DeployConfig.from_env(ENVIRONMENT, tag=COMMIT[:12])

STEPS = [
    "binary.build_benchmark_metadata",
    "binary.create_question_set",
    "binary.publish_question_set",
    "binary.run_llm_forecasts",
    "binary.run_baseline_forecasts",
    "binary.resolve_forecasts",
    "binary.compute_leaderboards",
    "push_datasets",
]


@pytest.mark.parametrize(
    "graph_name,name",
    [
        ("binary.resolve_forecasts", "binary--resolve-forecasts"),
        ("question_generation.judge_questions", "question-generation--judge-questions"),
        ("push_datasets", "push-datasets"),
        ("fetch", "fetch"),
    ],
)
def test_a_job_is_named_after_its_step_s_graph_name(graph_name, name):
    assert job_name(graph_name) == name


def test_the_definitions_are_binary_s_seven_steps_the_push_and_the_orchestrator_in_order():
    assert [definition.stage for definition in job_definitions(CONFIG)] == [*STEPS, None]


def test_every_job_name_is_one_cloud_run_accepts_and_no_two_are_equal():
    names = [definition.name for definition in job_definitions(CONFIG)]

    assert names == [*(job_name(step) for step in STEPS), "nightly-orchestrator"]
    assert len(set(names)) == len(names)
    for name in names:
        assert len(name) <= 63
        assert name == name.lower() and not name.startswith("-") and not name.endswith("-")
        assert set(name) <= set("abcdefghijklmnopqrstuvwxyz0123456789-")


@pytest.mark.parametrize("registered", ["Binary", "my bench", "x" * 60])
def test_a_job_name_cloud_run_would_refuse_stops_the_definitions(monkeypatch, registered):
    monkeypatch.setattr(deploy, "BENCHMARKS", {registered: binary})

    with pytest.raises(ValueError, match="is not a name Cloud Run accepts"):
        list(job_definitions(CONFIG))


def test_two_steps_that_share_a_job_name_stop_the_definitions(monkeypatch):
    monkeypatch.setattr(
        deploy,
        "BENCHMARKS",
        {"my_bench": binary, "my-bench": dataclasses.replace(binary, name="my-bench")},
    )

    with pytest.raises(ValueError, match="Two steps have the job name 'my-bench--build"):
        list(job_definitions(CONFIG))


@pytest.mark.parametrize("missing", list(ENVIRONMENT))
def test_a_deployment_without_a_variable_it_needs_names_it(missing):
    environ = {name: value for name, value in ENVIRONMENT.items() if name != missing}

    with pytest.raises(ValueError, match=f"^{missing} must be set"):
        DeployConfig.from_env(environ, tag=CONFIG.tag)
    with pytest.raises(ValueError, match=f"^{missing} must be set"):
        DeployConfig.from_env({**environ, missing: ""}, tag=CONFIG.tag)


def test_the_image_is_tagged_with_the_commit_it_is_built_from():
    assert CONFIG.image == (
        "region-docker.pkg.dev/project/cloud-run-source-deploy/forecastbench:0123456789ab"
    )


def flag(command: list[str], name: str) -> list[str]:
    """Return every value a command gives a flag."""
    return [value for word, value in zip(command, command[1:]) if word == name]


def test_the_build_pushes_one_tag_and_every_definition_runs_that_image():
    (pushed,) = flag(deploy.build_command(CONFIG, "staging"), "--tag")

    assert pushed == CONFIG.image
    for definition in job_definitions(CONFIG):
        assert definition.image == pushed
        assert flag(deploy.deploy_command(CONFIG, definition), "--image") == [pushed]


def test_two_commits_build_and_deploy_two_images():
    other = DeployConfig.from_env(ENVIRONMENT, tag="fedcba987654")

    assert other.image != CONFIG.image
    assert flag(deploy.build_command(other, "staging"), "--tag") == [other.image]
    for definition in job_definitions(other):
        assert flag(deploy.deploy_command(other, definition), "--image") == [other.image]


@pytest.mark.parametrize("build_env,test_or_prod", [("prod", "PROD"), ("dev", "TEST")])
def test_every_job_runs_as_a_production_run_only_in_a_production_build(build_env, test_or_prod):
    config = dataclasses.replace(CONFIG, build_env=build_env)

    for definition in job_definitions(config):
        assert definition.env["TEST_OR_PROD"] == test_or_prod
        assert definition.env["NUM_CPUS"] == str(definition.resources.cpus)


def test_every_step_the_deploy_defines_is_one_the_worker_runs():
    for definition in job_definitions(CONFIG):
        if definition.stage is None:
            continue
        unit, stage = worker.read_step(definition.stage)
        assert (unit is None) == (definition.stage == "push_datasets")


def test_every_step_the_orchestrator_launches_from_the_image_has_a_definition_and_no_other():
    graph = orchestrator.build_graph(
        BENCHMARKS, CLOSING_STAGES, LEGACY_SOURCE_STAGES, LEGACY_ONCE_STAGES, SOURCES
    )
    from_the_image = [
        name for name, step in graph.items() if step.benchmark or name in CLOSING_STAGES
    ]

    defined = [d.stage for d in job_definitions(CONFIG) if d.stage is not None]
    assert sorted(defined) == sorted(from_the_image)
    assert not set(defined) & {*LEGACY_SOURCE_STAGES, *LEGACY_ONCE_STAGES}


def test_the_orchestrator_runs_from_the_image():
    definitions = list(job_definitions(CONFIG))

    (orchestrator_job,) = [d for d in definitions if d.stage is None]
    assert orchestrator_job.name == "nightly-orchestrator"
    assert orchestrator_job.command == ["python3", "-m", "main.orchestrator"]
    assert orchestrator_job.image == CONFIG.image
    assert all(d.command is None for d in definitions if d.stage is not None)
    command = deploy.deploy_command(CONFIG, orchestrator_job)
    assert command[command.index("--command") + 1] == "python3"
    # One token: an argument that starts with a dash after `--args` would be read as a flag.
    assert "--args=-m,main.orchestrator" in command
    assert "--command" not in deploy.deploy_command(CONFIG, definitions[0])


def test_a_parser_of_flags_with_values_reads_the_orchestrator_s_arguments():
    """`gcloud` reads `--args VALUE` as an option taking one value, as `argparse` does."""
    definition = next(d for d in job_definitions(CONFIG) if d.stage is None)
    parser = argparse.ArgumentParser(exit_on_error=False)
    parser.add_argument("--command")
    parser.add_argument("--args")

    read, _rest = parser.parse_known_args(deploy.deploy_command(CONFIG, definition)[5:])

    assert (read.command, read.args) == ("python3", "-m,main.orchestrator")


def test_the_orchestrator_deploys_as_the_nightly_manager_did_but_for_what_is_written_out():
    """The nightly manager's `gcloud run jobs deploy`, as its Makefile ran it before it went."""
    definition = next(d for d in job_definitions(CONFIG) if d.stage is None)
    new = parse(deploy.deploy_command(CONFIG, definition))
    new_flags = dict(new["flags"])

    assert new["name"] == "nightly-orchestrator"
    assert new_flags.pop("--image") == CONFIG.image
    # It runs the orchestrator in place of the image's worker, on the one CPU the manager had.
    assert (new_flags.pop("--command"), new_flags.pop("--args")) == (
        "python3",
        "-m,main.orchestrator",
    )
    assert new_flags.pop("--cpu") == "1"
    assert new_flags == {
        "--project": "project",
        "--region": "region",
        "--tasks": "1",
        "--parallelism": "1",
        "--task-timeout": "12h",
        "--memory": "2Gi",
        "--max-retries": "0",
        "--service-account": "workflow-account",
    }
    assert new["volumes"] == []
    assert new["env"] == {
        "CLOUD_PROJECT": "project",
        "RUNNING_LOCALLY": "0",
        "NUM_CPUS": "1",
        "TEST_OR_PROD": "PROD",
    }


# Each step's job's `gcloud run jobs deploy`, parsed, as its Makefile ran it under `ENVIRONMENT`
# before the one image replaced the jobs; the leaderboards' is the tournament job's, which the
# preliminary job's equalled but for its name, its `LEADERBOARD_TYPE` and its staging folder.
OLD_COMMANDS = {
    "binary.create_question_set": {
        "name": "func-question-set-create",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "1",
            "--task-timeout": "1m",
            "--memory": "2Gi",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [],
        "env": {"CLOUD_PROJECT": "project", "RUNNING_LOCALLY": "0"},
    },
    "binary.publish_question_set": {
        "name": "func-question-set-publish",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "1",
            "--task-timeout": "2m",
            "--memory": "4Gi",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [],
        "env": {"CLOUD_PROJECT": "project", "RUNNING_LOCALLY": "0"},
    },
    "binary.run_llm_forecasts": {
        "name": "func-llm-forecaster-worker",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--task-timeout": "24h",
            "--memory": "16Gi",
            "--cpu": "4",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [
            ("forecast-sets", "cloud-storage", "forecast-sets", "false"),
            ("volume=forecast-sets", "mount-path=/mnt/forecast-sets"),
        ],
        "env": {
            "CLOUD_PROJECT": "project",
            "RUNNING_LOCALLY": "0",
            "NUM_CPUS": "4",
            "FORECAST_DUE_DATE": "",
            "TEST_OR_PROD": "TEST",
        },
    },
    "binary.run_baseline_forecasts": {
        "name": "func-baseline-naive-and-dummy-forecasters",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "1",
            "--task-timeout": "2h",
            "--memory": "8Gi",
            "--cpu": "2",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [
            ("bank", "cloud-storage", "bank", "true"),
            ("volume=bank", "mount-path=/mnt/bank"),
        ],
        "env": {"CLOUD_PROJECT": "project", "RUNNING_LOCALLY": "0"},
    },
    "binary.resolve_forecasts": {
        "name": "func-resolve-forecasts",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "50",
            "--task-timeout": "3h",
            "--memory": "8Gi",
            "--cpu": "2",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [
            ("forecast-sets", "cloud-storage", "forecast-sets", "true"),
            ("volume=forecast-sets", "mount-path=/mnt/forecast-sets"),
            ("bank", "cloud-storage", "bank", "true"),
            ("volume=bank", "mount-path=/mnt/bank"),
        ],
        "env": {"CLOUD_PROJECT": "project", "RUNNING_LOCALLY": "0", "NUM_CPUS": "2"},
    },
    "binary.compute_leaderboards": {
        "name": "func-leaderboard-tournament",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "1",
            "--task-timeout": "6h",
            "--memory": "32Gi",
            "--cpu": "8",
            "--max-retries": "0",
            "--service-account": "workflow-account",
            "--source": "upload-leaderboard-tournament",
        },
        "volumes": [
            ("processed", "cloud-storage", "processed", "true"),
            ("volume=processed", "mount-path=/mnt/processed"),
            ("workspace", "cloud-storage", "workspace", "false"),
            ("volume=workspace", "mount-path=/mnt/workspace"),
            ("release", "cloud-storage", "release", "false"),
            ("volume=release", "mount-path=/mnt/release"),
        ],
        "env": {
            "CLOUD_PROJECT": "project",
            "RUNNING_LOCALLY": "0",
            "NUM_CPUS": "8",
            "LEADERBOARD_TYPE": "tournament",
        },
    },
    "push_datasets": {
        "name": "func-push-datasets-to-git",
        "flags": {
            "--project": "project",
            "--region": "region",
            "--tasks": "1",
            "--parallelism": "1",
            "--task-timeout": "1h",
            "--memory": "8Gi",
            "--cpu": "2",
            "--max-retries": "0",
            "--service-account": "bank-account",
            "--source": "upload",
        },
        "volumes": [],
        "env": {"CLOUD_PROJECT": "project", "RUNNING_LOCALLY": "0"},
    },
}


def parse(command: list[str]) -> dict:
    """Return a `gcloud run jobs deploy` command's name, flags, volumes and environment."""
    parsed: dict = {"name": command[4], "flags": {}, "volumes": [], "env": {}}
    words: list[str] = []
    for word in command[5:]:
        # A flag written with its value in one token, `--flag=value`.
        words += word.split("=", 1) if word.startswith("--") and "=" in word else [word]
    for flag, value in zip(words[0::2], words[1::2], strict=True):
        if flag == "--add-volume":
            volume = dict(part.split("=", 1) for part in value.split(","))
            parsed["volumes"].append(
                (volume["name"], volume["type"], volume["bucket"], volume.get("readonly", "false"))
            )
        elif flag == "--add-volume-mount":
            parsed["volumes"].append(tuple(value.split(",")))
        elif flag == "--set-env-vars":
            parsed["env"] = dict(pair.split("=", 1) for pair in value.split(",") if pair)
        else:
            parsed["flags"][flag] = value
    return parsed


# The steps whose job is launched with another timeout than its Makefile's; the launch's applies.
LAUNCH_TIMEOUTS = {"binary.create_question_set": "1h", "binary.publish_question_set": "1h"}


@pytest.mark.parametrize("step", [step for step in STEPS if step in OLD_COMMANDS])
def test_each_definition_deploys_as_its_job_did_but_for_what_is_written_out(step):
    definition = next(d for d in job_definitions(CONFIG) if d.stage == step)
    new = parse(deploy.deploy_command(CONFIG, definition))
    old = OLD_COMMANDS[step]
    new_flags, old_flags = dict(new["flags"]), dict(old["flags"])

    # The job's name is its step's, and it runs the one image, where it was built from a folder.
    assert new["name"] == job_name(step)
    assert new_flags.pop("--image") == CONFIG.image
    assert old_flags.pop("--source").startswith("upload")
    # A step's timeout is the one its job is launched with.
    old_timeout = old_flags.pop("--task-timeout")
    assert new_flags.pop("--task-timeout") == LAUNCH_TIMEOUTS.get(step, old_timeout)
    # A Makefile without `--cpu` runs on one; the definition says so.
    old_flags.setdefault("--cpu", "1")
    # `--parallelism 1` on a job of one task limits nothing, and the one definition of the
    # leaderboards runs its two tasks at once, as the two jobs ran.
    if old_flags.get("--parallelism") == "1":
        del old_flags["--parallelism"]
    assert new_flags == old_flags
    assert new["volumes"] == old["volumes"]
    # Every job has its CPUs and its run mode in its environment; the leaderboard and the due
    # date come from the task now.
    new_env = {k: v for k, v in new["env"].items() if k not in ("NUM_CPUS", "TEST_OR_PROD")}
    old_env = {
        k: v
        for k, v in old["env"].items()
        if k not in ("NUM_CPUS", "TEST_OR_PROD", "LEADERBOARD_TYPE", "FORECAST_DUE_DATE")
    }
    assert new_env == old_env
    if "NUM_CPUS" in old["env"]:
        assert new["env"]["NUM_CPUS"] == old["env"]["NUM_CPUS"]


def test_the_benchmark_metadata_step_no_job_ran_deploys_at_its_size_mounting_nothing():
    definition = next(
        d for d in job_definitions(CONFIG) if d.stage == "binary.build_benchmark_metadata"
    )
    new = parse(deploy.deploy_command(CONFIG, definition))

    assert new["name"] == "binary--build-benchmark-metadata"
    assert new["flags"] == {
        "--project": "project",
        "--region": "region",
        "--image": CONFIG.image,
        "--tasks": "1",
        "--task-timeout": "30m",
        "--memory": "2Gi",
        "--cpu": "1",
        "--max-retries": "0",
        "--service-account": "bank-account",
    }
    assert new["volumes"] == []
    assert new["env"] == {
        "CLOUD_PROJECT": "project",
        "RUNNING_LOCALLY": "0",
        "NUM_CPUS": "1",
        "TEST_OR_PROD": "PROD",
    }


def at_commit(monkeypatch, changed: list[str] | None = None) -> None:
    """Make the deploy read a checkout at `COMMIT`, with the image's files that differ from it."""
    checkout = deploy.Checkout(commit=COMMIT, changed=changed or [])
    monkeypatch.setattr(deploy, "read_checkout", lambda root: checkout)


@pytest.fixture()
def printing(monkeypatch) -> None:
    """Let `deploy.main` read `ENVIRONMENT` and a checkout at `COMMIT`, and run nothing."""
    for name, value in ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    at_commit(monkeypatch)

    def refuse(*args, **kwargs):
        raise AssertionError("The print mode ran a command or staged a file.")

    monkeypatch.setattr(subprocess, "run", refuse)
    monkeypatch.setattr(deploy, "stage_image", refuse)
    monkeypatch.setattr(deploy.tempfile, "TemporaryDirectory", refuse)


def test_print_shows_the_tag_the_deploy_would_push_the_same_on_every_run(printing, capsys):
    deploy.main(["--print"])
    first = capsys.readouterr()
    deploy.main(["--print"])

    assert capsys.readouterr() == first
    printed = json.loads(first.out)
    assert printed["image"].endswith("/forecastbench:0123456789ab")
    assert flag(printed["build"], "--tag") == [printed["image"]]
    for definition in printed["definitions"]:
        assert flag(definition["deploy"], "--image") == [printed["image"]]
    assert first.err == ""


def test_print_from_a_checkout_with_changes_says_the_deploy_would_refuse(
    printing, monkeypatch, capsys
):
    at_commit(monkeypatch, changed=["Dockerfile", "src/main/worker.py"])

    deploy.main(["--print"])

    printed = capsys.readouterr()
    assert json.loads(printed.out)["image"] == CONFIG.image
    assert "A deploy from this checkout would refuse" in printed.err
    assert "Dockerfile" in printed.err and "src/main/worker.py" in printed.err


def test_print_writes_every_definition_as_json_and_runs_nothing(printing, capsys):
    deploy.main(["--print"])

    printed = json.loads(capsys.readouterr().out)
    assert printed["image"] == CONFIG.image
    # Each deploy stages in a temporary folder of its own; the print mode names none.
    assert printed["build"] == deploy.build_command(CONFIG, "<staging folder>")
    definitions = list(job_definitions(CONFIG))
    assert [d["name"] for d in printed["definitions"]] == [d.name for d in definitions]
    assert {
        key: printed["definitions"][-1][key] for key in ("name", "stage", "command", "env")
    } == {
        "name": "nightly-orchestrator",
        "stage": None,
        "command": ["python3", "-m", "main.orchestrator"],
        "env": {
            "CLOUD_PROJECT": "project",
            "RUNNING_LOCALLY": "0",
            "NUM_CPUS": "1",
            "TEST_OR_PROD": "PROD",
        },
    }
    resolve = printed["definitions"][STEPS.index("binary.resolve_forecasts")]
    assert resolve == {
        "name": "binary--resolve-forecasts",
        "stage": "binary.resolve_forecasts",
        "command": None,
        "memory": "8Gi",
        "cpus": 2,
        "timeout": "3h",
        "parallelism": 50,
        "max_retries": 0,
        "service_account": "bank-account",
        "env": {
            "CLOUD_PROJECT": "project",
            "RUNNING_LOCALLY": "0",
            "NUM_CPUS": "2",
            "TEST_OR_PROD": "PROD",
        },
        "mounts": [
            {"bucket": "forecast-sets", "path": "/mnt/forecast-sets", "readonly": True},
            {"bucket": "bank", "path": "/mnt/bank", "readonly": True},
        ],
        "deploy": deploy.deploy_command(
            CONFIG, next(d for d in definitions if d.stage == "binary.resolve_forecasts")
        ),
    }


class DeployRun:
    """What deploys did: each staging folder, and each command with its `check`."""

    def __init__(self) -> None:
        self.staged: list[Path] = []
        self.commands: list[tuple[list[str], bool]] = []
        self.failing: list[str] | None = None  # the start of a command that fails


@pytest.fixture()
def deploys(monkeypatch) -> DeployRun:
    """Record the staging and the commands of `deploy.main`, which runs nothing."""
    for name, value in ENVIRONMENT.items():
        monkeypatch.setenv(name, value)
    at_commit(monkeypatch)
    record = DeployRun()

    def stage(staging: Path) -> None:
        (staging / "marker").write_text("staged")
        record.staged.append(staging)

    def run(command, check):
        record.commands.append((command, check))
        if command[:3] == ["gcloud", "builds", "submit"]:
            # The build reads the files staged for it.
            assert (Path(command[3]) / "marker").read_text() == "staged"
        if record.failing is not None and command[: len(record.failing)] == record.failing:
            raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(deploy, "stage_image", stage)
    monkeypatch.setattr(subprocess, "run", run)
    return record


def test_a_deploy_stages_the_image_builds_it_once_and_deploys_every_definition(deploys):
    deploy.main([])

    (staging,) = deploys.staged
    assert deploys.commands == [
        (deploy.build_command(CONFIG, staging), True),
        *((deploy.deploy_command(CONFIG, d), True) for d in job_definitions(CONFIG)),
    ]


def test_each_deploy_stages_in_a_folder_of_its_own_outside_the_repository_and_removes_it(
    deploys,
):
    deploy.main([])
    deploy.main([])

    first, second = deploys.staged
    assert first != second
    for staging in (first, second):
        assert ROOT not in staging.parents
        assert not staging.exists()


def test_a_failed_build_stops_the_deploy_and_its_staging_folder_is_removed(deploys):
    deploys.failing = ["gcloud", "builds", "submit"]

    with pytest.raises(subprocess.CalledProcessError):
        deploy.main([])

    (staging,) = deploys.staged
    assert [command for command, _check in deploys.commands] == [
        deploy.build_command(CONFIG, staging)
    ]
    assert not staging.exists()


def test_a_checkout_whose_image_files_differ_from_its_commit_deploys_nothing(deploys, monkeypatch):
    at_commit(monkeypatch, changed=["src/main/worker.py"])

    with pytest.raises(ValueError, match="src/main/worker.py") as refused:
        deploy.main([])

    assert COMMIT[:12] in str(refused.value)
    assert deploys.staged == []
    assert deploys.commands == []


@pytest.fixture(autouse=True)
def git_of_its_own(monkeypatch) -> None:
    """Keep git in every test off the caller's repository and config.

    A git hook or `git rebase -x` that runs the tests exports `GIT_DIR`, which would point a test's
    `git init` at the caller's repository.
    """
    for name in [name for name in os.environ if name.startswith("GIT_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


def git(root: Path, *args: str) -> str:
    """Run git in a folder, as a committer of its own, and return what it printed."""
    return subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=test", "-c", "user.email=test@example.com"]
        + ["-c", "init.defaultBranch=main", *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


@pytest.fixture()
def checkout(tmp_path) -> Path:
    """A git checkout of the repository's shape and `.gitignore`, at one commit, unchanged."""
    root = tmp_path / "checkout"
    for name in (
        "src/main/worker.py",
        "src/helpers/.gcloudignore",
        "src/tests/test_worker.py",
        "src/www.forecastbench.org/index.md",
        "requirements.txt",
        "requirements.runtime.txt",
        "requirements-dev.txt",
        "Dockerfile",
        "README.md",
    ):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(f"{name}\n")
    shutil.copy(ROOT / ".gitignore", root / ".gitignore")
    git(root, "init", "-q")
    git(root, "add", "-A")
    git(root, "add", "--force", "src/helpers/.gcloudignore")  # tracked, as in the repository
    git(root, "commit", "-q", "-m", "first")
    return root


def test_a_checkout_is_read_at_its_commit_with_nothing_changed(checkout):
    read = deploy.read_checkout(checkout)

    assert read == deploy.Checkout(commit=git(checkout, "rev-parse", "HEAD").strip(), changed=[])
    assert read.tag == read.commit[:12]


def test_two_commits_of_a_checkout_give_two_tags(checkout):
    first = deploy.read_checkout(checkout).tag
    (checkout / "src/main/worker.py").write_text("changed\n")
    git(checkout, "commit", "-q", "-am", "second")

    assert deploy.read_checkout(checkout).tag != first


@pytest.mark.parametrize(
    "path,change",
    [
        ("src/main/worker.py", "edit"),
        ("src/main/worker.py", "delete"),
        ("src/main/new.py", "add"),
        ("src/main/stand_in.json", "add"),  # ignored by git, staged into the image all the same
        ("src/helpers/.gcloudignore", "edit"),
        ("requirements.txt", "edit"),
        ("requirements.runtime.txt", "edit"),
        ("Dockerfile", "edit"),
    ],
)
def test_a_file_the_image_holds_that_differs_from_the_commit_is_a_change(checkout, path, change):
    if change == "delete":
        (checkout / path).unlink()
    else:
        (checkout / path).write_text("changed\n")

    assert deploy.read_checkout(checkout).changed == [path]


@pytest.mark.parametrize(
    "path",
    [
        "src/tests/test_worker.py",
        "src/tests/test_new.py",
        "src/www.forecastbench.org/index.md",
        "src/main/__pycache__/worker.cpython-314.pyc",
        "src/upload/main/worker.py",
        "requirements-dev.txt",
        "README.md",
        "variables.mk",
    ],
)
def test_a_file_the_image_never_holds_is_no_change(checkout, path):
    (checkout / path).parent.mkdir(parents=True, exist_ok=True)
    (checkout / path).write_text("changed\n")

    assert deploy.read_checkout(checkout).changed == []


def test_what_the_legacy_deploys_render_into_their_folders_is_no_change(checkout):
    """`make deploy` runs every legacy job's deploy, which leaves these, before the image's."""
    for job in ("src/orchestration/func_metaculus_fetch", "src/nightly_update_workflow/x"):
        (checkout / job).mkdir(parents=True)
        (checkout / job / "Dockerfile").write_text("FROM rendered\n")
        (checkout / job / ".gcloudignore").write_text("rendered\n")

    assert deploy.read_checkout(checkout).changed == []


def test_a_git_that_cannot_read_the_checkout_says_why(checkout):
    (checkout / ".git" / "index").write_bytes(b"not an index")

    with pytest.raises(ValueError, match="git could not read the files of .*index"):
        deploy.read_checkout(checkout)


def test_a_folder_that_is_not_a_git_checkout_is_refused(tmp_path):
    with pytest.raises(ValueError, match="is not the root of a git checkout"):
        deploy.read_checkout(tmp_path)


def test_a_folder_inside_a_checkout_is_refused(checkout):
    with pytest.raises(ValueError, match="is not the root of a git checkout"):
        deploy.read_checkout(checkout / "src")


def test_a_checkout_without_a_commit_is_refused(tmp_path):
    git(tmp_path, "init", "-q")

    with pytest.raises(ValueError, match="has no commit"):
        deploy.read_checkout(tmp_path)


def test_the_image_holds_the_code_of_every_step_and_none_of_the_tests_or_the_site():
    files = deploy.image_files()

    assert {
        "main/worker.py",
        "core/stage.py",
        "pipeline/forecasting.py",
        "sources/acled.py",
    } <= set(files)
    assert not any(
        name.startswith(("tests/", "www.forecastbench.org/")) or "__pycache__" in name
        for name in files
    )
    assert files["requirements.txt"] == ROOT / "requirements.txt"
    assert files["Dockerfile"] == ROOT / "Dockerfile"
    assert files[".gcloudignore"] == ROOT / "src/helpers/.gcloudignore"
    assert "main.py" not in files  # `python -m main.worker` finds the package `main`


def test_staging_copies_the_image_s_files_into_the_folder(tmp_path):
    upload = tmp_path / "staging"
    upload.mkdir()

    deploy.stage_image(upload)

    staged = {path.relative_to(upload).as_posix() for path in upload.rglob("*") if path.is_file()}
    assert staged == set(deploy.image_files())
    assert (upload / "main/worker.py").read_bytes() == (ROOT / "src/main/worker.py").read_bytes()


def test_the_image_is_the_jobs_template_with_its_defaults_and_the_worker_as_its_command():
    template = (ROOT / "src/helpers/Dockerfile.template").read_text().splitlines()
    dockerfile = [
        line for line in (ROOT / "Dockerfile").read_text().splitlines() if not line.startswith("#")
    ]
    makefile = (ROOT / "Makefile").read_text()
    python_version = (ROOT / ".python-version").read_text().strip().replace(".", "")

    defaults = [line for line in dockerfile if line.startswith("ARG ")]
    assert defaults == [
        "ARG REGION=us-central1",
        "ARG STACK=google-24-full",
        f"ARG PYTHON_VERSION=python{python_version}",
    ]
    assert "export CLOUD_DEPLOY_REGION := us-central1" in makefile
    assert "export RUNTIME_STACK := google-24-full" in makefile
    rendered = [
        line.replace("REGION", "${REGION}")
        .replace("STACK", "${STACK}")
        .replace("PYTHON_VERSION", "${PYTHON_VERSION}")
        for line in template
    ]
    rendered[-1] = 'CMD ["python3", "-m", "main.worker"]'
    assert dockerfile[len(defaults) :] == rendered


def test_a_definition_holds_its_size_mounts_and_account():
    definition = next(
        d for d in job_definitions(CONFIG) if d.stage == "binary.compute_leaderboards"
    )

    assert isinstance(definition, JobDefinition)
    assert definition.service_account == "workflow-account"
    assert [(m.bucket, m.readonly) for m in definition.mounts] == [
        (CONFIG.buckets[Store.PROCESSED_FORECAST_SETS], True),
        (CONFIG.buckets[Store.WORKSPACE], False),
        (CONFIG.buckets[Store.PUBLIC_RELEASE], False),
    ]


def test_benchmark_jobs_prints_nothing_but_the_deploy_s_output_on_stdout():
    """The environment's set-up, which may install, writes to stderr: `--print`'s stdout is JSON.

    A dry run with every target out of date shows what the set-up would run, and where.
    """
    run = subprocess.run(
        ["make", "--dry-run", "--always-make", "benchmark-jobs", "ARGS=--print"],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=True,
    )

    assert "pip install" in run.stderr
    assert "pip install" not in run.stdout
    assert "python -m main.deploy --print" in run.stdout
