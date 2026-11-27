"""`make deploy` of the root Makefile, run on a scratch tree of stubs.

The tree holds a copy of the root Makefile, a stub `Makefile` in every directory it deploys with
`$(MAKE) -C`, and a stub `.venv` whose `python` stands in for `main.deploy`. The environment holds
only `PATH` and `HOME`, and `PATH` is one folder with the few tools the deploy rules use: a recipe
that calls any other tool, such as `gcloud`, fails the test instead of reaching GCP.
"""

import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
MAKE = shutil.which("make")
# What the root Makefile and the stubs run, besides the shell's builtins.
TOOLS = ("make", "cat", "find", "true", "false")
BENCHMARK_JOBS = "benchmark-jobs"
WEBSITE = "src/www.forecastbench.org"
SOURCE_JOB = "src/orchestration/func_kalshi_fetch"

pytestmark = pytest.mark.skipif(MAKE is None, reason="needs `make`")


@dataclass
class StubTree:
    root: Path
    sub_deploys: list[str]
    attempts: Path
    env: dict[str, str]

    def fail(self, *names: str) -> None:
        """Make the named sub-deploys, or `benchmark-jobs`, fail; every other one succeeds."""
        for name in [*self.sub_deploys, BENCHMARK_JOBS]:
            self._write_stub(name, ok=name not in names)

    def make(self, *args: str) -> subprocess.CompletedProcess[str]:
        self.attempts.write_text("")
        return subprocess.run(
            [str(MAKE), *args],
            cwd=self.root,
            env=self.env,
            text=True,
            capture_output=True,
            timeout=120,
        )

    def attempted(self) -> set[str]:
        return set(self.attempts.read_text().split())

    def _write_stub(self, name: str, ok: bool) -> None:
        status = "true" if ok else "false"
        if name == BENCHMARK_JOBS:
            stub = self.root / ".venv/bin/python"
            stub.write_text(f"#!/bin/sh\necho {BENCHMARK_JOBS} >> {self.attempts}\n{status}\n")
            stub.chmod(0o755)
        else:
            (self.root / name / "Makefile").write_text(
                f"all:\n\t@echo {name} >> {self.attempts}\n\t@{status}\n"
            )


@pytest.fixture
def stub_tree(tmp_path: Path) -> StubTree:
    root = tmp_path / "checkout"
    root.mkdir()
    makefile = (ROOT / "Makefile").read_text()
    (root / "Makefile").write_text(makefile)
    shutil.copy(ROOT / ".python-version", root / ".python-version")
    for name in ("requirements.txt", "requirements.runtime.txt", "requirements-dev.txt"):
        (root / name).write_text("")
    sub_deploys = sorted(set(re.findall(r"\$\(MAKE\) -C ([^\s$]+)", makefile)))
    for name in sub_deploys:
        (root / name).mkdir(parents=True)
    venv_bin = root / ".venv/bin"
    venv_bin.mkdir(parents=True)
    (venv_bin / "activate").write_text(f'export PATH="{venv_bin}:$PATH"\n')

    tools = tmp_path / "bin"
    tools.mkdir()
    for tool in TOOLS:
        (tools / tool).symlink_to(shutil.which(tool))

    tree = StubTree(
        root=root,
        sub_deploys=sub_deploys,
        attempts=tmp_path / "attempts",
        env={"PATH": str(tools), "HOME": str(tmp_path)},
    )
    tree.fail()
    # The requirement stamps are newer than what they depend on, so no recipe installs anything.
    for stamp in (".root-requirements-installed", ".all-requirements-installed"):
        (root / ".venv" / stamp).touch()
    return tree


def every_deploy(tree: StubTree) -> set[str]:
    return {*tree.sub_deploys, BENCHMARK_JOBS}


@pytest.fixture(params=[[], ["-j4"]], ids=["serial", "parallel"])
def jobs(request) -> list[str]:
    return request.param


def test_deploy_attempts_every_job_and_succeeds_when_all_do(stub_tree, jobs):
    result = stub_tree.make(*jobs, "deploy")

    assert result.returncode == 0, result.stdout + result.stderr
    assert stub_tree.attempted() == every_deploy(stub_tree)
    assert result.stdout.count("All rules completed successfully") == 1


@pytest.mark.parametrize(
    "failing, listed",
    [
        ([WEBSITE], ["website"]),
        ([WEBSITE, SOURCE_JOB], ["website", "kalshi-fetch"]),
        ([BENCHMARK_JOBS], [BENCHMARK_JOBS]),
    ],
    ids=["one-sub-deploy", "two-sub-deploys", "benchmark-jobs"],
)
def test_failed_deploy_fails_make_after_attempting_every_job(stub_tree, jobs, failing, listed):
    stub_tree.fail(*failing)

    result = stub_tree.make(*jobs, "deploy")

    assert result.returncode != 0
    assert stub_tree.attempted() == every_deploy(stub_tree)
    assert result.stdout.count("FAILED RULES") == 1
    failed_rules = re.findall(r"^\* (\S+)$", result.stdout, flags=re.MULTILINE)
    assert sorted(failed_rules) == sorted(listed)


def test_make_all_checks_once(stub_tree):
    succeeded = stub_tree.make("all")

    assert succeeded.returncode == 0
    assert succeeded.stdout.count("All rules completed successfully") == 1

    stub_tree.fail(WEBSITE)
    failed = stub_tree.make("all")

    assert failed.returncode != 0
    assert failed.stdout.count("FAILED RULES") == 1
    assert re.findall(r"^\* (\S+)$", failed.stdout, flags=re.MULTILINE) == ["website"]


def test_the_failure_log_holds_the_last_deploy_until_the_next_one(stub_tree):
    stub_tree.fail(WEBSITE)
    stub_tree.make("deploy")
    stub_tree.make("setup-python-env")

    last = stub_tree.make("check-failures")

    assert last.returncode != 0
    assert re.findall(r"^\* (\S+)$", last.stdout, flags=re.MULTILINE) == ["website"]

    stub_tree.fail()
    assert stub_tree.make("deploy", "check-failures").returncode == 0
    assert stub_tree.make("check-failures").returncode == 0
