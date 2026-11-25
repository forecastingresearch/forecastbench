import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
COMPONENTS = ("core", "rules", "pipeline", "sources", "benchmarks", "adapters", "main")


def importlinter_config() -> dict:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["importlinter"]


def makefile_lines() -> list[str]:
    """The root `Makefile`'s lines, each continued line joined to the one it continues."""
    return (ROOT / "Makefile").read_text().replace("\\\n", " ").splitlines()


def contract_list(name: str) -> list[str]:
    """The contract ids the root `Makefile` names in the variable `name`."""
    [line] = [line for line in makefile_lines() if re.match(rf"{name}\s*:=", line)]
    return line.split(":=", 1)[1].split()


def test_import_contracts_cover_every_component_that_exists():
    config = importlinter_config()
    # A package, not a directory: a checkout that has left a component behind keeps its caches.
    existing = {name for name in COMPONENTS if (ROOT / "src" / name / "__init__.py").is_file()}
    constrained = {name for contract in config["contracts"] for name in contract["source_modules"]}

    # import-linter stops on a package that does not exist, and warn mode lets that pass.
    assert set(config["root_packages"]) == existing
    # No dependency rule constrains `main`: it depends on everything.
    assert existing - {"main"} <= constrained <= existing


def test_make_lint_runs_every_contract_once_blocking_or_in_warn_mode():
    ids = [contract["id"] for contract in importlinter_config()["contracts"]]
    blocking = contract_list("IMPORT_CONTRACTS_BLOCKING")
    warn = contract_list("IMPORT_CONTRACTS_WARN")

    # A contract in neither list is never checked; one in both is checked twice.
    assert sorted(blocking + warn) == sorted(ids)
    # The blocking run fails the target; the warn run, behind a leading `-`, only reports. Any
    # other change to either line, such as `|| true` or a misspelled option, could hide a break.
    runs = [
        line for line in makefile_lines() if "lint-imports" in line and not line.startswith("#")
    ]
    assert runs == [
        "\tPYTHONPATH=src lint-imports --no-logo $(addprefix --contract ,$(IMPORT_CONTRACTS_BLOCKING))",
        "\t-PYTHONPATH=src lint-imports --no-logo $(addprefix --contract ,$(IMPORT_CONTRACTS_WARN))",
    ]


def test_only_the_sources_contracts_run_in_warn_mode():
    contracts = {contract["id"]: contract for contract in importlinter_config()["contracts"]}

    for contract_id in contract_list("IMPORT_CONTRACTS_WARN"):
        assert contracts[contract_id]["source_modules"] == ["sources"], contract_id
