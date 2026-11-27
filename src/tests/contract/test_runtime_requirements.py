import ast
import re
import shlex
import subprocess
import sys
from functools import cache
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "src"
RUNTIME_REQUIREMENT = re.compile(r"git\+https://github\.com/[^/\s]+/utils@")
LEGACY_BASELINE_ROOT = "/".join(("src", "base_eval", "llm_baselines"))
SHARED_LLM_PROVIDER_REQUIREMENT_NAMES = {
    "anthropic",
    "google-genai",
    "openai",
    "together",
}


def iter_deploy_requirements():
    for requirements_path in sorted(ROOT.glob("src/**/requirements.txt")):
        if any(part == "upload" or part.startswith("upload-") for part in requirements_path.parts):
            continue
        makefile_path = requirements_path.with_name("Makefile")
        if makefile_path.exists():
            yield requirements_path, makefile_path


def test_shared_utils_pin_only_lives_in_root_runtime_requirements():
    root_runtime_requirements = (ROOT / "requirements.runtime.txt").read_text()

    assert RUNTIME_REQUIREMENT.search(root_runtime_requirements)
    for requirements_path, _makefile_path in iter_deploy_requirements():
        assert not RUNTIME_REQUIREMENT.search(requirements_path.read_text()), requirements_path


STAGED_RUNTIME_REQUIREMENT = re.compile(
    rf"cat (?:\$\(ROOT_DIR\)|{re.escape(str(ROOT))}/)"
    r"requirements\.runtime\.txt requirements\.txt"
    r" > (?P<upload_dir>\$1|\$\([^)]+\)|\S+)/requirements\.txt"
)


def deploy_recipe_for(makefile_path: Path) -> str:
    return subprocess.check_output(
        ["make", "-n", "-C", str(makefile_path.parent), "deploy"],
        text=True,
    )


def staging_text_for(makefile_path: Path) -> str:
    makefile = makefile_path.read_text()
    if "$(stage-orchestration-upload)" in makefile:
        return deploy_recipe_for(makefile_path=makefile_path)
    return makefile


def test_deploy_makefiles_stage_shared_runtime_requirements():
    for _requirements_path, makefile_path in iter_deploy_requirements():
        staging_text = staging_text_for(makefile_path=makefile_path)

        assert STAGED_RUNTIME_REQUIREMENT.search(staging_text), makefile_path


def test_deploy_makefiles_clear_upload_dir_before_staging_requirements():
    for _requirements_path, makefile_path in iter_deploy_requirements():
        staging_text = staging_text_for(makefile_path=makefile_path)
        for match in STAGED_RUNTIME_REQUIREMENT.finditer(staging_text):
            upload_dir = match.group("upload_dir")
            assert f"rm -rf {upload_dir}" in staging_text[: match.start()], makefile_path


@cache
def staged_bundles(makefile_path: Path) -> dict[str, dict[str, Path]]:
    """Return what a job's deploy recipe stages, read from a dry run of `make deploy`.

    Args:
      makefile_path (Path): The deploy Makefile of one job

    Returns:
      bundles (dict[str, dict[str, Path]]): For each upload directory of the recipe, the Python
        files it holds: their path inside the bundle mapped to the file they are copied from
    """
    job_dir = makefile_path.parent
    recipe = subprocess.check_output(
        ["make", "-n", "-C", str(job_dir), "deploy", f"ROOT_DIR={ROOT}/"], text=True
    )
    upload_dirs = {
        match.group("upload_dir") for match in STAGED_RUNTIME_REQUIREMENT.finditer(recipe)
    }
    bundles: dict[str, dict[str, Path]] = {upload_dir: {} for upload_dir in upload_dirs}
    for line in recipe.splitlines():
        if not line.startswith("cp "):
            continue
        words = shlex.split(line)
        *sources, destination = [word for word in words[1:] if not word.startswith("-")]
        upload_dir, _, inside = destination.partition("/")
        if upload_dir not in bundles:
            continue
        for source in sources:
            source_path = job_dir / source
            if source_path.is_dir():
                # `cp -r a b/` copies into b; `cp -r a b/c` creates c when it does not exist.
                staged_dir = f"{inside}{source_path.name}" if destination.endswith("/") else inside
                for path in source_path.rglob("*.py"):
                    staged = f"{staged_dir}/{path.relative_to(source_path).as_posix()}"
                    bundles[upload_dir][staged] = path
            elif source_path.suffix == ".py":
                bundles[upload_dir][f"{inside}{source_path.name}"] = source_path
    return bundles


def is_import_module_call(node: ast.AST) -> bool:
    """Whether the node calls `import_module` or `importlib.import_module` on a literal name."""
    if not isinstance(node, ast.Call) or not node.args:
        return False
    named = (isinstance(node.func, ast.Name) and node.func.id == "import_module") or (
        isinstance(node.func, ast.Attribute)
        and node.func.attr == "import_module"
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "importlib"
    )
    argument = node.args[0]
    return named and isinstance(argument, ast.Constant) and isinstance(argument.value, str)


@cache
def imports_of(path: Path) -> tuple[tuple[int, str | None, tuple[str, ...], str], ...]:
    """Return the imports a module makes at runtime, as (level, module, names, scope).

    The scope is the dotted name of the function or method the import sits in, such as
    `GitDatasetsRepository.write_release`, or "" for an import at module level. An import under
    `if TYPE_CHECKING:` is left out. An import inside a function is kept: it runs when the
    function does, and the job fails there if the module is missing. So is a call of
    `import_module` on a literal name, as an import of that module.
    """
    found = []

    def visit(node: ast.AST, scope: tuple[str, ...]) -> None:
        if isinstance(node, ast.If) and "TYPE_CHECKING" in ast.unparse(node.test):
            for child in node.orelse:
                visit(child, scope)
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            scope = (*scope, node.name)
        name = ".".join(scope)
        if isinstance(node, ast.Import):
            found.extend((0, alias.name, (), name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names = tuple(alias.name for alias in node.names)
            found.append((node.level, node.module, names, name))
        elif is_import_module_call(node):
            found.append((0, node.args[0].value, (), name))
        for child in ast.iter_child_nodes(node):
            visit(child, scope)

    visit(ast.parse(path.read_text()), ())
    return tuple(found)


def staged_file_of(module: str, bundle: dict[str, Path]) -> str | None:
    """Return the bundle path of a module, or None when the bundle does not hold it."""
    stem = module.replace(".", "/")
    return next((name for name in (f"{stem}.py", f"{stem}/__init__.py") if name in bundle), None)


def source_of(module: str, job_dir: Path) -> Path | None:
    """Return what defines a project module in the source tree, or None when nothing does.

    Args:
      module (str): A dotted module name, as code under `src/` imports it
      job_dir (Path): The job's directory, whose own modules its `main.py` imports by bare name

    Returns:
      source (Path | None): The module's file, the `__init__.py` of a package, or the folder of a
        package that has no `__init__.py`
    """
    stem = SRC.joinpath(*module.split("."))
    candidates = [stem.with_name(f"{stem.name}.py"), stem / "__init__.py", stem]
    if "." not in module:
        candidates.append(job_dir / f"{module}.py")
    return next((path for path in candidates if path.exists()), None)


def modules_imported_by(
    staged: str,
    source: Path,
    job_dir: Path,
    not_followed: frozenset[tuple[str, str, str]] = frozenset(),
) -> tuple[list[str], set[str]]:
    """Return what one file of a bundle imports: the project modules, and the outside packages.

    Each name is resolved against the source tree, not against the bundle, so that a module the
    bundle lacks is still known to be a module.

    Args:
      staged (str): The file's path inside the bundle, which gives its package
      source (Path): The file it is copied from
      job_dir (Path): The job's directory
      not_followed (frozenset[tuple[str, str, str]]): Imports left out, each as the importer's
        path in the bundle, the function or method the import sits in, and the module it imports

    Returns:
      modules (list[str]): Every project module the file imports, the packages above it included
      packages (set[str]): The top-level name of every import from outside the project
    """
    package = staged.removesuffix(".py").removesuffix("/__init__").replace("/", ".")
    is_package = staged.endswith("/__init__.py")
    if not is_package:
        package = package.rpartition(".")[0]
    modules, packages = [], set()
    tree = ast.parse(source.read_text())
    if is_package and any(
        isinstance(node, ast.FunctionDef) and node.name == "__getattr__" for node in tree.body
    ):
        # A package that imports its modules on first access may import any of them.
        modules.extend(
            f"{package}.{'.'.join(path.relative_to(source.parent).with_suffix('').parts)}"
            for path in source.parent.rglob("*.py")
            if path != source
        )
    for level, module, names, scope in imports_of(source):
        if level:
            base = package.split(".")[: len(package.split(".")) - (level - 1)]
            module = ".".join([*base, *([module] if module else [])])
        parts = module.split(".")
        if source_of(parts[0], job_dir) is None:
            if parts[0] not in sys.stdlib_module_names:
                packages.add(parts[0])
            continue
        imported = [".".join(parts[: i + 1]) for i in range(len(parts))]
        # `from package import module` imports the module; any other name is an attribute.
        imported.extend(
            f"{module}.{name}" for name in names if source_of(f"{module}.{name}", job_dir)
        )
        modules.extend(name for name in imported if (staged, scope, name) not in not_followed)
    return modules, packages


def imports_from_main(bundle: dict[str, Path]) -> tuple[set[str], set[str]]:
    """Follow the imports of a bundle's `main.py` through the files the bundle holds.

    Returns:
      missing (set[str]): "importer -> module" for each project module the bundle lacks
      third_party (set[str]): "bundle path:package" for each import from outside the project
    """
    return imports_from(bundle, ["main.py"], bundle["main.py"].parent)


def imports_from(
    bundle: dict[str, Path],
    entry_points: list[str],
    job_dir: Path,
    not_followed: frozenset[tuple[str, str, str]] = frozenset(),
) -> tuple[set[str], set[str]]:
    """Follow the imports of some files of a bundle through the files the bundle holds.

    Args:
      bundle (dict[str, Path]): The bundle's Python files, by their path in it
      entry_points (list[str]): The paths in the bundle the walk starts from
      job_dir (Path): The job's directory, whose own modules a `main.py` imports by bare name
      not_followed (frozenset[tuple[str, str, str]]): The imports the walk leaves out, each as
        the importer's path in the bundle, the function or method the import sits in, and the
        module it imports; an import of the same module anywhere else is followed

    Returns:
      missing (set[str]): "importer -> module" for each project module the bundle lacks
      third_party (set[str]): "bundle path:package" for each import from outside the project
    """
    missing, third_party = set(), set()
    reached, todo = set(), list(entry_points)
    while todo:
        staged = todo.pop()
        if staged in reached:
            continue
        reached.add(staged)
        modules, packages = modules_imported_by(staged, bundle[staged], job_dir, not_followed)
        third_party.update(f"{staged}:{package}" for package in packages)
        for module in modules:
            source = source_of(module, job_dir)
            if source is not None and source.is_dir():
                continue  # a package without an `__init__.py` has no file of its own
            found = staged_file_of(module, bundle)
            if found:
                todo.append(found)
            else:
                missing.add(f"{staged} -> {module}")
    return missing, third_party


DEPLOY_MAKEFILES = [
    makefile_path for _requirements_path, makefile_path in iter_deploy_requirements()
]


@pytest.mark.parametrize(
    "makefile_path", DEPLOY_MAKEFILES, ids=lambda path: str(path.parent.relative_to(SRC))
)
def test_deploy_bundle_holds_every_project_module_its_main_imports(makefile_path):
    """A module the bundle lacks is a crash on Cloud Run that no local run sees."""
    bundles = staged_bundles(makefile_path)

    assert bundles
    for upload_dir, bundle in bundles.items():
        missing, _third_party = imports_from_main(bundle)
        assert missing == set(), upload_dir


# The folders of the registry design that the jobs stage.
REGISTRY_COMPONENTS = ("adapters", "benchmarks", "core", "pipeline", "rules")
# A package installed under one name and imported under another.
IMPORT_NAMES = {"fri-utils": "utils", "slack-sdk": "slack_sdk"}
# The `google` modules a requirement installs with it, by its import name: fri-utils requires
# `google-cloud-secret-manager`, which requires `google-api-core` (their package metadata), and
# every bundle installs fri-utils.
GOOGLE_MODULES_INSTALLED_WITH = {"utils": ("google.cloud.secretmanager", "google.api_core")}
# Imported only inside the leaderboard's histograms of the simulated scores, which only a local run
# shows.
LOCAL_ONLY_PACKAGES = {"plotly"}
# Imports inside functions that no job deployed from a Makefile calls, which the walk leaves out.
# The jobs that reach the Slack module, `adapters.git` or the leaderboard computation only through
# them install none of `slack_sdk`, GitPython, SciPy and joblib.
UNCALLED_IMPORTS = frozenset(
    {
        # The pushes of `GitDatasetsRepository`, which only the image's worker builds.
        (
            "adapters/git_datasets_repository.py",
            "GitDatasetsRepository.write_question_set",
            "adapters.git",
        ),
        (
            "adapters/git_datasets_repository.py",
            "GitDatasetsRepository.write_release",
            "adapters.git",
        ),
        # The leaderboard step, which only the image's worker runs.
        (
            "pipeline/forecasting.py",
            "ForecastingBenchmark.compute_leaderboards",
            "pipeline._leaderboard",
        ),
    }
)
# Outside packages imported inside functions that no job deployed from a Makefile calls, each as
# the importer's path in the bundle, the function the import sits in, and the package. A package
# counts when the file imports it anywhere else.
CALL_TIME_IMPORTS = frozenset(
    {
        # The adjustment's fit of the dataset question effects; the factory around it runs when
        # `benchmarks.binary` is imported.
        ("rules/adjustments.py", "two_way_fixed_effects.two_way_fixed_effects", "pyfixest"),
    }
)


def requirement_names(requirements_text: str) -> set[str]:
    """Return the import name of each requirement, from its name or, for a URL, its `#egg=`."""
    names = set()
    for line in requirements_text.splitlines():
        egg = re.search(r"#egg=([\w.-]+)", line)
        name = egg.group(1) if egg else re.split(r"[<>=!~\[;]", line, maxsplit=1)[0]
        name = name.strip().lower().replace("_", "-")
        names.add(IMPORT_NAMES.get(name, name))
    return names


def google_modules_imported_by(source: Path) -> set[str]:
    """Return the full name of each `google` module a file imports, such as `google.cloud.run_v2`."""
    modules = set()
    for level, module, names, _scope in imports_of(source):
        if level == 0 and module and module.split(".")[0] == "google":
            modules.update({f"{module}.{name}" for name in names} if names else {module})
    return modules


def imported_only_at_call_time(staged: str, source: Path, package: str) -> bool:
    """Return whether every import of an outside package by a file is one of `CALL_TIME_IMPORTS`.

    Args:
      staged (str): The file's path inside the bundle
      source (Path): The file it is copied from
      package (str): The top-level name of the package
    """
    scopes = [
        scope
        for level, module, _names, scope in imports_of(source)
        if level == 0 and module and module.split(".")[0] == package
    ]
    return bool(scopes) and all((staged, scope, package) in CALL_TIME_IMPORTS for scope in scopes)


def requires_pandas_below_3(requirements_text: str) -> bool:
    """Return whether a `pandas` requirement has an upper bound below 3, as `pandas<3.0` does."""
    for line in requirements_text.splitlines():
        match = re.fullmatch(r"\s*pandas\s*([^;#\[]*)", line, flags=re.IGNORECASE)
        if not match:
            continue
        for operator, version in re.findall(r"(<=|<|===|==|~=)\s*([\d.]+)", match.group(1)):
            release = [int(part) for part in version.split(".") if part]
            while release and release[-1] == 0:
                release.pop()
            if operator == "<" and release <= [3]:
                return True
            if operator == "<=" and release < [3]:
                return True
            if operator in ("==", "===", "~=") and release and release[0] < 3:
                return True
    return False


@pytest.mark.parametrize(
    "makefile_path", DEPLOY_MAKEFILES, ids=lambda path: str(path.parent.relative_to(SRC))
)
def test_deploy_requirements_cover_what_the_registry_components_import(makefile_path):
    # Every recipe stages the root runtime requirements ahead of the job's own.
    requirements_text = "\n".join(
        [
            (ROOT / "requirements.runtime.txt").read_text(),
            makefile_path.with_name("requirements.txt").read_text(),
        ]
    )
    requirements = requirement_names(requirements_text)
    # `pandas` installs `numpy`; pandas 2, and not pandas 3, also installs `pytz` and `dateutil`.
    installed = (
        requirements
        | ({"numpy"} if "pandas" in requirements else set())
        | ({"pytz", "dateutil"} if requires_pandas_below_3(requirements_text) else set())
    )

    google_installed = tuple(
        module
        for requirement in requirements
        for module in GOOGLE_MODULES_INSTALLED_WITH.get(requirement, ())
    )

    for upload_dir, bundle in staged_bundles(makefile_path).items():
        _missing, third_party = imports_from(
            bundle, ["main.py"], bundle["main.py"].parent, UNCALLED_IMPORTS
        )
        needed = {
            entry.rpartition(":")[2]
            for entry in third_party
            if entry.split("/")[0] in REGISTRY_COMPONENTS
            and not imported_only_at_call_time(
                entry.rpartition(":")[0],
                bundle[entry.rpartition(":")[0]],
                entry.rpartition(":")[2],
            )
            and not (
                entry.rpartition(":")[2] == "google"
                and all(
                    any(
                        module == installed or module.startswith(f"{installed}.")
                        for installed in google_installed
                    )
                    for module in google_modules_imported_by(bundle[entry.rpartition(":")[0]])
                )
            )
        }
        uninstalled = needed - LOCAL_ONLY_PACKAGES - installed
        assert not uninstalled, (
            f"{makefile_path.parent.relative_to(SRC)} ({upload_dir}) imports "
            f"{sorted(uninstalled)} and does not install them"
        )


def image_bundle() -> dict[str, Path]:
    """Return the Python files of the one image, by their path in it."""
    from main.deploy import image_files

    return {name: path for name, path in image_files().items() if name.endswith(".py")}


def image_entry_points() -> list[str]:
    """Return the files the image starts from: the worker, the orchestrator, the deploy, every unit.

    The registries import a unit's module by name on its first lookup, which the walk cannot
    follow, so each registered unit's module is an entry point of its own.
    """
    from main.registries import BENCHMARKS, SOURCES

    modules = [
        entry.partition(":")[0]
        for entry in (*BENCHMARKS._entries.values(), *SOURCES._entries.values())
    ]
    return ["main/worker.py", "main/orchestrator.py", "main/deploy.py"] + [
        staged_file_of(module, image_bundle()) or module for module in modules
    ]


def test_the_image_holds_every_project_module_a_step_can_import():
    """A module the image lacks is a crash on Cloud Run that no local run sees."""
    bundle = image_bundle()
    entry_points = image_entry_points()

    assert set(entry_points) <= set(bundle)
    missing, _third_party = imports_from(bundle, entry_points, SRC)
    assert missing == set()


# An import's package named as its requirement is, where the two differ.
IMAGE_REQUIREMENT_NAMES = {
    "git": "gitpython",
    "bs4": "beautifulsoup4",
    "dateutil": "python-dateutil",
}
# Installed by another requirement, which needs it.
IMAGE_TRANSITIVE_PACKAGES = {"numpy": "pandas", "urllib3": "requests"}
# A `google` module, or a dotted submodule of it, named as its requirement is; any other `google`
# import needs some `google-*` requirement.
IMAGE_GOOGLE_REQUIREMENT_NAMES = {"google.cloud.run_v2": "google-cloud-run"}


def test_the_image_s_requirements_name_every_package_a_step_can_import():
    """Each outside package the image's modules import is in the root requirements."""
    lines = [
        line
        for name in ("requirements.txt", "requirements.runtime.txt")
        for line in (ROOT / name).read_text().splitlines()
        if line and not line.startswith(("#", "-r"))
    ]
    requirements = requirement_names("\n".join(lines))
    bundle = image_bundle()
    _missing, third_party = imports_from(bundle, image_entry_points(), SRC)

    for package in {entry.rpartition(":")[2] for entry in third_party} - LOCAL_ONLY_PACKAGES:
        if package == "google":
            assert any(name.startswith("google-") for name in requirements)
            continue
        name = IMAGE_REQUIREMENT_NAMES.get(package, package)
        assert name in requirements or IMAGE_TRANSITIVE_PACKAGES.get(package) in requirements, (
            package
        )
    for entry in third_party:
        path, _, package = entry.rpartition(":")
        if package != "google":
            continue
        for module in google_modules_imported_by(bundle[path]):
            for prefix, name in IMAGE_GOOGLE_REQUIREMENT_NAMES.items():
                if module == prefix or module.startswith(f"{prefix}."):
                    assert name in requirements, module


# The tools that format, lint, type-check and test the code, and nothing a step runs needs.
DEVELOPMENT_TOOLS = {"ruff", "pytest", "pytest-mock", "import-linter", "mypy", "pandas-stubs"}


def requirement_lines(name: str, files: dict[str, Path]) -> list[str]:
    """Return the requirements pip reads from one file, following its `-r` lines through `files`.

    Args:
      name (str): The file's path, as a `-r` line or the Dockerfile names it
      files (dict[str, Path]): The files there are to read, by that path
    """
    assert name in files, f"{name} is not among the files"
    lines = []
    for line in files[name].read_text().splitlines():
        if line.startswith("-r "):
            lines.extend(requirement_lines(line.removeprefix("-r ").strip(), files))
        elif line.strip() and not line.startswith("#"):
            lines.append(line)
    return lines


def test_the_image_installs_no_development_tool():
    """The image every step runs from carries no tool that only lints or tests the code."""
    from main.deploy import image_files

    files = image_files()
    installs = re.findall(r"pip3? install\b[^\n]*?-r (\S+)", files["Dockerfile"].read_text())
    added_for_development = [
        line
        for line in (ROOT / "requirements-dev.txt").read_text().splitlines()
        if line.strip() and not line.startswith(("#", "-r"))
    ]
    tools = DEVELOPMENT_TOOLS | requirement_names("\n".join(added_for_development))

    assert installs
    assert "requirements-dev.txt" not in files
    for name in installs:
        installed = requirement_names("\n".join(requirement_lines(name, files)))
        assert not installed & tools, f"the image installs {sorted(installed & tools)}"


def test_deploy_requirements_do_not_duplicate_utils_owned_llm_provider_deps():
    for requirements_path, _makefile_path in iter_deploy_requirements():
        requirements = requirements_path.read_text().splitlines()
        requirement_names = {
            re.split(r"[<>=!~]", requirement, maxsplit=1)[0].strip() for requirement in requirements
        }
        assert requirement_names.isdisjoint(SHARED_LLM_PROVIDER_REQUIREMENT_NAMES), (
            requirements_path
        )


def test_metadata_deploy_requirements_keep_direct_gcp_deps():
    deploy_dirs = [
        ROOT / "src/orchestration/func_metadata_tag",
        ROOT / "src/orchestration/func_metadata_validate",
    ]

    for deploy_dir in deploy_dirs:
        requirements = (deploy_dir / "requirements.txt").read_text().splitlines()

        assert "google-cloud-storage" in requirements
        assert "google-cloud-secret-manager" in requirements


def test_dbnomics_update_declares_slack_runtime_dependency():
    """A fresh update-job deployment must support stale-series Slack notifications."""
    requirements_path = ROOT / "src/orchestration/func_dbnomics_update/requirements.txt"
    requirement_names = {
        re.split(r"[<>=!~\[;]", line, maxsplit=1)[0].strip().lower().replace("_", "-")
        for line in requirements_path.read_text().splitlines()
    }

    assert "slack-sdk" in requirement_names


def test_root_makefile_deploys_the_llm_forecasts_as_a_step_of_the_one_image():
    makefile = (ROOT / "Makefile").read_text()

    assert "func_llm_forecaster" not in makefile
    assert f"{LEGACY_BASELINE_ROOT}/manager" not in makefile
    assert f"{LEGACY_BASELINE_ROOT}/worker" not in makefile
    assert '$(MAKE) benchmark-jobs || echo "* benchmark-jobs" >> $(MAKE_FAILURE_LOG)' in makefile


def test_root_makefile_exports_google_cloud_project_to_deployments():
    makefile = (ROOT / "Makefile").read_text()

    assert "GOOGLE_CLOUD_PROJECT=$(CLOUD_PROJECT)" in makefile


def test_root_makefile_exports_transcript_bucket_to_deployments():
    makefile = (ROOT / "Makefile").read_text()

    assert "export FORECAST_SETS_TRANSCRIPTS_BUCKET" in makefile
    assert "FORECAST_SETS_TRANSCRIPTS_BUCKET=$(FORECAST_SETS_TRANSCRIPTS_BUCKET)" in makefile


def test_root_makefile_does_not_ship_random_seed_to_deployments():
    """`RANDOM_SEED` is for testing/reproducibility only and must never reach a Cloud Run job."""
    makefile = (ROOT / "Makefile").read_text()

    assert "RANDOM_SEED" not in makefile


def test_root_make_test_bootstraps_python_env_before_pytest():
    result = subprocess.run(
        ["make", "--dry-run", "--always-make", "test", "ARGS=--version"],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=True,
    )
    dry_run_output = result.stdout + result.stderr

    assert "python -m pip install -r requirements.runtime.txt" in dry_run_output
    assert "python -m pip install -r .venv/.root-requirements-no-runtime.txt" in dry_run_output
    assert dry_run_output.index("python -m pip install") < dry_run_output.index(
        "python -m pytest src/tests/ --version"
    )
    assert "python -m pytest src/tests/ --version" in dry_run_output


def test_root_setup_python_env_installs_the_root_requirements_and_the_development_tools(tmp_path):
    """`make setup-python-env`, which CI runs before lint and tests, installs the tools too.

    The fri-utils pin is installed alone and first; every other root requirement and every tool
    then go in one install, so pip resolves them together.
    """
    listing = tmp_path / "root-requirements-no-runtime.txt"
    result = subprocess.run(
        [
            "make",
            "--dry-run",
            "--always-make",
            "setup-python-env",
            f"ROOT_REQUIREMENTS_NO_RUNTIME={listing}",
        ],
        cwd=ROOT,
        check=True,
        text=True,
        capture_output=True,
    )
    recipe = result.stdout.splitlines()
    writes_listing = [line for line in recipe if line.endswith(f"> {listing}")]
    assert len(writes_listing) == 1, "one recipe line writes the second install's list"
    subprocess.run(writes_listing[0], shell=True, cwd=ROOT, check=True)
    files = {
        name: ROOT / name
        for name in ("requirements.runtime.txt", "requirements.txt", "requirements-dev.txt")
    }
    runtime = requirement_lines("requirements.runtime.txt", files)
    listed = [
        line
        for line in listing.read_text().splitlines()
        if line.strip() and not line.startswith("#")
    ]

    # The fri-utils pin on its own first, then everything else in one install.
    installs = [line for line in recipe if "python -m pip install -r" in line]
    assert "python -m pip install -r requirements.runtime.txt" in installs[0]
    assert f"python -m pip install -r {listing}" in installs[1]
    assert sorted(listed) == sorted(
        line for line in requirement_lines("requirements-dev.txt", files) if line not in runtime
    )
    assert DEVELOPMENT_TOOLS <= requirement_names("\n".join(listed))


def test_root_install_requirements_uses_deployed_utils_pin():
    makefile = (ROOT / "Makefile").read_text()

    assert "ROOT_REQUIREMENTS_NO_RUNTIME := .venv/.root-requirements-no-runtime.txt" in makefile
    assert "LOCAL_UTILS_PATH" not in makefile
    assert (
        "$(ROOT_REQUIREMENTS_STAMP): requirements.txt requirements.runtime.txt | $(VENV_PYTHON)"
        not in makefile
    )
    assert (
        "$(ROOT_REQUIREMENTS_STAMP): Makefile requirements.txt requirements.runtime.txt "
        "requirements-dev.txt |" in makefile
    )
    assert (
        "$(ALL_REQUIREMENTS_STAMP): Makefile $(ROOT_REQUIREMENTS_STAMP) $(SRC_REQUIREMENTS)"
        in makefile
    )
    assert "python -m pip install -e" not in makefile
    assert "python -m pip install -r requirements.runtime.txt" in makefile
    assert "python -m pip install -r $(ROOT_REQUIREMENTS_NO_RUNTIME)" in makefile


@pytest.mark.parametrize(
    "removed",
    [
        "helpers/question_curation.py",  # named by `from helpers import question_curation`
        "metadata/_tag.py",  # loaded by `metadata` on first access to `metadata.tag`
        "benchmarks/binary/_model_runs.py",  # named by a relative import
    ],
)
def test_the_import_walk_reports_a_module_the_bundle_lacks(removed):
    (bundle,) = staged_bundles(SRC / "orchestration/func_metadata_tag/Makefile").values()
    assert removed in bundle
    without = {name: path for name, path in bundle.items() if name != removed}

    missing, _third_party = imports_from_main(without)

    module = removed.removesuffix(".py").replace("/", ".")
    assert any(entry.endswith(f"-> {module}") for entry in missing)
