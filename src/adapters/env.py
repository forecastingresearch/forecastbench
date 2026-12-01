"""Environment variables.

Values are read from ``os.environ`` lazily on each attribute access (PEP 562 module
``__getattr__``) rather than snapshotted at import.
"""

import os

from core.run_mode import RunMode

# Names read as plain strings (``None`` if unset); the attribute name is the variable name.
_STR_VARS = {
    "CLOUD_PROJECT",
    "CLOUD_DEPLOY_REGION",
    "QUESTION_BANK_BUCKET",
    "QUESTION_SETS_BUCKET",
    "FORECAST_SETS_BUCKET",
    "FORECAST_SETS_TRANSCRIPTS_BUCKET",
    "PROCESSED_FORECAST_SETS_BUCKET",
    "PUBLIC_RELEASE_BUCKET",
    "WEBSITE_BUCKET",
    "WEBSITE_STAGING_ASSETS_BUCKET",
    "LLM_BASELINE_DOCKER_IMAGE_NAME",
    "LLM_BASELINE_DOCKER_REPO_NAME",
    "LLM_BASELINE_PUB_SUB_TOPIC_NAME",
    "LLM_BASELINE_STAGING_BUCKET",
    "LLM_BASELINE_SERVICE_ACCOUNT",
    "LLM_BASELINE_NEWS_BUCKET",
    "WORKSPACE_BUCKET",
}


def __getattr__(name):
    """Read environment variables lazily on each access (PEP 562)."""
    if name in _STR_VARS:
        return os.environ.get(name)
    if name == "NUM_CPUS":
        return int(os.environ.get("NUM_CPUS", 1))
    if name == "RUNNING_LOCALLY":
        return bool(int(os.environ.get("RUNNING_LOCALLY", False)))
    if name == "SKIP_DATASETS_PUSH":
        # 1: the deployment pushes nothing to the datasets repository, as a project without its
        # SSH key must say. Unset, empty or 0: it pushes, and fails when it cannot.
        value = os.environ.get("SKIP_DATASETS_PUSH", "")
        if value not in ("", "0", "1"):
            raise ValueError(
                f"SKIP_DATASETS_PUSH must be unset, empty, 0 or 1, not {value!r}: 1 pushes nothing "
                "to the datasets repository, 0 pushes."
            )
        return value == "1"
    if name == "BUCKET_MOUNT_POINT":
        return os.environ.get("BUCKET_MOUNT_POINT", "")
    if name == "TEST_OR_PROD":
        # Unset or unknown: a test run.
        return RunMode.from_string(os.environ.get("TEST_OR_PROD"))
    if name == "RANDOM_SEED":
        # Seed for sources of non-determinism for testing/reproducibility; must be unset/None in prod
        value = os.environ.get("RANDOM_SEED")
        return int(value) if value else None
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__():
    """Expose the lazily-read environment variable names to ``dir()``/autocomplete."""
    extra = {
        "NUM_CPUS",
        "RUNNING_LOCALLY",
        "SKIP_DATASETS_PUSH",
        "BUCKET_MOUNT_POINT",
        "RANDOM_SEED",
        "TEST_OR_PROD",
    }
    return sorted(set(globals()) | set(_STR_VARS) | extra)
