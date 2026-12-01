"""Convention contracts for the LLM forecaster's code: import style."""

from pathlib import Path


def test_llm_forecaster_files_do_not_use_future_annotations():
    src_root = Path(__file__).resolve().parents[2]
    forbidden_import = "from __future__ import " + "annotations"
    paths = [
        src_root / "adapters" / "_llm_identities.py",
        src_root / "core" / "forecast_variants.py",
        src_root / "main" / "smoke_test.py",
        *sorted((src_root / "pipeline" / "_llm_forecasting").glob("**/*.py")),
        src_root / "tests" / "unit" / "adapters" / "test_display_model_name.py",
        src_root / "tests" / "unit" / "core" / "test_forecast_variants.py",
        src_root / "tests" / "unit" / "main" / "test_smoke_test.py",
        *sorted((src_root / "tests" / "unit" / "pipeline" / "llm_forecasting").glob("**/*.py")),
    ]

    assert paths
    offenders = [path for path in paths if forbidden_import in path.read_text()]
    assert offenders == []
