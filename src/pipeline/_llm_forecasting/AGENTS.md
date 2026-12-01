# LLM Forecaster Package

This package makes the forecasts of `binary`'s `run_llm_forecasts` step, in
`src/pipeline/forecasting.py`. The forecast variants are in `src/core/forecast_variants.py`, and
the provider calls go through `src/adapters/fri_utils_llm.py`.

- `FB_MODEL_RUN_KEYS` in `src/benchmarks/binary/_model_runs.py` lists models runs that will
  forecast on the next round. It is `binary.models`.
- Select model runs for `FB_MODEL_RUN_KEYS` from `utils.llm.model_runs` by `model_run_key`.
  Do not declare local `ModelRun` registries here.
- After you change `FB_MODEL_RUN_KEYS` or the `fri-utils` pin in `requirements.runtime.txt`,
  redeploy every step of the one image with `make benchmark-jobs`, resolve and the leaderboards
  with the forecasts: both look forecast files up in the same model-run registry.
- Make provider calls through the step's `deps.llm`, and through `deps.extraction_llm` for an
  answer that does not parse: both are clients `src/adapters/fri_utils_llm.py` builds on
  `utils.llm`. This package imports neither `utils` nor a provider SDK: the import contracts in
  `pyproject.toml` forbid both.
- Keep runtime model options in the `ModelRun.options` declaration, except the
  project-specific OpenAI `safety_identifier`, which is injected at runtime from Secret Manager.
- Keep model-run names lower-case and file-safe.
- OK any non-default runtime options with a human.
- Treat LLM forecasting prompts, parsing/extraction behavior, and output schema as explicit
  contracts. Update tests and docs when intentionally changing them.
- Keep Cloud Run entrypoints thin; put behavior in the step and `src/pipeline/_llm_forecasting/`.
