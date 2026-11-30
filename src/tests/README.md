# ForecastBench test suite

A fast, **GCP-independent** test suite for ForecastBench. It runs entirely
offline (`make test`), and is organized by *test level* so a failure tells you both
what broke and at what scope.

## Mental frame

> **Run the real production code, offline, at the smallest scope that proves the behavior.**

- Most behavior is pinned at the **pure domain layer** (data in → data out, no IO).
- A thin set of tests proves the **IO wiring** (the real storage/driver code against a temp dir).
- Two tiers prove the **whole offline flows**, end to end.
- Nothing in the default run touches GCP, the network, or secrets — enforced. External APIs are checked separately, out of band.

**Level is the directory; technique is how you assert inside it.**

## Layout

```
tests/
  unit/            pure, in-memory logic — the bulk (sources, resolve, leaderboard, question_sampling, metadata)
  contract/        system-wide / registry-parametrized guarantees + the offline-import contract
  integration/     one real IO boundary (local bucket): driver wiring & adjacent-component seams
  e2e/             whole offline flows, end to end, with golden snapshots
  live/            opt-in, real APIs, schema-asserted (never in PR CI)
  golden/          committed snapshot CSVs the e2e / 2FE tests regression-check against
  factories.py     builders (make_*_df, make_*_forecast_set, make_leaderboard_entries, API responses)
  fakes.py         in-memory stand-ins for the protocols the steps call, and for the orchestrator's launcher
  conftest.py      fixtures (freeze_today, local_bucket, autouse offline guards, source instances)
  _harness/        framework code (no-network guard, local-bucket mount)
  _golden.py       check_golden() snapshot helper (UPDATE_GOLDEN=1 to re-bless)
  _sources.py      IMPLEMENTED / UPDATE_ONLY / RETIRED source classification
```

```
        ▲  few    e2e/          one whole offline flow, incl. buckets → leaderboard
       ╱ ╲        integration/  IO boundary / driver wiring
      ╱   ╲       contract/     registry-wide guarantees (schema, fail-fast, coverage, offline-import)
     ╱     ╲      unit/         pure domain logic + invariants  ◀── primary
    ╱_______╲     live/         sits outside the pyramid (opt-in, real network)
       many
```



## Offline by construction

The default run cannot reach GCP, the network, or Secret Manager — this is enforced by two autouse
fixtures (`conftest.py` / `_harness/network.py`) plus side-effect-free imports:

- The no-network guard (`_harness/network.py`) replaces `socket.socket` and disables `curl_cffi`
transfers (the client `yfinance` uses); any non-loopback `connect` raises `BlockedNetworkError`,
so an accidentally-unmocked HTTP call fails loudly instead of hitting a live API. The error derives
from `BaseException`, so production's tolerant `except Exception` blocks (404-tolerant downloads,
"could not find modified time" fallbacks, Slack alerts) cannot swallow it and read a stale `/tmp`
copy instead. It is installed in `pytest_configure`, before collection imports any job module, and
stays on for the whole session; `_guard_network` lifts it for `@pytest.mark.live` tests only.
Google's clients use native gRPC the socket guard cannot see, so the same fixture makes the
`google.cloud.storage.Client`, `SecretManagerServiceClient` and `run_v2.JobsClient` constructors
raise too.
- `_fake_secrets` patches `keys.get_secret` to a deterministic dummy, so secret access never
reaches Secret Manager, and fakes the shared LLM registry's `configure_api_keys` /
`validate_provider_keys` that the metadata jobs call before fanning out.
- **Lazy by construction:** secrets (`adapters/keys.py`), the metadata LLM client
(`helpers/metadata_llm.py`), env (`adapters/env.py`) and the storage root (`utils/gcp/storage.py`)
are all read at *call* time, not import time — so every job module imports clean. The **offline-import contract** (in `contract/`, below) makes that executable.

Both guards are lifted for `@pytest.mark.live` tests, which are **excluded by default**
(`addopts = -m 'not live'`).

The `local_bucket` fixture points `GCP_STORAGE_LOCAL_ROOT` (the offline opt-in of the pinned
`fri-utils` build's `utils.gcp.storage`), `BUCKET_MOUNT_POINT` and the `*_BUCKET`
env vars at a temp dir, so the *real* IO code reads/writes locally; `<root>/<bucket>` is
authoritative, so a missing object is "not found" (GCS's `NotFound`) and a missing bucket directory
raises, never a fall-through to GCS. The jobs download into fixed `/tmp/<name>` paths and read whatever is there after a tolerated
404, so the fixture also makes a missing object remove that local file: a test's outcome depends
only on its own bucket, never on another test's leftovers. Its `LocalBucket`
helpers (`seed_questions`/`seed_fetch`/`seed_resolution_file`/`seed_*_forecast_set`/`seed_metadata`,
`read_*`, `list_*`) use the real filename conventions, so a test exercises the production path with
no GCP.

## Coverage by technique

What each pipeline stage actually has tested, at each level. (A blank cell is intentional — see the
note under each table.)

### `unit/` — pure domain logic, no IO

In-memory, one concern per test, the bulk of the suite. External HTTP is mocked **ad-hoc per
source** (`@patch("sources.X.requests.get")`); the LLM is mocked at
`metadata_llm.get_metadata_model_response`.


| Stage / area                    | What's pinned                                                                                                                                                                                                                                                                                                                                     |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **sources** (per source)        | parsing of fetched payloads, `update()` assembly, and `resolve()` outcomes — one `unit/sources/test_<source>.py` each                                                                                                                                                                                                                             |
| **source base classes**         | `BaseSource` / market / dataset shared behavior, hashable id/direction columns, types & schemas, date helpers, cross-source invariants                                                                                                                                                                                                            |
| **resolve**                     | `resolve_all` (market + dataset), `impute_missing_forecasts` (0.5 / Imputed), `check_and_prepare_forecast_file` (drop/validate), `explode_question_set`                                                                                                                                                                                           |
| **metadata** (LLM + Jev mocked) | `tag()` for one source (`test_tag.py`): fixed categories for acled / fred / yfinance / serpapi, the model's answer parsed into `category ∈ QUESTION_CATEGORIES` (unknown, empty or failed → `Other`), the 512-token category budget and the one-time key fetch, the `english` flag (datasets by rule, markets via the Jev classifier, a failed call left blank for retry), the merge into the metadata frame on `(source, id)` (tagged rows kept, stale rows pruned, exact `MetadataFrame` columns sorted by source and id); `validate()` for one source (`test_validate.py`): dataset sources and metaculus valid without a call, the verdict read by substring from the text after the first `Classification:` → `ok` / `flag` / missing (left out, retried next run) / ambiguous or failed call (valid), verdicts kept on `(source, id)`, the merge into the metadata frame (one source's rows replaced, stale rows pruned, sorted by source and id), the `MetadataFrame` placeholders |
| **question_sampling**           | `allocate_by_share` + largest-remainder apportionment (`test_allocate_by_share.py`, `test_bin_quota_apportionment.py`) and the category/source wrappers (unequal shares honoured), market+horizon bin math incl. every bin edge, the candidates' `(id, source)` join with the shared metadata and the filters every benchmark gets (`test_candidates.py`), **seeded** human + LLM sampling, retirement (`BaseSource.is_retired()` by id, by question template, by source rule) and the whole sampler on an in-memory bank (`test_question_sampling.py`: set sizes, nesting, column order, exact eligible set) |
| **base_eval**                   | the baseline forecasts step's dummy files, on the worker's adapters, type and order every source's rows as the sources do (`unit/base_eval/`)                                                                                                                                                                                          |
| **leaderboard**                 | Brier / peer scoring, question masks, `get_df_info` + `question_pk`, ordering invariants, **2FE + bootstrap** on a real-data-shaped fixture (`test_two_way_fixed_effects.py`), and **LLM identities** (`normalize_llm_identity`, release-date joins, baseline/tournament classification)                                    |
| **LLM forecasting** (LLM mocked) | forecast variants + model-run registry/options, response parsing, prompt rendering + digests, question-set split/limit, **runner** forecasting (concurrency, per-question error handling, dataset-sharing across variants, sorting, transcript writing), and the smoke-test CLI — `unit/pipeline/llm_forecasting/`, `unit/core/test_forecast_variants.py`, `unit/benchmarks/test_binary.py`, `unit/main/test_smoke_test.py` (LLM mocked by a fake `LLMClient`'s `complete`, or at the model run's `get_response` under the adapter) |
| **rules**                       | the plug-in functions: question and forecast set filters, cadences, scoring rules, the difficulty adjustment, dummy forecasters (`unit/rules/`); the sampler is under `unit/question_sampling/` |
| **forecasting steps** (fakes)   | each step of `ForecastingBenchmark` on `fakes.py`, the pipeline's needs, cadences and splits, the shared step helpers (`unit/pipeline/`) |
| **main**                        | the graph and the order, blocks and posts of a night against a fake launcher, the jobs of each night, `CloudRunLauncher` on a stubbed client, the worker's task from its environment, the job definitions and sizes, the registries, the global stages that launch today's jobs (`unit/main/`) |
| **core, benchmarks, adapters**  | `Stage` / `Task`, `Benchmark` and its configs, the question set file, the registry's records and frames (`unit/core/`); `binary`'s values and leaderboards (`unit/benchmarks/`); the adapters' own logic: env, keys, the git push, the LLM client (`unit/adapters/`) |


> No shared recorded-fixture replay layer is kept on purpose: parse paths are covered here, and
> *drift* against the real APIs is caught by the opt-in `live/` suite.



### `contract/` — system-wide / registry guarantees

Cross-source and whole-suite invariants, parametrized so a new source is covered automatically —
**registry-aware, not registry-blind** (`offline_update_case` in `conftest.py` patches the network
seams of `update()` so its *assembly* is what's asserted).


| Guarantee                             | What's asserted                                                                                                                                                                                                                                                      |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `resolve()` behavior — all sources    | fail-fast on missing id / unknown source; nullified rows dropped; value ∈ [0,1]; no resolution date before the due date                                                                                                                                              |
| `update()` conformance — all sources  | output validates `QuestionFrame` with **exactly** `QUESTION_FILE_COLUMNS` (catches column leaks `strict=False` schemas miss; serpapi's documented per-question `resolution_criteria` is the one sanctioned extra) and packages `ResolutionFrame` resolution files (acled, whose questions resolve off the fetch file, must return none); covers `IMPLEMENTED_SOURCES` + `UPDATE_ONLY_SOURCES` (manifold runs off a seeded bank, no fetch frame; wikipedia's fetch data is one frame per page) |
| registry coverage                     | every `main.registries.SOURCES` entry is in exactly one of `IMPLEMENTED_SOURCES` (real fetch+update, scheduled for both), `UPDATE_ONLY_SOURCES` (no longer fetched — `fetch()` raises — but the real `update()` still runs nightly: manifold) or `RETIRED_SOURCES` (frozen dfq; `fetch()` raises, `update()` is a no-op: INFER) — a new source fails until classified |
| offline-import — **all covered jobs** | every job entry (each `func_<source>_{fetch,update}` driver incl. the update-only manifold and retired INFER updates, `func_metadata_{tag,validate}`, the bucket compression job `compress_buckets`, and the one image's `main.{worker,orchestrator,deploy,launcher,legacy_stages,registries}`) + lazy `adapters.{keys,env}` and `helpers.metadata_llm` import with no GCP/network/secrets; heavy chains re-checked in a cold subprocess with bogus creds |
| image imports                         | every step the image's worker runs and every entry of `main.registries.BENCHMARKS` and `SOURCES` import, each alone in a fresh interpreter (`test_image_imports.py`) |
| adapters and fakes                    | each protocol method the steps call holds to one contract on the fake of `fakes.py` and on the adapter the jobs build (`test_adapter_contracts.py`) |
| import contracts                      | the import-linter contracts name every component that exists and constrain each but `main`, and `make lint` runs each once, blocking or in warn mode (`test_import_contracts.py`) |


> `contract/` holds *cross-source / system-wide* guarantees, so it's parametrized over the registry
> or the job list. What runs once rather than per source — the metadata jobs, `binary`'s steps — has **no per-job
> contract folder by design**: its system-level proof is the offline-import and image-import rows
> above plus an e2e test; its behavioral contracts are unit + integration tests.



### `integration/` — one real IO boundary (the local bucket)

Two adjacent components across a real seam: the production `driver()` reads inputs from a
`local_bucket`, runs, and writes outputs — no GCP. `fetch()`/`update()`/LLM/git/Slack are mocked at
the boundary; everything between is the real code.


| Boundary / driver            | Wired & asserted                                                                                                                                                                                            |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **source** `driver()`**s**   | read bank + fetch → `fetch()`/`update()` (mocked) → write questions + resolution files; **parametrized over** `IMPLEMENTED_SOURCES`; `polymarket.update()` also run **unmocked** as a real end-to-end chain; serpapi's self-inspecting fetch driver and its strict history load, acled's update driver (raw events with `event_date` unparsed → `update()` → questions + hash mapping, never a resolution file; also run unmocked), wikipedia's per-page fetch files (`wikipedia/fetch/<id_root>.jsonl`, failed-page alert) read back as one frame per page (also run unmocked), the update-only manifold driver (bank → `update()` → persisted, no fetch file) and the retired INFER update driver (reads the bank, uploads nothing) each have their own test |
| resolve step via `main.worker` | raw forecast set + question set + bank → resolve + impute → **processed forecast set** (schema, `resolved`/`resolved_to`/`imputed`, JSON round-trip, eligibility preserved)                                 |
| **leaderboard compile**      | seeded processed sets → `download_and_compile_processed_forecast_files` date / min-resolved / eligibility filters → `get_df_info` → exact `question_pk` keys                                                                         |
| **metadata** `driver()`**s** | `func_metadata_tag` + `func_metadata_validate` → `question_metadata.jsonl` incl. the `english` flag; **stateful**: idempotent re-run, incremental tagging, stale-row prune, `Other` persists, a failed language call is retried next run without re-tagging (LLM, Jev + `time.sleep` mocked) |
| **the steps' files**         | each step run through `main.worker` on the task the orchestrator sets, against `local_bucket`: every file it writes pinned by its SHA-256 (`test_question_set_files.py`, `test_baseline_forecast_files.py`, `test_llm_forecast_files.py`, `test_resolve_files.py`, `test_leaderboard_files.py`, `test_push_datasets.py`); what the publish step pushes and stages (`test_publish_question_set.py`) |
| **orchestration IO**         | `_source_io` ↔ `local_bucket`, including empty-file edge cases; `gcs_storage.load_question_bank` staleness guard skips frozen (retired) sources but still catches stale active and update-only ones; `_io.load_question_metadata` / `upload_question_metadata` (`test_metadata_io.py`: typed empty frame for an empty file, string ids and `""` placeholders kept, JSON lines at the bucket root) |


> Rule of thumb: parametrize while the seam is uniform; the moment a source/job needs bespoke
> setup, give it a dedicated test *beside* the parametrized one rather than branching inside it.



### `e2e/` — whole offline flows + golden snapshots

Each e2e runs many real stages across sources and asserts behavior *throughout* — a few
**intent-revealing anchors** (open market excluded, `Good` ranks above `Bad`, a flagged question
never reaches the set) *and* a `check_golden` **snapshot** of the terminal frame. They're
complementary: the anchors pin *what's correct*, the golden is the catch-all net for *everything
else that moved*, so a wrong re-bless that flips behavior still trips an anchor.
`test_binary_pipeline.py` is the one without a golden: it holds the hand-offs between the steps,
and the per-step tests hold their values.


| Flow                                                        | Stages exercised                                                                                                                                | Golden snapshot                                                                          |
| ----------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| **forecast resolution** (`test_resolution_pipeline.py`)     | bucket update (polymarket) + seeded banks → `explode_question_set` → `resolve_all` → impute → leaderboard scoring/ordering                      | resolved frame + scored leaderboard, × {base, nullified}                                 |
| **question-set creation** (`test_question_set_pipeline.py`) | seed banks + metadata → tag/validate `driver()` (LLM + Jev mocked) → the metadata join, the validity and freeze filters, then `question_filters.in_english` → **the create step** through `main.worker` → `<date>-{llm,human}.json` in the question sets bucket; the eligible pool equals the configured totals, so every exclusion is load-bearing | the question set (llm + human) |
| **LLM forecaster** (`test_llm_forecaster_pipeline.py`)      | question set (real published record shape) → `binary.run_llm_forecasts` on the fakes (`FakeLLMClient` answers from a script) → the forecast set the step writes | the forecast set, the one written variant (freeze values; `@live` companion checks the real published set) |
| **`binary` through the orchestrator** (`test_binary_pipeline.py`) | `run_night` over three nights (curation, due date, resolution) on a smaller `binary` and one fake storage: create → publish → both forecast steps → resolve → both leaderboards → push; today's jobs the graph launches stand in and succeed | none: it holds the hand-offs between the steps, not their values |


> The leaderboard's real ranking method (2FE + bootstrap) also has a golden, but in
> `unit/leaderboard/test_two_way_fixed_effects.py` — `pyfixest` is degenerate on tiny input, so it
> needs a real-data-shaped fixture rather than the e2e's small one.
>
> Goldens demand determinism (`freeze_today` where the code reads the clock, a seeded RNG, a
> stable sort key) and freeze only scalar columns that round-trip through CSV. **Check** runs
> inside `make test`; **re-bless** is a deliberate dev step, never CI:
>
> ```bash
> UPDATE_GOLDEN=1 python -m pytest src/tests/e2e   # rewrite the e2e goldens; the diff is the review
> ```
>
> CSV (not Parquet) is chosen so the diff is human-readable; `.gitignore` un-ignores
> `src/tests/golden/**/*.csv`.



## Live conformance

`live/` asserts that the **fields our code consumes** are still present in real API responses
(permissive — not byte equality, since live data changes). It is opt-in and never blocks PR CI:

```bash
make test ARGS="-m live"
```

A failure of a `live/` test means an external API dropped or renamed a field we depend on. Run it on a schedule or
before a release.

A test marked `@pytest.mark.live` may also read GCP, so the run needs GCP credentials: the live
companion in `e2e/test_llm_forecaster_pipeline.py` reads a stored question set from the
question sets bucket, and the keyed `live/` tests read their API keys from Secret Manager (they
skip when a key is not available).

## Running

```bash
make test                                   # whole suite, offline
make test ARGS="-k polymarket"              # keyword filter
make test ARGS="-m live"                    # opt into live (network) tests
python -m pytest src/tests/unit/leaderboard # one directory
UPDATE_GOLDEN=1 python -m pytest src/tests/e2e  # re-bless e2e goldens (dev only, never CI)
```

`make test ARGS=<path>` runs the whole suite as well as the path, so the last two call `pytest`
directly, from the repository's root with its `.venv` active.

`make lint` (ruff check + format, the import contracts, `mypy`) must pass before committing. Time-dependent logic must
use `freeze_today`; seed any RNG; never rely on row ordering.

## Adding tests


| You want to test…                                                                           | Put it in                                                                                               |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| A source's parse/update/resolution edge case on synthetic data                              | `unit/sources/test_<source>.py` (`make_*` factories; mock `requests` ad-hoc)                            |
| A `resolve` / `leaderboard` / `metadata` / `question_sampling` / `base_eval` logic edge case | `unit/<area>/`, resolve's in `unit/pipeline/resolution/` (mock `metadata_llm.get_metadata_model_response` for the LLM) |
| An LLM forecasting (runner / parsing / prompts / output / variants / model-runs) edge case | `unit/pipeline/llm_forecasting/`, `unit/core/test_forecast_variants.py` (a fake `LLMClient` from `fakes.py`, or mock the model run's `get_response` for the adapter) |
| A guarantee every source/stage must satisfy                                                 | `contract/` (parametrize over the registry or the job list)                                             |
| A new source's `driver()` wiring                                                            | nothing — `integration/test_source_drivers.py` is registry-parametrized; only add a test if it diverges |
| Another job's `driver()` against the bucket                                                 | `integration/test_<job>_*.py` with `local_bucket`                                                       |
| The forecast-resolution flow to the leaderboard                                             | `e2e/test_resolution_pipeline.py` (anchors + `check_golden`)                                            |
| The question-set creation flow                                                              | `e2e/test_question_set_pipeline.py` (metadata → the create step + `check_golden`)                       |
| An external API's field contract                                                            | `live/` (mark `@pytest.mark.live`)                                                                      |




## Not yet covered

- The nightly orchestrator against Cloud Run itself: `unit/main/` runs every night of the graph
against a fake launcher (`test_orchestrator.py`, `test_nights.py`) and `CloudRunLauncher` against a
stubbed client (`test_launcher.py`). Covered too: the `func_metadata_tag` and
`func_metadata_validate` Cloud Run entrypoints (`unit/orchestration/` + the offline-import contract);
the steps run by the worker are covered by the byte pins under `integration/`.
- `www.forecastbench.org` (Jekyll) — site build belongs in a separate, non-Python CI lane. Only its
leaderboard config is checked here, against `binary`'s human baselines
(`integration/test_website_leaderboard_config.py`).

**The LLM boundary technique.** `metadata` (and the LLM forecaster) talk to a
non-deterministic model, so you **mock** `metadata_llm.get_metadata_model_response` (or give the
forecasting code a fake `LLMClient`, or mock the model run's `get_response`) and test the code
*around* it — prompt assembly, response parsing, output schema, IO — never the model's *judgement*.
Whether a category or forecast is *correct* is validated out of band (like `live/` for APIs), never
in `make test`.

## Still open on covered jobs

- **Public-artifact schemas.** The leaderboard CSV and JSON documents have byte-for-byte *value*
checks but no *schema* gate (`contract/artifacts/`), beyond the column keys and ranking column
`Benchmark.write_leaderboards` checks against each spec. A schema contract would catch shape drift
independent of the frozen values. The question-set JSON has one: `QuestionSet.parse` checks its
header and its rows against `QuestionSetFrame` (`unit/core/test_question_set.py`).
- **Pandera** `Check` **tightening.** The frame-level invariants asserted at the contract layer
(value ∈ [0,1]; no pre-due resolution date) could be promoted into the prod `core/types.py` models
as `Check`s — deferred until validated against real prod data, since a too-strict schema on unseen
data would break the nightly.
