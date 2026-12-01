"""Processed forecast files for the leaderboard jobs, in a local bucket, built the same way each time.

`seed_processed_forecast_sets` writes, under `PROCESSED_FORECAST_SETS_BUCKET`, the processed files
of five rounds, as the resolve job leaves them. Seen from `NIGHT`:

- `PASSING`: two rounds both leaderboards score, with market and dataset questions, resolved and
  open, and in the second one a combination question, an external submission and an anonymous
  team.
- `SPARSE`: too few resolved market questions for the tournament and too few resolved dataset
  questions for either leaderboard, by its Always 0.5 file.
- `UNREADABLE`: its Always 0.5 file is not JSON.
- `RECENT`: less than fifty days old, so only the preliminary leaderboard scores it.

The forecasters: the retired Naive Forecaster, whose files stay in the bucket as in production and
which the leaderboards leave out, the dummy forecasters, the two human baselines, five
ForecastBench LLM runs with prompt context and one without, an external submission, an anonymous
team, an external team with too many imputed market forecasts, and a file that is not leaderboard
eligible. Every forecast comes from a hash of the forecaster, the question and the date, so the
files do not depend on any generator.
"""

import hashlib
import json
from datetime import date, timedelta

from tests._harness.buckets import LocalBucket

NIGHT = date(2026, 6, 1)

PASSING = ("2026-01-04", "2026-03-01")
SPARSE = "2026-01-18"
UNREADABLE = "2026-02-01"
RECENT = "2026-05-03"
ROUNDS = (PASSING[0], SPARSE, UNREADABLE, PASSING[1], RECENT)

DATASET_SOURCES = ("acled", "dbnomics", "fred", "serpapi", "wikipedia", "yfinance")
MARKET_SOURCES = ("infer", "kalshi", "manifold", "metaculus", "polymarket")
HORIZONS = (7, 14, 28)

BENCHMARK = "ForecastBench"
WITH_CONTEXT = "scratchpad-with-news"
WITHOUT_CONTEXT = "zero-shot"


def file_digest(name: str, content: bytes) -> str:
    """Return the SHA-256 a test pins for a file a leaderboard job writes.

    A JSON file is hashed as its values, in their order, with each float rounded to nine
    significant digits so 1-ULP BLAS differences across CPUs do not change the digest. Any other
    file is hashed as its bytes.

    Args:
      name (str): The file's name or path
      content (bytes): The file's contents
    """
    if name.endswith(".json"):
        content = json.dumps(_rounded(json.loads(content)), ensure_ascii=False).encode()
    return hashlib.sha256(content).hexdigest()


def _rounded(value: object) -> object:
    """Return a JSON value with each float rounded to nine significant digits."""
    if isinstance(value, float):
        return float(f"{value:.9g}") + 0.0
    if isinstance(value, dict):
        return {key: _rounded(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_rounded(item) for item in value]
    return value


def _unit(*parts: object) -> float:
    """Return a number in [0, 1) fixed by the parts."""
    digest = hashlib.sha256("|".join(str(part) for part in parts).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def _forecaster(
    organization: str,
    model: str,
    model_organization: str,
    error: float | None,
    rounds: tuple[str, ...],
    **fields: object,
) -> dict:
    return {
        "organization": organization,
        "model": model,
        "model_organization": model_organization,
        "error": error,
        "rounds": rounds,
        "fields": fields,
    }


def _llm(model_run_key: str, model: str, lab: str, error: float, rounds: tuple[str, ...], variant):
    return _forecaster(
        BENCHMARK,
        model,
        lab,
        error,
        rounds,
        model_run_key=model_run_key,
        forecast_variant_key=variant,
    )


def forecasters(rounds: tuple[str, ...] = ROUNDS) -> list[dict]:
    """Return every forecaster of the fixture, with the rounds it forecast."""
    later = tuple(r for r in rounds if r >= PASSING[1])
    latest = tuple(r for r in rounds if r >= RECENT)
    return [
        _forecaster(BENCHMARK, "Naive Forecaster", BENCHMARK, 0.4, rounds),
        _forecaster(BENCHMARK, "Always 0.5", BENCHMARK, None, rounds),
        _forecaster(BENCHMARK, "Always 1", BENCHMARK, None, rounds),
        _forecaster(BENCHMARK, "Always 0", BENCHMARK, None, rounds),
        _forecaster(BENCHMARK, "Random Uniform", BENCHMARK, None, rounds),
        _forecaster(BENCHMARK, "Imputed Forecaster", BENCHMARK, None, rounds),
        _forecaster(BENCHMARK, "Superforecaster median forecast", BENCHMARK, 0.12, rounds),
        _forecaster(BENCHMARK, "Public median forecast", BENCHMARK, 0.3, rounds),
        _llm(
            "gpt-5-mini-2025-08-07-run-variant-01",
            "gpt-5-mini",
            "OpenAI",
            0.33,
            rounds,
            WITH_CONTEXT,
        ),
        _llm(
            "claude-sonnet-4-5-20250929-run-variant-01",
            "claude-sonnet-4-5",
            "Anthropic",
            0.29,
            rounds,
            WITH_CONTEXT,
        ),
        _llm(
            "claude-sonnet-4-5-20250929-run-variant-01",
            "claude-sonnet-4-5-zero-shot",
            "Anthropic",
            0.3,
            rounds,
            WITHOUT_CONTEXT,
        ),
        _llm(
            "claude-haiku-4-5-20251001-run-variant-01",
            "claude-haiku-4-5",
            "Anthropic",
            0.27,
            rounds,
            WITH_CONTEXT,
        ),
        _llm(
            "gemini-3.1-pro-preview-run-variant-01",
            "gemini-3.1-pro-preview",
            "Google DeepMind",
            0.22,
            later,
            WITH_CONTEXT,
        ),
        _llm(
            "claude-opus-4-7-run-variant-01",
            "claude-opus-4-7",
            "Anthropic",
            0.2,
            latest,
            WITH_CONTEXT,
        ),
        _forecaster("Anthral Labs", "Anthral-1", "Anthral Labs", 0.24, later),
        _forecaster("Anonymous 3", "ghost-7b", "Qwen", 0.31, later),
        _forecaster("Hunchfox", "hunch-2", "Hunchfox", 0.25, later, imputed_markets=True),
        _forecaster("Late Labs", "late-1", "Late Labs", 0.25, later, leaderboard_eligible=False),
    ]


def questions(due: str, n_dataset: int = 76, n_market: int = 56, n_open: int = 4) -> list[dict]:
    """Return the rows of one round: each dataset question at every horizon, then each market.

    Args:
      due (str): The round's forecast due date
      n_dataset (int): Dataset questions, each with one row per horizon
      n_market (int): Market questions, of which the last `n_open` have not resolved
      n_open (int): Open market questions
    """
    due_date = date.fromisoformat(due)
    rows = []
    for i in range(n_dataset):
        source = DATASET_SOURCES[i % len(DATASET_SOURCES)]
        for horizon in HORIZONS:
            rows.append(
                {
                    "id": f"{source}-{i}",
                    "source": source,
                    "resolution_date": (due_date + timedelta(days=horizon)).isoformat(),
                    "resolved": True,
                }
            )
    for i in range(n_market):
        source = MARKET_SOURCES[i % len(MARKET_SOURCES)]
        rows.append(
            {
                "id": f"{source}-{i}",
                "source": source,
                "resolution_date": (due_date + timedelta(days=5 + i % 40)).isoformat(),
                "resolved": i < n_market - n_open,
            }
        )
    return rows


def _combination(due: str) -> list[dict]:
    """Return the four rows of one combination question, one per direction."""
    resolution_date = (date.fromisoformat(due) + timedelta(days=7)).isoformat()
    return [
        {
            "id": ["fred-0", "fred-6"],
            "source": "fred",
            "direction": list(direction),
            "resolution_date": resolution_date,
            "resolved": True,
        }
        for direction in ((1, 1), (1, -1), (-1, 1), (-1, -1))
    ]


def _forecast(forecaster: dict, due: str, row: dict, resolved_to: float) -> float:
    model = forecaster["model"]
    u = _unit(
        forecaster["organization"],
        model,
        forecaster["fields"],
        due,
        row["id"],
        row["resolution_date"],
    )
    if model == "Always 0.5":
        return 0.5
    if model == "Always 1":
        return 1.0
    if model == "Always 0":
        return 0.0
    if model == "Random Uniform":
        return u
    if model == "Imputed Forecaster":
        return 0.5 if row["source"] in DATASET_SOURCES else round(0.2 + 0.6 * resolved_to, 6)
    error = min(max(forecaster["error"] + 0.2 * (u - 0.5), 0.0), 1.0)
    return round(resolved_to - error if resolved_to == 1.0 else error, 6)


def processed_file(forecaster: dict, due: str, rows: list[dict]) -> dict:
    """Return one forecaster's processed file for a round, as the resolve job writes it."""
    human = forecaster["model"].endswith("median forecast")
    forecasts = []
    for i, row in enumerate(rows):
        resolved_to = 1.0 if _unit("truth", due, row["id"], row.get("direction")) > 0.45 else 0.0
        if not row["resolved"]:
            resolved_to = round(0.3 + 0.4 * _unit("market", due, row["id"]), 6)
        imputed = (
            forecaster["fields"].get("imputed_markets", False)
            and row["source"] in MARKET_SOURCES
            and i % 5 == 0
        )
        forecasts.append(
            {
                "id": row["id"],
                "source": row["source"],
                "direction": row.get("direction"),
                "forecast": _forecast(forecaster, due, row, resolved_to),
                "resolution_date": row["resolution_date"],
                "resolved": row["resolved"],
                "resolved_to": resolved_to,
                "imputed": imputed,
                "market_value_on_due_date": None,
                "market_value_on_due_date_minus_one": None,
            }
        )
    fields = {k: v for k, v in forecaster["fields"].items() if k != "imputed_markets"}
    return {
        "organization": forecaster["organization"],
        "model": forecaster["model"],
        "model_organization": forecaster["model_organization"],
        **{k: v for k, v in fields.items() if k != "leaderboard_eligible"},
        "question_set": f"{due}-{'human' if human else 'llm'}.json",
        "forecast_due_date": due,
        "leaderboard_eligible": fields.get("leaderboard_eligible", True),
        "forecasts": forecasts,
    }


def filename(forecaster: dict, due: str) -> str:
    """Return the file's name in its round's folder, as the forecast sets name it."""
    if forecaster["organization"] == BENCHMARK and forecaster["model_organization"] == BENCHMARK:
        model = forecaster["model"].lower().replace(" ", "-")
        return f"{due}.{BENCHMARK}.{model}.json"
    variant = forecaster["fields"].get("forecast_variant_key")
    stem = f"{forecaster['model_organization']}.{forecaster['model']}"
    stem = f"{stem}.{variant}" if variant else stem
    return f"{due}.{stem.replace(' ', '-')}.json"


def processed_forecast_sets(
    rounds: tuple[str, ...] = ROUNDS,
    n_dataset: int = 76,
    n_market: int = 56,
) -> list[tuple[str, dict | str]]:
    """Return every processed file of the fixture, by name, `<round>/<file>`, in order.

    A file is a dict, or text that is not JSON.

    Args:
      rounds (tuple[str, ...]): The rounds; `SPARSE` and `UNREADABLE` keep their faults
      n_dataset (int): Dataset questions per round, each at every horizon
      n_market (int): Market questions per round
    """
    files: list[tuple[str, dict | str]] = []
    for due in rounds:
        rows = questions(due, n_dataset, n_market)
        if due == SPARSE:
            rows = questions(due, n_dataset=66, n_market=56, n_open=16)
        if due == PASSING[1]:
            rows = rows + _combination(due)
        for forecaster in forecasters(rounds):
            if due not in forecaster["rounds"]:
                continue
            content: dict | str = processed_file(forecaster, due, rows)
            if due == UNREADABLE and forecaster["model"] == "Always 0.5":
                content = "{not json"
            files.append((f"{due}/{filename(forecaster, due)}", content))
    return files


def seed_processed_forecast_sets(local_bucket: LocalBucket, **kwargs) -> None:
    """Write every processed file of the fixture into the processed forecast sets bucket.

    Args:
      local_bucket (LocalBucket): The buckets
      **kwargs: The rounds and sizes, as `processed_forecast_sets` takes them
    """
    for name, content in processed_forecast_sets(**kwargs):
        due, basename = name.split("/")
        path = local_bucket.seed_processed_forecast_set(due, basename, {})
        path.write_text(content if isinstance(content, str) else json.dumps(content))


def remove_forecaster_file(local_bucket: LocalBucket, due: str, model: str) -> None:
    """Delete one round's file of one of the benchmark's own forecasters, such as `Always 0.5`."""
    bucket = local_bucket.root / local_bucket.bucket_names["PROCESSED_FORECAST_SETS_BUCKET"]
    (bucket / due / f"{due}.{BENCHMARK}.{model.lower().replace(' ', '-')}.json").unlink()
