"""Compare the cluster bootstrap with the previous bootstrap on the tournament leaderboard.

Runs production's code in `src/leaderboard/main.py` on a downloaded copy of the processed forecast
sets, once per bootstrap method, and reports for both methods:

1. 95% interval widths, by number of forecasting rounds
2. p-values that cross 0.05
3. "Pct times top 5%"
4. LLM-superforecaster parity dates
5. Runtime

It then repeats 1-4 with question difficulty held at its full-data estimates, using the same draws,
to test whether the replicates need to estimate difficulty again. Nothing is uploaded or sent.

Finished chunks of replicates are saved, so an interrupted run continues where it stopped:

    caffeinate -i .venv/bin/python experiments/cluster_bootstrap/compare_bootstraps.py
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy import sparse

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "src"))

OLD, NEW = "question_round_horizon", "cluster"
METHODS = {OLD: (["forecast_due_date", "source"], "question_pk"), NEW: (["source"], "id")}
SCORES = ["overall", "dataset", "market"]
CHUNK_SIZE = 100
ROUND_BINS = {"1": (1, 1), "2-10": (2, 10), "11-20": (11, 20), "21+": (21, np.inf)}
DEFAULT_DATA_DIR = (
    Path.home()
    / "Downloads/forecastbench-processed-forecast-sets-2026-12-30"
    / "forecastbench-processed-forecast-sets"
)


def parse_args() -> argparse.Namespace:
    """Read the command-line options."""
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--n-replicates", type=int, default=1999)
    p.add_argument("--n-jobs", type=int, default=6)
    p.add_argument("--seed", type=int, default=20251207)
    p.add_argument("--as-of", default="2026-12-30", help="date the leaderboard is made for")
    p.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    p.add_argument("--results-dir", type=Path, default=Path(__file__).parent / "results")
    return p.parse_args()


def load_leaderboard_module(args: argparse.Namespace):
    """Import production's leaderboard code, set up to read local files on a fixed date."""
    os.environ.update(
        BUCKET_MOUNT_POINT=str(args.data_dir.parent),
        PROCESSED_FORECAST_SETS_BUCKET=args.data_dir.name,
        NUM_CPUS=str(args.n_jobs),
        RANDOM_SEED=str(args.seed),
        RUNNING_LOCALLY="0",
    )
    from helpers import dates, slack
    from leaderboard import main as lb

    today = datetime.fromisoformat(args.as_of).replace(hour=12, tzinfo=timezone.utc)
    dates.get_datetime_today = lambda: today
    slack.send_message = lambda message="": print(f"Slack message, not sent: {message}")
    return lb


def load_forecasts(lb) -> pd.DataFrame:
    """Load the forecasts with production's filters, as in `driver` and `make_leaderboard`."""
    entries, _ = lb.download_and_compile_processed_forecast_files(
        bucket=os.environ["PROCESSED_FORECAST_SETS_BUCKET"],
        min_days=50,
        min_num_market_questions=50,
    )
    df = lb.get_model_release_date_info(df=lb.combine_forecasting_rounds(entries))
    return lb.filter_to_tournament_leaderboard_models(df=df)


def run_production_bootstrap(
    lb, df: pd.DataFrame, method: str, args: argparse.Namespace, folder: Path
) -> tuple[dict[str, pd.DataFrame], float]:
    """Run production's bootstrap for one method, saving the replicates in chunks.

    Production seeds replicate i with seed + i, so the chunks give the same replicates as one call.

    Returns:
        The replicates by score (model x replicate) and the runtime in seconds.
    """
    chunks, seconds = [], 0.0
    for start in range(0, args.n_replicates, CHUNK_SIZE):
        stop = min(start + CHUNK_SIZE, args.n_replicates)
        path = folder / f"{method}_{start:04d}-{stop - 1:04d}.parquet"
        seconds_path = path.with_suffix(".seconds.json")
        if not seconds_path.exists():
            os.environ["RANDOM_SEED"] = str(args.seed + start)
            t0 = time.perf_counter()
            dataset, market, overall = lb.generate_simulated_leaderboards(
                df=df,
                primary_scoring_func=lb.two_way_fixed_effects,
                N=stop - start,
                bootstrap_method=method,
            )
            elapsed = time.perf_counter() - t0
            replicates = {"overall": overall, "dataset": dataset, "market": market}
            for r in replicates.values():
                r.columns = [f"{lb.SIM_BOOTSTRAP_COL_PREFIX}_{i}" for i in range(start, stop)]
            pd.concat(replicates, names=["score"]).to_parquet(path)
            seconds_path.write_text(json.dumps(elapsed))
        chunks.append(pd.read_parquet(path))
        seconds += json.loads(seconds_path.read_text())
        left = seconds / stop * (args.n_replicates - stop) / 60
        print(f"{method}: {stop}/{args.n_replicates} replicates, {left:.0f} min left", flush=True)
    os.environ["RANDOM_SEED"] = str(args.seed)
    replicates = pd.concat(chunks, axis=1)
    return {score: replicates.loc[score] for score in SCORES}, seconds


def count_draws(lb, questions: pd.DataFrame, method: str, seed: int) -> np.ndarray:
    """Count how often one replicate draws each question_pk, using production's own draw."""
    group_cols, unit_col = METHODS[method]
    drawn = questions.groupby(group_cols).apply(
        lb._question_level_bootstrap,
        include_groups=False,
        unit_col=unit_col,
        random_state=np.random.RandomState(seed),
    )
    question_pk = drawn["question_pk"].str.rsplit("_sim_id_", n=1).str[0]
    index = pd.Index(questions["question_pk"]).get_indexer(question_pk)
    return np.bincount(index, minlength=len(questions)).astype(np.float32)


def fixed_difficulty_replicates(
    lb, df: pd.DataFrame, method: str, args: argparse.Namespace, refit: dict[str, pd.DataFrame]
) -> dict[str, pd.DataFrame]:
    """Score the same draws as production, with question difficulty held at its full-data estimates.

    With difficulty fixed, a model's score is a weighted mean of its adjusted scores, so the
    replicates need no regression. Market difficulty never depends on the draw, so the market
    replicates must equal production's: this checks the draws and the scoring.
    """
    questions = df[["forecast_due_date", "source", "id", "question_pk"]].drop_duplicates(
        "question_pk", ignore_index=True
    )
    draws = Parallel(n_jobs=args.n_jobs)(
        delayed(count_draws)(lb, questions, method, args.seed + i) for i in range(args.n_replicates)
    )
    draws = np.column_stack(draws)

    models = refit["overall"].index
    first_rows = df.drop_duplicates("model_pk").set_index("model_pk").loc[models]
    is_reference = (first_rows["organization"] == lb.ALWAYS_05_MODEL["organization"]) & (
        first_rows["model"] == lb.ALWAYS_05_MODEL["model"]
    )
    raw = {}
    for question_type in ["dataset", "market"]:
        scored = lb.brier_score(df[lb.get_masks(df)[question_type]].reset_index(drop=True))
        adjusted = lb.two_way_fixed_effects(scored, question_type)["two_way_fixed_effects"]
        cells = (
            models.get_indexer(scored["model_pk"]),
            pd.Index(questions["question_pk"]).get_indexer(scored["question_pk"]),
        )
        shape = (len(models), len(questions))
        total = sparse.csr_matrix((adjusted, cells), shape=shape) @ draws
        n = sparse.csr_matrix((np.ones(len(scored)), cells), shape=shape) @ draws
        with np.errstate(invalid="ignore"):
            raw[question_type] = total / n
    raw["overall"] = (raw["dataset"] + raw["market"]) / 2

    replicates = {}
    for score in SCORES:
        rescaled = raw[score] + 0.25 - raw[score][is_reference.to_numpy()]
        replicates[score] = pd.DataFrame(
            (1 - np.sqrt(rescaled)) * 100, index=models, columns=refit[score].columns
        )
    gap = (replicates["market"] - refit["market"]).abs().max().max()
    if not gap < 1e-6:
        raise ValueError(f"Fixed-difficulty market replicates differ from production's by {gap}.")
    return replicates


def leaderboard_outputs(
    lb, point_estimates: pd.DataFrame, replicates: dict[str, pd.DataFrame]
) -> tuple[pd.DataFrame, dict]:
    """Calculate all the leaderboard outputs that use the replicates, with production's functions.

    Returns:
        One row per model (interval widths, p-values, share of replicates in the top 5%) and the
        parity dates.
    """
    board = point_estimates.copy()
    for score in SCORES:
        board = lb.get_confidence_interval(
            df_leaderboard=board,
            df_simulated_scores=replicates[score],
            question_type=score,
            primary_scoring_func=lb.two_way_fixed_effects,
        )
    parity = lb.get_sota_super_parity_expected_dates(
        df_leaderboard=board,
        df_simulated_scores_dataset=replicates["dataset"],
        df_simulated_scores_market=replicates["market"],
        df_simulated_scores_overall=replicates["overall"],
        leaderboard_type=lb.LeaderboardType.TOURNAMENT,
    )
    for comparison in lb.HUMAN_MODELS:
        board = lb.get_comparison_p_val(
            df_leaderboard=board,
            df_simulated_scores=replicates["overall"],
            comparison=comparison,
        )
    board = lb.get_simulation_performance_metrics(
        df_leaderboard=board, df_simulated_scores=replicates["overall"]
    ).set_index("model_pk")

    prefix = lb.BRIER_INDEX_COL_PREFIX
    outputs = pd.DataFrame(index=board.index)
    for score in SCORES:
        ci = board[f"{prefix}_{score}_ci_upper"] - board[f"{prefix}_{score}_ci_lower"]
        outputs[f"width_{score}"] = ci
    outputs["p_supers"] = board[lb.get_comparison_p_val_col(lb.HUMAN_SUPERFORECASTER)]
    outputs["p_public"] = board[lb.get_comparison_p_val_col(lb.HUMAN_PUBLIC)]
    outputs["pct_top_5"] = board["pct_times_top_5_percentile"]
    return outputs, {q: v[lb.LeaderboardType.TOURNAMENT.value] for q, v in parity.items()}


def width_table(info: pd.DataFrame, new: pd.DataFrame, old: pd.DataFrame) -> pd.DataFrame:
    """Median ratio of interval widths (new / old) across models, by number of rounds."""
    ratio = pd.DataFrame({s: new[f"width_{s}"] / old[f"width_{s}"] for s in SCORES})
    ratio = ratio[~info["baseline"]]
    rounds = info["rounds"].reindex(ratio.index)
    rows = {k: ratio[rounds.between(*limits)] for k, limits in ROUND_BINS.items()}
    rows["All"] = ratio
    return pd.DataFrame({k: {"models": len(r), **r.median()} for k, r in rows.items()}).T


def p_value_crossings(info: pd.DataFrame, new: pd.DataFrame, old: pd.DataFrame) -> pd.DataFrame:
    """List each model whose p-value is below 0.05 under one version only."""
    rows = []
    for col in ["p_supers", "p_public"]:
        crossed = (new[col] < 0.05) != (old[col] < 0.05)
        crossed &= ~info["baseline"]
        found = info.loc[crossed, ["organization", "model", "rounds"]]
        rows.append(found.assign(test=col, old=old.loc[crossed, col], new=new.loc[crossed, col]))
    return pd.concat(rows)


def top_5_table(info: pd.DataFrame, new: pd.DataFrame, old: pd.DataFrame) -> pd.DataFrame:
    """Compare "Pct times top 5%" for each model, largest change first."""
    table = info[["organization", "model", "rounds"]].assign(
        old=old["pct_top_5"], new=new["pct_top_5"], change=new["pct_top_5"] - old["pct_top_5"]
    )[~info["baseline"]]
    return table.sort_values("change", key=abs, ascending=False)


def parity_table(parity: dict[str, dict]) -> pd.DataFrame:
    """Parity date with its 95% interval, by score and version."""

    def text(dates: dict | None) -> str:
        if dates is None:
            return "n/a"
        return f"{dates['intersection']} ({dates['lower']} to {dates['upper']})"

    return pd.DataFrame({v: {s: text(d[s]) for s in SCORES} for v, d in parity.items()})


def fixed_difficulty_table(
    info: pd.DataFrame, outputs: dict[str, pd.DataFrame], parity: dict[str, dict]
) -> pd.DataFrame:
    """Compare fixed with re-estimated difficulty, for each bootstrap method.

    Work plan's pass criterion: each width differs by less than 5% and no p-value crosses 0.05.
    """
    rows = {}
    for method in METHODS:
        refit, fixed = outputs[method], outputs[f"{method}_fixed"]
        row = {}
        for score in ["overall", "dataset"]:
            change = (fixed[f"width_{score}"] / refit[f"width_{score}"] - 1)[~info["baseline"]]
            row[f"{score} width change, median (%)"] = 100 * change.median()
            row[f"{score} width change, largest (%)"] = 100 * change.loc[change.abs().idxmax()]
            row[f"{score} models that change by 5% or more"] = (change.abs() >= 0.05).sum()
        row["p-values that cross 0.05"] = len(p_value_crossings(info, fixed, refit))
        row["top 5%, largest change (points)"] = (
            (fixed["pct_top_5"] - refit["pct_top_5"])[~info["baseline"]].abs().max()
        )
        row["same parity dates"] = parity[method] == parity[f"{method}_fixed"]
        rows[method] = row
    return pd.DataFrame(rows)


def time_replicate_parts(lb, df: pd.DataFrame, method: str, seed: int, n: int = 3) -> dict:
    """Time the parts of a replicate in one process, as the median of n replicates (seconds)."""
    group_cols, unit_col = METHODS[method]
    times = []
    for i in range(n):
        t0 = time.perf_counter()
        drawn = df.groupby(group_cols).apply(
            lb._question_level_bootstrap,
            include_groups=False,
            unit_col=unit_col,
            random_state=np.random.RandomState(seed + i),
        )
        drawn = drawn.reset_index()
        t1 = time.perf_counter()
        lb.score_models(df=drawn, scoring_funcs=[lb.two_way_fixed_effects])
        t2 = time.perf_counter()
        dataset = lb.brier_score(drawn[lb.get_masks(drawn)["dataset"]].reset_index(drop=True))
        t3 = time.perf_counter()
        lb.two_way_fixed_effects(dataset, "dataset")
        times.append((t1 - t0, t2 - t1, time.perf_counter() - t3))
    draw, score, difficulty = np.median(times, axis=0)
    return {
        "draw (s)": draw,
        "score (s)": score,
        "of which dataset difficulty (s)": difficulty,
        "difficulty share of replicate (%)": 100 * difficulty / (draw + score),
    }


def check_config(args: argparse.Namespace, folder: Path) -> None:
    """Save the settings, and stop if the folder has results from different settings or code."""
    git = ["git", "-C", str(REPO)]
    code = "src/leaderboard/main.py"
    config = {
        "n_replicates": args.n_replicates,
        "seed": args.seed,
        "as_of": args.as_of,
        "data_dir": str(args.data_dir),
        "main.py": subprocess.check_output([*git, "hash-object", code], text=True).strip(),
    }
    path = folder / "config.json"
    if path.exists() and json.loads(path.read_text()) != config:
        raise SystemExit(f"{folder} has results from other settings or code. Use a new folder.")
    path.write_text(json.dumps(config, indent=2))


def main() -> None:
    """Run both bootstrap methods, with difficulty re-estimated and fixed, and save the tables."""
    args = parse_args()
    folder = args.results_dir / f"N{args.n_replicates}"
    folder.mkdir(parents=True, exist_ok=True)
    check_config(args, folder)

    lb = load_leaderboard_module(args)
    df = load_forecasts(lb)
    point_estimates, _ = lb.score_models(df=df, scoring_funcs=[lb.two_way_fixed_effects])
    info = point_estimates.set_index("model_pk")
    info["rounds"] = df.groupby("model_pk")["forecast_due_date"].nunique()
    # Always 0, Naive Forecaster, the human groups, etc.
    info["baseline"] = (info["organization"] == lb.constants.BENCHMARK_NAME) & (
        info["model_organization"] == lb.constants.BENCHMARK_NAME
    )

    outputs, parity, runtime = {}, {}, {}
    for method in METHODS:
        refit, seconds = run_production_bootstrap(lb, df, method, args, folder)
        outputs[method], parity[method] = leaderboard_outputs(lb, point_estimates, refit)
        t0 = time.perf_counter()
        fixed = fixed_difficulty_replicates(lb, df, method, args, refit)
        fixed_seconds = time.perf_counter() - t0
        name = f"{method}_fixed"
        outputs[name], parity[name] = leaderboard_outputs(lb, point_estimates, fixed)
        runtime[method] = {
            "total (min)": seconds / 60,
            "per replicate (s)": seconds / args.n_replicates,
            "fixed difficulty, this script (min)": fixed_seconds / 60,
            **time_replicate_parts(lb, df, method, args.seed),
        }

    new, old = outputs[NEW], outputs[OLD]
    tables = {
        "1_width_ratios": width_table(info, new, old),
        "2_p_value_crossings": p_value_crossings(info, new, old),
        "3_top_5": top_5_table(info, new, old),
        "4_parity_dates": parity_table(parity),
        "5_runtime": pd.DataFrame(runtime),
        "6_fixed_difficulty": fixed_difficulty_table(info, outputs, parity),
    }
    for name, table in tables.items():
        table.to_csv(folder / f"{name}.csv")
        print(f"\n{name}\n{table.head(20).round(3).to_string()}")
    models = pd.concat({"leaderboard": info, **outputs}, axis=1)
    models.columns = ["_".join(c) for c in models.columns]
    models.to_csv(folder / "models.csv")
    print(f"\nSaved to {folder}")


if __name__ == "__main__":
    main()
