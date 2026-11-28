"""Compute the tournament and the preliminary leaderboards from the processed forecast sets."""

import dataclasses
import logging
import os
import traceback
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from functools import partial
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from pandas._libs.tslibs.nattype import NaTType
from scipy.stats import norm
from termcolor import colored

from core.benchmark import ForecastLeaderboardSpec, ForecastScoringConfig, LeaderboardSpec
from core.constants import BENCHMARK_NAME, LLM_IDENTITY_COLUMNS
from core.decorator import log_runtime
from core.forecast_variants import ALL_FORECAST_VARIANT_KEYS_WITH_CONTEXT
from core.plugins import DifficultyAdjustment, ScoringRule
from core.protocols import (
    BenchmarkStorage,
    ForecasterIdentities,
    Notifier,
)
from core.types import (
    LeaderboardDocument,
    LeaderboardOutputs,
    ParityDates,
    ProcessedForecastSet,
    QuestionSubset,
    QuestionsWithoutEffectError,
    SourceType,
    UnreadableForecastFileError,
    is_combo,
    is_retired_forecaster,
    make_columns_hashable,
)

from ._org_logos import get_org_logo

logger = logging.getLogger(__name__)


HUMAN_SUPERFORECASTER = {
    "organization": BENCHMARK_NAME,
    "model": "Superforecaster median forecast",
    "model_organization": BENCHMARK_NAME,
}
HUMAN_PUBLIC = {
    "organization": BENCHMARK_NAME,
    "model": "Public median forecast",
    "model_organization": BENCHMARK_NAME,
}

HUMAN_MODELS = [HUMAN_SUPERFORECASTER, HUMAN_PUBLIC]
LEADERBOARD_DECIMAL_PLACES = 1

BRIER_INDEX_COL_PREFIX = "brier_index"

SIM_BOOTSTRAP_COL_PREFIX = "bootstrap"

ALWAYS_05_MODEL = {
    "organization": "ForecastBench",
    "model": "Always 0.5",
}


def human_baselines(names: Collection[str]) -> List[dict]:
    """Return the human baselines a leaderboard compares each forecaster with, in order.

    Args:
        names (Collection[str]): The benchmark's human baselines, by model.

    Raises:
        ValueError: A name is not one of the two human baselines the computation knows.
    """
    by_name = {baseline["model"]: baseline for baseline in HUMAN_MODELS}
    if any(name not in by_name for name in names):
        raise ValueError("Comparison model not handled")
    return [by_name[name] for name in names]


def _running_locally() -> bool:
    """Whether `RUNNING_LOCALLY` is set, read as `adapters.env` reads it."""
    return bool(int(os.environ.get("RUNNING_LOCALLY", False)))


def _random_seed() -> int | None:
    """`RANDOM_SEED`, read as `adapters.env` reads it: for testing only, unset in deployment."""
    value = os.environ.get("RANDOM_SEED")
    return int(value) if value else None


def _num_cpus() -> int:
    """`NUM_CPUS`, read as `adapters.env` reads it: the bootstrap's worker processes."""
    return int(os.environ.get("NUM_CPUS", 1))


@dataclass(frozen=True)
class LeaderboardRun:
    """What one run of a leaderboard reads through, and the values it is computed with.

    Attributes:
        benchmark (str): The benchmark's name.
        storage (BenchmarkStorage): Where the processed forecast files are read.
        notifier (Notifier): Who is told of a file skipped, of a round left out and of parity
            dates not found.
        identities (ForecasterIdentities): Who made each file, and the release dates of the models.
        night (date): The night the leaderboard is computed for, which the rounds' ages count to.
        n_replicates (int): The number of bootstrap replicates.
        market_sources (List[str]): The names of the market sources.
        dataset_sources (List[str]): The names of the dataset sources.
        source_types (Mapping[str, SourceType]): Each source's type by name.
        scoring (ForecastScoringConfig): How the benchmark scores the forecast sets.
    """

    benchmark: str
    storage: BenchmarkStorage
    notifier: Notifier
    identities: ForecasterIdentities
    night: date
    n_replicates: int
    market_sources: List[str]
    dataset_sources: List[str]
    source_types: Mapping[str, SourceType]
    scoring: ForecastScoringConfig


def get_dataset_mask(df: pd.DataFrame, *, dataset_sources: Collection[str]) -> pd.Series:
    """Generate boolean masks for dataset questions.

    Args:
        df (pd.DataFrame): The forecast set.
        dataset_sources (Collection[str]): The names of the dataset sources.

    Returns:
        pd.Series: questions from the dataset sources
    """
    return df["source"].isin(dataset_sources)


def get_market_mask(df: pd.DataFrame, *, market_sources: Collection[str]) -> pd.Series:
    """Generate boolean masks for market questions.

    Args:
        df (pd.DataFrame): The forecast set.
        market_sources (Collection[str]): The names of the market sources.

    Returns:
        pd.Series: all questions from the market sources.
    """
    return df["source"].isin(market_sources)


def get_masks(
    df: pd.DataFrame,
    *,
    market_sources: Collection[str],
    dataset_sources: Collection[str],
) -> Dict[str, pd.Series]:
    """Generate boolean masks for dataset and market filters, including resolution status.

    Args:
        df (pd.DataFrame): The forecast set.
        market_sources (Collection[str]): The names of the market sources.
        dataset_sources (Collection[str]): The names of the dataset sources.

    Returns:
        Dict[str, pd.Series]: Mapping of mask names to boolean Series:
            - "dataset":      questions from the dataset sources that are resolved.
            - "market":       all questions from the market sources.
            - "market_resolved":   market questions that are resolved.
            - "market_unresolved": market questions that are unresolved.
    """
    data_mask = get_dataset_mask(df=df, dataset_sources=dataset_sources)
    market_mask = get_market_mask(df=df, market_sources=market_sources)
    resolved_mask = df["resolved"].astype(bool)
    return {
        "dataset": data_mask & resolved_mask,
        "market": market_mask,
        "market_resolved": market_mask & resolved_mask,
        "market_unresolved": market_mask & ~resolved_mask,
    }


def set_model_pk(df: pd.DataFrame) -> pd.DataFrame:
    """
    Set the model primary key.

    Args:
        df (pd.DataFrame): Forecast set.

    Returns:
        df (pd.DataFrame): Forecast set with `model_pk` field.
    """
    df["model_pk"] = df["organization"] + "_" + df["model_organization"] + "_" + df["model"]
    if not df["forecastbench_llm"].any():
        return df

    for identity_col in ("model_run_key", "forecast_variant_key"):
        if df[identity_col].isna().any():
            raise ValueError(f"Missing {identity_col} for ForecastBench LLM models.")

    df["model_pk"] = (
        df["organization"]
        + "_"
        + df["model_organization"]
        + "_"
        + df["model_run_key"]
        + "_"
        + df["forecast_variant_key"]
    )
    return df


def read_forecast_file(read: Callable[[], dict], notifier: Notifier) -> Optional[dict]:
    """Read one processed forecast file, or tell a person why it cannot be read and skip it.

    Args:
        read (Callable[[], dict]): Reads the file.
        notifier (Notifier): Who is told of a file that cannot be read.

    Returns:
        Optional[dict]: The file's fields with its forecasts as `df`, or None.
    """
    try:
        return read()
    except UnreadableForecastFileError as error:
        notifier.warn(f"*FORECAST FILE SKIPPED*\n{error}")
        return None


def single_question_forecasts(df: pd.DataFrame) -> pd.DataFrame:
    """Return a forecast set's forecasts on single questions, its combination questions dropped.

    Args:
        df (pd.DataFrame): Forecast set, as read from its processed file.
    """
    df = make_columns_hashable(df)
    return df[~df["id"].apply(is_combo)]


def get_df_info(
    df: pd.DataFrame,
    org_and_model: Dict[str, str],
    forecast_due_date: str,
    *,
    notifier: Notifier,
    market_sources: Collection[str],
    dataset_sources: Collection[str],
    comparison_models: Collection[str],
) -> pd.DataFrame:
    """Preprocess a forecast set DataFrame for a given model and due date.

    Args:
        df (pd.DataFrame): Forecast set on single questions, as `single_question_forecasts` gives.
        org_and_model (Dict[str, str]): Normalized organization/model identity associated with the
            forecast set.
        forecast_due_date (str): Forecast due date in 'YYYY-MM-DD' format.
        notifier (Notifier): Who is told of a ForecastBench model that is not classified.
        market_sources (Collection[str]): The names of the market sources.
        dataset_sources (Collection[str]): The names of the dataset sources.
        comparison_models (Collection[str]): The models that make a ForecastBench file a
            comparison model: the benchmark's comparison forecasters and human baselines.

    Returns:
        pd.DataFrame: The forecasts on the resolved questions, ready for scoring.
    """
    # Drop market unresolved questions. A copy, since the caller keeps the forecast set.
    masks = get_masks(df, market_sources=market_sources, dataset_sources=dataset_sources)
    df = df[masks["dataset"] | masks["market_resolved"]].copy()

    # Set formats of columns and add columns useful for processing
    df["resolution_date"] = pd.to_datetime(df["resolution_date"]).dt.date
    df["forecast_due_date"] = pd.to_datetime(forecast_due_date).date()
    df["horizon"] = (df["resolution_date"] - df["forecast_due_date"]).apply(
        lambda delta: delta.days
    )

    # Set primary key
    df["question_pk"] = ""
    masks = get_masks(df, market_sources=market_sources, dataset_sources=dataset_sources)
    df.loc[masks["dataset"], "question_pk"] = (
        df["forecast_due_date"].astype(str)
        + "_"
        + df["source"].astype(str)
        + "_"
        + df["id"].astype(str)
        + "_"
        + df["horizon"].astype(str)
    )

    df.loc[masks["market_resolved"], "question_pk"] = (
        df["forecast_due_date"].astype(str)
        + "_"
        + df["source"].astype(str)
        + "_"
        + df["id"].astype(str)
    )
    if not df[df["question_pk"] == ""].empty:
        raise ValueError(f"Error assigning `question_pk` {org_and_model}.")

    # Set team info. ForecastBench LLM identities were already normalized in
    # `ForecasterIdentities.read_identity`
    for col, value in org_and_model.items():
        df[col] = value

    # Set info about the model
    df["external_submission"] = df["organization"] != BENCHMARK_NAME
    df["forecastbench_llm"] = (df["organization"] == BENCHMARK_NAME) & (
        df["model_organization"] != BENCHMARK_NAME
    )
    df["forecastbench_comparison_model"] = df["model"].isin(comparison_models)
    forecast_variant_key = df.get("forecast_variant_key", pd.Series(pd.NA, index=df.index))
    tournament_forecast_variant = forecast_variant_key.isin(ALL_FORECAST_VARIANT_KEYS_WITH_CONTEXT)
    df["tournament_model"] = (
        df["external_submission"]
        | df["forecastbench_comparison_model"]
        | (df["forecastbench_llm"] & tournament_forecast_variant)
    )
    if not df["tournament_model"].all():
        unclassified_models = "\n".join(sorted(df.loc[~df["tournament_model"], "model"].unique()))
        message = (
            f"{BENCHMARK_NAME} model is not classified as an external submission, "
            "comparison model, or ForecastBench LLM with context:\n"
            f"{unclassified_models}"
        )
        notifier.warn(message)
        raise ValueError(message)
    df = set_model_pk(df)

    return df.sort_values(by=["forecast_due_date", "source", "id"], ignore_index=True)


def question_fixed_effects_table(
    question_fixed_effects: Dict[str, pd.DataFrame],
    leaderboard: str,
    market_sources: Collection[str],
) -> pd.DataFrame:
    """Return the question fixed effects of a leaderboard as the table the public release holds.

    Args:
        question_fixed_effects (Dict[str, pd.DataFrame]): A mapping from label
            (e.g., "dataset", "market") to a DataFrame containing question-level
            fixed effects.
        leaderboard (str): The leaderboard these fixed effects belong to.
        market_sources (Collection[str]): The names of the market sources.

    Returns:
        pd.DataFrame: One row per question, its market questions without a horizon.
    """
    logger.info(colored("Writing question fixed effects.", "yellow"))

    dfs = []
    for source_type, df_qfe in question_fixed_effects.items():
        df_qfe = df_qfe.copy()
        if source_type not in {"dataset", "market"}:
            raise ValueError(f"Unexpected source type for question fixed effects: {source_type}")
        df_qfe["leaderboard_type"] = leaderboard
        dfs.append(df_qfe)

    df = pd.concat(dfs, ignore_index=True)
    df.loc[get_market_mask(df, market_sources=market_sources), "horizon"] = None
    df["forecast_due_date"] = df["forecast_due_date"].astype(str)
    return df[
        [
            "forecast_due_date",
            "source",
            "id",
            "horizon",
            "leaderboard_type",
            "question_fixed_effect",
        ]
    ]


# The field of each human baseline's p-value in a leaderboard row.
P_VALUE_FIELDS = {
    HUMAN_SUPERFORECASTER["model"]: "p_value_supers_beat_forecaster",
    HUMAN_PUBLIC["model"]: "p_value_forecaster_beats_public",
}
# The label of each question subset's columns in the leaderboard table, and of its count.
SUBSET_LABELS = {
    "dataset": ("Dataset", "N dataset"),
    "market": ("Market", "N market"),
    "overall": ("Overall", "N"),
}


def leaderboard_rows(
    df: pd.DataFrame, subsets: List[str], run: LeaderboardRun, spec: LeaderboardSpec
) -> List[Dict[str, Any]]:
    """Return one row per forecaster, in the order the leaderboard shows them, the numbers whole.

    The rank and the order are those of the spec's ranking column: its score as shown, a Brier
    index to one decimal, then its count, both descending, so forecasters with the same shown
    score share a rank, the larger sample first. A human baseline's row has no p-value of its
    comparison with itself. A leaderboard of every question also holds the adjusted Brier scores
    and the release dates of the models.

    Args:
        df (pd.DataFrame): The scored leaderboard, one row per forecaster.
        subsets (List[str]): The question subsets the leaderboard shows, its own last.
        run (LeaderboardRun): The run.
        spec (LeaderboardSpec): The leaderboard, whose ranking column holds a score and a count.

    Raises:
        TypeError: A forecaster has no score of the ranking column, or no interval of a subset.
    """
    (ranking,) = [column for column in spec.columns if column.key == spec.ranking_column]
    score_col, n_col = ranking.fields

    # Rank and order by the displayed score, as rounded for display; break ties by larger sample.
    shown = df.fillna("")
    numeric_cols = shown.select_dtypes(include="number").columns
    brier_index_cols = [c for c in numeric_cols if c.startswith(BRIER_INDEX_COL_PREFIX)]
    other_numeric_cols = [c for c in numeric_cols if c not in brier_index_cols]
    shown[brier_index_cols] = shown[brier_index_cols].round(LEADERBOARD_DECIMAL_PLACES)
    shown[other_numeric_cols] = shown[other_numeric_cols].round(3)
    shown["Rank"] = shown[score_col].rank(ascending=False, method="min")
    for col in [*(f"n_{s}" for s in ("market", "dataset", "overall") if s in subsets), "Rank"]:
        shown[col] = shown[col].astype(int)
    # An interval no bootstrap replicate gave is blank, and rounding it for the table raises, so
    # such a leaderboard stops here, before anything is written.
    for subset in subsets:
        for bound in ("lower", "upper"):
            shown[f"{BRIER_INDEX_COL_PREFIX}_{subset}_ci_{bound}"].round(LEADERBOARD_DECIMAL_PLACES)
    order = shown.sort_values(by=[score_col, n_col], ascending=[False, False]).index
    own_subset = subsets[-1]

    own_rows = {}
    for comparison in human_baselines(run.scoring.human_baselines):
        own_rows[comparison["model"]] = get_comparison_model_index(df=df, comparison=comparison)

    def number(value: Any) -> Optional[float]:
        return None if pd.isna(value) else float(value)

    adjusted = run.scoring.difficulty_adjustment.__name__
    rows = []
    for index, record in zip(order, df.loc[order].to_dict(orient="records")):
        # For website communication purposes, "freeze values" is "crowd forecast".
        model = record["model"]
        if record["organization"] == BENCHMARK_NAME:
            model = model.replace("freeze values", "crowd forecast")
        row: Dict[str, Any] = {
            "rank": int(shown.loc[index, "Rank"]),
            "organization": record["organization"],
            "team_logo": get_org_logo(record["organization"]),
            "model_organization": record["model_organization"],
            "model_organization_logo": get_org_logo(record["model_organization"]),
            "model": model,
        }
        for subset in subsets:
            key = f"{BRIER_INDEX_COL_PREFIX}_{subset}"
            row[key] = number(record[key])
            row[f"n_{subset}"] = int(record[f"n_{subset}"])
            row[f"{key}_ci_lower"] = number(record[f"{key}_ci_lower"])
            row[f"{key}_ci_upper"] = number(record[f"{key}_ci_upper"])
        for name, own_row in own_rows.items():
            p_value = record[get_comparison_p_val_col({"model": name})]
            row[P_VALUE_FIELDS[name]] = None if index == own_row else number(p_value)
        row["pct_times_best_performer"] = number(record["pct_times_best_performer"])
        row["pct_times_top_5_percentile"] = number(record["pct_times_top_5_percentile"])
        row[f"peer_score_{own_subset}"] = number(record[f"peer_score_{own_subset}"])
        if "overall" in subsets:
            for subset in subsets:
                row[f"adjusted_brier_{subset}"] = number(record[f"{adjusted}_{subset}"])
            release_date = record["model_release_date"]
            row["model_release_date"] = None if pd.isna(release_date) else release_date.isoformat()
        rows.append(row)
    return rows


def leaderboard_table(document: LeaderboardDocument) -> pd.DataFrame:
    """Return a leaderboard as the table of its CSV, each number rounded as the table shows it.

    The Brier index and its interval are shown to one decimal, the other numbers to three. A
    p-value is shown as "<0.001", "<0.01" or to two decimals, and read as "Yes" below 0.01,
    "Likely" below 0.1 and "No" otherwise; a human baseline's own row has a dash.

    Args:
        document (LeaderboardDocument): The leaderboard.
    """
    rows = pd.DataFrame(document.rows)
    table = pd.DataFrame(
        {
            "Rank": rows["rank"],
            "Team": rows["organization"],
            "Model Organization": rows["model_organization"],
            "Model": rows["model"],
        }
    )
    subsets = [s for s in SUBSET_LABELS if f"{BRIER_INDEX_COL_PREFIX}_{s}" in rows.columns]
    for subset in subsets:
        key = f"{BRIER_INDEX_COL_PREFIX}_{subset}"
        label, count = SUBSET_LABELS[subset]
        table[label] = rows[key].round(LEADERBOARD_DECIMAL_PLACES)
        table[count] = rows[f"n_{subset}"]
        lower = rows[f"{key}_ci_lower"].round(LEADERBOARD_DECIMAL_PLACES).astype(str)
        upper = rows[f"{key}_ci_upper"].round(LEADERBOARD_DECIMAL_PLACES).astype(str)
        table[f"{label} 95% CI"] = "[" + lower + ", " + upper + "]"
    for field, label in (
        ("p_value_supers_beat_forecaster", "Supers > Forecaster?"),
        ("p_value_forecaster_beats_public", "Forecaster > Public?"),
    ):
        p_values = rows[field].round(3)
        table[label] = p_values.apply(
            lambda p: "—" if pd.isna(p) else "Yes" if p < 0.01 else "Likely" if p < 0.1 else "No"
        )
        table[f"p-val {label}"] = p_values.apply(
            lambda p: (
                "—"
                if pd.isna(p)
                else "<0.001"
                if p < 0.001
                else "<0.01"
                if p < 0.01
                else f"{p:.2f}"
            )
        )
    table["Pct times № 1"] = rows["pct_times_best_performer"].round(3)
    table["Pct times top 5%"] = rows["pct_times_top_5_percentile"].round(3)
    table["Peer"] = rows[f"peer_score_{subsets[-1]}"].round(3)
    for subset in subsets:
        if f"adjusted_brier_{subset}" in rows.columns:
            label, _count = SUBSET_LABELS[subset]
            table[f"Brier {label}"] = rows[f"adjusted_brier_{subset}"].round(3)
    return table


def leaderboard_csv(document: LeaderboardDocument) -> str:
    """Return a leaderboard as the CSV the datasets repository publishes.

    Args:
        document (LeaderboardDocument): The leaderboard.
    """
    return leaderboard_table(document).to_csv(index=False)


def scoring_arguments(run: LeaderboardRun) -> dict:
    """Return the run's scoring rules, adjustment and source names, as `score_models` takes them."""
    return {
        "scoring_rules": run.scoring.scoring_rules,
        "difficulty_adjustment": run.scoring.difficulty_adjustment,
        "market_sources": run.market_sources,
        "dataset_sources": run.dataset_sources,
    }


def combine_forecasting_rounds(leaderboard: List[pd.DataFrame]) -> pd.DataFrame:
    """Combine all processed forecast DataFrames into a single DataFrame.

    Args:
        leaderboard (List[pd.DataFrame]): List of DataFrames, each containing processed
            forecasts for one model and forecast due date.

    Returns:
        pd.DataFrame: Concatenated DataFrame of all forecasts.
    """
    forecasts = [entry.copy() for entry in leaderboard]
    df = pd.concat(forecasts).reset_index(drop=True)

    # Add column for date of first submission
    df["first_forecast_due_date"] = df.groupby(["model_pk"])["forecast_due_date"].transform("min")
    return df


def filter_to_tournament_leaderboard_models(df: pd.DataFrame) -> pd.DataFrame:
    """Filter to models used for the tournament leaderboard.

    Keeps rows preclassified as tournament models.

    Args:
        df (pd.DataFrame): Leaderboard or forecast data.

    Returns:
        pd.DataFrame: Filtered dataframe.
    """
    df = df.copy()
    return df[df["tournament_model"]].reset_index(drop=True)


def peer_score(df: pd.DataFrame) -> pd.DataFrame:
    """Compute peer scores by comparing each forecast's Brier score to the question's average.

    Args:
        df (pd.DataFrame): Combined forecast set.

    Returns:
        pd.DataFrame: pd.DataFrame: A new DataFrame with an added 'peer_score' column.
    """
    df = df.copy()
    orig_cols = df.columns.tolist()

    # For each question, calculate average Brier score
    df["question_avg_brier"] = df.groupby("question_pk")["brier_score"].transform("mean")

    # Calculate peer score (positive is better than average)
    df["peer_score"] = df["question_avg_brier"] - df["brier_score"]
    return df[orig_cols + ["peer_score"]]


def scored_forecasts(
    df: pd.DataFrame,
    source_type: SourceType,
    *,
    scoring_rules: List[ScoringRule],
    market_sources: Collection[str],
    dataset_sources: Collection[str],
) -> pd.DataFrame:
    """Return the forecasts on questions of a source type, each scored by every rule.

    Args:
        df (pd.DataFrame): Combined forecast set.
        source_type (SourceType): `DATASET` or `MARKET`.
        scoring_rules (List[ScoringRule]): The benchmark's scoring rules.
        market_sources (Collection[str]): The names of the market sources.
        dataset_sources (Collection[str]): The names of the dataset sources.
    """
    masks = get_masks(df, market_sources=market_sources, dataset_sources=dataset_sources)
    df_st = df[masks[source_type.name.lower()]].reset_index(drop=True)
    for rule in scoring_rules:
        df_st = rule(df_st)
    return df_st


def score_models(
    df: pd.DataFrame,
    scoring_funcs: List[Callable[..., pd.DataFrame]],
    *,
    scoring_rules: List[ScoringRule],
    difficulty_adjustment: Optional[DifficultyAdjustment],
    market_sources: Collection[str],
    dataset_sources: Collection[str],
) -> Tuple[pd.DataFrame, Dict[str, pd.DataFrame]]:
    """Score models using the scoring functions in `scoring_funcs`.

    Each source type's forecasts are scored by each of `scoring_rules`, then by each of
    `scoring_funcs`, of which the one that is `difficulty_adjustment` is called with the source
    type.

    Args:
        df (pd.DataFrame): Combined forecast set.
        scoring_funcs (List[Callable[..., pd.DataFrame]]): List of scoring functions.
        scoring_rules (List[ScoringRule]): The benchmark's scoring rules.
        difficulty_adjustment (Optional[DifficultyAdjustment]): The benchmark's adjustment.
        market_sources (Collection[str]): The names of the market sources.
        dataset_sources (Collection[str]): The names of the dataset sources.

    Returns:
        Tuple[pd.DataFrame, Dict[str, pd.Series]]:
            - df_leaderboard: Leaderboard with
                - For each scoring function: '{func_name}_dataset', '{func_name}_market', and
                  '{func_name}_overall'
                - Count columns for dataset, market, and all questions
                - The 'organization', 'model', 'model_pk' associated with a forecast set
            - question_fixed_effects: Dict with optional entries
              {'dataset': Series, 'market': Series} containing per-question fixed effects when
              `save_question_fe=True`; otherwise {}.
    """
    df = df.copy()

    if len(scoring_funcs) == 0:
        raise ValueError("Must provide at least one scoring function.")

    if not all([callable(f) for f in scoring_funcs]):
        raise ValueError("`scoring_funcs` must contain callable scoring functions.")

    # This can be any of the above, just choose the first as we require at least one scoring
    # function in the list.
    col_to_count_to_calculate_n = scoring_funcs[0].__name__

    forecastbench_llm_identity_cols = [col for col in LLM_IDENTITY_COLUMNS if col in df.columns]
    leaderboard_model_type_cols = [
        col
        for col in (
            "external_submission",
            "forecastbench_llm",
            "forecastbench_comparison_model",
        )
        if col in df.columns
    ]
    leaderboard_identity_cols = [
        "organization",
        "model_organization",
        "model",
        "model_pk",
        *leaderboard_model_type_cols,
        *forecastbench_llm_identity_cols,
    ]
    leaderboard_merge_cols = [
        *leaderboard_identity_cols,
        "first_forecast_due_date",
    ]

    results = []
    question_fixed_effects = {}
    for source_type in [SourceType.DATASET, SourceType.MARKET]:
        source_type_name = source_type.name.lower()
        df_st = scored_forecasts(
            df,
            source_type,
            scoring_rules=scoring_rules,
            market_sources=market_sources,
            dataset_sources=dataset_sources,
        )
        for func in scoring_funcs:
            name = func.__name__
            if func is difficulty_adjustment:
                df_st = func(df_st, source_type).rename(
                    columns={name: f"{name}_{source_type_name}"}
                )
            else:
                df_st = func(df_st).rename(columns={name: f"{name}_{source_type_name}"})

        if difficulty_adjustment in scoring_funcs:
            question_fixed_effects[source_type_name] = df_st[
                [
                    "forecast_due_date",
                    "source",
                    "id",
                    "horizon",
                    "question_fixed_effect",
                ]
            ].drop_duplicates(ignore_index=True)
            df_st = df_st.drop(columns="question_fixed_effect")

        # Calculate the mean score for each model identity while preserving display and
        # ForecastBench LLM identity columns on the leaderboard row. Non-LLM reference models have
        # null LLM identity fields, so keep null grouping keys instead of dropping those rows.
        source_type_result = (
            df_st.groupby(
                leaderboard_identity_cols,
                dropna=False,
            )
            .agg(
                **{
                    f"{func.__name__}_{source_type_name}": (
                        f"{func.__name__}_{source_type_name}",
                        "mean",
                    )
                    for func in scoring_funcs
                },
                **{
                    f"n_{source_type_name}": (
                        f"{col_to_count_to_calculate_n}_{source_type_name}",
                        "count",
                    )
                },
                first_forecast_due_date=("first_forecast_due_date", "min"),
            )
            .reset_index()
        )
        results.append(source_type_result)

    assert len(results) == 2, "Results should only have 2 entries."
    df_leaderboard = pd.merge(
        results[0],
        results[1],
        on=leaderboard_merge_cols,
        how="outer",
    )

    for func in scoring_funcs:
        name = func.__name__
        df_leaderboard[f"{name}_overall"] = (
            df_leaderboard[f"{name}_dataset"] + df_leaderboard[f"{name}_market"]
        ) / 2

    df_leaderboard["n_overall"] = df_leaderboard["n_dataset"] + df_leaderboard["n_market"]

    if difficulty_adjustment in scoring_funcs:
        df_leaderboard = rescale_difficulty_adjusted_brier(
            df_leaderboard=df_leaderboard,
            primary_scoring_func=difficulty_adjustment,
        )
        df_leaderboard = apply_brier_index_transform(
            df_leaderboard=df_leaderboard,
            primary_scoring_func=difficulty_adjustment,
        )
    return df_leaderboard, question_fixed_effects


def _question_level_bootstrap(
    df: pd.DataFrame, random_state: int | np.random.RandomState | None = None
) -> pd.DataFrame:
    """Resample question_pks with replacement for one bootstrap replicate of a group.

    Args:
        df (pd.DataFrame): Rows for one ``(forecast_due_date, source)`` group.
        random_state: Seed / ``RandomState`` for reproducible resampling. ``None`` (the default)
            draws from fresh entropy, matching the historical non-deterministic behavior.

    Returns:
        pd.DataFrame: Rows for the resampled questions, with ``question_pk`` made unique per draw.
    """
    questions = df["question_pk"].drop_duplicates()
    questions_bs = questions.sample(frac=1, replace=True, random_state=random_state)
    sample = questions_bs.to_frame(name="question_pk")
    sample["draw"] = sample.groupby("question_pk").cumcount()
    retval = pd.merge(sample, df, on="question_pk", how="left")
    # `question_pk` must be overwritten with a unique id in case it was sampled more than once.
    # This ensures that `two_way_fixed_effects()` treats each drawn question separately (instead
    # of treating multiple draws as one question).
    retval["question_pk"] = (
        retval["question_pk"].astype(str) + "_sim_id_" + retval["draw"].astype(str)
    )
    return retval.drop(columns=["draw"])


@log_runtime
def generate_simulated_leaderboards(
    df: pd.DataFrame,
    primary_scoring_func: DifficultyAdjustment,
    N: int,
    *,
    scoring_rules: List[ScoringRule],
    market_sources: Collection[str],
    dataset_sources: Collection[str],
) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Generate simulated leaderboards by bootstrap sampling.

    `NUM_CPUS` worker processes compute the replicates, and `RANDOM_SEED`, for testing only, seeds
    them.

    Args:
        df (pd.DataFrame): Combined forecast set to sample from.
        primary_scoring_func (DifficultyAdjustment): The difficulty adjustment, which computes
                     the primary overall score.
        N (int): Number of bootstrap replicates to generate.
        scoring_rules (List[ScoringRule]): The benchmark's scoring rules.
        market_sources (Collection[str]): The names of the market sources.
        dataset_sources (Collection[str]): The names of the dataset sources.

    Returns:
        pd.DataFrame: Simulated scores with each column representing a replicate.
    """
    logger.info(colored(f"Generate {N} simulated leaderboards", "red"))
    if not callable(primary_scoring_func):
        raise ValueError("The primary scoring function must be callable.")

    df = df.copy()

    # For testing/reproducibility only: when `RANDOM_SEED` is set, replicate ``i`` uses
    # ``seed + i`` so each loky child process is deterministic independent of process RNG state.
    # It is unset in deployment, which preserves the historical non-deterministic behaviour.
    seed = _random_seed()

    def bootstrap_and_score(idx):
        logger.info(f"[replicate {idx + 1}/{N}] starting...")
        random_state = None if seed is None else np.random.RandomState(seed + idx)
        df_bs = (
            df.groupby(["forecast_due_date", "source"])
            .apply(_question_level_bootstrap, include_groups=False, random_state=random_state)
            .reset_index()
        )
        try:
            df_simulated_leaderboard, _ = score_models(
                df=df_bs,
                scoring_funcs=[primary_scoring_func],
                scoring_rules=scoring_rules,
                difficulty_adjustment=primary_scoring_func,
                market_sources=market_sources,
                dataset_sources=dataset_sources,
            )
        except Exception as e:
            traceback.print_exc()
            raise e

        df_scores = df_simulated_leaderboard.set_index("model_pk")
        return (
            df_scores[f"{BRIER_INDEX_COL_PREFIX}_dataset"].rename(
                f"{SIM_BOOTSTRAP_COL_PREFIX}_{idx}"
            ),
            df_scores[f"{BRIER_INDEX_COL_PREFIX}_market"].rename(
                f"{SIM_BOOTSTRAP_COL_PREFIX}_{idx}"
            ),
            df_scores[f"{BRIER_INDEX_COL_PREFIX}_overall"].rename(
                f"{SIM_BOOTSTRAP_COL_PREFIX}_{idx}"
            ),
        )

    n_jobs = _num_cpus()
    logger.info(f"Simulating using {n_jobs} CPU(s).")
    results = Parallel(
        n_jobs=n_jobs,
        backend="loky",
        verbose=0,
        batch_size="auto",
    )(delayed(bootstrap_and_score)(i) for i in range(N))

    df_simulated_scores_dataset = pd.concat([r[0] for r in results], axis=1)
    df_simulated_scores_market = pd.concat([r[1] for r in results], axis=1)
    df_simulated_scores_overall = pd.concat([r[2] for r in results], axis=1)
    logger.info("Done creating df_simulated_scores!")

    assert (
        df_simulated_scores_dataset.shape[1] == df_simulated_scores_market.shape[1]
        and df_simulated_scores_overall.shape[1] == df_simulated_scores_market.shape[1]
    ), "Assertion failed: Check simulation in `generate_simulated_leaderboards`."
    logger.info(f"Simulated {df_simulated_scores_overall.shape[1]} / {N}.")
    return df_simulated_scores_dataset, df_simulated_scores_market, df_simulated_scores_overall


def get_confidence_interval(
    df_leaderboard: pd.DataFrame,
    df_simulated_scores: pd.DataFrame,
    source_type: str,
    primary_scoring_func: DifficultyAdjustment | None,
    method: str = "percentile",
    show_histograms: bool = False,
) -> pd.DataFrame:
    """Calculate confidence intervals for leaderboard scores.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard.
        df_simulated_scores (pd.DataFrame): Bootstrapped replicates of overall scores.
        source_type (str): one of "dataset", "market", or "overall" (the two together)
        primary_scoring_func (DifficultyAdjustment | None): Function to compute the
                     primary overall score.
        method (str): CI calculation method, either 'percentile' or 'bca'.
        show_histograms (bool): Whether to display simulated score histograms.

    Returns:
        pd.DataFrame: Leaderboard with added lower and upper CI columns.
    """
    logger.info(colored("Calculating CIs", "red"))
    if source_type not in ["dataset", "market", "overall"]:
        raise ValueError(f"source type {source_type} not valid.")

    if _running_locally() and show_histograms:
        models: list[str] = [
            # list model_pk's to plot
        ]
        if models:
            import plotly.graph_objects as go

            fig = go.Figure()
            for model in models:
                fig.add_trace(
                    go.Histogram(
                        x=df_simulated_scores.loc[model].values, name=str(model), opacity=0.7
                    )
                )
            fig.update_layout(
                barmode="overlay",
                title="Simulated Score Distributions",
                xaxis_title="Score",
                yaxis_title="Count",
            )
            fig.show()

    alpha = 0.05
    lower_alpha = alpha / 2
    upper_alpha = 1 - lower_alpha
    method = method.lower()
    if method == "bca":
        # BCa notation from page 190 of https://hastie.su.domains/CASI/index.html
        theta_hat = df_leaderboard[f"{BRIER_INDEX_COL_PREFIX}_{source_type}"].values
        bs = df_simulated_scores.reindex(df_leaderboard["model_pk"]).values
        p0 = np.mean(bs < theta_hat[:, None], axis=1)
        z0 = norm.ppf(p0)
        z_alpha = norm.ppf([lower_alpha, upper_alpha])
        alphas = norm.cdf(2 * z0[:, None] + z_alpha)
        lower = pd.Series(
            [np.percentile(bs[i], alphas[i, 0] * 100) for i in range(bs.shape[0])],
            index=df_simulated_scores.index,
        )
        upper = pd.Series(
            [np.percentile(bs[i], alphas[i, 1] * 100) for i in range(bs.shape[0])],
            index=df_simulated_scores.index,
        )
    elif method == "percentile":
        lower = df_simulated_scores.quantile(lower_alpha, axis=1)
        upper = df_simulated_scores.quantile(upper_alpha, axis=1)
    else:
        raise ValueError(f"Value passed for method ({method}) is not valid.")

    col_prefix = f"{BRIER_INDEX_COL_PREFIX}_{source_type}"
    df_leaderboard[f"{col_prefix}_ci_lower"] = df_leaderboard["model_pk"].map(lower).values
    df_leaderboard[f"{col_prefix}_ci_upper"] = df_leaderboard["model_pk"].map(upper).values
    return df_leaderboard


def get_comparison_p_val_col(comparison: dict) -> str:
    """Return the column name returned by `get_comparison_p_val()`.

    Args:
        comparison (dict): A dictionary containing model comparison details

    Returns:
        str: The column name
    """
    return f"p_value_one_sided_{comparison['model']}"


def get_comparison_model_index(df: pd.DataFrame, comparison: dict) -> int:
    """
    Return the index of a row in a DataFrame matching comparison.

    Args:
        df (pandas.DataFrame): DataFrame containing model data with 'model', 'organization', and
            'model_organization' columns.
        comparison (dict): Dictionary with 'model', 'organization', and 'model_organization' keys
            specifying the model to find.

    Returns:
        int: The index of the matching row in the DataFrame.
    """
    comparison_mask = (
        (df["model"] == comparison["model"])
        & (df["organization"] == comparison["organization"])
        & (df["model_organization"] == comparison["model_organization"])
    )
    idx = df.index[comparison_mask]
    if len(idx) != 1:
        raise ValueError(f"Error with provided comparison model: {comparison}.")
    return idx[0]


def get_comparison_p_val(
    df_leaderboard: pd.DataFrame,
    df_simulated_scores: pd.DataFrame,
    comparison: dict,
    source_type: str = "overall",
    is_centered: bool = False,
) -> pd.DataFrame:
    """Compute one-sided p-values comparing each model to the human comparison groups.

    NB: This function only works for scoring methods where higher scores are
        better. Adjust if testing for scoring methods where lower is better.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard.
        df_simulated_scores (pd.DataFrame): Bootstrapped replicates of overall scores.
        comparison (dict): dict showing model to use for comparison.
        source_type (str): one of "dataset", "market", or "overall" (the two together).
        is_centered (bool): Center p-value calculation on observed score differences.

    Returns:
        pd.DataFrame: Leaderboard with updated p_value column.
    """
    if not comparison:
        raise ValueError("Must provide comparison")
    logger.info(colored(f"Comparing to {comparison['model']}", "red"))

    score_col = f"{BRIER_INDEX_COL_PREFIX}_{source_type}"
    if score_col not in df_leaderboard.columns:
        raise ValueError(f"Metric {score_col} not found in leaderboard DataFrame.")

    out_col = get_comparison_p_val_col(comparison)
    comparison_idx = get_comparison_model_index(df=df_leaderboard, comparison=comparison)
    comparison_model_pk = df_leaderboard.loc[comparison_idx, "model_pk"]
    comparison_mean_score = df_leaderboard.loc[comparison_idx, score_col]

    sim_comparison_scores = df_simulated_scores.loc[comparison_model_pk]

    p_value_one_sided: dict[Any, Any] | pd.Series
    if is_centered:
        observed_diffs = comparison_mean_score - df_leaderboard[score_col]
        observed_diff_dict = dict(zip(df_leaderboard["model_pk"], observed_diffs))
        p_value_one_sided = {
            model_pk: np.mean(
                (
                    (sim_comparison_scores.values - sim_comp_scores.values)
                    - observed_diff_dict[model_pk]
                )
                >= observed_diff_dict[model_pk]
            )
            for model_pk, sim_comp_scores in df_simulated_scores.iterrows()
        }
    else:
        comparison_df = df_simulated_scores.ge(sim_comparison_scores, axis=1)
        p_value_one_sided = comparison_df.mean(axis=1)

    df_leaderboard[out_col] = df_leaderboard["model_pk"].map(p_value_one_sided)
    df_leaderboard.loc[comparison_idx, out_col] = -1

    if comparison == HUMAN_PUBLIC:
        # Switch directions for the one-sided test for the general public as LLMs have already
        # surpassed them.
        df_leaderboard[out_col] = 1 - df_leaderboard[out_col]

    return df_leaderboard


def get_simulation_performance_metrics(
    df_leaderboard: pd.DataFrame,
    df_simulated_scores: pd.DataFrame,
) -> pd.DataFrame:
    """Calculate model metrics in the simulation data.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard.
        df_simulated_scores (pd.DataFrame): Bootstrapped replicates.

    Returns:
        pd.DataFrame: Leaderboard with two new columns:
            - pct_times_best_performer: percent of simulations each model was best.
            - pct_times_top_5_percentile: percent of simulations each model was in top 5th percentile.
    """
    metrics = {
        "pct_times_best_performer": lambda df: df.idxmax(axis=0).value_counts(),
        "pct_times_top_5_percentile": lambda df: df.ge(df.quantile(0.95, axis=0)).sum(axis=1),
    }

    for col, func in metrics.items():
        counts = func(df_simulated_scores)
        pct = counts / df_simulated_scores.columns.size * 100
        df_leaderboard[col] = df_leaderboard["model_pk"].map(pct).fillna(0)

    return df_leaderboard


def rescale_difficulty_adjusted_brier(
    df_leaderboard: pd.DataFrame,
    primary_scoring_func: DifficultyAdjustment,
) -> pd.DataFrame:
    """Rescale scores such that Always 0.5 has an average score of 0.25.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard.
        primary_scoring_func (DifficultyAdjustment):
            Function used to compute the primary overall score.

    Returns:
        pd.DataFrame: Leaderboard with updated scores.
    """
    columns_to_rescale = [
        f"{primary_scoring_func.__name__}_dataset",
        f"{primary_scoring_func.__name__}_market",
        f"{primary_scoring_func.__name__}_overall",
    ]

    for col in columns_to_rescale:
        always_0p5_score = df_leaderboard.loc[
            (df_leaderboard["organization"] == ALWAYS_05_MODEL["organization"])
            & (df_leaderboard["model"] == ALWAYS_05_MODEL["model"]),
            col,
        ].iloc[0]
        df_leaderboard[col] += 0.25 - always_0p5_score

    return df_leaderboard


def apply_brier_index_transform(
    df_leaderboard: pd.DataFrame,
    primary_scoring_func: DifficultyAdjustment,
) -> pd.DataFrame:
    """Transform rescaled difficulty-adjusted Brier scores to the Brier Index scale.

    Brier Index = (1 - sqrt(rescaled_score)) * 100

    The scale is 0-100 where 100 = perfect, 50 = always predicting 50%, 0 = maximally wrong.
    Higher is better. The original difficulty-adjusted Brier columns are preserved.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard with rescaled scores.
        primary_scoring_func (DifficultyAdjustment):
            Function used to compute the primary overall score.

    Returns:
        pd.DataFrame: Leaderboard with new brier_index_* columns added.
    """
    for source_type in ["dataset", "market", "overall"]:
        src_col = f"{primary_scoring_func.__name__}_{source_type}"
        dst_col = f"{BRIER_INDEX_COL_PREFIX}_{source_type}"
        df_leaderboard[dst_col] = (1 - np.sqrt(df_leaderboard[src_col])) * 100

    return df_leaderboard


def get_model_release_date_info(
    df: pd.DataFrame,
    add_model_age_at_due_date: bool = True,
    add_model_release_date: bool = False,
    *,
    identities: ForecasterIdentities,
) -> pd.DataFrame:
    """Add the requested column(s) related to the model release date.

    Args:
        df (pd.DataFrame): Combined forecast set.
        add_model_age_at_due_date (bool, optional): If True, adds the 'model_age_at_due_date' column
            with the number of days between the model release date and forecast due date.
            Defaults to True.
        add_model_release_date (bool, optional): If True, includes the 'model_release_date' column
            in the output. Defaults to False.
        identities (ForecasterIdentities): The release date of each ForecastBench model run.

    Returns:
        pd.DataFrame: The input DataFrame with additional columns 'model_age_at_due_date'
            (if `add_model_age_at_due_date` is True) and/or 'model_release_date' (if
            `add_model_release_date` is True). ForecastBench-created benchmark models are
            retained with missing release dates. ForecastBench LLM release dates come from
            `model_run_key`.
    """
    df = df.copy()
    cols_to_return = df.columns.tolist()

    df["model_release_date"] = pd.NaT
    df.loc[df["external_submission"], "model_release_date"] = pd.to_datetime(
        df.loc[df["external_submission"], "first_forecast_due_date"],
        errors="raise",
    )
    df.loc[df["forecastbench_llm"], "model_release_date"] = pd.to_datetime(
        df.loc[df["forecastbench_llm"], "model_run_key"].map(
            lambda model_run_key: identities.read_release_date(model_run_key)
        )
    )
    df["model_release_date"] = pd.to_datetime(df["model_release_date"]).dt.date

    if add_model_release_date:
        cols_to_return += ["model_release_date"]

    if add_model_age_at_due_date:
        cols_to_return += ["model_age_at_due_date"]
        df["model_age_at_due_date"] = (
            pd.to_datetime(df["forecast_due_date"]) - pd.to_datetime(df["model_release_date"])
        ).dt.days

    return df[cols_to_return]


def find_sota_models(
    df: pd.DataFrame,
    bootstrap_col: str,
) -> pd.DataFrame:
    """Identify SOTA models for a given bootstrap column, allowing co-SOTAs.

    Args:
        df (pd.DataFrame): Simulated data for models to consider, sorted by model_release_date
            with nan model_release_dates dropped
        bootstrap_col (str): Name of the column holding scores for a single bootstraps
            iteration (e.g., 'bootstrap_0').

    Returns:
        pd.DataFrame: Subset of rows corresponding to SOTA/co-SOTA models with columns
            ['model_pk', 'model_release_date', bootstrap_col], sorted by release date.
            Rows with missing release dates or scores are excluded.
    """
    cols = ["model_pk", "model", "model_release_date", bootstrap_col]
    if "model_release_date_ordinal" in df.columns:
        cols += ["model_release_date_ordinal"]
    df = df[cols].copy()
    best = -np.inf
    tol = 1e-10
    chosen_idx = []
    for _, g in df.groupby("model_release_date", sort=True):
        g_sorted = g.sort_values([bootstrap_col, "model"], ascending=[False, True])
        best_of_day = g_sorted.iloc[0][bootstrap_col]
        if best_of_day > best + tol:
            chosen_idx.append(g_sorted.index[0])
            best = best_of_day

    return df.loc[chosen_idx, cols].sort_values("model_release_date").reset_index(drop=True)


def calculate_sota_super_intersection_date(
    df: pd.DataFrame,
    superforecaster_median: float,
    bootstrap_col: str,
) -> Union[float, NaTType]:
    """Estimate when the SOTA trend intersects the superforecaster median.

    Args:
        df (pd.DataFrame): DataFrame containing 'model_release_date' and the given
            `bootstrap_col`. Rows with missing values are ignored implicitly by NumPy.
        superforecaster_median (float): The superforecaster benchmark score to intersect.
        bootstrap_col (str): Name of the score column to regress (e.g., 'bootstrap_0').

    Returns:
        Union[float, pd.NaT]: The intersection expressed as an ordinal day number if
            finite, otherwise `pd.NaT`. To convert an ordinal to a calendar date, use:
            `pd.Timestamp.fromordinal(int(round(ordinal))).normalize()`.
    """
    if df.empty:
        return pd.NaT

    x = df["model_release_date_ordinal"].to_numpy(dtype=float)
    y = df[bootstrap_col].to_numpy(dtype=float)
    if x.size < 3 or np.unique(x).size < 3:
        return pd.NaT

    xm = x.mean()
    ym = y.mean()
    xc = x - xm
    yc = y - ym
    denom = np.dot(xc, xc)
    if denom == 0:
        return pd.NaT

    m = np.dot(xc, yc) / denom
    if not np.isfinite(m) or m <= 0:
        return pd.NaT

    b = ym - m * xm
    xi = (superforecaster_median - b) / m
    return float(xi) if np.isfinite(xi) else pd.NaT


def summarize_parity_dates(all_dates: dict, leaderboard_intersection_dates: dict) -> dict:
    """Summarize bootstrap parity date samples into a 95% interval per group.

    Args:
        all_dates (dict[str, dict[object, Sequence[float]]]): Mapping from
            source type to leaderboard to a sequence of ordinal day numbers.
        leaderboard_intersection_dates (dict[str, dict[object, Sequence[float]]]): Mapping from
            source type to leaderboard to the leaderboard intersection date.

    Returns:
        dict[str, dict[object, Optional[dict[str, str]]]]: For each source type
            and leaderboard, either None (no finite samples) or a dict with:
            {'lower': 'Month YYYY', 'upper': 'Month YYYY', 'intersection': 'Month YYYY'}.

    Notes:
        - Ordinals are rounded to the nearest day before formatting.
        - Percentiles are computed via np.quantile at [0.025, 0.975].
    """

    def fmt(ordinal: float) -> str:
        return pd.Timestamp.fromordinal(int(round(ordinal))).strftime("%B %Y") if ordinal else ""

    retval: dict[str, dict[Any, dict[str, str] | None]] = {}
    for source_type, leaderboards in all_dates.items():
        retval[source_type] = {}
        for leaderboard, super_parity_dates in leaderboards.items():
            a = np.asarray(super_parity_dates, dtype=float)
            a = a[np.isfinite(a)]
            logger.info(f"Summarizing parity date {source_type} {leaderboard} {len(a)}")
            if a.size == 0:
                logger.error(
                    colored(
                        f"PROBLEM CALCULATING PARITY DATE for {source_type}, {leaderboard}", "red"
                    )
                )
                retval[source_type][leaderboard] = None
                continue
            q = np.quantile(a, [0.025, 0.975])
            retval[source_type][leaderboard] = {
                "lower": fmt(q[0]),
                "upper": fmt(q[1]),
                "intersection": fmt(leaderboard_intersection_dates[source_type][leaderboard]),
            }
    return retval


def get_sota_super_parity_expected_dates(
    df_leaderboard: pd.DataFrame,
    df_simulated_scores_dataset: pd.DataFrame,
    df_simulated_scores_market: pd.DataFrame,
    df_simulated_scores_overall: pd.DataFrame,
    leaderboard: str,
    *,
    notifier: Notifier,
    identities: ForecasterIdentities,
) -> ParityDates:
    """Compute LLM–superforecaster parity dates per source type and leaderboard.

    Args:
        df_leaderboard (pd.DataFrame): Leaderboard.
        df_simulated_scores_dataset (pd.DataFrame): Simulated scores for dataset questions.
        df_simulated_scores_market (pd.DataFrame): Simulated scores for market questions.
        df_simulated_scores_overall (pd.DataFrame): Simulated scores for overall questions.
        leaderboard (str): The leaderboard to summarize.
        notifier (Notifier): Who is told of a source type without a parity date.
        identities (ForecasterIdentities): The release date of each ForecastBench model run.

    Returns:
        ParityDates: Mapping from source type ('dataset', 'market', or 'overall', the two
            together) to leaderboard to either None, when no bootstrap gives a parity date, or a
            dict with 'lower', 'upper' and 'intersection', each a month and year such as
            'March 2027' (see `summarize_parity_dates`).
    """
    logger.info("Get SOTA LLM Super parity dates.")

    # Add dates to simulated output
    if "model_release_date" not in df_leaderboard.columns:
        df_leaderboard = get_model_release_date_info(
            df=df_leaderboard.copy(),
            add_model_age_at_due_date=False,
            add_model_release_date=True,
            identities=identities,
        )

    df_leaderboard = df_leaderboard[df_leaderboard["organization"] == BENCHMARK_NAME].reset_index(
        drop=True
    )

    def prep_df_to_find_sota_models(df: pd.DataFrame):
        super_mask = (
            (df["model"] == HUMAN_SUPERFORECASTER["model"])
            & (df["organization"] == HUMAN_SUPERFORECASTER["organization"])
            & (df["model_organization"] == HUMAN_SUPERFORECASTER["model_organization"])
        )
        df_super = df.loc[super_mask]
        if df_super.shape[0] != 1:
            raise ValueError("Could not find supers in simulated data")
        return df.dropna(subset=["model_release_date"], ignore_index=True), df_super

    def create_ordinal_model_release_date(df):
        df["model_release_date_ordinal"] = np.nan
        df_model_release_date_datetime = pd.to_datetime(df["model_release_date"], errors="coerce")
        mask = df_model_release_date_datetime.notna()
        df.loc[mask, "model_release_date_ordinal"] = df_model_release_date_datetime[mask].map(
            pd.Timestamp.toordinal
        )
        return df

    df_leaderboard = create_ordinal_model_release_date(df_leaderboard)

    df_model = df_leaderboard[
        [
            "organization",
            "model_organization",
            "model_pk",
            "model",
            "model_release_date",
            "model_release_date_ordinal",
        ]
    ].drop_duplicates(ignore_index=True)
    df_model = df_model[df_model["organization"] == BENCHMARK_NAME].reset_index(drop=True)
    df_model["release_date"] = pd.to_datetime(df_model["model_release_date"]).dt.date

    dataframes = {
        "dataset": df_simulated_scores_dataset.copy(),
        "market": df_simulated_scores_market.copy(),
        "overall": df_simulated_scores_overall.copy(),
    }
    source_types = dataframes.keys()
    for key in dataframes.keys():
        df_tmp = pd.merge(
            dataframes[key],
            df_model,
            on="model_pk",
            how="inner",
        )
        cols_to_keep = list(dataframes[key].columns) + [
            "organization",
            "model_organization",
            "model",
            "model_pk",
            "model_release_date",
            "model_release_date_ordinal",
        ]
        dataframes[key] = df_tmp.sort_values("model_release_date", ignore_index=True)[cols_to_keep]

    leaderboard_key = leaderboard

    # Compile LLM-Super parity dates
    sim_95pct_ci: dict[str, dict[str, list[float] | None]] = {
        source_type: {leaderboard_key: None} for source_type in source_types
    }
    leaderboard_intersection_date: dict[str, dict[str, float | NaTType | None]] = {
        source_type: {leaderboard_key: None} for source_type in source_types
    }

    for source_type in source_types:
        leaderboard_score_col = f"{BRIER_INDEX_COL_PREFIX}_{source_type}"
        # Get leaderboard last SOTA release date and intersection date
        df_leaderboard_prepped, df_leaderboard_super = prep_df_to_find_sota_models(
            df=df_leaderboard
        )
        df_leaderboard_sota_models = find_sota_models(
            df=df_leaderboard_prepped,
            bootstrap_col=leaderboard_score_col,
        )
        df_leaderboard_super = df_leaderboard_super[leaderboard_score_col]
        if df_leaderboard_super.shape[0] != 1:
            raise ValueError("Could not find supers in leaderboard data")
        superforecaster_median = float(df_leaderboard_super.iloc[0])
        leaderboard_intersection_date[source_type][leaderboard_key] = (
            calculate_sota_super_intersection_date(
                df=df_leaderboard_sota_models,
                superforecaster_median=superforecaster_median,
                bootstrap_col=leaderboard_score_col,
            )
        )
        leaderboard_last_sota_release_date_ordinal = float(
            pd.to_datetime(df_leaderboard_sota_models["model_release_date"]).max().toordinal()
        )

        # Get intersection dates for all replicates of sim data
        df_sim_data = dataframes[source_type]
        bootstrap_cols = [c for c in df_sim_data.columns if c.startswith(SIM_BOOTSTRAP_COL_PREFIX)]
        superforecaster_parity_dates = []
        df_sim_data_prepped, df_sim_data_super = prep_df_to_find_sota_models(df=df_sim_data)
        for col in bootstrap_cols:
            df_sota_models = find_sota_models(
                df=df_sim_data_prepped,
                bootstrap_col=col,
            )
            df_sim_data_super_boot = df_sim_data_super[col]
            if df_sim_data_super_boot.shape[0] != 1:
                raise ValueError("Could not find supers in simulated data")
            superforecaster_median = float(df_sim_data_super_boot.iloc[0])
            intersection_date_ordinal = calculate_sota_super_intersection_date(
                df=df_sota_models,
                superforecaster_median=superforecaster_median,
                bootstrap_col=col,
            )
            if isinstance(intersection_date_ordinal, float) and np.isfinite(
                intersection_date_ordinal
            ):
                if intersection_date_ordinal > leaderboard_last_sota_release_date_ordinal:
                    superforecaster_parity_dates.append(intersection_date_ordinal)
            elif pd.isna(intersection_date_ordinal):
                logger.warning(f"Skipping invalid intersection_date_ordinal (pd.NaT) for {col}")
            else:
                logger.warning(
                    "Unexpected intersection_date_ordinal type: "
                    f"{type(intersection_date_ordinal)} for {col}"
                )

        if not superforecaster_parity_dates:
            notifier.warn("*PROBLEM CALCULATING LLM PARITY DATES*")
        sim_95pct_ci[source_type][leaderboard_key] = superforecaster_parity_dates

    logger.info("Done getting SOTA LLM Super parity dates.")
    return summarize_parity_dates(sim_95pct_ci, leaderboard_intersection_date)


def combined_forecasts(
    leaderboard_entries: List[pd.DataFrame], run: LeaderboardRun
) -> pd.DataFrame:
    """Return the forecasts a leaderboard scores, each with its model's age at the due date.

    Args:
        leaderboard_entries (List[pd.DataFrame]): Processed forecasts by model and date.
        run (LeaderboardRun): The run, whose identities give the release dates.
    """
    df = combine_forecasting_rounds(leaderboard_entries)
    df = get_model_release_date_info(
        df=df,
        add_model_age_at_due_date=True,
        add_model_release_date=False,
        identities=run.identities,
    )
    return filter_to_tournament_leaderboard_models(df=df)


def make_leaderboard(
    leaderboard_entries: List[pd.DataFrame],
    spec: ForecastLeaderboardSpec,
    run: LeaderboardRun,
) -> Tuple[List[Dict[str, Any]], pd.DataFrame, ParityDates]:
    """Create a leaderboard of every question from processed entries.

    Args:
        leaderboard_entries (List[pd.DataFrame]): Processed forecasts by model and date.
        spec (ForecastLeaderboardSpec): The leaderboard to make.
        run (LeaderboardRun): The run.

    Returns:
        Tuple[List[Dict[str, Any]], pd.DataFrame, ParityDates]: The leaderboard's rows, its
            question fixed effects and its parity dates.
    """
    logger.info(colored(f"Making {spec.name} leaderboard", "red"))

    df = combined_forecasts(leaderboard_entries, run)

    # The scoring functions to consider
    primary_scoring_func = run.scoring.difficulty_adjustment
    scoring_funcs = [
        primary_scoring_func,
        peer_score,
    ]

    # Score
    df_leaderboard, question_fixed_effects = score_models(
        df=df,
        scoring_funcs=scoring_funcs,
        **scoring_arguments(run),
    )

    # Get simulated scores
    df_simulated_scores_dataset, df_simulated_scores_market, df_simulated_scores_overall = (
        generate_simulated_leaderboards(
            df=df,
            primary_scoring_func=primary_scoring_func,
            N=run.n_replicates,
            scoring_rules=run.scoring.scoring_rules,
            market_sources=run.market_sources,
            dataset_sources=run.dataset_sources,
        )
    )

    # CIs
    df_leaderboard = get_confidence_interval(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_dataset,
        source_type="dataset",
        primary_scoring_func=primary_scoring_func,
    )
    df_leaderboard = get_confidence_interval(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_market,
        source_type="market",
        primary_scoring_func=primary_scoring_func,
    )
    df_leaderboard = get_confidence_interval(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_overall,
        source_type="overall",
        primary_scoring_func=primary_scoring_func,
    )

    # Explore SOTA graph trend line
    llm_super_parity_dates = get_sota_super_parity_expected_dates(
        df_leaderboard=df_leaderboard,
        df_simulated_scores_dataset=df_simulated_scores_dataset,
        df_simulated_scores_market=df_simulated_scores_market,
        df_simulated_scores_overall=df_simulated_scores_overall,
        leaderboard=spec.name,
        notifier=run.notifier,
        identities=run.identities,
    )

    # Compare to human models
    for comparison in human_baselines(run.scoring.human_baselines):
        df_leaderboard = get_comparison_p_val(
            df_leaderboard=df_leaderboard,
            df_simulated_scores=df_simulated_scores_overall,
            comparison=comparison,
        )

    # Simulation performance measures
    df_leaderboard = get_simulation_performance_metrics(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_overall,
    )

    df_question_fixed_effects = question_fixed_effects_table(
        question_fixed_effects, spec.name, run.market_sources
    )

    df_leaderboard = get_model_release_date_info(
        df=df_leaderboard,
        add_model_age_at_due_date=False,
        add_model_release_date=True,
        identities=run.identities,
    )
    logger.info("Making HTML and CSV leaderboard file.")
    rows = leaderboard_rows(df_leaderboard, ["dataset", "market", "overall"], run, spec)
    return rows, df_question_fixed_effects, llm_super_parity_dates


def make_preliminary_leaderboard(
    leaderboard_entries: List[pd.DataFrame],
    spec: ForecastLeaderboardSpec,
    run: LeaderboardRun,
) -> List[Dict[str, Any]]:
    """Create a leaderboard of the dataset questions from processed entries.

    Args:
        leaderboard_entries (List[pd.DataFrame]): Processed forecasts by model and date.
        spec (ForecastLeaderboardSpec): The leaderboard to make.
        run (LeaderboardRun): The run.

    Returns:
        List[Dict[str, Any]]: The leaderboard's rows.
    """
    logger.info(colored("Making preliminary leaderboard", "red"))

    df = combined_forecasts(leaderboard_entries, run)

    primary_scoring_func = run.scoring.difficulty_adjustment
    scoring_funcs = [
        primary_scoring_func,
        peer_score,
    ]

    # Score
    df_leaderboard, _ = score_models(
        df=df,
        scoring_funcs=scoring_funcs,
        **scoring_arguments(run),
    )

    # Get simulated scores (only dataset scores are used)
    df_simulated_scores_dataset, _, _ = generate_simulated_leaderboards(
        df=df,
        primary_scoring_func=primary_scoring_func,
        N=run.n_replicates,
        scoring_rules=run.scoring.scoring_rules,
        market_sources=run.market_sources,
        dataset_sources=run.dataset_sources,
    )

    kept_model_pks = set(df_leaderboard["model_pk"])
    df_simulated_scores_dataset = df_simulated_scores_dataset.loc[
        df_simulated_scores_dataset.index.isin(kept_model_pks)
    ]

    # Dataset CI
    df_leaderboard = get_confidence_interval(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_dataset,
        source_type="dataset",
        primary_scoring_func=primary_scoring_func,
    )

    # Compare to human models using dataset scores
    for comparison in human_baselines(run.scoring.human_baselines):
        df_leaderboard = get_comparison_p_val(
            df_leaderboard=df_leaderboard,
            df_simulated_scores=df_simulated_scores_dataset,
            comparison=comparison,
            source_type="dataset",
        )

    # Simulation performance measures using dataset scores
    df_leaderboard = get_simulation_performance_metrics(
        df_leaderboard=df_leaderboard,
        df_simulated_scores=df_simulated_scores_dataset,
    )

    logger.info("Making preliminary leaderboard files.")
    return leaderboard_rows(df_leaderboard, ["dataset"], run, spec)


def dropped_by(spec: ForecastLeaderboardSpec, forecast_set: ProcessedForecastSet) -> Optional[str]:
    """Why the leaderboard drops the forecast set: the first reason its filters give, in order.

    Args:
        spec (ForecastLeaderboardSpec): The leaderboard.
        forecast_set (ProcessedForecastSet): As much of the forecast set as has been read.

    Returns:
        Optional[str]: The reason, or None when every filter keeps the set.
    """
    for drop in spec.forecast_set_filters:
        reason = drop(forecast_set)
        if reason is not None:
            return reason
    return None


def resolved_in_round(
    df: pd.DataFrame, source_types: Mapping[str, SourceType]
) -> Dict[SourceType, int]:
    """Count the resolved questions of a round's reference forecast set, by source type.

    Args:
        df (pd.DataFrame): The reference forecast set.
        source_types (Mapping[str, SourceType]): Each source's type by name.
    """
    resolved = df["resolved"].astype(bool)
    source_type = df["source"].map(source_types)
    return {
        kind: int((resolved & (source_type == kind)).sum())
        for kind in (SourceType.MARKET, SourceType.DATASET)
    }


def download_and_compile_processed_forecast_files(
    run: LeaderboardRun,
    spec: ForecastLeaderboardSpec,
) -> Tuple[List[pd.DataFrame], List[str]]:
    """Read and compile the processed forecast files the leaderboard keeps into entries list.

    The leaderboard's forecast set filters are asked about each forecast set as it is read: about
    each round before anything is read, after the round's Always 0.5 file is read and its
    resolved questions counted, about each file of a round kept once it is read, and again once
    its combination questions are dropped. Why a round is dropped once its questions are counted
    is logged, and why a file is dropped once its forecasts are read is warned of. A round whose
    Always 0.5 file is missing or cannot be read is left out, and a person is told.

    Args:
        run (LeaderboardRun): The run, which reads the files and tells a person of a file skipped.
        spec (ForecastLeaderboardSpec): The leaderboard.

    Returns:
        Tuple[List[pd.DataFrame], List[str]]: The DataFrame of each processed forecast file, ready
            for leaderboard aggregation, and the forecast due dates included.
    """

    def forecast_set(round_name: str, **parts) -> ProcessedForecastSet:
        return ProcessedForecastSet(
            round_name=round_name,
            forecast_due_date=datetime.strptime(round_name, "%Y-%m-%d").date(),
            night=run.night,
            source_types=run.source_types,
            **parts,
        )

    forecast_files, valid_dates = run.storage.read_processed_forecast_file_names(run.benchmark)
    valid_dates = [d for d in valid_dates if dropped_by(spec, forecast_set(d)) is None]
    logger.info(f"Processing forecast due dates: {valid_dates}.")
    processed_files = run.storage.read_processed_forecast_files(run.benchmark)
    resolved: Dict[str, Dict[SourceType, int]] = {}
    for forecast_due_date in valid_dates:
        try:
            data = read_forecast_file(
                partial(
                    processed_files.read_processed_baseline_forecast_file,
                    forecast_due_date,
                    ALWAYS_05_MODEL["model"],
                ),
                run.notifier,
            )
        except FileNotFoundError:
            data = None
        if data is None:
            message = (
                f"Leaderboard: could not read the {ALWAYS_05_MODEL['model']} file of the "
                f"{forecast_due_date} round. Dropping the round from evaluation."
            )
            logger.warning(message)
            run.notifier.warn(message)
            continue
        counts = resolved_in_round(make_columns_hashable(data["df"]), run.source_types)
        reason = dropped_by(spec, forecast_set(forecast_due_date, resolved_in_round=counts))
        if reason is None:
            resolved[forecast_due_date] = counts
        else:
            logger.info(reason)
    valid_dates = list(resolved)
    logger.info(f"Processing forecast due dates: {valid_dates}.")
    comparison_models = [*run.scoring.comparison_forecasters, *run.scoring.human_baselines]
    leaderboard_entries: List[pd.DataFrame] = []
    for f in forecast_files:
        round_name = f.split("/")[0]
        if round_name not in resolved:
            continue
        data = read_forecast_file(
            partial(processed_files.read_processed_forecast_file, f), run.notifier
        )
        if data is None:
            continue

        identity = {
            "organization": data.get("organization"),
            "model": data.get("model"),
            "model_organization": data.get("model_organization"),
            "model_run_key": data.get("model_run_key"),
            "forecast_variant_key": data.get("forecast_variant_key"),
        }
        # Processed files of retired no-context variants stay in the bucket; resolve skips them.
        if run.identities.is_forecastbench_llm_without_prompt_context(identity):
            continue
        # A retired forecaster's processed files stay in the bucket too; no leaderboard scores them.
        if is_retired_forecaster(
            identity["organization"], identity["model_organization"], identity["model"]
        ):
            continue
        org_and_model = run.identities.read_identity(identity)
        fields = {**org_and_model, "leaderboard_eligible": data.get("leaderboard_eligible")}
        read = forecast_set(round_name, resolved_in_round=resolved[round_name], fields=fields)
        if dropped_by(spec, read) is not None:
            continue
        df = single_question_forecasts(data.get("df"))
        reason = dropped_by(spec, dataclasses.replace(read, forecasts=df))
        if reason is not None:
            logger.warning(colored(reason, "yellow"))
            continue
        leaderboard_entries.append(
            get_df_info(
                df=df,
                org_and_model=org_and_model,
                forecast_due_date=data.get("forecast_due_date"),
                notifier=run.notifier,
                market_sources=run.market_sources,
                dataset_sources=run.dataset_sources,
                comparison_models=comparison_models,
            )
        )

    return leaderboard_entries, valid_dates


def leave_out_rounds_without_question_effects(
    leaderboard_entries: List[pd.DataFrame], rounds: List[str], run: LeaderboardRun
) -> Tuple[List[pd.DataFrame], List[str]]:
    """Leave out each round with a dataset question the difficulty adjustment estimates no effect for.

    The adjustment is fitted on the dataset questions of every round, as the scoring fits it. A
    round left out is left out whole, its market questions too, and a person is told. A question
    still without an effect once they are left out stops the scoring.

    Args:
        leaderboard_entries (List[pd.DataFrame]): Processed forecasts by model and date.
        rounds (List[str]): Their forecast due dates.
        run (LeaderboardRun): The run.

    Returns:
        Tuple[List[pd.DataFrame], List[str]]: The entries and the forecast due dates kept.
    """
    adjustment = run.scoring.difficulty_adjustment
    if adjustment is None or not leaderboard_entries:
        return leaderboard_entries, rounds
    dataset = scored_forecasts(
        combined_forecasts(leaderboard_entries, run),
        SourceType.DATASET,
        scoring_rules=run.scoring.scoring_rules,
        market_sources=run.market_sources,
        dataset_sources=run.dataset_sources,
    )
    try:
        adjustment(dataset, SourceType.DATASET)
        return leaderboard_entries, rounds
    except QuestionsWithoutEffectError as error:
        lacking = dataset[dataset["question_pk"].isin(error.question_pks)]
    # A dataset question has one `question_pk` per horizon; count each question once.
    questions = lacking.drop_duplicates(["forecast_due_date", "source", "id"])
    per_round = questions["forecast_due_date"].astype(str)
    for due, n in sorted(per_round.value_counts().items()):
        message = (
            f"Leaderboard: too few forecasts to estimate the difficulty of {n} of the {due} "
            "round's dataset questions. Dropping the round from evaluation."
        )
        logger.warning(message)
        run.notifier.warn(message)
    left_out = set(per_round)
    return (
        [
            entry
            for entry in leaderboard_entries
            if not entry["forecast_due_date"].astype(str).isin(left_out).any()
        ],
        [due for due in rounds if due not in left_out],
    )


def compute_leaderboard(
    run: LeaderboardRun, spec: ForecastLeaderboardSpec
) -> Tuple[LeaderboardOutputs, List[str]]:
    """Compute one leaderboard of the benchmark, and the outputs that come with it.

    A round whose Always 0.5 file is missing or cannot be read is left out, and so is a round in
    which too few forecasts estimate the difficulty of some dataset questions; a person is told of
    each. A leaderboard of every question comes with the question fixed effects and the parity
    dates. The rows are ranked by the spec's ranking column. The columns' tooltips name the number
    of bootstrap replicates.

    Args:
        run (LeaderboardRun): The run.
        spec (ForecastLeaderboardSpec): The leaderboard.

    Returns:
        Tuple[LeaderboardOutputs, List[str]]: The outputs, computed for the run's night, and the
            forecast due dates scored.
    """
    logger.info(colored(f"Making {spec.name} leaderboard.", "red"))
    leaderboard_entries, valid_dates = download_and_compile_processed_forecast_files(
        run=run, spec=spec
    )
    leaderboard_entries, valid_dates = leave_out_rounds_without_question_effects(
        leaderboard_entries, valid_dates, run
    )
    question_fixed_effects, parity_dates = None, None
    if spec.question_subset is QuestionSubset.ALL:
        rows, question_fixed_effects, parity_dates = make_leaderboard(
            leaderboard_entries=leaderboard_entries, spec=spec, run=run
        )
    else:
        rows = make_preliminary_leaderboard(
            leaderboard_entries=leaderboard_entries, spec=spec, run=run
        )
    replicates = f"{run.n_replicates:,}"
    columns = [
        column
        if column.tooltip is None
        else dataclasses.replace(
            column, tooltip=column.tooltip.replace("{n_bootstrap_replicates}", replicates)
        )
        for column in spec.columns
    ]
    document = LeaderboardDocument(run.benchmark, spec.name, spec.ranking_column, columns, rows)
    return (
        LeaderboardOutputs({spec.name: document}, question_fixed_effects, parity_dates, run.night),
        valid_dates,
    )


def log_leaderboard_made(leaderboard: str, rounds: List[str]) -> None:
    """Log that a leaderboard is made, with the forecast due dates it scored.

    Args:
        leaderboard (str): The leaderboard.
        rounds (List[str]): The forecast due dates scored.
    """
    logger.info(f"Made {leaderboard} leaderboard for forecast due dates: {sorted(rounds)}.")
    logger.info(colored("Done.", "red"))
