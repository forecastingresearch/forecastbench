"""The leaderboards `binary` publishes, and the forecasters every one of them compares with."""

from core.benchmark import ForecastLeaderboardSpec
from core.types import Column, QuestionSubset
from rules.forecast_set_filters import (
    at_least_days_old,
    leaderboard_eligible,
    max_imputed_pct,
    min_resolved_questions,
)

from ._forecasters import DUMMY_FORECASTERS

# FRI's ensembles of LLM forecasts from the first rounds, whose processed files stay in the
# leaderboards.
LLM_CROWDS = [
    "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean log odds with news",
    "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) geometric mean with news",
    "LLM Crowd (gpt-4o, claude-3.5-sonnet, gemini-1.5-pro) median with news",
]
COMPARISON_FORECASTERS = [*DUMMY_FORECASTERS, *LLM_CROWDS]
# In the order the leaderboards compare each forecaster with them.
HUMAN_BASELINES = ["Superforecaster median forecast", "Public median forecast"]

BRIER_INDEX = (
    "Scale: 100 = perfect, 50 = always predicting 50%, 0 = maximally wrong. "
    "Higher scores are better."
)


def _score_columns(subset: str, label: str, questions: str) -> list[Column]:
    """Return a question subset's columns: its Brier index and count, and the index's CI."""
    key = f"brier_index_{subset}"
    return [
        Column(
            key,
            f"{label} (N)",
            [key, f"n_{subset}"],
            "score_and_count",
            f"Brier Index (%) {questions}. {BRIER_INDEX}",
            lower_is_better=False,
        ),
        Column(
            f"{key}_ci",
            f"{label} 95% CI",
            [f"{key}_ci_lower", f"{key}_ci_upper"],
            "interval",
            f"Bootstrapped 95% confidence interval for the {label} Brier Index (%).",
        ),
    ]


_IDENTITY_COLUMNS = [
    Column("rank", "Rank", ["rank"], "integer", lower_is_better=True),
    Column(
        "team",
        "Team",
        ["organization", "team_logo"],
        "logo",
        "The team that submitted forecasts.",
    ),
    Column(
        "model_organization",
        "Org",
        ["model_organization", "model_organization_logo"],
        "logo",
        "The organization that developed the model.",
    ),
    Column(
        "model",
        "Model",
        ["model"],
        "text",
        "The name of the model that was used to generate the forecasts.",
    ),
]
# The number of simulations, which the step fills in, is `{n_bootstrap_replicates}`.
_COMPARISON_COLUMNS = [
    Column(
        "supers_beat_forecaster",
        "Supers > Forecaster?",
        ["p_value_supers_beat_forecaster"],
        "significance",
        "One-sided p-value comparing each forecaster to the superforecaster median based on "
        "{n_bootstrap_replicates} simulations, with<br>"
        "H₀: This forecaster performs at least as well as the superforecaster median.<br>"
        "H₁: The superforecaster median outperforms this forecaster.",
    ),
    Column(
        "forecaster_beats_public",
        "Forecaster > Public?",
        ["p_value_forecaster_beats_public"],
        "significance",
        "One-sided p-value comparing each forecaster to the public median based on "
        "{n_bootstrap_replicates} simulations, with<br>"
        "H₀: The public median performs at least as well as this forecaster.<br>"
        "H₁: This forecaster outperforms the public median.",
    ),
]

# Every forecast set with the tournament flag, in rounds at least 50 days old with enough resolved
# market and dataset questions, with few imputed forecasts.
TOURNAMENT = ForecastLeaderboardSpec(
    "tournament",
    ranking_column="brier_index_overall",
    columns=[
        *_IDENTITY_COLUMNS,
        *_score_columns("dataset", "Dataset", "on dataset questions"),
        *_score_columns("market", "Market", "on market questions"),
        *_score_columns("overall", "Overall", "across all questions"),
        *_COMPARISON_COLUMNS,
    ],
    forecast_set_filters=[
        at_least_days_old(50),
        min_resolved_questions(market=50, dataset=225),
        leaderboard_eligible,
        max_imputed_pct(5),
    ],
    question_subset=QuestionSubset.ALL,
)

# The same forecast sets in every round with enough resolved dataset questions, scored on those.
PRELIMINARY = ForecastLeaderboardSpec(
    "preliminary",
    ranking_column="brier_index_dataset",
    columns=[
        *_IDENTITY_COLUMNS,
        *_score_columns("dataset", "Dataset", "on dataset questions"),
        *_COMPARISON_COLUMNS,
    ],
    forecast_set_filters=[
        min_resolved_questions(dataset=225),
        leaderboard_eligible,
        max_imputed_pct(5),
    ],
    question_subset=QuestionSubset.DATASET_ONLY,
)
