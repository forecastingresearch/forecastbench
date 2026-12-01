"""The difficulty adjustments: the question effects each estimates and the scores it adjusts."""

import pandas as pd
import pytest

from core.types import QuestionsWithoutEffectError, SourceType
from rules.adjustments import two_way_fixed_effects
from rules.scoring import brier
from tests.factories import make_leaderboard_entries

ADJUSTMENT = two_way_fixed_effects(
    estimated_without=["Always 0.5", "Imputed Forecaster"],
    market_effects_from="Imputed Forecaster",
    max_model_age_days=365,
)


def scores(source: str) -> pd.DataFrame:
    """The Brier scores of the fixture's forecasters on its questions of one source."""
    entries = brier(make_leaderboard_entries(n_dataset=60, n_market=20))
    return entries[entries["source"] == source].reset_index(drop=True)


def effects(adjusted: pd.DataFrame) -> pd.Series:
    return adjusted.groupby("question_pk")["question_fixed_effect"].first()


def forecaster(
    rows: pd.DataFrame, model: str, *, model_organization: str = "ForecastBench", **fields
) -> pd.DataFrame:
    """One more forecaster's scores on the questions of `rows`, each different from the others."""
    questions = rows.drop_duplicates("question_pk").reset_index(drop=True)
    more = questions.assign(
        model=model,
        model_organization=model_organization,
        model_pk=f"ForecastBench_{model_organization}_{model}",
        brier_score=[(i % 9) / 10 for i in range(len(questions))],
        **fields,
    )
    return pd.concat([rows, more], ignore_index=True)


def test_a_market_question_s_effect_is_the_named_forecaster_s_brier_score_on_it():
    rows = scores("metaculus")

    adjusted = ADJUSTMENT(rows, SourceType.MARKET)

    imputed = rows[rows["model"] == "Imputed Forecaster"].set_index("question_pk")["brier_score"]
    assert adjusted["question_fixed_effect"].tolist() == rows["question_pk"].map(imputed).tolist()
    assert (
        adjusted["two_way_fixed_effects"].tolist()
        == (rows["brier_score"] - rows["question_pk"].map(imputed)).tolist()
    )
    assert list(adjusted.columns) == [
        *rows.columns,
        "two_way_fixed_effects",
        "question_fixed_effect",
    ]


def test_the_adjusted_score_is_the_brier_score_less_the_question_s_effect():
    adjusted = ADJUSTMENT(scores("fred"), SourceType.DATASET)

    assert adjusted["two_way_fixed_effects"].tolist() == pytest.approx(
        (adjusted["brier_score"] - adjusted["question_fixed_effect"]).tolist()
    )
    assert adjusted["question_fixed_effect"].notna().all()


@pytest.mark.parametrize(
    "model, fields",
    [
        ("Late Model", {"external_submission": True}),
        ("Always 0.5", {}),
        ("old-llm", {"model_age_at_due_date": 365}),
    ],
    ids=["external submission", "estimated without", "a year old"],
)
def test_a_dataset_question_s_effect_leaves_out_who_the_adjustment_estimates_without(model, fields):
    rows = scores("fred")
    llm = {"model_organization": "Anthropic"} if model == "old-llm" else {}

    added = ADJUSTMENT(forecaster(rows, model, **llm, **fields), SourceType.DATASET)

    assert effects(added).equals(effects(ADJUSTMENT(rows, SourceType.DATASET)))


def test_a_dataset_question_s_effect_counts_an_llm_run_a_day_younger_than_the_limit():
    rows = scores("fred")

    added = ADJUSTMENT(
        forecaster(rows, "young-llm", model_organization="Anthropic", model_age_at_due_date=364),
        SourceType.DATASET,
    )

    assert not effects(added).equals(effects(ADJUSTMENT(rows, SourceType.DATASET)))


@pytest.mark.parametrize(
    "model", ["Always 0.5", "young-llm"], ids=["no forecaster of the estimate", "one forecaster"]
)
def test_a_dataset_question_too_few_forecast_has_no_effect_and_fails_naming_it(model):
    rows = scores("fred")
    lone = forecaster(
        rows.iloc[[0]], model, model_organization="Anthropic", model_age_at_due_date=30
    ).iloc[[1]]
    lone = lone.assign(question_pk="lone")

    with pytest.raises(QuestionsWithoutEffectError, match="Estimated num. of question fixed") as e:
        ADJUSTMENT(pd.concat([rows, lone], ignore_index=True), SourceType.DATASET)

    assert e.value.question_pks == ["lone"]


def test_a_market_question_the_named_forecaster_did_not_forecast_has_no_effect_and_fails():
    rows = scores("metaculus")
    missing = rows["question_pk"].iloc[0]
    rows = rows[~((rows["question_pk"] == missing) & (rows["model"] == "Imputed Forecaster"))]

    with pytest.raises(QuestionsWithoutEffectError) as e:
        ADJUSTMENT(rows, SourceType.MARKET)

    assert e.value.question_pks == [missing]
