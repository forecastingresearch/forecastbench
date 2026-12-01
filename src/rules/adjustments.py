"""The difficulty adjustments, which adjust each score for how hard its question is."""

from collections.abc import Collection

from core.constants import BENCHMARK_NAME
from core.plugins import DifficultyAdjustment
from core.types import QuestionsWithoutEffectError, SourceType, Table


def two_way_fixed_effects(
    *, estimated_without: Collection[str], market_effects_from: str, max_model_age_days: int
) -> DifficultyAdjustment:
    """Return the adjustment that subtracts each question's fixed effect from its Brier scores.

    Args:
      estimated_without (Collection[str]): The benchmark's own forecasters, by model, that the
        dataset question effects are not estimated from
      market_effects_from (str): The benchmark's own forecaster, by model, whose Brier score on a
        market question is the question's effect
      max_model_age_days (int): A ForecastBench LLM run this many days old or older at the
        forecast due date is left out of the dataset question effects' estimate
    """

    def two_way_fixed_effects(scores: Table, source_type: SourceType) -> Table:
        """Return the scores with the difficulty adjusted Brier score of each forecast.

        Calculate "question difficulty" by estimating a two-way fixed effect model:

          brier{i, j} = a_i + b_j + u_{i,j}

        where i = forecaster, and j = question. Question difficulty is estimated with b_j. For
        market questions, the question effect is the Brier score of `market_effects_from`. In
        pyfixest, question_pk should be provided as the first FE variable, to ensure we have an
        estimate for each question_pk (otherwise one question may be dropped to avoid perfect
        multicolinearity).

        Args:
          scores (Table): One row per forecast on a question of the source type, with its
            `brier_score`
          source_type (SourceType): The source type of every question in `scores`

        Returns:
          Table: The scores with `two_way_fixed_effects` and `question_fixed_effect` columns.

        Raises:
          ValueError: The source type has no estimate.
          QuestionsWithoutEffectError: A question has no fixed effect: a market question
            `market_effects_from` did not forecast, or a dataset question with fewer than two
            forecasts the estimate keeps. pyfixest drops the singletons of a question or of a
            forecaster until none is left, so dropping one can leave a question with one.
        """
        df = scores.copy()
        df_fe = df.copy()
        orig_cols = df.columns.tolist()

        if source_type is SourceType.DATASET:
            # Imported here, not at the top: the metadata jobs, deployed from their own Makefiles,
            # import this module through `benchmarks.binary` and do not install pyfixest.
            import pyfixest as pf

            # Drop the benchmark's own models named, the Imputed Forecaster among them so as not
            # to consider its 0.5 forecast for dataset questions
            forecastbench_model_mask = ~df_fe["model"].isin(list(estimated_without))
            df_fe = df_fe[forecastbench_model_mask]
            df_fe = df_fe[~df_fe["external_submission"]]

            # Keep the benchmark's own models, and the others younger than `max_model_age_days`
            # at the forecast due date
            org_mask = df_fe["model_organization"] == BENCHMARK_NAME
            date_mask = df_fe["model_age_at_due_date"] < max_model_age_days
            df_fe = df_fe[org_mask | date_mask].reset_index(drop=True)

            mod = pf.feols("brier_score ~ 1 | question_pk + model_pk", data=df_fe)
            # Default lsqr tolerance (1e-6) stops before orthogonality is restored on
            # block-structured incidence matrices, amplifying BLAS rounding across CPUs to ~1e-8.
            dict_question_fe = mod.fixef(atol=1e-12, btol=1e-12)["C(question_pk)"]
        elif source_type is SourceType.MARKET:
            # Estimated question fixed effects are equivalent to the market Brier
            mask = (
                (df_fe["organization"] == BENCHMARK_NAME)
                & (df_fe["model_organization"] == BENCHMARK_NAME)
                & (df_fe["model"] == market_effects_from)
            )
            dict_question_fe = df_fe[mask].set_index("question_pk")["brier_score"].to_dict()
        else:
            raise ValueError(f"Source type: {source_type} not found.")

        questions = df["question_pk"].unique()
        if len(dict_question_fe) != len(questions):
            raise QuestionsWithoutEffectError(
                f"Estimated num. of question fixed effects ({len(dict_question_fe)}) not equal "
                f"to num. of questions ({len(questions)})",
                [pk for pk in questions if pk not in dict_question_fe],
            )

        df["question_fixed_effect"] = df["question_pk"].map(dict_question_fe)
        df["two_way_fixed_effects"] = df["brier_score"] - df["question_fixed_effect"]
        return df[orig_cols + ["two_way_fixed_effects", "question_fixed_effect"]]

    return two_way_fixed_effects
