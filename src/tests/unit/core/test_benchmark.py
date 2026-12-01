"""`Benchmark`, the leaderboard specs and the configs of the forecasting benchmarks."""

import dataclasses
import json
import typing
from datetime import date

import pandas as pd
import pytest

from core.benchmark import (
    Benchmark,
    ForecasterConfig,
    ForecastLeaderboardSpec,
    ForecastScoringConfig,
    LeaderboardSpec,
    PublicationConfig,
    QuestionSamplingConfig,
)
from core.protocols import Deps
from core.types import (
    Audience,
    Column,
    LeaderboardDocument,
    LeaderboardOutputs,
    QuestionSubset,
    QuestionType,
    SourceType,
)
from tests.factories import make_run_settings
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeNotifier,
)

BINARY = QuestionType.BINARY
MARKET, DATASET = SourceType.MARKET, SourceType.DATASET
LLM, HUMAN = Audience.LLM, Audience.HUMAN
NIGHT = date(2026, 6, 1)  # the night the leaderboards are computed for


def no_questions(candidates, cfg, meta, random_state, forecast_due_date):
    return {LLM: candidates, HUMAN: candidates}


def sampling_config(**overrides) -> QuestionSamplingConfig:
    values = {
        "shares": {
            ("kalshi", BINARY): 5 / 6,
            ("metaculus", BINARY): 1 / 6,
            ("acled", BINARY): 0.3,
            ("fred", BINARY): 0.7,
        },
        "question_set_sizes": {
            LLM: {MARKET: 250, DATASET: 250},
            HUMAN: {MARKET: 130, DATASET: 70},
        },
        "freeze_window_days": 10,
        "market_value_bins": [{"min": 0.0, "max": 1.0, "weight": 1.0}],
        "time_horizon_bins": [{"min": 0, "max": 365, "weight": 1.0}],
        "category_weights": {"Sports": 0.03, "Other": 1.0},
        "unknown_bin_weight": 0.0,
        "sampler": no_questions,
    }
    return QuestionSamplingConfig(**(values | overrides))


class TestQuestionSamplingConfig:
    def test_a_config_cannot_be_changed_after_construction(self):
        with pytest.raises(dataclasses.FrozenInstanceError):
            sampling_config().freeze_window_days = 7


def test_a_sampling_config_filters_nothing_unless_it_names_filters():
    assert sampling_config().filters == []


def test_the_dummy_forecasters_are_optional():
    cfg = ForecasterConfig(forecast_variants=["zero-shot-with-freeze-values"])

    assert cfg.dummy_forecasters == {}


def test_a_benchmark_needs_a_subclass_that_defines_its_pipeline():
    with pytest.raises(TypeError, match="pipeline"):
        Benchmark(name="plain", models=[], leaderboards=[])


def test_a_subclass_with_a_pipeline_is_a_benchmark_with_its_leaderboard_specs():
    @dataclasses.dataclass(frozen=True)
    class QuestionWriting(Benchmark):
        prompt: str

        @property
        def pipeline(self):
            return {}

    spec = LeaderboardSpec(
        "question_writers", "judge_score", [Column("judge_score", "Score", ["judge_score"])]
    )
    benchmark = QuestionWriting("question_generation", ["model-run"], [spec], prompt="Write.")

    assert benchmark.leaderboards == [spec]
    assert benchmark.pipeline == {}


def test_a_forecast_leaderboard_spec_adds_which_forecast_sets_and_questions_count():
    def has_forecasts(forecast_set):
        if forecast_set.forecasts is None or not forecast_set.forecasts.empty:
            return None
        return "No forecasts."

    spec = ForecastLeaderboardSpec(
        "preliminary",
        ranking_column="dataset_adjusted_brier",
        columns=[
            Column(
                "dataset_adjusted_brier",
                "Dataset",
                ["dataset_adjusted_brier"],
                lower_is_better=True,
            )
        ],
        forecast_set_filters=[has_forecasts],
        question_subset=QuestionSubset.DATASET_ONLY,
    )

    assert isinstance(spec, LeaderboardSpec)
    assert spec.forecast_set_filters == [has_forecasts]
    assert spec.question_subset is QuestionSubset.DATASET_ONLY


@pytest.mark.parametrize(
    "config",
    [
        QuestionSamplingConfig,
        PublicationConfig,
        ForecasterConfig,
        ForecastScoringConfig,
        ForecastLeaderboardSpec,
    ],
)
def test_the_field_types_of_a_config_can_be_read_at_runtime(config):
    fields = {field.name for field in dataclasses.fields(config)}

    assert set(typing.get_type_hints(config)) == fields


class TestWriteLeaderboards:
    """`Benchmark.write_leaderboards` stages a computation's outputs, on the fake storage."""

    SPECS = [
        LeaderboardSpec("tournament", "overall", [Column("overall", "Overall", ["overall"])]),
        LeaderboardSpec("preliminary", "dataset", [Column("dataset", "Dataset", ["dataset"])]),
    ]

    @dataclasses.dataclass(frozen=True)
    class Ranked(Benchmark):
        @property
        def pipeline(self):
            return {}

    def deps(self) -> Deps:
        return Deps(
            benchmark_storage=FakeBenchmarkStorage(),
            datasets_repository=FakeDatasetsRepository(),
            notifier=FakeNotifier(),
            forecaster_identities=FakeForecasterIdentities(),
            sources={},
            run_settings=make_run_settings(),
        )

    def document(self, spec: LeaderboardSpec, **overrides) -> LeaderboardDocument:
        values = {
            "benchmark": "ranked",
            "name": spec.name,
            "ranking_column": spec.ranking_column,
            "columns": spec.columns,
            "rows": [{spec.ranking_column: 61.5}],
        } | overrides
        return LeaderboardDocument(**values)

    def test_stages_the_fixed_effects_and_the_parity_dates_then_each_document(self):
        benchmark = self.Ranked("ranked", [], self.SPECS)
        deps = self.deps()
        documents = {spec.name: self.document(spec) for spec in self.SPECS}
        fixed_effects = pd.DataFrame({"id": ["q1"], "question_fixed_effect": [0.125]})
        parity_dates = {"overall": {"tournament": {"lower": "May 2027", "upper": "June 2028"}}}

        benchmark.write_leaderboards(
            deps, LeaderboardOutputs(documents, fixed_effects, parity_dates, NIGHT)
        )

        storage = deps.benchmark_storage
        assert isinstance(storage, FakeBenchmarkStorage)
        assert [path for _name, path in storage.release_writes] == [
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json",
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json",
            "leaderboards/json/leaderboard_tournament.json",
            "leaderboards/json/leaderboard_preliminary.json",
        ]
        files = {path: content for (_name, path), content in storage.release_files.items()}
        assert json.loads(files["leaderboards/json/leaderboard_preliminary.json"]) == json.loads(
            documents["preliminary"].to_json(NIGHT, [])
        )
        assert json.loads(files[storage.release_writes[0][1]]) == [
            {"id": "q1", "question_fixed_effect": 0.125}
        ]
        assert json.loads(files[storage.release_writes[1][1]]) == parity_dates

    def test_stages_only_the_documents_of_outputs_without_fixed_effects_or_parity_dates(self):
        benchmark = self.Ranked("ranked", [], self.SPECS)
        deps = self.deps()

        benchmark.write_leaderboards(
            deps,
            LeaderboardOutputs({"preliminary": self.document(self.SPECS[1])}, None, None, NIGHT),
        )

        assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
        assert deps.benchmark_storage.release_writes == [
            ("ranked", "leaderboards/json/leaderboard_preliminary.json")
        ]

    def test_stages_no_fixed_effects_for_outputs_without_them_and_the_rest_as_given(self):
        benchmark = self.Ranked("ranked", [], self.SPECS)
        deps = self.deps()
        documents = {spec.name: self.document(spec) for spec in self.SPECS}
        parity_dates = {"overall": {"tournament": {"lower": "May 2027", "upper": "June 2028"}}}

        benchmark.write_leaderboards(deps, LeaderboardOutputs(documents, None, parity_dates, NIGHT))

        storage = deps.benchmark_storage
        assert isinstance(storage, FakeBenchmarkStorage)
        assert [path for _name, path in storage.release_writes] == [
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json",
            "leaderboards/json/leaderboard_tournament.json",
            "leaderboards/json/leaderboard_preliminary.json",
        ]

    @pytest.mark.parametrize("failed_rounds", [[], ["2026-10-11", "2026-11-08"]])
    def test_each_document_records_the_night_and_the_rounds_whose_resolution_failed(
        self, failed_rounds
    ):
        benchmark = self.Ranked("ranked", [], self.SPECS)
        deps = self.deps()
        documents = {spec.name: self.document(spec) for spec in self.SPECS}

        benchmark.write_leaderboards(
            deps, LeaderboardOutputs(documents, None, None, NIGHT, failed_rounds)
        )

        assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
        for name in documents:
            document = json.loads(
                deps.benchmark_storage.release_files[
                    ("ranked", f"leaderboards/json/leaderboard_{name}.json")
                ]
            )
            assert document["computed_for"] == "2026-06-01"
            assert document["failed_rounds"] == failed_rounds

    @pytest.mark.parametrize(
        "name, overrides",
        [
            ("baseline", {"name": "baseline"}),
            ("tournament", {"name": "preliminary"}),
            ("tournament", {"benchmark": "other"}),
            ("tournament", {"ranking_column": "dataset"}),
            ("tournament", {"columns": [Column("dataset", "Dataset", ["dataset"])]}),
        ],
    )
    def test_a_document_that_is_not_one_of_its_leaderboards_stages_nothing(self, name, overrides):
        benchmark = self.Ranked("ranked", [], self.SPECS)
        deps = self.deps()
        documents = {
            "preliminary": self.document(self.SPECS[1]),
            name: self.document(self.SPECS[0], **overrides),
        }
        outputs = LeaderboardOutputs(documents, pd.DataFrame({"id": ["q1"]}), {}, NIGHT)

        with pytest.raises(ValueError, match="not one of `ranked`'s leaderboards"):
            benchmark.write_leaderboards(deps, outputs)

        assert isinstance(deps.benchmark_storage, FakeBenchmarkStorage)
        assert deps.benchmark_storage.release_writes == []
