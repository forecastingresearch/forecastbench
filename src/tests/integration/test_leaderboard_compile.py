"""Integration: the leaderboard's intake over processed forecast files in a ``local_bucket``.

``download_and_compile_processed_forecast_files`` drops dates that are too recent or whose Always
0.5 file has too few resolved questions, then compiles each eligible file into an entry keyed by
``question_pk``. The leaderboard asks for two resolved dataset questions, so a tiny fixture suffices.
"""

from datetime import date

import pytest

from adapters import data_utils
from adapters.gcs_storage import GcsStorage
from adapters.llm_identities import LlmIdentities
from core.benchmark import ForecastLeaderboardSpec
from core.types import QuestionSubset
from pipeline import _leaderboard as lb
from rules.forecast_set_filters import (
    at_least_days_old,
    leaderboard_eligible,
    max_imputed_pct,
    min_resolved_questions,
)
from tests.factories import leaderboard_run_values, make_processed_forecast_set
from tests.fakes import FakeNotifier

_KEEP = "2025-01-01"  # old enough; Always 0.5 has enough resolved questions
_SPARSE = "2025-02-01"  # old enough, but Always 0.5 has too few resolved questions
_NEW = "2025-05-20"  # newer than the min-days cutoff

_ALWAYS_05 = lb.ALWAYS_05_MODEL

# Rounds at least 50 days old with one resolved market and two resolved dataset questions.
_SPEC = ForecastLeaderboardSpec(
    "tournament",
    ranking_column="brier_index_overall",
    columns=[],
    forecast_set_filters=[
        at_least_days_old(50),
        min_resolved_questions(market=1, dataset=2),
        leaderboard_eligible,
        max_imputed_pct(5),
    ],
    question_subset=QuestionSubset.ALL,
)


def _run(tmp_path) -> lb.LeaderboardRun:
    """A run on the night 2025-06-01: with min_days=50 the cutoff is 2025-04-12."""
    return lb.LeaderboardRun(
        benchmark="binary",
        storage=GcsStorage(local_dir=tmp_path),
        notifier=FakeNotifier(),
        identities=LlmIdentities(),
        night=date(2025, 6, 1),
        n_replicates=5,
        random_seed=None,
        num_cpus=1,
        **leaderboard_run_values(),
    )


def _resolved_mix() -> list[dict]:
    """2 resolved dataset rows (distinct horizons) + 1 resolved market row."""
    return [
        {"id": "fred1", "source": "fred", "resolved": True, "resolution_date": "2025-01-08"},
        {"id": "fred2", "source": "fred", "resolved": True, "resolution_date": "2025-01-31"},
        {
            "id": "metaculus1",
            "source": "metaculus",
            "resolved": True,
            "resolution_date": "2025-01-15",
        },
    ]


def _unresolved_mix() -> list[dict]:
    """Same questions, none resolved, so the date fails the min-resolved threshold."""
    return [{**row, "resolved": False} for row in _resolved_mix()]


def _seed_model(
    local_bucket, due: str, org: str, model: str, forecasts: list[dict], *, eligible: bool = True
) -> None:
    payload = make_processed_forecast_set(
        forecasts,
        organization=org,
        model=model,
        model_organization=org,
        forecast_due_date=due,
        leaderboard_eligible=eligible,
    )
    fname = f"{due}.{org}.{model.lower().replace(' ', '-')}.json"
    local_bucket.seed_processed_forecast_set(due, fname, payload)


def _seed_always_05(local_bucket, due: str, forecasts: list[dict]) -> None:
    payload = make_processed_forecast_set(
        forecasts,
        organization=_ALWAYS_05["organization"],
        model=_ALWAYS_05["model"],
        model_organization=_ALWAYS_05["organization"],
        forecast_due_date=due,
        leaderboard_eligible=True,
    )
    # The min-resolved filter looks for exactly this Always 0.5 filename per date.
    fname = data_utils.get_forecast_filename(due, _ALWAYS_05["model"])
    local_bucket.seed_processed_forecast_set(due, fname, payload)


def test_compile_filters_dates_eligibility_and_min_resolved(local_bucket, tmp_path):

    _seed_always_05(local_bucket, _KEEP, _resolved_mix())
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", _resolved_mix())
    _seed_model(local_bucket, _KEEP, "OrgB", "ModelB", _resolved_mix(), eligible=False)
    _seed_always_05(local_bucket, _SPARSE, _unresolved_mix())
    _seed_model(local_bucket, _SPARSE, "OrgA", "ModelA", _resolved_mix())
    _seed_always_05(local_bucket, _NEW, _resolved_mix())
    _seed_model(local_bucket, _NEW, "OrgA", "ModelA", _resolved_mix())

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(_run(tmp_path), _SPEC)

    assert valid_dates == [_KEEP]

    org_models = {(e["organization"].iloc[0], e["model"].iloc[0]) for e in entries}
    assert org_models == {(_ALWAYS_05["organization"], _ALWAYS_05["model"]), ("OrgA", "ModelA")}
    assert ("OrgB", "ModelB") not in org_models

    for e in entries:
        assert "question_pk" in e.columns
        assert (e["question_pk"].astype(str) != "").all()

    all_pks = set()
    for e in entries:
        all_pks |= set(e["question_pk"].astype(str))
    assert f"{_KEEP}_fred_fred1_7" in all_pks  # dataset: resolution_date − due (2025-01-08) = 7d
    assert f"{_KEEP}_metaculus_metaculus1" in all_pks  # market: no horizon component


def test_dataset_threshold_is_enforced_independently_of_the_market_threshold(
    local_bucket, tmp_path
):
    # One resolved dataset question of the two required fails the date despite the market threshold.
    one_dataset_one_market = [
        {"id": "fred1", "source": "fred", "resolved": True, "resolution_date": "2025-01-08"},
        {
            "id": "metaculus1",
            "source": "metaculus",
            "resolved": True,
            "resolution_date": "2025-01-15",
        },
    ]
    _seed_always_05(local_bucket, _KEEP, one_dataset_one_market)
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", one_dataset_one_market)

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(_run(tmp_path), _SPEC)

    assert valid_dates == []
    assert entries == []


def test_round_without_always_05_file_is_dropped_and_reported_to_slack(local_bucket, tmp_path):
    # A round missing its Always 0.5 file can't be scored, but must not stop the leaderboard.
    _seed_always_05(local_bucket, _KEEP, _resolved_mix())
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", _resolved_mix())
    _seed_model(local_bucket, _SPARSE, "OrgA", "ModelA", _resolved_mix())
    run = _run(tmp_path)

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(run, _SPEC)

    assert valid_dates == [_KEEP]
    assert {str(d) for e in entries for d in e["forecast_due_date"]} == {_KEEP}
    assert len(run.notifier.warnings) == 1
    assert _SPARSE in run.notifier.warnings[0]
    assert _ALWAYS_05["model"] in run.notifier.warnings[0]


def test_forecastbench_llm_files_without_prompt_context_are_skipped(local_bucket, tmp_path):
    # Processed files from the retired baseline leaderboard stay in the bucket; compiling one would
    # make `get_df_info` reject it as an unclassified ForecastBench model and stop the leaderboard.
    _seed_always_05(local_bucket, _KEEP, _resolved_mix())
    for model in ["Claude-2.1 (zero shot)", "Claude-2.1 (zero shot with freeze values)"]:
        payload = make_processed_forecast_set(
            _resolved_mix(),
            organization="ForecastBench",
            model=model,
            model_organization="Anthropic",
            forecast_due_date=_KEEP,
            leaderboard_eligible=True,
        )
        fname = f"{_KEEP}.Anthropic.{model.lower().replace(' ', '-')}.json"
        local_bucket.seed_processed_forecast_set(_KEEP, fname, payload)

    entries, _ = lb.download_and_compile_processed_forecast_files(_run(tmp_path), _SPEC)

    models = {e["model"].iloc[0] for e in entries if e["model_organization"].iloc[0] == "Anthropic"}
    assert models == {"claude-2.1"}


def test_a_retired_forecaster_s_processed_file_in_a_kept_round_is_left_out(local_bucket, tmp_path):
    # The Naive Forecaster's processed files stay in the bucket; no leaderboard scores them.
    _seed_always_05(local_bucket, _KEEP, _resolved_mix())
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", _resolved_mix())
    payload = make_processed_forecast_set(
        _resolved_mix(),
        organization="ForecastBench",
        model="Naive Forecaster",
        model_organization="ForecastBench",
        forecast_due_date=_KEEP,
        leaderboard_eligible=True,
    )
    local_bucket.seed_processed_forecast_set(
        _KEEP, data_utils.get_forecast_filename(_KEEP, "Naive Forecaster"), payload
    )
    run = _run(tmp_path)

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(run, _SPEC)

    assert valid_dates == [_KEEP]
    org_models = {(e["organization"].iloc[0], e["model"].iloc[0]) for e in entries}
    assert org_models == {(_ALWAYS_05["organization"], _ALWAYS_05["model"]), ("OrgA", "ModelA")}
    assert run.notifier.warnings == []


@pytest.mark.parametrize(
    "identity",
    [
        {"organization": "OrgX", "model": {"name": "X"}, "model_organization": "OrgX"},
        {"organization": ["OrgX"], "model": "X", "model_organization": "OrgX"},
        {"organization": "OrgX", "model": "X", "model_organization": ["OrgX"]},
    ],
)
def test_an_ineligible_file_whose_identity_holds_a_json_list_or_object_is_left_out(
    local_bucket, tmp_path, identity
):
    # Such a file names no retired forecaster; as any file not leaderboard eligible, it is ignored.
    _seed_always_05(local_bucket, _KEEP, _resolved_mix())
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", _resolved_mix())
    payload = make_processed_forecast_set(
        _resolved_mix(), forecast_due_date=_KEEP, leaderboard_eligible=False, **identity
    )
    local_bucket.seed_processed_forecast_set(_KEEP, f"{_KEEP}.OrgX.odd.json", payload)
    run = _run(tmp_path)

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(run, _SPEC)

    assert valid_dates == [_KEEP]
    org_models = {(e["organization"].iloc[0], e["model"].iloc[0]) for e in entries}
    assert org_models == {(_ALWAYS_05["organization"], _ALWAYS_05["model"]), ("OrgA", "ModelA")}
    assert run.notifier.warnings == []


def test_market_threshold_is_enforced_independently_of_the_dataset_threshold(
    local_bucket, tmp_path
):
    # Two resolved dataset questions meet the dataset threshold, so only the market one can fail.
    two_datasets_no_market = [
        {"id": "fred1", "source": "fred", "resolved": True, "resolution_date": "2025-01-08"},
        {"id": "fred2", "source": "fred", "resolved": True, "resolution_date": "2025-01-31"},
        {
            "id": "metaculus1",
            "source": "metaculus",
            "resolved": False,
            "resolution_date": "2025-01-15",
        },
    ]
    _seed_always_05(local_bucket, _KEEP, two_datasets_no_market)
    _seed_model(local_bucket, _KEEP, "OrgA", "ModelA", two_datasets_no_market)

    entries, valid_dates = lb.download_and_compile_processed_forecast_files(_run(tmp_path), _SPEC)

    assert valid_dates == []
    assert entries == []
