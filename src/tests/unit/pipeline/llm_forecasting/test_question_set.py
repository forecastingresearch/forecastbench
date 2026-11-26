import json
from datetime import date

import pytest

from benchmarks.binary import binary
from core.forecast_variants import active_forecast_variants
from core.types import QuestionSet
from pipeline._llm_forecasting import question_set as question_set_module
from pipeline._llm_forecasting.runner import render_prompt
from sources import DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES
from tests.factories import make_question_set_file, make_question_set_row


def test_question_set_module_name_matches_domain():
    assert question_set_module.__file__.endswith("question_set.py")


def test_split_questions_uses_source_registry_names():
    items = [
        {"id": "fred-1", "source": "fred"},
        {"id": "market-1", "source": "metaculus"},
    ]

    dataset, market = question_set_module.split_questions(
        items, DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES
    )

    assert dataset == [{"id": "fred-1", "source": "fred"}]
    assert market == [{"id": "market-1", "source": "metaculus"}]


def test_split_questions_rejects_unknown_source():
    with pytest.raises(ValueError, match="Unknown question sources"):
        question_set_module.split_questions(
            [{"id": "q1", "source": "unknown"}], DATASET_SOURCE_NAMES, MARKET_SOURCE_NAMES
        )


def test_limit_questions_for_test_mode_limits_each_type():
    dataset = [{"id": f"d{i}", "source": "fred"} for i in range(4)]
    market = [{"id": f"m{i}", "source": "metaculus"} for i in range(4)]

    assert question_set_module.limit_questions_for_test_mode(dataset, market, limit_per_type=2) == (
        dataset[:2],
        market[:2],
    )


def test_question_set_from_question_set_json():
    question_set = question_set_module.PublishedQuestionSet.from_question_set_json(
        {
            "forecast_due_date": "2026-05-10",
            "question_set": "2026-05-10-llm.json",
            "questions": [{"id": "q1", "source": "fred"}],
        }
    )

    assert question_set.forecast_due_date == "2026-05-10"
    assert question_set.question_set_filename == "2026-05-10-llm.json"
    assert question_set.questions == [{"id": "q1", "source": "fred"}]


def test_question_set_from_question_set_json_defaults_missing_question_set():
    question_set = question_set_module.PublishedQuestionSet.from_question_set_json(
        {
            "forecast_due_date": "2026-05-10",
            "questions": [{"id": "q1", "source": "fred"}],
        }
    )

    assert question_set.question_set_filename == "2026-05-10-llm.json"


def test_question_set_module_does_not_load_through_boundary_reader():
    assert not hasattr(question_set_module, "QuestionSetJsonReader")
    assert not hasattr(question_set_module, "load_question_set")


DATASET_QUESTION = make_question_set_row(
    "GDPC1",
    "fred",
    ["2026-05-17", "2026-06-09"],
    question="Will the “Südmo” series be higher? ✓",
    freeze_datetime_value="1e5",
)
MARKET_QUESTION = make_question_set_row(
    "k1", "kalshi", "N/A", background='Line one.\nLine "two".', freeze_datetime_value="0.07"
)
# A combination question of an older set: its `id` is the list of its two ids.
COMBINATION_QUESTION = make_question_set_row(["k1", "k2"], "kalshi", "N/A")


def stored_set() -> tuple[QuestionSet, dict]:
    """A set read back from its files, and the JSON of its LLM file."""
    files = {
        audience: make_question_set_file(
            "2026-05-10", audience, [DATASET_QUESTION, MARKET_QUESTION, COMBINATION_QUESTION]
        )
        for audience in ("llm", "human")
    }
    question_set = QuestionSet.parse(
        "binary", date(2026, 5, 10), llm=files["llm"], human=files["human"]
    )
    return question_set, json.loads(files["llm"])


def test_a_question_set_gives_the_llm_run_the_questions_its_file_holds():
    question_set, data = stored_set()

    built = question_set_module.PublishedQuestionSet.from_question_set(question_set)

    assert built == question_set_module.PublishedQuestionSet.from_question_set_json(data)
    for from_frame, from_file in zip(built.questions, data["questions"], strict=True):
        assert list(from_frame) == list(from_file)
        assert {k: type(v) for k, v in from_frame.items()} == {
            k: type(v) for k, v in from_file.items()
        }
    assert built.questions[2]["id"] == ["k1", "k2"]


@pytest.mark.parametrize(
    "variant", active_forecast_variants(binary.forecasters.forecast_variants), ids=lambda v: v.key
)
def test_a_prompt_is_the_same_from_the_set_as_from_its_file(variant):
    question_set, data = stored_set()
    built = question_set_module.PublishedQuestionSet.from_question_set(question_set)

    for from_frame, from_file in zip(built.questions, data["questions"], strict=True):
        assert render_prompt(
            from_frame, "2026-05-10", "2026-05-10", variant, DATASET_SOURCE_NAMES
        ) == render_prompt(from_file, "2026-05-10", "2026-05-10", variant, DATASET_SOURCE_NAMES)
