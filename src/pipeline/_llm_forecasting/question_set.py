"""The LLM question set a model run forecasts, as the datasets repository publishes it."""

from collections.abc import Collection
from dataclasses import dataclass


@dataclass(frozen=True)
class PublishedQuestionSet:
    """Question-set metadata and questions for one LLM run."""

    forecast_due_date: str
    question_set_filename: str
    questions: list[dict]

    @classmethod
    def from_question_set_json(cls, data: dict) -> "PublishedQuestionSet":
        """Build an LLM question set from the published question set JSON."""
        forecast_due_date = data["forecast_due_date"]
        return cls(
            forecast_due_date=forecast_due_date,
            question_set_filename=data.get("question_set", f"{forecast_due_date}-llm.json"),
            questions=data["questions"],
        )


def split_questions(
    questions: list[dict],
    dataset_source_names: Collection[str],
    market_source_names: Collection[str],
) -> tuple[list[dict], list[dict]]:
    """Split question set items into dataset and market questions.

    Args:
      questions (list[dict]): The questions, as published
      dataset_source_names (Collection[str]): The names of the dataset sources
      market_source_names (Collection[str]): The names of the market sources

    Raises:
      ValueError: A question's source is neither.
    """
    dataset_source_names = set(dataset_source_names)
    market_source_names = set(market_source_names)
    dataset = []
    market = []
    unknown_sources = set()

    for question in questions:
        source = question.get("source")
        if source in dataset_source_names:
            dataset.append(question)
        elif source in market_source_names:
            market.append(question)
        else:
            unknown_sources.add(source)

    if unknown_sources:
        sources = ", ".join(sorted(str(source) for source in unknown_sources))
        raise ValueError(f"Unknown question sources: {sources}")

    return dataset, market


def limit_questions_for_test_mode(
    dataset_questions: list[dict],
    market_questions: list[dict],
    limit_per_type: int,
) -> tuple[list[dict], list[dict]]:
    """Limit dataset and market questions independently for test mode."""
    return (
        dataset_questions[:limit_per_type],
        market_questions[:limit_per_type],
    )


def limit_question_set_for_test_mode(
    question_set: PublishedQuestionSet,
    dataset_source_names: Collection[str],
    market_source_names: Collection[str],
    limit_per_type: int,
) -> PublishedQuestionSet:
    """Return the set with its first dataset questions and then its first market questions.

    Raises:
      ValueError: A question's source is neither a dataset nor a market source.
    """
    dataset_questions, market_questions = split_questions(
        question_set.questions, dataset_source_names, market_source_names
    )
    dataset_questions, market_questions = limit_questions_for_test_mode(
        dataset_questions,
        market_questions,
        limit_per_type,
    )
    return PublishedQuestionSet(
        forecast_due_date=question_set.forecast_due_date,
        question_set_filename=question_set.question_set_filename,
        questions=dataset_questions + market_questions,
    )
