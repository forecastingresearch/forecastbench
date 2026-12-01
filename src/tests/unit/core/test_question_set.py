"""A question set's file: what `QuestionSet.serialize` writes and `QuestionSet.parse` reads.

The file is what the question sets bucket stores and the datasets repository publishes, so its
bytes must not drift.
"""

import json
from datetime import date

import pandas as pd
import pandera.errors
import pytest

from core.types import Audience, QuestionSet, question_set_filename

DUE = date(2026, 3, 1)

QUESTION_KEYS = [
    "id",
    "source",
    "question",
    "resolution_criteria",
    "background",
    "market_info_open_datetime",
    "market_info_close_datetime",
    "market_info_resolution_criteria",
    "url",
    "freeze_datetime",
    "freeze_datetime_value",
    "freeze_datetime_value_explanation",
    "source_intro",
    "resolution_dates",
]


def question(question_id: str | list[str] | tuple[str, str] = "q1", **overrides: object) -> dict:
    """One question as a file holds it: a dataset question unless overridden."""
    row = {
        "id": question_id,
        "source": "fred",
        "question": "Will the series be higher?",
        "resolution_criteria": "Resolves to the value at the source's page.",
        "background": "N/A",
        "market_info_open_datetime": "N/A",
        "market_info_close_datetime": "N/A",
        "market_info_resolution_criteria": "N/A",
        "url": "https://example.org/series",
        "freeze_datetime": "2026-02-19T00:00:00+00:00",
        "freeze_datetime_value": "4.1",
        "freeze_datetime_value_explanation": "The latest value of the series.",
        "source_intro": "The question comes from a data series.",
        "resolution_dates": ["2026-03-08", "2026-03-31"],
    }
    row.update(overrides)
    return row


def question_set(llm: list[dict], human: list[dict] | None = None) -> QuestionSet:
    return QuestionSet(
        "binary", DUE, pd.DataFrame(llm), pd.DataFrame(llm[:1] if human is None else human)
    )


def file_of(questions: list[dict], audience: Audience = Audience.LLM, **header: object) -> dict:
    return {
        "forecast_due_date": DUE.isoformat(),
        "question_set": f"{DUE.isoformat()}-{audience.value}.json",
        "questions": questions,
        **header,
    }


def encode(data: object, **dumps: object) -> bytes:
    """Encode a file as today's writer does, or with other `json.dumps` options."""
    return json.dumps(data, **{"indent": 4, "ensure_ascii": False, **dumps}).encode("utf-8")


def parse(llm: bytes, human: bytes | None = None) -> QuestionSet:
    if human is None:
        human = encode(file_of([question()], Audience.HUMAN))
    return QuestionSet.parse("binary", DUE, llm=llm, human=human)


def test_a_file_is_named_for_its_zero_padded_due_date_and_audience():
    assert question_set_filename(date(2026, 3, 1), Audience.LLM) == "2026-03-01-llm.json"
    assert question_set_filename(date(2026, 3, 1), Audience.HUMAN) == "2026-03-01-human.json"


def test_serialize_writes_the_file_participants_download():
    market = question(
        "0x1",
        source="polymarket",
        question='Will the “Südmo – décor” index say "yes"? ✓',
        background="Line one.\nLine two.",
        resolution_dates="N/A",
    )

    content = question_set([market]).serialize(Audience.LLM)

    assert content.decode("utf-8") == (
        "{\n"
        '    "forecast_due_date": "2026-03-01",\n'
        '    "question_set": "2026-03-01-llm.json",\n'
        '    "questions": [\n'
        "        {\n"
        '            "id": "0x1",\n'
        '            "source": "polymarket",\n'
        '            "question": "Will the “Südmo – décor” index say \\"yes\\"? ✓",\n'
        '            "resolution_criteria": "Resolves to the value at the source\'s page.",\n'
        '            "background": "Line one.\\nLine two.",\n'
        '            "market_info_open_datetime": "N/A",\n'
        '            "market_info_close_datetime": "N/A",\n'
        '            "market_info_resolution_criteria": "N/A",\n'
        '            "url": "https://example.org/series",\n'
        '            "freeze_datetime": "2026-02-19T00:00:00+00:00",\n'
        '            "freeze_datetime_value": "4.1",\n'
        '            "freeze_datetime_value_explanation": "The latest value of the series.",\n'
        '            "source_intro": "The question comes from a data series.",\n'
        '            "resolution_dates": "N/A"\n'
        "        }\n"
        "    ]\n"
        "}"
    )


def test_serialize_writes_each_audience_under_its_own_name():
    qs = question_set([question("q1"), question("q2")], human=[question("q2")])

    llm = json.loads(qs.serialize(Audience.LLM))
    human = json.loads(qs.serialize(Audience.HUMAN))

    assert llm == file_of([question("q1"), question("q2")])
    assert human == file_of([question("q2")], Audience.HUMAN)


def test_serialize_writes_a_dataset_questions_resolution_dates_as_a_list():
    content = question_set([question()]).serialize(Audience.LLM).decode("utf-8")

    assert (
        '            "resolution_dates": [\n'
        '                "2026-03-08",\n'
        '                "2026-03-31"\n'
        "            ]\n"
    ) in content


# Strings a careless reader would turn into another type.
TRICKY = [
    "NaN",
    "null",
    "true",
    "1e5",
    "007",
    "",
    "2026-03-01",
    "2026-03-01T00:00:00Z",
    "🙂",
    "\x07",
]


@pytest.mark.parametrize("text", TRICKY)
def test_a_set_comes_back_from_its_file_unchanged(text):
    qs = question_set([question("q1", freeze_datetime_value=text, background=text)])

    back = parse(qs.serialize(Audience.LLM), qs.serialize(Audience.HUMAN))

    pd.testing.assert_frame_equal(back.llm, qs.llm)
    pd.testing.assert_frame_equal(back.human, qs.human)
    assert (back.benchmark, back.forecast_due_date) == ("binary", DUE)


@pytest.mark.parametrize("text", TRICKY)
def test_a_file_in_todays_form_comes_back_byte_for_byte(text):
    content = encode(file_of([question("q1", freeze_datetime_value=text), question("q2")]))

    assert parse(content).serialize(Audience.LLM) == content


def test_every_value_read_back_is_a_string_or_a_list_of_strings():
    qs = parse(encode(file_of([question("q1"), question("q2", resolution_dates="N/A")])))

    for record in qs.llm.to_dict(orient="records"):
        for key, value in record.items():
            if key == "resolution_dates" and isinstance(value, list):
                assert all(type(item) is str for item in value)
            else:
                assert type(value) is str, key


@pytest.mark.parametrize(
    "dumps",
    [{"ensure_ascii": True}, {"indent": 2}],
    ids=["ascii-escaped", "two-space indent"],
)
def test_an_older_encoding_is_read_and_written_back_in_todays_form(dumps):
    data = file_of([question("q1", question="Südmo ✓")])

    qs = parse(encode(data, **dumps))

    assert qs.serialize(Audience.LLM) == encode(data)


def test_a_file_with_a_final_newline_is_read_and_written_back_without_it():
    data = file_of([question("q1")])

    assert parse(encode(data) + b"\n").serialize(Audience.LLM) == encode(data)


def test_an_older_set_with_combinations_is_read_with_tuple_ids_and_its_extra_key():
    single = question("q1", combination_of="N/A")
    combination = question(["q1", "q2"], combination_of=[question("q1"), question("q2")])
    data = file_of([single, combination])

    qs = parse(encode(data, ensure_ascii=True))

    assert list(qs.llm["id"]) == ["q1", ("q1", "q2")]
    assert list(qs.llm.columns) == list(single)
    assert qs.serialize(Audience.LLM) == encode(data)


def test_a_combination_id_is_written_as_a_json_array():
    qs = question_set([question(("q1", "q2"))])

    assert json.loads(qs.serialize(Audience.LLM))["questions"][0]["id"] == ["q1", "q2"]


@pytest.mark.parametrize(
    "content",
    [
        b"not json",
        encode([question()]),
        encode({"forecast_due_date": DUE.isoformat(), "question_set": "2026-03-01-llm.json"}),
        encode(file_of(None)),
    ],
    ids=["not JSON", "a list", "no questions", "null questions"],
)
def test_a_file_that_holds_no_questions_is_refused_by_name(content):
    with pytest.raises(ValueError, match="2026-03-01-llm.json"):
        parse(content)


@pytest.mark.parametrize(
    "header",
    [
        {"forecast_due_date": "2026-03-15"},
        {"question_set": "2026-03-01-human.json"},
        {"question_set": "2026-03-15-llm.json"},
    ],
    ids=["another due date", "another audience", "another set"],
)
def test_a_file_that_names_another_set_is_refused_by_name(header):
    with pytest.raises(ValueError, match="2026-03-01-llm.json names itself"):
        parse(encode(file_of([question()], **header)))


def test_a_file_missing_a_header_key_is_refused_by_name():
    data = file_of([question()])
    del data["forecast_due_date"]

    with pytest.raises(ValueError, match="2026-03-01-llm.json names itself"):
        parse(encode(data))


def test_the_human_file_is_checked_too():
    llm = encode(file_of([question()]))

    with pytest.raises(ValueError, match="2026-03-01-human.json names itself"):
        parse(llm, encode(file_of([question()], Audience.LLM)))


@pytest.mark.parametrize(
    "questions",
    [
        [{k: v for k, v in question().items() if k != "url"}],
        [question(freeze_datetime_value=4.1)],
        [question("q1"), {k: v for k, v in question("q2").items() if k != "background"}],
        [],
    ],
    ids=["a missing column", "a value that is not a string", "a question lacking a key", "empty"],
)
def test_a_file_whose_questions_do_not_fit_the_schema_is_refused(questions):
    with pytest.raises(pandera.errors.SchemaError):
        parse(encode(file_of(questions)))


def test_a_column_outside_the_schema_keeps_the_values_the_file_gave():
    """No type is inferred: an integer and a null stay as they are, not 1.0 and NaN."""
    data = file_of([question("q1", extra=1), question("q2", extra=None)])

    qs = parse(encode(data))

    assert list(qs.llm["extra"]) == [1, None]
    assert qs.serialize(Audience.LLM) == encode(data)


@pytest.mark.parametrize("value", [float("nan"), float("inf")], ids=["NaN", "infinity"])
def test_serialize_refuses_a_value_json_cannot_hold(value):
    qs = question_set([question("q1", extra=value)])

    with pytest.raises(ValueError):
        qs.serialize(Audience.LLM)


@pytest.mark.parametrize(
    "questions",
    [
        [{k: v for k, v in question().items() if k != "id"}, question("q2")],
        [question(None), question("q2")],
        [question("q1", resolution_dates=None)],
    ],
    ids=["no id", "a null id", "null resolution dates"],
)
def test_a_question_missing_a_value_the_schema_requires_is_refused(questions):
    with pytest.raises(pandera.errors.SchemaError):
        parse(encode(file_of(questions)))


@pytest.mark.parametrize(
    "questions",
    [{"id": ["q1"], "source": ["fred"]}, [question(), "q2"], "q1"],
    ids=["an object of columns", "a list holding a string", "a string"],
)
def test_questions_that_are_not_a_list_of_objects_are_refused_by_name(questions):
    with pytest.raises(ValueError, match="2026-03-01-llm.json"):
        parse(encode(file_of(questions)))


def test_a_file_that_is_not_utf_8_is_refused_by_name():
    content = encode(file_of([question("q1", question="Südmo")])).replace(
        "Südmo".encode(), "Südmo".encode("latin-1")
    )

    with pytest.raises(ValueError, match="2026-03-01-llm.json"):
        parse(content)
