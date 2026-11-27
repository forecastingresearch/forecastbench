"""The protocols the benchmark steps call, held to one contract by the fakes and the adapters.

Each test runs on the in-memory fake of `tests/fakes.py` and on the adapter the jobs build:
`GcsStorage` on the local bucket fixture; `GitDatasetsRepository` with `adapters.git` replaced by a
copy into a directory that stands in for the repository;
`SlackNotifier` with the Slack client replaced by a recorder; and `LlmIdentities` on the real
model run registry. No GCP, no network.
"""

import json
import os
import shutil
import threading
from datetime import date, datetime, timezone

import pandas as pd
import pandera.errors
import pytest

from adapters import git, keys, openai_safety, slack
from adapters.fri_utils_llm import FORECAST_EXTRACTION_MODEL, FriUtilsLLMClient
from adapters.gcs_storage import GcsStorage
from adapters.git_datasets_repository import GitDatasetsRepository
from adapters.llm_identities import LlmIdentities
from adapters.slack_notifier import SlackNotifier
from core import constants
from core.types import (
    Audience,
    Output,
    QuestionSet,
    SourceQuestionBank,
    StepOutcome,
    TaskOutcome,
    TaskStatus,
    UnreadableForecastFileError,
)
from sources import ALL_SOURCE_NAMES
from tests.factories import make_acled_fetch_df, make_question_df, make_resolution_df
from tests.fakes import (
    FakeBenchmarkStorage,
    FakeDatasetsRepository,
    FakeForecasterIdentities,
    FakeLLMClient,
    FakeNotifier,
)

DUE = date(2026, 10, 25)
# Non-ASCII text and a final newline: a read that parses and writes back would change them.
CONTENT = '{\n    "question": "Will the “Südmo – décor” index rise? ✓"\n}\n'.encode()


@pytest.fixture(params=["fake", "gcs"])
def storage(request):
    """Return a `BenchmarkStorage` and a function that stores a question set file in it."""
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store(name, filename, content):
            fake.question_set_files[(name, filename)] = content

        return fake, store

    bucket = request.getfixturevalue("local_bucket")

    def store(name, filename, content):
        # `binary`'s folder is the root of the question sets bucket.
        folder = bucket.root / bucket.bucket_names["QUESTION_SETS_BUCKET"]
        (folder / filename).write_bytes(content)

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), store


@pytest.fixture(params=["fake", "gcs"])
def bank(request):
    """Return a `BenchmarkStorage` and functions that store a source's questions and the metadata.

    A source whose questions are never stored has no question file, and the bank holds no metadata
    file until it is stored.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store_questions(source, dfq):
            fake.questions[source] = dfq

        def store_metadata(rows):
            fake.shared_metadata = pd.DataFrame(rows)

        return fake, store_questions, store_metadata

    local_bucket = request.getfixturevalue("local_bucket")

    def store_questions(source, dfq):
        local_bucket.seed_questions(source, dfq.to_dict("records"))

    return (
        GcsStorage(local_dir=request.getfixturevalue("tmp_path")),
        store_questions,
        local_bucket.seed_metadata,
    )


BANK_ROWS = [
    {"id": "GDP", "question": "Will the “Südmo – décor” index rise? ✓", "forecast_horizons": [7]},
    {"id": "CPI", "question": "Will CPI rise?", "forecast_horizons": [7, 30]},
]


def test_storage_returns_each_source_s_questions_in_the_order_asked(bank):
    storage, store_questions, _store_metadata = bank
    store_questions("fred", make_question_df(BANK_ROWS))
    store_questions("kalshi", make_question_df([{"id": "KX-1", "question": "Will it?"}]))
    store_questions("acled", pd.DataFrame(columns=constants.QUESTION_FILE_COLUMNS))

    questions = storage.read_questions(["kalshi", "fred", "acled"])

    assert list(questions) == ["kalshi", "fred", "acled"]
    assert questions["kalshi"]["id"].tolist() == ["KX-1"]
    assert questions["fred"][["id", "question", "forecast_horizons"]].to_dict("records") == [
        {key: row[key] for key in ("id", "question", "forecast_horizons")} for row in BANK_ROWS
    ]
    assert questions["acled"].empty


def test_storage_fails_for_a_source_without_a_question_file(bank):
    storage, store_questions, _store_metadata = bank
    store_questions("fred", make_question_df(BANK_ROWS))

    with pytest.raises(ValueError):
        storage.read_questions(["fred", "kalshi"])


METADATA_ROWS = [
    {"source": "fred", "id": "GDP", "category": "Economics & Business"}
    | {"valid_question": True, "english": True},
    {"source": "kalshi", "id": "KX-1", "category": "Sports"}
    | {"valid_question": "", "english": False},
]


def test_storage_returns_the_shared_metadata_with_its_placeholders(bank):
    storage, _store_questions, store_metadata = bank
    store_metadata(METADATA_ROWS)

    dfmeta = storage.read_shared_metadata()

    assert dfmeta.to_dict("records") == METADATA_ROWS


def test_storage_fails_when_the_bank_holds_no_metadata_file(bank):
    storage, _store_questions, _store_metadata = bank

    with pytest.raises(ValueError):
        storage.read_shared_metadata()


def test_storage_returns_empty_shared_metadata_when_the_bank_has_none(bank):
    storage, _store_questions, store_metadata = bank
    store_metadata([])

    dfmeta = storage.read_shared_metadata()

    assert dfmeta.empty
    assert list(dfmeta.columns) == ["source", "id", "category", "valid_question", "english"]


def question_set_rows(ids: list[str]) -> pd.DataFrame:
    """Rows of a question set: non-ASCII text, a market's "N/A" and a dataset's dates."""
    return pd.DataFrame(
        [
            {
                "id": question_id,
                "source": "fred",
                "question": "Will the “Südmo – décor” index rise? ✓",
                "resolution_criteria": "Resolves to the value at the source's page.",
                "background": 'Line one.\nLine "two".',
                "market_info_open_datetime": "N/A",
                "market_info_close_datetime": "N/A",
                "market_info_resolution_criteria": "N/A",
                "url": "https://example.org/series",
                "freeze_datetime": "2026-10-15T00:00:00+00:00",
                "freeze_datetime_value": "4.1",
                "freeze_datetime_value_explanation": "The latest value, in €.",
                "source_intro": "The question comes from a data series.",
                "resolution_dates": ["2026-11-01", "2026-11-24"],
            }
            for question_id in ids
        ]
    )


@pytest.fixture(params=["fake", "gcs"])
def question_sets(request):
    """Return a `BenchmarkStorage` and a function that reads back a stored question set.

    The function returns the rows of each audience's set of a due date, and the due date of the
    latest set of each audience.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def stored(name, due_date):
            question_set = fake.read_question_set(name, due_date)
            rows = {
                Audience.LLM: question_set.llm.to_dict("records"),
                Audience.HUMAN: question_set.human.to_dict("records"),
            }
            return rows, {
                audience: fake.latest_question_sets[(name, audience)] for audience in rows
            }

        return fake, stored

    local_bucket = request.getfixturevalue("local_bucket")
    request.getfixturevalue("monkeypatch").delenv("RUNNING_LOCALLY", raising=False)

    def stored(name, due_date):
        rows, latest = {}, {}
        for audience in Audience:
            content = local_bucket.read_json(
                "QUESTION_SETS_BUCKET", f"{due_date}-{audience.value}.json"
            )
            assert content["forecast_due_date"] == due_date.isoformat()
            assert content["question_set"] == f"{due_date}-{audience.value}.json"
            rows[audience] = content["questions"]
            newest = local_bucket.read_json("QUESTION_SETS_BUCKET", f"latest-{audience.value}.json")
            latest[audience] = date.fromisoformat(newest["forecast_due_date"])
        return rows, latest

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), stored


def test_storage_keeps_each_question_set_and_makes_the_last_written_the_latest(question_sets):
    storage, stored = question_sets
    first = QuestionSet("binary", DUE, question_set_rows(["q1", "q2"]), question_set_rows(["q2"]))
    second = QuestionSet(
        "binary", date(2026, 10, 11), question_set_rows(["q3"]), question_set_rows(["q3"])
    )

    storage.write_question_set(first)
    storage.write_question_set(second)

    rows, latest = stored("binary", DUE)
    assert rows == {
        Audience.LLM: question_set_rows(["q1", "q2"]).to_dict("records"),
        Audience.HUMAN: question_set_rows(["q2"]).to_dict("records"),
    }
    assert latest == {Audience.LLM: date(2026, 10, 11), Audience.HUMAN: date(2026, 10, 11)}


def test_storage_reads_back_the_question_set_it_wrote(question_sets):
    storage, _stored = question_sets
    written = QuestionSet("binary", DUE, question_set_rows(["q1", "q2"]), question_set_rows(["q2"]))
    storage.write_question_set(written)
    storage.write_question_set(
        QuestionSet(
            "binary", date(2026, 11, 8), question_set_rows(["q3"]), question_set_rows(["q3"])
        )
    )

    read = storage.read_question_set("binary", DUE)

    assert (read.benchmark, read.forecast_due_date) == ("binary", DUE)
    pd.testing.assert_frame_equal(read.llm, written.llm)
    pd.testing.assert_frame_equal(read.human, written.human)


def question_set_file(audience: Audience, questions: list[dict], **dumps) -> bytes:
    """A question set file due `DUE`, encoded as the writer does unless `dumps` says otherwise."""
    data = {
        "forecast_due_date": DUE.isoformat(),
        "question_set": f"{DUE.isoformat()}-{audience.value}.json",
        "questions": questions,
    }
    return json.dumps(data, **{"indent": 4, "ensure_ascii": False, **dumps}).encode()


@pytest.mark.parametrize(
    "stored, missing",
    [([], "2026-10-25-llm.json"), (["2026-10-25-llm.json"], "2026-10-25-human.json")],
    ids=["no file", "no human file"],
)
def test_storage_names_the_question_set_file_it_lacks(storage, stored, missing):
    benchmark_storage, store = storage
    rows = question_set_rows(["q1"]).to_dict("records")
    store("binary", "2026-10-11-llm.json", question_set_file(Audience.LLM, rows))
    store("binary", "2026-10-11-human.json", question_set_file(Audience.HUMAN, rows))
    for filename in stored:
        store("binary", filename, question_set_file(Audience.LLM, rows))

    with pytest.raises(FileNotFoundError, match=missing):
        benchmark_storage.read_question_set("binary", DUE)


def test_storage_reads_an_older_set_with_combinations_and_ascii_escapes(storage):
    """Sets due up to 2025-10-12: a 15th key, `combination_of`, and a list `id`."""
    benchmark_storage, store = storage
    single, other = question_set_rows(["q1", "q2"]).to_dict("records")
    rows = [
        {**single, "combination_of": "N/A"},
        {**single, "id": ["q1", "q2"], "combination_of": [single, other]},
    ]
    store("binary", "2026-10-25-llm.json", question_set_file(Audience.LLM, rows, ensure_ascii=True))
    store(
        "binary",
        "2026-10-25-human.json",
        question_set_file(Audience.HUMAN, rows, ensure_ascii=True),
    )

    question_set = benchmark_storage.read_question_set("binary", DUE)

    assert list(question_set.llm["id"]) == ["q1", ("q1", "q2")]
    assert list(question_set.human["combination_of"])[0] == "N/A"


@pytest.mark.parametrize(
    "llm, error",
    [
        (json.dumps({"forecast_due_date": DUE.isoformat()}).encode(), ValueError),
        (
            question_set_file(Audience.HUMAN, question_set_rows(["q1"]).to_dict("records")),
            ValueError,
        ),
        (
            question_set_file(
                Audience.LLM, question_set_rows(["q1"]).drop(columns="url").to_dict("records")
            ),
            pandera.errors.SchemaError,
        ),
    ],
    ids=["no questions", "another set", "a missing column"],
)
def test_storage_refuses_a_question_set_file_it_cannot_read(storage, llm, error):
    benchmark_storage, store = storage
    rows = question_set_rows(["q1"]).to_dict("records")
    store("binary", "2026-10-25-llm.json", llm)
    store("binary", "2026-10-25-human.json", question_set_file(Audience.HUMAN, rows))

    with pytest.raises(error):
        benchmark_storage.read_question_set("binary", DUE)


@pytest.fixture(params=["fake", "git"])
def repository(request):
    """Return a `DatasetsRepository` and a function that reads back what it published.

    The function returns the published file of a due date and the due date of the latest set.
    """
    if request.param == "fake":
        fake = FakeDatasetsRepository()
        return fake, lambda name, due_date: (
            fake.question_sets[(name, due_date)],
            fake.latest_question_sets[name],
        )

    tmp_path = request.getfixturevalue("tmp_path")
    monkeypatch = request.getfixturevalue("monkeypatch")
    remote = tmp_path / "remote"

    def push(repo_url, files, commit_message, mirrors=None):
        # What `clone_and_push_files` commits: each file copied as it is, a symlink as a symlink.
        for local, destination in files.items():
            (remote / destination).parent.mkdir(parents=True, exist_ok=True)
            if os.path.lexists(remote / destination):
                os.remove(remote / destination)
            shutil.copy(local, remote / destination, follow_symlinks=False)
        return True

    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    monkeypatch.setattr(git, "clone_and_push_files", push)
    monkeypatch.setitem(vars(keys), "API_GITHUB_DATASET_REPO_URL", "git@github.com:o/d.git")
    monkeypatch.setattr(keys, "get_secret_that_may_not_exist", lambda name: None)

    def published(name, due_date):
        folder = remote / "datasets" / "question_sets"
        latest = os.readlink(folder / "latest-llm.json")
        return (
            (folder / f"{due_date.isoformat()}-llm.json").read_bytes(),
            date.fromisoformat(latest.removesuffix("-llm.json")),
        )

    return GitDatasetsRepository(local_dir=tmp_path / "staging"), published


def test_repository_publishes_the_llm_set_as_serialized_and_as_the_latest_set(repository):
    datasets_repository, published = repository
    question_set = QuestionSet(
        "binary", DUE, question_set_rows(["q1", "q2"]), question_set_rows(["q2"])
    )

    datasets_repository.write_question_set(question_set)

    assert published("binary", DUE) == (question_set.serialize(Audience.LLM), DUE)


def test_repository_keeps_each_set_and_makes_the_last_published_the_latest_whatever_its_date(
    repository,
):
    """The latest set is the one published last, not the one with the newest due date.

    `latest-llm.json` is re-pointed on every publish.
    """
    datasets_repository, published = repository
    first = QuestionSet("binary", DUE, question_set_rows(["q1"]), question_set_rows(["q1"]))
    earlier = QuestionSet(
        "binary", date(2026, 10, 11), question_set_rows(["q2"]), question_set_rows(["q2"])
    )
    datasets_repository.write_question_set(first)

    datasets_repository.write_question_set(earlier)

    assert published("binary", DUE) == (first.serialize(Audience.LLM), date(2026, 10, 11))
    assert published("binary", date(2026, 10, 11)) == (
        earlier.serialize(Audience.LLM),
        date(2026, 10, 11),
    )


def test_a_set_read_from_storage_is_published_with_the_bytes_storage_holds(storage, repository):
    """What `create_question_set` stores is what `publish_question_set` pushes, byte for byte."""
    benchmark_storage, store = storage
    datasets_repository, published = repository
    llm, human = question_set_rows(["q1", "q2"]), question_set_rows(["q2"])
    stored = question_set_file(Audience.LLM, llm.to_dict("records"))
    store("binary", "2026-10-25-llm.json", stored)
    store(
        "binary",
        "2026-10-25-human.json",
        question_set_file(Audience.HUMAN, human.to_dict("records")),
    )

    datasets_repository.write_question_set(benchmark_storage.read_question_set("binary", DUE))

    assert published("binary", DUE) == (stored, DUE)


@pytest.fixture()
def published_sets(storage, request):
    """Return a `BenchmarkStorage`, a function that stores a question set file, and a reader.

    The reader returns each file the public release holds, by its path there, as bytes.
    """
    benchmark_storage, store = storage
    if isinstance(benchmark_storage, FakeBenchmarkStorage):
        return (
            benchmark_storage,
            store,
            lambda: {
                f"datasets/question_sets/{due_date.isoformat()}-llm.json": content
                for (_name, due_date), content in benchmark_storage.published_question_sets.items()
            },
        )

    local_bucket = request.getfixturevalue("local_bucket")
    bucket = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    return (
        benchmark_storage,
        store,
        lambda: {
            path.relative_to(bucket).as_posix(): path.read_bytes()
            for path in sorted(bucket.rglob("*"))
            if path.is_file()
        },
    )


def test_storage_knows_no_set_as_published_until_it_is_staged(published_sets):
    storage, _store, staged = published_sets

    assert storage.is_published("binary", DUE) is False
    assert staged() == {}


@pytest.mark.parametrize("running_locally", ["0", "1"])
def test_storage_stages_a_released_set_as_serialized_and_knows_it_as_published(
    published_sets, monkeypatch, running_locally
):
    """Only the LLM set is staged, as the repository publishes it, and only for its due date."""
    monkeypatch.setenv("RUNNING_LOCALLY", running_locally)
    storage, _store, staged = published_sets
    question_set = QuestionSet(
        "binary", DUE, question_set_rows(["q1", "q2"]), question_set_rows(["q2"])
    )

    storage.write_published_question_set(question_set)

    assert staged() == {
        "datasets/question_sets/2026-10-25-llm.json": question_set.serialize(Audience.LLM)
    }
    assert storage.is_published("binary", DUE) is True
    assert storage.is_published("binary", date(2026, 10, 11)) is False


def test_a_set_read_from_storage_is_staged_with_the_bytes_the_repository_publishes(
    published_sets, repository
):
    """What `publish_question_set` stages as released is what it pushes, byte for byte."""
    benchmark_storage, store, staged = published_sets
    datasets_repository, published = repository
    llm, human = question_set_rows(["q1", "q2"]), question_set_rows(["q2"])
    stored = question_set_file(Audience.LLM, llm.to_dict("records"))
    store("binary", "2026-10-25-llm.json", stored)
    store(
        "binary",
        "2026-10-25-human.json",
        question_set_file(Audience.HUMAN, human.to_dict("records")),
    )
    question_set = benchmark_storage.read_question_set("binary", DUE)

    datasets_repository.write_question_set(question_set)
    benchmark_storage.write_published_question_set(question_set)

    assert published("binary", DUE) == (stored, DUE)
    assert staged() == {"datasets/question_sets/2026-10-25-llm.json": stored}


NIGHT = date(2025, 4, 15)
RESOLUTION_ROWS = {
    "fred": [
        {"id": "GDP", "date": "2025-03-01", "value": 100.0},
        {"id": "GDP", "date": "2025-04-01", "value": 101.5},
    ],
    "metaculus": [{"id": "m1", "date": "2025-04-14", "value": 0.25}],
}


@pytest.fixture(params=["fake", "gcs"])
def question_bank(request):
    """Return a `BenchmarkStorage` and a function that stores each source's bank.

    The function takes, by source, the question ids and the resolution values. On the local bucket
    every other source gets a bank of one question, as the job needs every source's.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store(banks):
            fake.question_bank = {
                source: SourceQuestionBank(
                    dfq=make_question_df([{"id": qid} for qid in ids]),
                    dfr=make_resolution_df(rows),
                )
                for source, (ids, rows) in banks.items()
            }

        return fake, store

    local_bucket = request.getfixturevalue("local_bucket")

    def store(banks):
        for source in ALL_SOURCE_NAMES:
            ids, rows = banks.get(
                source,
                ([f"{source}-0"], [{"id": f"{source}-0", "date": "2025-03-01", "value": 1.0}]),
            )
            local_bucket.seed_questions(
                source, make_question_df([{"id": qid} for qid in ids]).to_dict("records")
            )
            if source == "acled":
                local_bucket.seed_fetch(
                    "acled", make_acled_fetch_df([{"event_date": "2025-03-01"}]).to_dict("records")
                )
                continue
            for qid in ids:
                local_bucket.seed_resolution_file(
                    source, qid, [row for row in rows if row["id"] == qid]
                )

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), store


def test_storage_returns_each_source_s_questions_and_resolution_values(question_bank):
    storage, store = question_bank
    store(
        {
            "fred": (["GDP"], RESOLUTION_ROWS["fred"]),
            "metaculus": (["m1"], RESOLUTION_ROWS["metaculus"]),
        }
    )

    bank = storage.read_question_bank(NIGHT)

    for source, rows in RESOLUTION_ROWS.items():
        assert bank[source].dfq["id"].tolist() == sorted({row["id"] for row in rows})
        assert [
            (row["id"], row["date"].date().isoformat(), row["value"])
            for row in bank[source].dfr.to_dict("records")
        ] == [(row["id"], row["date"], row["value"]) for row in rows]


ROUND = "2025-03-02"


def forecast_file(name: str, **fields) -> dict:
    return {
        "organization": "OrgA",
        "model": name,
        "model_organization": "OrgA",
        "question_set": f"{ROUND}-llm.json",
        "forecasts": [
            {
                "id": "q1",
                "source": "fred",
                "forecast": 0.4,
                "resolution_date": "2025-03-09",
                "reasoning": "Because.",
            },
            {"id": "m1", "source": "metaculus", "forecast": 0.7, "resolution_date": None},
        ],
        **fields,
    }


@pytest.fixture(params=["fake", "gcs"])
def forecast_files(request):
    """Return a `BenchmarkStorage` and a function that stores a forecast file under its name.

    The file is a dict, or text that is not JSON.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store(filename, content):
            fake.forecast_files[filename] = content if isinstance(content, dict) else None

        return fake, store

    local_bucket = request.getfixturevalue("local_bucket")

    def store(filename, content):
        path = local_bucket.root / local_bucket.bucket_names["FORECAST_SETS_BUCKET"] / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content if isinstance(content, str) else json.dumps(content))

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), store


def test_storage_lists_the_forecast_files_of_a_round_in_order_leaving_out_test_runs(
    forecast_files,
):
    storage, store = forecast_files
    for filename in [
        f"{ROUND}/{ROUND}.OrgB.model.json",
        f"{ROUND}/{ROUND}.OrgA.model.json",
        f"{ROUND}/TEST.{ROUND}.OrgA.model.json",
        "2025-03-16/2025-03-16.OrgA.model.json",
    ]:
        store(filename, forecast_file("model"))

    names = storage.read_forecast_file_names("binary", ROUND)

    assert names == [f"{ROUND}/{ROUND}.OrgA.model.json", f"{ROUND}/{ROUND}.OrgB.model.json"]


def test_storage_lists_a_round_whose_folder_name_is_not_zero_padded(forecast_files):
    """A round is named as its folder is: `2025-3-02` holds the files of the round due 03-02."""
    storage, store = forecast_files
    store(f"2025-3-02/{ROUND}.OrgA.model.json", forecast_file("model"))
    store(f"{ROUND}/{ROUND}.OrgB.model.json", forecast_file("model"))

    names = storage.read_forecast_file_names("binary", "2025-3-02")

    assert names == [f"2025-3-02/{ROUND}.OrgA.model.json"]


def test_storage_lists_the_rounds_of_the_forecast_files_sorted_as_their_folders_are_named(
    forecast_files,
):
    storage, store = forecast_files
    for filename in [
        f"{ROUND}/{ROUND}.OrgB.model.json",
        "2025-3-16/2025-03-16.OrgA.model.json",
        "2025-02-16/2025-02-16.OrgA.model.json",
        "2025-02-16/2025-02-16.OrgB.model.json",
        # A folder of a test run's files only, and a file that is not JSON.
        "2025-03-30/TEST.2025-03-30.OrgA.model.json",
        "2025-04-13/notes.txt",
        # A file outside every folder.
        "README.json",
    ]:
        store(filename, forecast_file("model"))

    assert storage.read_forecast_rounds("binary") == ["2025-02-16", ROUND, "2025-3-16"]


def test_storage_fails_to_list_the_rounds_when_a_folder_is_not_named_for_a_date(forecast_files):
    storage, store = forecast_files
    store(f"{ROUND}/{ROUND}.OrgA.model.json", forecast_file("model"))
    store("archive/2025-02-16.OrgA.model.json", forecast_file("model"))

    with pytest.raises(ValueError):
        storage.read_forecast_rounds("binary")


def test_storage_returns_a_forecast_file_with_its_forecasts_as_a_frame(forecast_files):
    storage, store = forecast_files
    filename = f"{ROUND}/{ROUND}.OrgA.model.json"
    store(filename, forecast_file("model", leaderboard_eligible=False))
    storage.read_forecast_file_names("binary", ROUND)

    read = storage.read_forecast_file("binary", filename)

    assert {key: value for key, value in read.items() if key != "df"} == forecast_file(
        "model", leaderboard_eligible=False
    )
    assert read["df"].to_dict("records") == [
        {"id": "q1", "source": "fred", "forecast": 0.4, "resolution_date": "2025-03-09"},
        {"id": "m1", "source": "metaculus", "forecast": 0.7, "resolution_date": None},
    ]


def test_storage_fails_on_a_forecast_file_it_cannot_read(forecast_files):
    storage, store = forecast_files
    filename = f"{ROUND}/{ROUND}.Broken.model.json"
    store(filename, "{not json")
    storage.read_forecast_file_names("binary", ROUND)

    with pytest.raises(UnreadableForecastFileError, match="Broken"):
        storage.read_forecast_file("binary", filename)


RESOLUTIONS = pd.DataFrame(
    [
        {
            "id": "q1",
            "source": "fred",
            "direction": (),
            "resolution_date": pd.Timestamp("2025-03-09"),
            "resolved_to": 1.0,
            "resolved": True,
        },
        {
            "id": ("m1", "m2"),
            "source": "metaculus",
            "direction": (1, -1),
            "resolution_date": pd.Timestamp("2025-04-14"),
            "resolved_to": 0.0,
            "resolved": False,
        },
    ]
)
PROCESSED = {
    "organization": "OrgA",
    "model": "Model A",
    "forecast_due_date": ROUND,
    "forecasts": [{"id": "q1", "forecast": 0.4, "imputed": False, "resolved_to": None}],
}


@pytest.fixture(params=["fake", "gcs"])
def resolved_round(request):
    """Return a `BenchmarkStorage` and functions that read back a resolution set and a file.

    The first returns the question set's name and, per resolution, its id, source and value; the
    second the processed forecast file stored under a name.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def resolution_set(name, due_date):
            question_set, resolutions = fake.resolution_sets[(name, due_date)]
            rows = resolutions[["id", "source", "resolved_to"]].to_dict("records")
            return question_set, [(row["id"], row["source"], row["resolved_to"]) for row in rows]

        return (
            fake,
            resolution_set,
            lambda name, filename: fake.processed_forecast_files[(name, filename)],
        )

    local_bucket = request.getfixturevalue("local_bucket")

    def resolution_set(name, due_date):
        content = local_bucket.read_json(
            "PUBLIC_RELEASE_BUCKET", f"datasets/resolution_sets/{due_date}_resolution_set.json"
        )
        assert content["forecast_due_date"] == due_date.isoformat()
        rows = content["resolutions"]
        return content["question_set"], [
            (
                tuple(row["id"]) if isinstance(row["id"], list) else row["id"],
                row["source"],
                row["resolved_to"],
            )
            for row in rows
        ]

    def processed(name, filename):
        return local_bucket.read_json("PROCESSED_FORECAST_SETS_BUCKET", filename)

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), resolution_set, processed


def test_storage_releases_the_resolutions_of_a_round(resolved_round):
    storage, resolution_set, _processed = resolved_round
    due_date = date.fromisoformat(ROUND)

    storage.write_resolution_set("binary", due_date, f"{ROUND}-llm.json", RESOLUTIONS.copy())

    assert resolution_set("binary", due_date) == (
        f"{ROUND}-llm.json",
        [("q1", "fred", 1.0), (("m1", "m2"), "metaculus", 0.0)],
    )


def test_storage_keeps_each_processed_forecast_file_as_given(resolved_round):
    storage, _resolution_set, processed = resolved_round
    filename = f"{ROUND}/{ROUND}.OrgA.model.json"

    storage.write_processed_forecast_file("binary", filename, PROCESSED)

    assert processed("binary", filename) == PROCESSED
    assert list(processed("binary", filename)) == list(PROCESSED)


@pytest.fixture(params=["fake", "gcs"])
def processed_files(request):
    """Return a `BenchmarkStorage` and a function that stores a processed forecast file.

    A dict is stored as the resolve step stores a processed file; text is stored as it is, as a
    file that cannot be read.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store(filename, content):
            if isinstance(content, dict):
                fake.write_processed_forecast_file("binary", filename, content)
                return
            # Text is kept as the JSON it holds, or as a file that is not JSON.
            try:
                fake.processed_forecast_files[("binary", filename)] = json.loads(content)
            except json.JSONDecodeError:
                fake.processed_forecast_files[("binary", filename)] = None

        return fake, store

    local_bucket = request.getfixturevalue("local_bucket")
    storage = GcsStorage(local_dir=request.getfixturevalue("tmp_path"))

    def store(filename, content):
        if isinstance(content, dict):
            storage.write_processed_forecast_file("binary", filename, content)
        else:
            bucket = local_bucket.root / local_bucket.bucket_names["PROCESSED_FORECAST_SETS_BUCKET"]
            (bucket / filename).parent.mkdir(parents=True, exist_ok=True)
            (bucket / filename).write_text(content)

    return storage, store


def test_storage_lists_every_processed_forecast_file_and_round_in_order_leaving_out_test_runs(
    processed_files,
):
    storage, store = processed_files
    for filename in [
        "2025-03-16/2025-03-16.OrgA.model.json",
        f"{ROUND}/{ROUND}.OrgB.model.json",
        f"{ROUND}/{ROUND}.OrgA.model.json",
        f"{ROUND}/TEST.{ROUND}.OrgA.model.json",
    ]:
        store(filename, forecast_file("model"))

    assert storage.read_processed_forecast_file_names("binary") == (
        [
            f"{ROUND}/{ROUND}.OrgA.model.json",
            f"{ROUND}/{ROUND}.OrgB.model.json",
            "2025-03-16/2025-03-16.OrgA.model.json",
        ],
        [ROUND, "2025-03-16"],
    )


def test_storage_fails_to_list_processed_forecast_files_in_a_folder_not_named_for_a_date(
    processed_files,
):
    storage, store = processed_files
    store(f"{ROUND}/{ROUND}.OrgA.model.json", forecast_file("model"))
    store(f"late/{ROUND}.OrgA.model.json", forecast_file("model"))

    with pytest.raises(ValueError):
        storage.read_processed_forecast_file_names("binary")


def test_storage_returns_a_processed_forecast_file_it_kept_with_its_forecasts_as_a_frame(
    processed_files,
):
    storage, store = processed_files
    filename = f"{ROUND}/{ROUND}.OrgA.model.json"
    store(filename, forecast_file("model", leaderboard_eligible=False))

    read = storage.read_processed_forecast_files("binary").read_processed_forecast_file(filename)

    assert {key: value for key, value in read.items() if key != "df"} == forecast_file(
        "model", leaderboard_eligible=False
    )
    assert read["df"].to_dict("records") == [
        {"id": "q1", "source": "fred", "forecast": 0.4, "resolution_date": "2025-03-09"},
        {"id": "m1", "source": "metaculus", "forecast": 0.7, "resolution_date": None},
    ]


def test_storage_returns_the_processed_file_of_a_benchmark_s_own_forecaster_by_round_and_model(
    processed_files,
):
    storage, store = processed_files
    always_05 = forecast_file("Always 0.5", organization="ForecastBench")
    store(f"{ROUND}/{ROUND}.ForecastBench.always-0.5.json", always_05)
    store(f"{ROUND}/{ROUND}.OrgA.model.json", forecast_file("model"))

    files = storage.read_processed_forecast_files("binary")
    read = files.read_processed_baseline_forecast_file(ROUND, "Always 0.5")

    assert {key: value for key, value in read.items() if key != "df"} == always_05


def test_storage_fails_on_a_processed_forecast_file_it_cannot_read(processed_files):
    storage, store = processed_files
    filename = f"{ROUND}/{ROUND}.Broken.model.json"
    store(filename, "{not json")

    with pytest.raises(UnreadableForecastFileError, match="Broken"):
        storage.read_processed_forecast_files("binary").read_processed_forecast_file(filename)


@pytest.mark.parametrize(
    "content",
    [
        json.dumps(forecast_file("model", forecasts=[])),
        json.dumps([forecast_file("model")]),
        json.dumps({k: v for k, v in forecast_file("model").items() if k != "model"}),
        json.dumps(forecast_file("model", question_set=123)),
        json.dumps(forecast_file("model", question_set=["2025-03-02-llm.json"])),
        json.dumps(forecast_file("model", question_set="no-date-here.json")),
        json.dumps(forecast_file("model", question_set="2025-03-09-llm.json")),
    ],
    ids=[
        "no-forecasts",
        "not-an-object",
        "no-model",
        "question-set-a-number",
        "question-set-a-list",
        "question-set-without-a-date",
        "question-set-of-another-date",
    ],
)
def test_storage_fails_on_a_processed_forecast_file_whose_fields_it_cannot_resolve(
    processed_files, content
):
    storage, store = processed_files
    filename = f"{ROUND}/{ROUND}.Broken.model.json"
    store(filename, content)

    with pytest.raises(UnreadableForecastFileError, match="Broken"):
        storage.read_processed_forecast_files("binary").read_processed_forecast_file(filename)


@pytest.mark.parametrize("folder", ["20250302", "late"])
def test_storage_fails_to_list_a_round_folder_not_named_yyyy_mm_dd(processed_files, folder):
    storage, store = processed_files
    store(f"{ROUND}/{ROUND}.OrgA.model.json", forecast_file("model"))
    store(f"{folder}/{ROUND}.OrgA.model.json", forecast_file("model"))

    with pytest.raises(ValueError):
        storage.read_processed_forecast_file_names("binary")


def test_storage_fails_for_a_processed_forecast_file_it_does_not_hold(processed_files):
    storage, store = processed_files
    store(f"{ROUND}/{ROUND}.OrgA.model.json", forecast_file("model"))

    files = storage.read_processed_forecast_files("binary")
    with pytest.raises(FileNotFoundError):
        files.read_processed_baseline_forecast_file(ROUND, "Always 0.5")


@pytest.fixture(params=["fake", "gcs"])
def release(request):
    """Return a `BenchmarkStorage` and a function that reads back a file of the release as bytes."""
    if request.param == "fake":
        fake = FakeBenchmarkStorage()
        return fake, lambda name, path: fake.release_files[(name, path)].encode("utf-8")

    local_bucket = request.getfixturevalue("local_bucket")
    bucket = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    storage = GcsStorage(local_dir=request.getfixturevalue("tmp_path"))
    return storage, lambda name, path: (bucket / path).read_bytes()


# Non-ASCII text and no final newline, then the same file again with one.
RELEASE_FILE = "Team,Model\nAnthral Labs,“Südmo” ✓"


@pytest.mark.parametrize(
    "write, path",
    [
        (
            lambda storage, text: storage.write_leaderboard("binary", "tournament", text),
            "leaderboards/json/leaderboard_tournament.json",
        ),
        (
            lambda storage, text: storage.write_leaderboard_csv("binary", "preliminary", text),
            "leaderboards/csv/leaderboard_preliminary.csv",
        ),
        (
            lambda storage, text: storage.write_question_fixed_effects("binary", text),
            "question-fixed-effects/question_fixed_effects.tournament_leaderboard.json",
        ),
        (
            lambda storage, text: storage.write_parity_dates("binary", text),
            "simulated_llm_parity/parity_dates.tournament_leaderboard.json",
        ),
    ],
    ids=["document", "csv", "question fixed effects", "parity dates"],
)
def test_storage_stages_a_leaderboard_output_at_its_path_in_place_of_the_last(release, write, path):
    storage, read = release

    write(storage, RELEASE_FILE)
    write(storage, f"{RELEASE_FILE}\n")

    assert read("binary", path) == f"{RELEASE_FILE}\n".encode()


def test_storage_returns_the_staged_files_the_repository_publishes_by_kind_and_path(release):
    storage, _read = release
    resolutions = pd.DataFrame(
        [
            {
                "id": "q1",
                "source": "fred",
                "direction": (),
                "resolution_date": pd.Timestamp("2025-03-09"),
                "resolved_to": 1.0,
                "resolved": True,
            }
        ]
    )
    storage.write_resolution_set("binary", date(2025, 3, 16), "2025-03-16-llm.json", resolutions)
    storage.write_resolution_set("binary", date(2025, 3, 2), "2025-03-02-llm.json", resolutions)
    storage.write_leaderboard_csv("binary", "tournament", RELEASE_FILE)
    storage.write_leaderboard_csv("binary", "preliminary", "Rank\n1\n")
    storage.write_question_fixed_effects("binary", "[]")
    storage.write_parity_dates("binary", RELEASE_FILE)
    storage.write_leaderboard("binary", "tournament", '{"rows": []}')
    # A released question set is staged and pushed by its own step.
    storage.write_published_question_set(
        QuestionSet("binary", DUE, question_set_rows(["q1"]), question_set_rows(["q1"]))
    )

    files = storage.read_release_files()

    assert list(files) == [
        Output.RESOLUTION_SETS,
        Output.LEADERBOARDS,
        Output.QUESTION_FIXED_EFFECTS,
        Output.PARITY_DATES,
    ]
    resolution_sets = files[Output.RESOLUTION_SETS]
    assert list(resolution_sets) == [
        "2025-03-02_resolution_set.json",
        "2025-03-16_resolution_set.json",
    ]
    assert [json.loads(content)["question_set"] for content in resolution_sets.values()] == [
        "2025-03-02-llm.json",
        "2025-03-16-llm.json",
    ]
    # Each leaderboard's CSV and document, by their paths under the leaderboards' folder.
    assert files[Output.LEADERBOARDS] == {
        "csv/leaderboard_preliminary.csv": b"Rank\n1\n",
        "csv/leaderboard_tournament.csv": RELEASE_FILE.encode(),
        "json/leaderboard_tournament.json": b'{"rows": []}',
    }
    assert files[Output.QUESTION_FIXED_EFFECTS] == {
        "question_fixed_effects.tournament_leaderboard.json": b"[]"
    }
    assert files[Output.PARITY_DATES] == {
        "parity_dates.tournament_leaderboard.json": RELEASE_FILE.encode()
    }


def test_storage_with_nothing_staged_returns_each_kind_without_a_file(release):
    storage, _read = release

    assert storage.read_release_files() == {
        Output.RESOLUTION_SETS: {},
        Output.LEADERBOARDS: {},
        Output.QUESTION_FIXED_EFFECTS: {},
        Output.PARITY_DATES: {},
    }


@pytest.fixture(params=["fake", "gcs"])
def benchmark_metadata(request):
    """Return a `BenchmarkStorage` that keeps a benchmark's own metadata."""
    if request.param == "fake":
        return FakeBenchmarkStorage()
    request.getfixturevalue("local_bucket")
    return GcsStorage(local_dir=request.getfixturevalue("tmp_path"))


def metadata_table(**tagged: bool) -> pd.DataFrame:
    """Return a benchmark metadata table, one row per id with its `low_probability` tag."""
    return pd.DataFrame(
        {
            "source": ["metaculus"] * len(tagged),
            "id": list(tagged),
            "low_probability": list(tagged.values()),
        }
    )


def test_storage_returns_an_empty_benchmark_metadata_table_when_none_was_written(
    benchmark_metadata,
):
    assert benchmark_metadata.read_benchmark_metadata("binary").empty


def test_storage_returns_the_benchmark_metadata_it_wrote_and_keeps_the_last(benchmark_metadata):
    first = metadata_table(**{"0012": True, "Südmo ✓": False})
    benchmark_metadata.write_benchmark_metadata("binary", first)

    pd.testing.assert_frame_equal(benchmark_metadata.read_benchmark_metadata("binary"), first)

    last = metadata_table(**{"0034": False})
    benchmark_metadata.write_benchmark_metadata("binary", last)

    pd.testing.assert_frame_equal(benchmark_metadata.read_benchmark_metadata("binary"), last)


def test_storage_returns_an_empty_benchmark_metadata_table_written_with_no_columns(
    benchmark_metadata,
):
    benchmark_metadata.write_benchmark_metadata("binary", metadata_table())

    pd.testing.assert_frame_equal(
        benchmark_metadata.read_benchmark_metadata("binary"), pd.DataFrame()
    )


def test_the_bank_holds_binary_s_metadata_at_the_root_of_the_question_bank(local_bucket, tmp_path):
    GcsStorage(local_dir=tmp_path).write_benchmark_metadata("binary", metadata_table(**{"7": True}))

    stored = local_bucket.question_bank_dir() / "benchmark_metadata.jsonl"
    assert [json.loads(line) for line in stored.read_text().splitlines()] == [
        {"source": "metaculus", "id": "7", "low_probability": True}
    ]


@pytest.fixture(params=["fake", "gcs"])
def current_through(request):
    """Return a `BenchmarkStorage` and a function that makes a source current through a night.

    On the bank, the source's question file and fetch file are both last updated that night.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()

        def store(source, night):
            fake.current_through[source] = night

        return fake, store

    local_bucket = request.getfixturevalue("local_bucket")

    def store(source, night):
        updated = datetime(night.year, night.month, night.day, 23, 30, tzinfo=timezone.utc)
        for path in (
            local_bucket.seed_questions(source, []),
            local_bucket.seed_fetch(source, []),
        ):
            os.utime(path, (updated.timestamp(), updated.timestamp()))

    return GcsStorage(local_dir=request.getfixturevalue("tmp_path")), store


def test_storage_returns_the_night_each_named_source_is_current_through(current_through):
    storage, store = current_through
    store("kalshi", date(2026, 10, 15))
    store("acled", date(2026, 10, 14))
    store("fred", date(2026, 10, 1))

    assert storage.read_current_through(["acled", "kalshi"]) == {
        "acled": date(2026, 10, 14),
        "kalshi": date(2026, 10, 15),
    }
    assert list(storage.read_current_through(["kalshi", "acled"])) == ["kalshi", "acled"]


def test_storage_leaves_out_a_source_it_knows_no_night_of(current_through):
    storage, store = current_through
    store("kalshi", date(2026, 10, 15))

    assert storage.read_current_through(["metaculus", "kalshi"]) == {"kalshi": date(2026, 10, 15)}


def _touch(path, updated: datetime) -> None:
    os.utime(path, (updated.timestamp(), updated.timestamp()))


@pytest.mark.parametrize(
    "question_file, fetch_file, through",
    [
        # A failed update leaves the question file behind.
        ("2026-10-14T23:00:00+00:00", "2026-10-15T01:00:00+00:00", date(2026, 10, 14)),
        # A failed fetch leaves the fetch file behind.
        ("2026-10-15T04:00:00+00:00", "2026-10-13T01:00:00+00:00", date(2026, 10, 13)),
        # A night is a UTC date.
        ("2026-10-15T00:30:00+02:00", "2026-10-15T03:00:00+00:00", date(2026, 10, 14)),
    ],
)
def test_the_bank_s_source_is_current_through_the_earlier_update_of_its_question_and_fetch_files(
    local_bucket, tmp_path, question_file, fetch_file, through
):
    _touch(local_bucket.seed_questions("kalshi", []), datetime.fromisoformat(question_file))
    _touch(local_bucket.seed_fetch("kalshi", []), datetime.fromisoformat(fetch_file))

    assert GcsStorage(local_dir=tmp_path).read_current_through(["kalshi"]) == {"kalshi": through}


@pytest.mark.parametrize("missing", ["questions", "fetch"])
def test_the_bank_knows_no_night_of_a_source_without_its_question_file_or_its_fetch_file(
    local_bucket, tmp_path, missing
):
    if missing != "questions":
        local_bucket.seed_questions("kalshi", [])
    if missing != "fetch":
        local_bucket.seed_fetch("kalshi", [])

    assert GcsStorage(local_dir=tmp_path).read_current_through(["kalshi"]) == {}


@pytest.fixture(params=["fake", "gcs"])
def step_outcomes(request):
    """Return a `BenchmarkStorage` that records the outcome of each step."""
    if request.param == "fake":
        return FakeBenchmarkStorage()
    request.getfixturevalue("local_bucket")
    return GcsStorage(local_dir=request.getfixturevalue("tmp_path"))


RESOLVE_OUTCOME = StepOutcome(
    night=date(2026, 11, 22),
    step="binary.resolve_forecasts",
    tasks=[
        TaskOutcome("binary", "2026-10-11", TaskStatus.SUCCEEDED, "https://logs/0"),
        TaskOutcome("binary", "2026-10-25", TaskStatus.FAILED, "https://logs/1 “Südmo” ✓"),
        TaskOutcome("binary", "2026-11-08", TaskStatus.CANCELLED, ""),
    ],
)


def test_storage_returns_the_outcome_of_a_step_as_recorded(step_outcomes):
    once = StepOutcome(
        date(2026, 11, 22), "tag_questions", [TaskOutcome(None, None, TaskStatus.FAILED, "")]
    )
    nothing = StepOutcome(date(2026, 11, 22), "binary.create_question_set", [])
    for outcome in (RESOLVE_OUTCOME, once, nothing):
        step_outcomes.write_step_outcome(outcome)

    assert step_outcomes.read_step_outcome(date(2026, 11, 22), "binary.resolve_forecasts") == (
        RESOLVE_OUTCOME
    )
    assert step_outcomes.read_step_outcome(date(2026, 11, 22), "tag_questions") == once
    assert step_outcomes.read_step_outcome(date(2026, 11, 22), "binary.create_question_set") == (
        nothing
    )


def test_storage_returns_no_outcome_for_a_step_not_recorded_that_night_and_says_nothing(
    step_outcomes, capsys, caplog
):
    step_outcomes.write_step_outcome(RESOLVE_OUTCOME)

    assert step_outcomes.read_step_outcome(date(2026, 11, 21), "binary.resolve_forecasts") is None
    assert (
        step_outcomes.read_step_outcome(date(2026, 11, 22), "binary.compute_leaderboards") is None
    )
    assert capsys.readouterr() == ("", "")
    assert caplog.records == []


def test_storage_keeps_the_last_outcome_recorded_of_a_step(step_outcomes):
    step_outcomes.write_step_outcome(RESOLVE_OUTCOME)
    again = StepOutcome(
        RESOLVE_OUTCOME.night,
        RESOLVE_OUTCOME.step,
        [TaskOutcome("binary", "2026-10-11", TaskStatus.SUCCEEDED, "https://logs/2")],
    )
    step_outcomes.write_step_outcome(again)

    assert step_outcomes.read_step_outcome(RESOLVE_OUTCOME.night, RESOLVE_OUTCOME.step) == again


# Where the repository holds each kind of release.
RELEASE_FOLDERS = {
    "datasets/resolution_sets": Output.RESOLUTION_SETS,
    "leaderboards": Output.LEADERBOARDS,
    "datasets/question_fixed_effects": Output.QUESTION_FIXED_EFFECTS,
    "datasets/parity_dates": Output.PARITY_DATES,
}


@pytest.fixture(params=["fake", "git"])
def release_repository(request):
    """Return a `DatasetsRepository` and a function that returns each commit it pushed.

    A commit is its files by kind and by their paths under the kind's folder in the repository.
    """
    if request.param == "fake":
        fake = FakeDatasetsRepository()
        return fake, lambda: fake.releases

    monkeypatch = request.getfixturevalue("monkeypatch")
    commits = []

    def push(repo_url, files, commit_message, mirrors=None):
        commit: dict[Output, dict[str, bytes]] = {}
        for local, destination in files.items():
            (folder,) = [
                folder for folder in RELEASE_FOLDERS if destination.startswith(f"{folder}/")
            ]
            name = destination.removeprefix(f"{folder}/")
            commit.setdefault(RELEASE_FOLDERS[folder], {})[name] = open(local, "rb").read()
        commits.append(commit)
        return True

    monkeypatch.setenv("RUNNING_LOCALLY", "0")
    monkeypatch.setattr(git, "clone_and_push_files", push)
    monkeypatch.setitem(vars(keys), "API_GITHUB_DATASET_REPO_URL", "git@github.com:o/d.git")
    monkeypatch.setattr(keys, "get_secret_that_may_not_exist", lambda name: None)
    staging = request.getfixturevalue("tmp_path") / "staging"
    return GitDatasetsRepository(local_dir=staging), lambda: commits


def test_repository_publishes_a_release_in_one_commit_each_file_in_its_kind_s_folder(
    release_repository,
):
    repository, commits = release_repository
    release = {
        Output.RESOLUTION_SETS: {"2025-03-02_resolution_set.json": CONTENT},
        Output.LEADERBOARDS: {
            "csv/leaderboard_tournament.csv": b"Rank\r\n1",
            "json/leaderboard_tournament.json": CONTENT,
        },
        Output.QUESTION_FIXED_EFFECTS: {
            "question_fixed_effects.tournament_leaderboard.json": b"[]"
        },
        Output.PARITY_DATES: {"parity_dates.tournament_leaderboard.json": CONTENT},
    }

    repository.write_release(release)

    assert commits() == [release]


def test_repository_pushes_nothing_for_a_release_without_a_file(release_repository):
    repository, commits = release_repository

    repository.write_release({Output.RESOLUTION_SETS: {}, Output.LEADERBOARDS: {}})

    assert commits() == []


@pytest.fixture(params=["fake", "slack"])
def notifier(request):
    """Return a `Notifier` and a function that returns what it delivered, in order."""
    if request.param == "fake":
        fake = FakeNotifier()
        return fake, lambda: fake.warnings

    sent = []

    class RecordingWebClient:
        def __init__(self, token):
            pass

        def chat_postMessage(self, channel, text):
            sent.append(text)

    request.getfixturevalue("monkeypatch").setattr(slack, "WebClient", RecordingWebClient)
    return SlackNotifier(), lambda: sent


def test_notifier_delivers_each_warning_as_given_in_order(notifier):
    adapter, delivered = notifier

    adapter.warn("*FORECAST FILE SKIPPED*\nProblem processing a.json. Invalid JSON.")
    adapter.warn("`metaculus` question m1 resolved to 0.5 (not 0 or 1).")

    assert delivered() == [
        "*FORECAST FILE SKIPPED*\nProblem processing a.json. Invalid JSON.",
        "`metaculus` question m1 resolved to 0.5 (not 0 or 1).",
    ]


LLM_RUN = {
    "organization": "ForecastBench",
    "model_organization": "OpenAI",
    "model_run_key": "gpt-5-mini-2025-08-07-run-variant-01",
}
WITHOUT_CONTEXT = LLM_RUN | {
    "model": "gpt-5-mini-2025-08-07-zero-shot",
    "forecast_variant_key": "zero-shot",
}
WITH_CONTEXT = LLM_RUN | {
    "model": "gpt-5-mini-2025-08-07-zero-shot-with-freeze-values",
    "forecast_variant_key": "zero-shot-with-freeze-values",
}
EXTERNAL = {"organization": "OrgA", "model": "Model A", "model_organization": "OrgA"}
COMPARISON = {
    "organization": "ForecastBench",
    "model": "Imputed Forecaster",
    "model_organization": "ForecastBench",
}
UNKNOWN = {"organization": "ForecastBench", "model": "Unknown LLM", "model_organization": "Nobody"}


@pytest.fixture(params=["fake", "registry"])
def identities(request):
    """Return a `ForecasterIdentities` and a function that makes a forecaster known to it.

    The model run registry knows its forecasters already; the fake is told.
    """
    if request.param == "fake":
        fake = FakeForecasterIdentities()

        def know(identity, without_prompt_context):
            fake.without_prompt_context[fake.key(identity)] = without_prompt_context

        return fake, know

    return LlmIdentities(), lambda identity, without_prompt_context: None


@pytest.mark.parametrize(
    "identity, without_prompt_context",
    [(WITHOUT_CONTEXT, True), (WITH_CONTEXT, False), (EXTERNAL, False), (COMPARISON, False)],
    ids=["zero-shot", "freeze-values", "external", "comparison"],
)
def test_identities_tell_a_forecastbench_llm_run_without_prompt_context(
    identities, identity, without_prompt_context
):
    adapter, know = identities
    know(identity, without_prompt_context)

    assert adapter.is_forecastbench_llm_without_prompt_context(identity) is without_prompt_context


@pytest.mark.parametrize("identity", [EXTERNAL, COMPARISON], ids=["external", "comparison"])
def test_identities_need_not_know_a_forecaster_that_is_no_forecastbench_llm_run(
    identities, identity
):
    adapter, _know = identities

    assert adapter.is_forecastbench_llm_without_prompt_context(identity) is False


def test_identities_fail_for_a_forecastbench_llm_run_they_do_not_know(identities):
    adapter, _know = identities

    with pytest.raises(KeyError):
        adapter.is_forecastbench_llm_without_prompt_context(UNKNOWN)


# The fields the model run registry gives `WITH_CONTEXT`'s run.
WITH_CONTEXT_IDENTITY = {
    "model": "gpt-5-mini-2025-08-07",
    "model_key": "gpt-5-mini-2025-08-07",
    "model_run_slug": "gpt-5-mini-2025-08-07",
    "uses_freeze_values": True,
    "uses_tools": False,
}


@pytest.fixture(params=["fake", "registry"])
def identity_registry(request):
    """Return a `ForecasterIdentities`, told what the model run registry knows of `WITH_CONTEXT`."""
    if request.param == "fake":
        fake = FakeForecasterIdentities()
        fake.identities[fake.key(WITH_CONTEXT)] = WITH_CONTEXT_IDENTITY
        fake.release_dates[LLM_RUN["model_run_key"]] = date(2025, 8, 7)
        return fake

    return LlmIdentities()


def test_identities_give_a_forecastbench_llm_run_its_current_identity(identity_registry):
    identity = dict(WITH_CONTEXT)

    read = identity_registry.read_identity(identity)

    assert read == WITH_CONTEXT | WITH_CONTEXT_IDENTITY
    assert identity == WITH_CONTEXT


@pytest.mark.parametrize("identity", [EXTERNAL, COMPARISON], ids=["external", "comparison"])
def test_identities_return_any_other_identity_as_given(identity_registry, identity):
    read = identity_registry.read_identity(identity)

    assert read == identity
    assert read is not identity


def test_identities_fail_to_read_a_forecastbench_llm_run_they_do_not_know(identity_registry):
    with pytest.raises(KeyError):
        identity_registry.read_identity(UNKNOWN)


# Two files of one model run under one display name, told apart only by their explicit variants.
SAME_NAME = LLM_RUN | {"model": "gpt-5-mini-2025-08-07"}
# Each variant: without prompt context, uses freeze values, the model as the registry names it.
SAME_NAME_VARIANTS = {
    "zero-shot": (True, False, "gpt-5-mini-2025-08-07-zero-shot"),
    "zero-shot-with-freeze-values": (False, True, "gpt-5-mini-2025-08-07"),
}


@pytest.fixture(params=["fake", "registry"])
def same_name_identities(request):
    """Return a `ForecasterIdentities` that knows both `SAME_NAME` files, as the registry does."""
    if request.param == "fake":
        fake = FakeForecasterIdentities()
        for variant, (
            without_prompt_context,
            uses_freeze_values,
            model,
        ) in SAME_NAME_VARIANTS.items():
            key = FakeForecasterIdentities.key(SAME_NAME | {"forecast_variant_key": variant})
            fake.without_prompt_context[key] = without_prompt_context
            fake.identities[key] = {
                "model": model,
                "model_key": "gpt-5-mini-2025-08-07",
                "model_run_slug": "gpt-5-mini-2025-08-07",
                "uses_freeze_values": uses_freeze_values,
                "uses_tools": False,
            }
        return fake

    return LlmIdentities()


@pytest.mark.parametrize("variant", list(SAME_NAME_VARIANTS))
def test_identities_tell_two_files_of_one_name_apart_by_their_explicit_variants(
    same_name_identities, variant
):
    identity = SAME_NAME | {"forecast_variant_key": variant}
    without_prompt_context, uses_freeze_values, model = SAME_NAME_VARIANTS[variant]

    read = same_name_identities.read_identity(identity)

    assert (
        same_name_identities.is_forecastbench_llm_without_prompt_context(identity)
        is without_prompt_context
    )
    assert read["forecast_variant_key"] == variant
    assert read["uses_freeze_values"] is uses_freeze_values
    assert read["model"] == model


def test_identities_give_the_release_date_of_a_model_run(identity_registry):
    assert identity_registry.read_release_date(LLM_RUN["model_run_key"]) == date(2025, 8, 7)


def test_identities_fail_for_the_release_date_of_a_model_run_they_do_not_know(identity_registry):
    with pytest.raises(KeyError):
        identity_registry.read_release_date("unknown-run-variant-01")


LLM_FORECAST_FILE = {
    "organization": "ForecastBench",
    "model": "fake-model-zero-shot-with-freeze-values",
    "model_organization": "Lab “Ü”",
    "forecast_variant_key": "zero-shot-with-freeze-values",
    "question_set": "2026-05-10-llm.json",
    "forecast_due_date": "2026-05-10",
    "forecasts": [
        {"id": "q1", "source": "fred", "forecast": 0.4, "resolution_date": "2026-06-01"},
        {"id": "m1", "source": "metaculus", "forecast": 0.7, "resolution_date": None},
    ],
}
LLM_FORECAST_FILENAME = (
    "2026-05-10/2026-05-10.ForecastBench.P.L.run-zero-shot-with-freeze-values.json"
)
TRANSCRIPT = "2026-05-10/prod/2026-05-10.ForecastBench.P.L.run"


def llm_call(question_id: str, response: str | None, error: str | None = None) -> dict:
    return {
        "role": "forecast",
        "variant": "zero-shot-with-freeze-values",
        "provider": "P",
        "lab": "L",
        "model_run_key": "run",
        "model_run_slug": "slug",
        "provider_model_id": "model-id",
        "question_source": "fred",
        "question_id": question_id,
        "question_url": f"https://example.com/{question_id}",
        "expected_forecasts": 1,
        "prompt": f"Will {question_id} rise? ✓",
        "response": response,
        "error": error,
    }


@pytest.fixture(params=["fake", "gcs"])
def llm_files(request):
    """Return a `BenchmarkStorage` and functions that read back a forecast file and a transcript.

    The second returns the calls of a stored transcript, each with its number, or None when no
    transcript is stored under the name.
    """
    if request.param == "fake":
        fake = FakeBenchmarkStorage()
        return (
            fake,
            lambda filename: fake.forecast_files[filename],
            lambda transcript: fake.stored_llm_call_transcripts.get(transcript),
        )

    local_bucket = request.getfixturevalue("local_bucket")
    monkeypatch = request.getfixturevalue("monkeypatch")
    monkeypatch.setenv("FORECAST_SETS_TRANSCRIPTS_BUCKET", "forecast-sets-transcripts")
    (local_bucket.root / "forecast-sets-transcripts").mkdir()

    def stored_transcript(transcript):
        path = local_bucket.root / "forecast-sets-transcripts" / f"{transcript}.llm-calls.jsonl"
        if not path.exists():
            return None
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    return (
        GcsStorage(local_dir=request.getfixturevalue("tmp_path") / "local"),
        lambda filename: local_bucket.read_json("FORECAST_SETS_BUCKET", filename),
        stored_transcript,
    )


def test_storage_keeps_a_forecast_file_under_its_name_in_place_of_the_last(llm_files):
    storage, stored, _transcript = llm_files
    assert storage.forecast_file_exists("binary", LLM_FORECAST_FILENAME) is False
    storage.write_forecast_file(
        "binary", LLM_FORECAST_FILENAME, {"forecast_variant_key": "v", "forecasts": []}
    )

    local_copy = storage.write_forecast_file("binary", LLM_FORECAST_FILENAME, LLM_FORECAST_FILE)

    assert storage.forecast_file_exists("binary", LLM_FORECAST_FILENAME) is True
    assert stored(LLM_FORECAST_FILENAME) == LLM_FORECAST_FILE
    assert list(stored(LLM_FORECAST_FILENAME)) == list(LLM_FORECAST_FILE)
    assert local_copy.endswith(LLM_FORECAST_FILENAME.split("/")[-1])


def test_storage_keeps_the_forecast_file_as_it_was_written_whatever_the_caller_does_after(
    llm_files,
):
    storage, stored, _transcript = llm_files
    forecast_file = json.loads(json.dumps(LLM_FORECAST_FILE))
    storage.write_forecast_file("binary", LLM_FORECAST_FILENAME, forecast_file)

    forecast_file["forecasts"].append({"id": "late", "source": "fred", "forecast": 0.9})
    forecast_file["model"] = "changed"

    assert stored(LLM_FORECAST_FILENAME) == LLM_FORECAST_FILE


def test_storage_numbers_the_calls_of_a_transcript_in_the_order_they_are_added(llm_files):
    storage, _stored, transcript = llm_files
    storage.write_empty_llm_call_transcript("binary", TRANSCRIPT)
    calls = [llm_call("q1", "*0.4*"), llm_call("q2", None, error="RuntimeError: down")]
    for call in calls:
        storage.upsert_llm_call("binary", TRANSCRIPT, call)

    storage.write_llm_call_transcript("binary", TRANSCRIPT)

    assert transcript(TRANSCRIPT) == [
        {"call_index": index, **call} for index, call in enumerate(calls, start=1)
    ]
    assert [list(call) for call in transcript(TRANSCRIPT)] == [
        ["call_index", *call] for call in calls
    ]


def test_storage_numbers_each_call_once_when_calls_are_added_from_many_threads(llm_files):
    storage, _stored, transcript = llm_files
    storage.write_empty_llm_call_transcript("binary", TRANSCRIPT)
    threads = [
        threading.Thread(
            target=storage.upsert_llm_call, args=("binary", TRANSCRIPT, llm_call(f"q{i}", "*0.4*"))
        )
        for i in range(40)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    storage.write_llm_call_transcript("binary", TRANSCRIPT)

    stored = transcript(TRANSCRIPT)
    assert [call["call_index"] for call in stored] == list(range(1, 41))
    assert sorted(call["question_id"] for call in stored) == sorted(f"q{i}" for i in range(40))


def test_storage_starts_a_transcript_afresh_and_stores_none_that_was_never_started(llm_files):
    storage, _stored, transcript = llm_files
    storage.write_llm_call_transcript("binary", TRANSCRIPT)
    assert transcript(TRANSCRIPT) is None
    storage.write_empty_llm_call_transcript("binary", TRANSCRIPT)
    storage.upsert_llm_call("binary", TRANSCRIPT, llm_call("q1", "*0.4*"))

    storage.write_empty_llm_call_transcript("binary", TRANSCRIPT)
    storage.write_llm_call_transcript("binary", TRANSCRIPT)

    assert transcript(TRANSCRIPT) == []


BASELINE_FORECAST_FILE = {
    "organization": "ForecastBench",
    "model_organization": "ForecastBench",
    "question_set": "2026-05-10-llm.json",
    "forecast_due_date": "2026-05-10",
    "model": "Always 0.5",
    "forecasts": [
        {"id": "q1", "source": "fred", "forecast": 0.5, "resolution_date": "2026-05-17"},
        {"id": ["m1", "m2"], "source": "metaculus", "forecast": 0.5, "resolution_date": None},
    ],
}
BASELINE_FORECAST_FILENAME = "2026-05-10/2026-05-10.ForecastBench.always-0.5.json"


@pytest.fixture(params=["fake", "gcs"])
def baseline_files(request):
    """Return a `BenchmarkStorage` and a function that reads back a stored forecast file."""
    if request.param == "fake":
        fake = FakeBenchmarkStorage()
        return fake, lambda filename: fake.forecast_files[filename]

    local_bucket = request.getfixturevalue("local_bucket")
    request.getfixturevalue("monkeypatch").delenv("RUNNING_LOCALLY", raising=False)
    return (
        GcsStorage(local_dir=request.getfixturevalue("tmp_path")),
        lambda filename: local_bucket.read_json("FORECAST_SETS_BUCKET", filename),
    )


def test_storage_keeps_a_baseline_forecast_file_named_for_its_due_date_and_model(baseline_files):
    storage, stored = baseline_files
    assert storage.forecast_file_exists("binary", BASELINE_FORECAST_FILENAME) is False
    storage.write_baseline_forecast_file("binary", {**BASELINE_FORECAST_FILE, "forecasts": []})
    assert stored(BASELINE_FORECAST_FILENAME) == {**BASELINE_FORECAST_FILE, "forecasts": []}

    storage.write_baseline_forecast_file("binary", BASELINE_FORECAST_FILE)

    assert storage.forecast_file_exists("binary", BASELINE_FORECAST_FILENAME) is True
    assert stored(BASELINE_FORECAST_FILENAME) == BASELINE_FORECAST_FILE
    assert list(stored(BASELINE_FORECAST_FILENAME)) == list(BASELINE_FORECAST_FILE)


def test_storage_keeps_the_baseline_forecast_file_as_it_was_written_whatever_the_caller_does_after(
    baseline_files,
):
    storage, stored = baseline_files
    forecast_file = json.loads(json.dumps(BASELINE_FORECAST_FILE))
    storage.write_baseline_forecast_file("binary", forecast_file)

    forecast_file["forecasts"].append({"id": "late", "source": "fred", "forecast": 0.9})
    forecast_file["model_organization"] = "changed"

    assert stored(BASELINE_FORECAST_FILENAME) == BASELINE_FORECAST_FILE


OPENAI_RUN = "gpt-5-mini-2025-08-07-run-variant-01"
ANTHROPIC_RUN = "claude-3-5-sonnet-20241022-run-variant-01"
# What the fri-utils registry holds of each, and the threads `fri_utils_llm` allows its provider.
RUN_FACTS = {
    OPENAI_RUN: {
        "slug": "gpt-5-mini-2025-08-07",
        "lab": "OpenAI",
        "provider": "OpenAI",
        "provider_model_id": "gpt-5-mini-2025-08-07",
        "max_workers": 50,
    },
    ANTHROPIC_RUN: {
        "slug": "claude-3-5-sonnet-20241022",
        "lab": "Anthropic",
        "provider": "Anthropic",
        "provider_model_id": "claude-3-5-sonnet-20241022",
        "max_workers": 20,
    },
}


def _restore(options: dict, saved: dict) -> None:
    options.clear()
    options.update(saved)


def scripted_answer(prompt: str) -> str:
    if "fail" in prompt:
        raise TimeoutError(f"no answer to {prompt}")
    return f"*0.{len(prompt)}*"


@pytest.fixture(params=["fake", "fri-utils"])
def llm_client(request):
    """Return a function that builds an `LLMClient` bound to a model run, answering the script.

    The function takes the model run's key and the providers whose keys are missing. The real
    client's provider call, `utils.llm.model_registry.get_response`, answers from the script, and
    its secrets are dummies, but those of the missing providers.
    """
    if request.param == "fake":
        return lambda key, missing_keys=(): FakeLLMClient(
            scripted_answer, model_run=key, missing_keys=missing_keys, **RUN_FACTS[key]
        )

    from utils.llm import model_registry
    from utils.llm import model_runs as shared_model_runs

    monkeypatch = request.getfixturevalue("monkeypatch")
    monkeypatch.setattr(model_registry, "_PROVIDER_API_KEYS", {})
    monkeypatch.setattr(
        model_registry,
        "get_response",
        lambda provider, model_id, prompt, options: scripted_answer(prompt),
    )
    monkeypatch.setattr(openai_safety, "get_secret", lambda name: "safety-identifier")
    openai_safety.get_openai_safety_identifier.cache_clear()
    # `prepare` puts the safety identifier into the options of the registry's OpenAI runs.
    for key in (OPENAI_RUN, FORECAST_EXTRACTION_MODEL.model_run_key):
        options = shared_model_runs.get_model_run(key).options
        request.addfinalizer(lambda options=options, saved=dict(options): _restore(options, saved))
    request.addfinalizer(openai_safety.get_openai_safety_identifier.cache_clear)

    def build(key, missing_keys=()):
        run = shared_model_runs.get_model_run(key)
        secrets = {"OpenAI": "API_KEY_OPENAI", "Anthropic": "API_KEY_ANTHROPIC"}
        missing = {secrets[provider] for provider in missing_keys}

        def get_secret(name):
            if name in missing:
                raise RuntimeError(f"no secret {name}")
            return f"fake-{name}"

        monkeypatch.setattr(model_registry, "get_secret", get_secret)
        return FriUtilsLLMClient(run)

    return build


@pytest.mark.parametrize("key", [OPENAI_RUN, ANTHROPIC_RUN])
def test_client_names_the_model_run_it_is_bound_to(llm_client, key):
    client = llm_client(key)

    assert {fact: getattr(client, fact) for fact in RUN_FACTS[key]} == RUN_FACTS[key]
    assert client.model_run == key


@pytest.mark.parametrize("prompt", ["Will it rise? ✓", "\nWill it rise?\n\nAnswer:\n"])
def test_client_sends_the_prompt_as_given_and_returns_the_answer_of_its_model_run(
    llm_client, prompt
):
    client = llm_client(ANTHROPIC_RUN)

    assert client.complete(prompt) == scripted_answer(prompt)


def test_client_raises_the_error_of_a_completion_that_fails(llm_client):
    client = llm_client(ANTHROPIC_RUN)

    with pytest.raises(TimeoutError, match="no answer to fail"):
        client.complete("fail")


def test_client_prepares_when_every_key_its_task_needs_is_there(llm_client):
    client = llm_client(ANTHROPIC_RUN)

    client.prepare()


@pytest.mark.parametrize(
    "missing_keys, message",
    [(("Anthropic",), "Anthropic"), (("Anthropic", "OpenAI"), "Anthropic, OpenAI")],
    ids=["the-run-s", "the-run-s-and-the-extraction-model-s"],
)
def test_client_fails_to_prepare_naming_each_provider_without_a_key(
    llm_client, missing_keys, message
):
    """The task's provider and the extraction model's, OpenAI, are checked together."""
    client = llm_client(ANTHROPIC_RUN, missing_keys)

    with pytest.raises(ValueError, match=f"following providers: {message}\\."):
        client.prepare()
