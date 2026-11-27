"""scripts/stage_published_question_sets.py on the local bucket stand-in."""

import importlib.util
from datetime import date
from pathlib import Path

import pytest

from adapters.gcs_storage import GcsStorage

SCRIPT = Path(__file__).resolve().parents[4] / "scripts" / "stage_published_question_sets.py"

# Each file of the question sets bucket, by its path there, and what it holds. Non-ASCII text and
# no final newline: a parse or a text-mode copy would change the bytes.
QUESTION_SETS = {
    "2026-10-11-llm.json": '{"set": "2026-10-11 “Südmo” ✓"}'.encode(),
    "2026-10-11-human.json": b'{"set": "2026-10-11 human"}',
    "2026-10-25-llm.json": b'{"set": "2026-10-25"}\n',
    "2026-10-25-human.json": b'{"set": "2026-10-25 human"}',
    # Due after the last published due date: created, not yet published.
    "2026-11-08-llm.json": b'{"set": "2026-11-08"}',
    "2026-11-08-human.json": b'{"set": "2026-11-08 human"}',
    "latest-llm.json": b'{"set": "latest"}',
    "latest-human.json": b'{"set": "latest human"}',
    "README.md": b"# Question sets\n",
    # Named for a date that does not exist.
    "2026-02-30-llm.json": b"{}",
    "archive/2024-07-21-llm.json": b"{}",
}
THROUGH = "2026-10-25"


@pytest.fixture(scope="module")
def script():
    spec = importlib.util.spec_from_file_location("stage_published_question_sets", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def buckets(local_bucket):
    """Fill the question sets bucket; return a function that lists the release bucket's files."""
    question_sets = local_bucket.root / local_bucket.bucket_names["QUESTION_SETS_BUCKET"]
    for name, content in QUESTION_SETS.items():
        (question_sets / name).parent.mkdir(parents=True, exist_ok=True)
        (question_sets / name).write_bytes(content)
    release = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]

    def staged() -> dict[str, bytes]:
        return {
            path.relative_to(release).as_posix(): path.read_bytes()
            for path in sorted(release.rglob("*"))
            if path.is_file()
        }

    return staged


def test_a_dry_run_lists_what_it_would_copy_and_writes_nothing(script, buckets, capsys):
    assert script.main(["--through", THROUGH]) == 0

    assert buckets() == {}
    assert capsys.readouterr().out == (
        "Would copy 2 question sets to datasets/question_sets/:\n"
        "  2026-10-11-llm.json\n"
        "  2026-10-25-llm.json\n"
        "Staged already, left as they are: 0\n"
        "Nothing was written. Rerun with --apply to copy.\n"
    )


def test_apply_stages_the_llm_sets_due_through_the_date_byte_for_byte(script, buckets, tmp_path):
    assert script.main(["--through", THROUGH, "--apply"]) == 0

    assert buckets() == {
        "datasets/question_sets/2026-10-11-llm.json": QUESTION_SETS["2026-10-11-llm.json"],
        "datasets/question_sets/2026-10-25-llm.json": QUESTION_SETS["2026-10-25-llm.json"],
    }
    storage = GcsStorage(local_dir=tmp_path)
    assert storage.is_published("binary", date(2026, 10, 11))
    assert storage.is_published("binary", date(2026, 10, 25))
    assert not storage.is_published("binary", date(2026, 11, 8))


def test_a_set_staged_already_is_left_as_it_is_and_a_second_apply_changes_nothing(
    script, buckets, local_bucket, capsys
):
    release = local_bucket.root / local_bucket.bucket_names["PUBLIC_RELEASE_BUCKET"]
    staged_by_publish = release / "datasets/question_sets/2026-10-25-llm.json"
    staged_by_publish.parent.mkdir(parents=True)
    staged_by_publish.write_bytes(b"as published")

    assert script.main(["--through", THROUGH, "--apply"]) == 0
    first = buckets()
    capsys.readouterr()
    assert script.main(["--through", THROUGH, "--apply"]) == 0

    assert first == {
        "datasets/question_sets/2026-10-11-llm.json": QUESTION_SETS["2026-10-11-llm.json"],
        "datasets/question_sets/2026-10-25-llm.json": b"as published",
    }
    assert buckets() == first
    assert capsys.readouterr().out == (
        "Copied 0 question sets to datasets/question_sets/:\n"
        "Staged already, left as they are: 2\n"
        "  2026-10-11-llm.json\n"
        "  2026-10-25-llm.json\n"
    )


@pytest.mark.parametrize("variable", ["QUESTION_SETS_BUCKET", "PUBLIC_RELEASE_BUCKET"])
def test_an_unset_bucket_stops_it_before_anything_is_read_or_written(
    script, buckets, monkeypatch, capsys, variable
):
    monkeypatch.delenv(variable)

    assert script.main(["--through", THROUGH, "--apply"]) == 2

    assert buckets() == {}
    assert capsys.readouterr().err == f"Set {variable} first: load variables.mk.\n"
