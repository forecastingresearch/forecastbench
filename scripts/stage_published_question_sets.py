#!/usr/bin/env python3
r"""Stage the LLM question sets already published, so the forecast steps know them as published.

When to use: once, when the deployment first runs the code where `publish_question_set` stages
each set it publishes in the public release bucket and the forecast steps forecast only a set
staged there (`BenchmarkStorage.is_published`). The sets published before then were never
staged, so a rerun of a forecast step on one of their due dates would forecast nothing.

What it stages: every `YYYY-MM-DD-llm.json` at the root of the question sets bucket due on or
before `--through`, copied byte for byte to `datasets/question_sets/` in the public release
bucket, where `GcsStorage.is_published` looks. Human sets, `latest-*.json` and any other file are
left alone. A set already staged is not overwritten, so a rerun changes nothing.

The script cannot tell a set that was published from one whose publication failed on its night.
Check the dry run's list against the datasets repository's `datasets/question_sets/` before
`--apply`.

Usage, from the repo root, with the values in `variables.mk` set for the one command:
    eval $(cat variables.mk | xargs) python scripts/stage_published_question_sets.py \
        --through 2026-11-22
    eval $(cat variables.mk | xargs) python scripts/stage_published_question_sets.py \
        --through 2026-11-22 --apply

`--through` is the last forecast due date whose set was published. Without `--apply` it lists
what it would copy and what is staged already, and writes nothing. The buckets are
`QUESTION_SETS_BUCKET` and `PUBLIC_RELEASE_BUCKET` from the environment.
"""

import argparse
import os
import re
import sys
import tempfile
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from utils import gcp  # noqa: E402

from adapters.gcs_storage import PUBLISHED_QUESTION_SETS_FOLDER  # noqa: E402

LLM_QUESTION_SET = re.compile(r"(\d{4}-\d{2}-\d{2})-llm\.json")
BUCKET_VARIABLES = ("QUESTION_SETS_BUCKET", "PUBLIC_RELEASE_BUCKET")


def published_question_sets(names: list[str], through: date) -> list[str]:
    """Return the LLM question sets at the bucket's root due on or before `through`, sorted.

    A name whose date is not a real date, such as `2026-02-30-llm.json`, is no question set.

    Args:
        names (list[str]): Every file in the question sets bucket, by its path there.
        through (date): The last forecast due date whose set was published.
    """
    sets = []
    for name in names:
        match = LLM_QUESTION_SET.fullmatch(name)
        if match is None:
            continue
        try:
            due_date = date.fromisoformat(match.group(1))
        except ValueError:
            continue
        if due_date <= through:
            sets.append(name)
    return sorted(sets)


def stage(through: date, apply: bool, environ: dict[str, str]) -> tuple[list[str], list[str]]:
    """Stage each published set the release lacks; copy nothing without `apply`.

    Args:
        through (date): The last forecast due date whose set was published.
        apply (bool): Whether to copy; without it nothing is written.
        environ (dict[str, str]): The environment that names the buckets.

    Returns:
        tuple[list[str], list[str]]: The sets copied, or to copy without `apply`, and the sets
            staged already, each sorted.
    """
    question_sets_bucket = environ["QUESTION_SETS_BUCKET"]
    release_bucket = environ["PUBLIC_RELEASE_BUCKET"]
    names = gcp.storage.list(bucket_name=question_sets_bucket)
    to_copy, staged = [], []
    for name in published_question_sets(names, through):
        destination = f"{PUBLISHED_QUESTION_SETS_FOLDER}/{name}"
        if gcp.storage.file_exists(bucket_name=release_bucket, filename=destination):
            staged.append(name)
            continue
        to_copy.append(name)
        if not apply:
            continue
        with tempfile.TemporaryDirectory() as local_dir:
            local_filename = gcp.storage.download(
                bucket_name=question_sets_bucket,
                filename=name,
                local_filename=f"{local_dir}/{name}",
            )
            gcp.storage.upload(
                bucket_name=release_bucket, local_filename=local_filename, filename=destination
            )
    return to_copy, staged


def main(argv: list[str] | None = None) -> int:
    """Parse the arguments, stage the sets, and print what was done or would be."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--through",
        required=True,
        type=date.fromisoformat,
        help="The last forecast due date whose set was published, YYYY-MM-DD.",
    )
    parser.add_argument(
        "--apply", action="store_true", help="Copy the sets; without it, only list them."
    )
    args = parser.parse_args(argv)

    missing = [name for name in BUCKET_VARIABLES if not os.environ.get(name)]
    if missing:
        print(f"Set {' and '.join(missing)} first: load variables.mk.", file=sys.stderr)
        return 2

    to_copy, staged = stage(args.through, args.apply, dict(os.environ))
    verb = "Copied" if args.apply else "Would copy"
    print(f"{verb} {len(to_copy)} question sets to {PUBLISHED_QUESTION_SETS_FOLDER}/:")
    for name in to_copy:
        print(f"  {name}")
    print(f"Staged already, left as they are: {len(staged)}")
    for name in staged:
        print(f"  {name}")
    if not args.apply:
        print("Nothing was written. Rerun with --apply to copy.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
