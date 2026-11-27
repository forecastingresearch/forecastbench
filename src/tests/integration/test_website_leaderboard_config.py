"""The website is told to tint the rows of `binary`'s human baselines in its leaderboard tables.

`binary` names its human baselines in its scoring config. The site names the rows it tints in
`_data/leaderboards.yml`, `highlight`: a column, and the texts that column's first field holds on
those rows, which is how `assets/js/leaderboard.js` picks them. Nothing else ties the two, so a
rename on one side alone leaves the rows untinted and the site builds without a warning. The
documents read here are the site's stand-in documents, which `test_leaderboard_files.py` holds to
the ones the leaderboard jobs write. The pages that hand `highlight` to the script are not read:
that takes a build of the site.
"""

import json
import re
from pathlib import Path

import pytest

from benchmarks.binary import binary

SITE = Path(__file__).resolve().parents[2] / "www.forecastbench.org"
CONFIG = SITE / "_data" / "leaderboards.yml"
DOCUMENTS = [
    SITE / "assets" / "data" / f"leaderboard_{name}.json" for name in ("tournament", "preliminary")
]
HUMAN_BASELINES = set(binary.scoring.human_baselines)

# What would make a line mean more to YAML than this reader takes from it: quotes, flow
# collections, anchors, tags, block scalars, a comment after a value, a tab.
_UNREAD_SYNTAX = re.compile(r"""['"\[\]{}&*!|>%@`\t]| #""")


def read_highlight(text: str) -> tuple[str, list[str]]:
    """Return the column and the values of `highlight` in the site's leaderboard config.

    A reader of the shape the file has, not of YAML: top-level keys, one level of nested keys, plain
    text values, and one list, `highlight.values`. Any other line stops it, so a change to the
    file's shape is met here rather than misread. Only spaces are trimmed, as YAML trims them, so a
    name that ends in another whitespace character stays unequal to the baseline's.

    Args:
        text (str): The config file's text.

    Raises:
        ValueError: A line is not of that shape, or `highlight` lacks its column or its values.
    """
    top: dict[str, str | dict[str, str | list[str]]] = {}
    parent = child = None  # the keys whose nested lines and list items may follow
    for number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        where = (
            f"{CONFIG.name}, line {number}: {line!r}. Teach `read_highlight` in this test to read "
            "it, or write the line in the shape it reads"
        )
        if _UNREAD_SYNTAX.search(line):
            raise ValueError(f"syntax this reader does not read at {where}")
        indent = len(line) - len(line.lstrip(" "))
        if stripped.startswith("- "):
            if (indent, parent, child) != (4, "highlight", "values"):
                raise ValueError(f"a list other than highlight.values at {where}")
            item = stripped[2:].strip(" ")
            if ":" in item:
                raise ValueError(f"a list item that is not plain text at {where}")
            top["highlight"]["values"].append(item)
            continue
        key, colon, value = stripped.partition(":")
        value = value.strip(" ")
        if not colon or not key or ":" in value:
            raise ValueError(f"not a line of a key and a plain text value at {where}")
        if indent == 0:
            if key in top:
                raise ValueError(f"a key given twice at {where}")
            top[key] = value or {}
            parent, child = (None if value else key), None
        elif indent == 2 and parent is not None:
            if key in top[parent]:
                raise ValueError(f"a key given twice at {where}")
            top[parent][key] = value or []
            child = None if value else key
        else:
            raise ValueError(f"an indentation this reader does not read at {where}")

    highlight = top.get("highlight")
    if not isinstance(highlight, dict):
        raise ValueError(f"{CONFIG.name} has no `highlight` with nested keys")
    column, values = highlight.get("column"), highlight.get("values")
    if not isinstance(column, str) or not column:
        raise ValueError(f"{CONFIG.name} names no `highlight.column`")
    if not isinstance(values, list) or not values:
        raise ValueError(f"{CONFIG.name} lists no `highlight.values`")
    return column, values


def test_the_site_is_told_to_tint_binary_s_human_baselines_and_nothing_else():
    """A human baseline renamed on one side only leaves its rows on the website untinted."""
    _, values = read_highlight(CONFIG.read_text())

    assert set(values) == HUMAN_BASELINES, (
        f"`highlight.values` in {CONFIG.relative_to(SITE.parent)} must be the human baselines "
        "`binary` names in `scoring.human_baselines` (`benchmarks/binary/_leaderboards.py`)"
    )


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda path: path.stem)
def test_the_rows_the_site_is_told_to_tint_in_each_table_are_the_human_baselines(document):
    """The tinted column is one the documents have, and its first field names each baseline's row."""
    column, values = read_highlight(CONFIG.read_text())
    doc = json.loads(document.read_text())
    fields = {c["key"]: c["fields"] for c in doc["columns"]}

    assert column in fields, f"the documents have no column `{column}`, named by `highlight.column`"
    tinted = {row.get(fields[column][0]) for row in doc["rows"]} & set(values)
    assert tinted == HUMAN_BASELINES, (
        f"in {document.name}, the rows whose `{fields[column][0]}` field `assets/js/leaderboard.js` "
        f"tints by `highlight` in {CONFIG.relative_to(SITE.parent)} must be the human baselines'"
    )
