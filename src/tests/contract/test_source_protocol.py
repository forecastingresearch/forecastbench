"""Contract: a source is a `core.protocols.Source`, the type the stages and the orchestrator name.

`mypy` checks this module from `make lint`. It rejects `as_source` when `BaseSource` lacks a member
of the protocol or has it with another signature. The test covers the registered sources, whose
modules `mypy` does not check.
"""

from typing import get_protocol_members

import pytest

from core.protocols import Source
from main.registries import SOURCES
from sources._base import BaseSource


def as_source(source: BaseSource) -> Source:
    """Return the source as the protocol; the return type is what `mypy` checks."""
    return source


@pytest.mark.parametrize("name", sorted(SOURCES))
def test_registered_source_has_every_member_of_the_source_protocol(name: str) -> None:
    source = as_source(SOURCES[name])

    assert [member for member in get_protocol_members(Source) if not hasattr(source, member)] == []
