"""`env.SKIP_DATASETS_PUSH`: whether a deployment pushes nothing to the datasets repository."""

import pytest

from adapters import env


@pytest.mark.parametrize("value", [None, "", "0"], ids=["unset", "empty", "0"])
def test_a_deployment_pushes_unless_it_sets_the_switch_to_1(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("SKIP_DATASETS_PUSH", raising=False)
    else:
        monkeypatch.setenv("SKIP_DATASETS_PUSH", value)

    assert env.SKIP_DATASETS_PUSH is False


def test_a_deployment_that_sets_the_switch_to_1_pushes_nothing(monkeypatch):
    monkeypatch.setenv("SKIP_DATASETS_PUSH", "1")

    assert env.SKIP_DATASETS_PUSH is True


@pytest.mark.parametrize("value", ["yes", "true", "2"])
def test_any_other_value_of_the_switch_is_refused(monkeypatch, value):
    monkeypatch.setenv("SKIP_DATASETS_PUSH", value)

    with pytest.raises(ValueError, match="SKIP_DATASETS_PUSH"):
        _ = env.SKIP_DATASETS_PUSH
