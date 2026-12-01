"""`Stage` and `Task`: what the orchestrator reads and what a step receives."""

import dataclasses
from datetime import date

import pytest

from core.stage import EVERY_BENCHMARK, Stage, Task
from core.types import OnFailure


def run(task, deps):
    return None


def test_a_stage_with_only_its_work_and_needs_runs_nightly_as_one_task_and_blocks_on_failure():
    stage = Stage(run, needs=["publish_question_set"])

    assert stage.runs_when is None
    assert stage.split is None
    assert stage.on_failure is OnFailure.BLOCK


def test_a_task_cannot_be_changed_after_the_orchestrator_built_it():
    task = Task(night=date(2026, 11, 18), stage="fetch", unit=None, key=None)

    with pytest.raises(dataclasses.FrozenInstanceError):
        task.night = date(2026, 11, 19)


def test_no_step_can_take_the_name_that_stands_for_every_benchmark_s_steps():
    """A step is named for its method, so the name of every benchmark's steps is no identifier."""
    assert not EVERY_BENCHMARK.isidentifier()
