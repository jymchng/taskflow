"""State machine contract tests."""

import pytest

from taskflow.core.states import (
    ExecutionStatus,
    ScheduleStatus,
    TaskState,
    WorkerState,
    can_transition,
    terminal_states,
    validate_transition,
)
from taskflow.exceptions import InvalidTransitionError


def test_happy_path_transitions():
    path = [
        (TaskState.PENDING, TaskState.SCHEDULED),
        (TaskState.SCHEDULED, TaskState.QUEUED),
        (TaskState.QUEUED, TaskState.CLAIMED),
        (TaskState.CLAIMED, TaskState.RUNNING),
        (TaskState.RUNNING, TaskState.SUCCEEDED),
        (TaskState.RUNNING, TaskState.QUEUED),
    ]
    for current, new in path:
        assert can_transition(current, new)
        validate_transition(current, new)  # must not raise


def test_retry_loop_is_allowed():
    validate_transition(TaskState.RUNNING, TaskState.RETRYING)
    validate_transition(TaskState.RETRYING, TaskState.QUEUED)
    validate_transition(TaskState.QUEUED, TaskState.CLAIMED)


def test_invalid_transitions_rejected():
    invalid = [
        (TaskState.SUCCEEDED, TaskState.RUNNING),
        (TaskState.CANCELLED, TaskState.QUEUED),
        (TaskState.PENDING, TaskState.SUCCEEDED),
        (TaskState.QUEUED, TaskState.SUCCEEDED),
        (TaskState.RUNNING, TaskState.SCHEDULED),
    ]
    for current, new in invalid:
        assert not can_transition(current, new)
        with pytest.raises(InvalidTransitionError):
            validate_transition(current, new)


def test_manual_retry_from_failed_and_timed_out():
    validate_transition(TaskState.FAILED, TaskState.QUEUED)
    validate_transition(TaskState.TIMED_OUT, TaskState.QUEUED)


def test_terminal_states():
    terminal = terminal_states()
    assert TaskState.SUCCEEDED in terminal
    assert TaskState.CANCELLED in terminal
    assert TaskState.RUNNING not in terminal


def test_enums_are_stable_strings():
    assert TaskState.RUNNING.value == "running"
    assert WorkerState.DRAINING.value == "draining"
    assert ScheduleStatus.ACTIVE.value == "active"
    assert ExecutionStatus.LOST.value == "lost"
