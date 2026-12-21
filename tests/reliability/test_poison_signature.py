"""Poison detection with a pluggable per-task failure signature.

The default signature (exception type + normalized message) is unchanged;
these tests cover opting into a custom callable, its validation, coercion and
the way it drives the consecutive-failure run length.
"""

from __future__ import annotations

import pytest

from taskflow import task
from taskflow.config.settings import SchedulerConfig
from taskflow.core.states import TaskState
from taskflow.core.task import TaskDefinition
from taskflow.exceptions import RegistrationError
from taskflow.worker.worker import (
    _bounded_signature,
    _error_signature,
    _failure_signature,
)


def _definition(**options: object) -> TaskDefinition:
    @task(**options)
    async def sample() -> str:
        return "ok"

    return sample.__taskflow_definition__  # type: ignore[attr-defined]


def _failed(scheduler, invocation_id: str):
    async def predicate() -> bool:
        invocation = await scheduler.persistence.get_invocation(invocation_id)
        return invocation is not None and invocation.status is TaskState.FAILED

    return predicate


# -- definition plumbing ---------------------------------------------------- #
def test_task_decorator_accepts_poison_signature() -> None:
    signature = lambda exc: type(exc).__name__  # noqa: E731

    definition = _definition(poison_signature=signature)
    assert definition.poison_signature is signature


def test_task_decorator_defaults_to_none() -> None:
    assert _definition().poison_signature is None


def test_task_decorator_rejects_non_callable_signature() -> None:
    with pytest.raises(TypeError, match="poison_signature"):
        _definition(poison_signature="not-callable")


def test_task_definition_rejects_non_callable_signature() -> None:
    with pytest.raises(RegistrationError, match="poison_signature"):
        TaskDefinition(func=lambda: None, name="bad", poison_signature=42)  # type: ignore[arg-type]


# -- signature resolution --------------------------------------------------- #
def test_default_signature_is_used_without_a_custom_one() -> None:
    exc = ValueError("bad payload")
    assert _failure_signature(_definition(), exc, SchedulerConfig()) == _error_signature(exc)


def test_scheduler_default_signature_applies_when_task_has_none() -> None:
    exc = ValueError("bad payload")
    config = SchedulerConfig(poison_signature_default=lambda error: "upstream-flaky")
    assert _failure_signature(_definition(), exc, config) == "upstream-flaky"


def test_task_signature_wins_over_scheduler_default() -> None:
    exc = ValueError("bad payload")
    config = SchedulerConfig(poison_signature_default=lambda error: "scheduler")
    definition = _definition(poison_signature=lambda error: "task")
    assert _failure_signature(definition, exc, config) == "task"


def test_non_string_signature_return_is_coerced() -> None:
    exc = ValueError("bad payload")
    definition = _definition(poison_signature=lambda error: 42)
    assert _failure_signature(definition, exc, SchedulerConfig()) == "42"
    assert _bounded_signature(None) == "None"


def test_long_signature_is_hashed_and_bounded() -> None:
    long_text = "request-id:" + "x" * 500
    bounded = _bounded_signature(long_text)
    assert bounded.startswith("sha256:")
    assert len(bounded) <= 64
    assert bounded == _bounded_signature(long_text)
    assert bounded != _bounded_signature(long_text + "y")


def test_broken_custom_signature_falls_back_to_default() -> None:
    exc = ValueError("bad payload")

    def broken(error: BaseException) -> str:
        raise RuntimeError("signature exploded")

    assert _failure_signature(_definition(poison_signature=broken), exc, SchedulerConfig()) == (
        _error_signature(exc)
    )


# -- end-to-end poison detection -------------------------------------------- #
@pytest.mark.integration
async def test_different_custom_signatures_do_not_accumulate(memory_sandbox) -> None:
    """Identical str(exc) across attempts, but the custom signature changes."""
    scheduler = memory_sandbox.scheduler
    attempts = {"n": 0}

    def per_attempt(exc: BaseException) -> str:
        return f"attempt-{attempts['n']}"

    @scheduler.task(
        retries=3,
        retry_backoff="fixed",
        retry_initial_delay=0.01,
        poison_threshold=2,
        poison_signature=per_attempt,
    )
    async def always_same_message() -> str:
        attempts["n"] += 1
        raise ValueError("identical message every time")

    handle = await scheduler.enqueue(always_same_message)
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    assert attempts["n"] == 4  # full retry budget: the run length never reached 2
    letters = await scheduler.list_dead_letters(limit=10)
    match = [r for r in letters.items if r.invocation_id == handle.id]
    assert match and match[0].classification == "exhausted"


@pytest.mark.integration
async def test_identical_custom_signature_still_trips_threshold(memory_sandbox) -> None:
    """Different exception messages, but the custom signature groups them."""
    scheduler = memory_sandbox.scheduler
    attempts = {"n": 0}

    @scheduler.task(
        retries=50,
        retry_backoff="fixed",
        retry_initial_delay=0.01,
        poison_threshold=3,
        poison_signature=lambda exc: "upstream-down",
    )
    async def varying_messages() -> str:
        attempts["n"] += 1
        raise ValueError(f"transient failure #{attempts['n']}")

    handle = await scheduler.enqueue(varying_messages)
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    assert attempts["n"] == 3  # stopped at the poison threshold, not attempt 51
    letters = await scheduler.list_dead_letters(limit=10)
    match = [r for r in letters.items if r.invocation_id == handle.id]
    assert match and match[0].classification == "poison"


@pytest.mark.integration
async def test_scheduler_default_signature_drives_detection(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    scheduler.config.poison_signature_default = lambda exc: "scheduler-wide"
    attempts = {"n": 0}

    @scheduler.task(
        retries=50,
        retry_backoff="fixed",
        retry_initial_delay=0.01,
        poison_threshold=2,
    )
    async def varying_messages() -> str:
        attempts["n"] += 1
        raise ValueError(f"failure #{attempts['n']}")

    handle = await scheduler.enqueue(varying_messages)
    await memory_sandbox.wait_for(_failed(scheduler, handle.id), timeout=15)
    assert attempts["n"] == 2
