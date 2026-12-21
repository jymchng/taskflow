"""Retry policy and backoff strategy tests."""

import pytest

from taskflow.retry.policies import RetryPolicy


class Transient(Exception): ...


class Permanent(Exception): ...


def test_should_retry_respects_attempt_budget():
    policy = RetryPolicy(max_attempts=3)
    assert policy.should_retry(Transient(), attempt=1)
    assert policy.should_retry(Transient(), attempt=2)
    assert not policy.should_retry(Transient(), attempt=3)


def test_non_retryable_wins():
    policy = RetryPolicy(max_attempts=5, non_retryable_on=(Permanent,))
    assert not policy.should_retry(Permanent(), attempt=1)
    assert policy.should_retry(Transient(), attempt=1)


def test_retry_on_filters_exception_types():
    policy = RetryPolicy(max_attempts=5, retry_on=(Transient,))
    assert policy.should_retry(Transient(), attempt=1)
    assert not policy.should_retry(Permanent(), attempt=1)


def test_predicate_overrides():
    policy = RetryPolicy(
        max_attempts=5,
        predicate=lambda exc, attempt: attempt < 2 and "retry-me" in str(exc),
    )
    assert policy.should_retry(Transient("please retry-me"), attempt=1)
    assert not policy.should_retry(Transient("nope"), attempt=1)
    assert not policy.should_retry(Transient("please retry-me"), attempt=2)


def test_backoff_delays():
    policy = RetryPolicy(
        max_attempts=5,
        backoff="exponential",
        initial_delay=2.0,
        max_delay=60.0,
        jitter=False,
    )
    assert policy.delay_for(1) == 2.0
    assert policy.delay_for(2) == 4.0
    assert policy.delay_for(3) == 8.0
    assert policy.delay_for(6) == 60.0  # clamped

    fixed = RetryPolicy(max_attempts=4, backoff="fixed", initial_delay=7.0, jitter=False)
    assert fixed.delay_for(2) == 7.0

    linear = RetryPolicy(max_attempts=4, backoff="linear", initial_delay=3.0, jitter=False)
    assert linear.delay_for(2) == 6.0


def test_jitter_bounds():
    policy = RetryPolicy(max_attempts=5, backoff="exponential", initial_delay=8.0, max_delay=100.0, jitter=True)
    for attempt in range(1, 6):
        delay = policy.delay_for(attempt)
        expected = min(8.0 * 2 ** (attempt - 1), 100.0)
        assert 0.75 * expected <= delay <= 1.25 * expected


def test_custom_delay_strategy():
    policy = RetryPolicy(
        max_attempts=5,
        delay_strategy=lambda attempt, policy_: attempt * 0.5,
    )
    assert policy.delay_for(3) == 1.5


def test_validation():
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError):
        RetryPolicy(initial_delay=10, max_delay=5)


def test_upper_bound_property():
    policy = RetryPolicy(max_attempts=4, backoff="exponential", initial_delay=1.0, max_delay=100.0, jitter=False)
    assert policy.total_delays_upper_bound == 1 + 2 + 4
