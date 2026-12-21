"""Error ergonomics: hints/context, aggregation and backward compatibility."""

from __future__ import annotations

import pickle

import pytest

from taskflow.config.settings import SchedulerConfig
from taskflow.config.validation import (
    ValidationCollector,
    non_negative,
    one_of,
    positive,
    valid_queue,
    valid_timezone,
)
from taskflow.exceptions import (
    ConfigurationError,
    RetryExhaustedError,
    TaskExecutionError,
    TaskflowError,
    ValidationErrors,
    ValidationIssue,
)


# --------------------------------------------------------------------------- #
# TaskflowError: message, hint, context
# --------------------------------------------------------------------------- #
def test_plain_error_message_is_unchanged():
    exc = TaskflowError("boom")
    assert str(exc) == "boom"
    assert exc.hint is None
    assert exc.context == {}
    assert exc.to_dict() == {"type": "TaskflowError", "message": "boom"}


def test_hint_and_context_render_in_str():
    exc = TaskflowError(
        "queue is full",
        hint="slow down producers",
        context={"queue": "emails", "depth": 10},
    )
    text = str(exc)
    assert text.startswith("queue is full")
    assert "queue='emails'" in text
    assert "depth=10" in text
    assert "hint: slow down producers" in text


def test_with_hint_and_with_context_chain():
    exc = TaskflowError("bad value")
    assert exc.with_hint("use 1") is exc
    assert exc.with_context(field="x", value=0) is exc
    assert exc.hint == "use 1"
    assert exc.context == {"field": "x", "value": 0}
    assert "hint: use 1" in str(exc)


def test_to_dict_includes_structured_fields():
    exc = ConfigurationError(
        "SchedulerConfig.tick_interval must be > 0",
        hint="set tick_interval to 1",
        context={"field": "tick_interval", "value": 0},
    )
    data = exc.to_dict()
    assert data["type"] == "ConfigurationError"
    assert data["message"] == "SchedulerConfig.tick_interval must be > 0"
    assert data["hint"] == "set tick_interval to 1"
    assert data["context"] == {"field": "tick_interval", "value": 0}


def test_existing_subclasses_still_construct():
    exc = TaskExecutionError("boom", exc_type_name="ValueError", traceback="tb")
    assert str(exc) == "boom"
    assert exc.exc_type_name == "ValueError"
    assert exc.traceback == "tb"

    retry = RetryExhaustedError("gave up", attempts=3, last_exception=ValueError("x"))
    assert str(retry) == "gave up"
    assert retry.attempts == 3


def test_plain_errors_still_pickle():
    exc = pickle.loads(pickle.dumps(ConfigurationError("boom")))
    assert isinstance(exc, ConfigurationError)
    assert str(exc) == "boom"


# --------------------------------------------------------------------------- #
# Single-value helpers keep the old contract, now with hints
# --------------------------------------------------------------------------- #
def test_single_rule_helpers_keep_raising_first_error():
    config = SchedulerConfig()
    with pytest.raises(ConfigurationError) as info:
        positive(config, "tick_interval", 0)
    exc = info.value
    assert not isinstance(exc, ValidationErrors)
    assert "SchedulerConfig.tick_interval must be > 0" in str(exc)
    assert exc.hint is not None
    assert exc.context == {"field": "tick_interval", "value": 0}


def test_each_single_rule_helper_reports_field_and_value():
    config = SchedulerConfig()
    checks = [
        (lambda: non_negative(config, "default_retries", -1), "default_retries"),
        (lambda: valid_timezone(config, "timezone", "Not/AZone"), "timezone"),
        (lambda: one_of(config, "policy", "explode", ("skip", "fire_once")), "policy"),
        (lambda: valid_queue(config, "default_queue", "has spaces!"), "default_queue"),
    ]
    for check, field in checks:
        with pytest.raises(ConfigurationError) as info:
            check()
        assert field in str(info.value)
        assert info.value.hint
        assert info.value.context["field"] == field


# --------------------------------------------------------------------------- #
# Aggregation
# --------------------------------------------------------------------------- #
def test_collector_collects_every_issue():
    config = SchedulerConfig()
    with pytest.raises(ValidationErrors) as info:
        with ValidationCollector(config) as issues:
            issues.positive("tick_interval", 0)
            issues.valid_queue("default_queue", "has spaces!")
            issues.valid_timezone("timezone", "Not/AZone")
            issues.one_of("default_misfire_policy", "explode", ("skip", "fire_once"))

    exc = info.value
    paths = [issue.path for issue in exc.issues]
    assert paths == [
        "SchedulerConfig.tick_interval",
        "SchedulerConfig.default_queue",
        "SchedulerConfig.timezone",
        "SchedulerConfig.default_misfire_policy",
    ]
    assert len(issues) == 4
    text = str(exc)
    for path in paths:
        assert path in text
    assert text.startswith("4 validation issues found in SchedulerConfig")
    assert text.count("hint:") == 4


def test_collector_clean_config_does_not_raise():
    config = SchedulerConfig()
    with ValidationCollector(config) as issues:
        issues.positive("tick_interval", config.tick_interval)
        issues.valid_queue("default_queue", config.default_queue)
        issues.valid_timezone("timezone", config.timezone)
    assert len(issues) == 0
    assert not issues


def test_collector_add_custom_issue():
    issues = ValidationCollector(SchedulerConfig())
    issues.add("queue_limits", "queue limit must be >= 1", hint="use 10", value=0)
    assert issues  # truthy once an issue is recorded
    with pytest.raises(ValidationErrors) as info:
        issues.raise_if_any()
    issue = info.value.issues[0]
    assert issue.path == "SchedulerConfig.queue_limits"
    assert issue.hint == "use 10"
    assert issue.value == 0


# --------------------------------------------------------------------------- #
# Backward compatibility of the aggregate
# --------------------------------------------------------------------------- #
def test_aggregate_is_still_a_configuration_error():
    exc = ValidationErrors([ValidationIssue(path="A.x", message="bad")], config="A")
    assert isinstance(exc, ConfigurationError)
    assert isinstance(exc, TaskflowError)
    try:
        raise exc
    except ConfigurationError as caught:
        assert caught is exc


def test_validation_errors_to_dict():
    exc = ValidationErrors(
        [ValidationIssue(path="A.x", message="must be > 0", hint="use 1", value=0)],
        config="A",
    )
    data = exc.to_dict()
    assert data["type"] == "ValidationErrors"
    assert data["config"] == "A"
    assert data["issues"] == [
        {"path": "A.x", "message": "must be > 0", "hint": "use 1", "value": 0}
    ]
    assert "hint" not in ValidationIssue(path="A.y", message="bad").to_dict()


def test_scheduler_validate_still_raises_configuration_error():
    with pytest.raises(ConfigurationError):
        SchedulerConfig(tick_interval=0).validate()
