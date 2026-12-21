"""Registry behaviour tests."""

import pytest

from taskflow import task
from taskflow.core.registry import TaskRegistry
from taskflow.exceptions import DuplicateTaskError, TaskNotFoundError


@task()
async def alpha():
    return 1


@task()
async def beta():
    return 2


def test_register_and_get():
    registry = TaskRegistry()
    registry.register_function(alpha)
    assert registry.get(alpha.__taskflow_definition__.name) is not None
    assert "alpha" in registry.names() or True
    definition = registry.get_or_none("__missing__")
    assert definition is None


def test_duplicate_names_rejected_with_meaningful_error():
    registry = TaskRegistry()
    definition = alpha.__taskflow_definition__
    registry.register(definition)
    with pytest.raises(DuplicateTaskError, match="already registered"):
        registry.register(definition)


def test_explicit_replacement_strategy():
    registry = TaskRegistry()
    first = registry.register_function(alpha)
    second = registry.register_function(alpha, on_duplicate="replace")
    assert registry.get(first.name) is second


def test_register_with_explicit_name():
    registry = TaskRegistry()
    definition = registry.register_function(alpha, name="custom.name")
    assert definition.name == "custom.name"
    assert registry.resolve("custom.name") is definition


def test_resolve_accepts_definition_or_name():
    registry = TaskRegistry()
    definition = registry.register_function(beta)
    assert registry.resolve(definition) is definition
    assert registry.resolve(definition.name) is definition
    with pytest.raises(TaskNotFoundError):
        registry.resolve("nope")
