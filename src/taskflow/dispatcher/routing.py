"""Routing: decide which queue receives an invocation.

Resolution order (documented, deterministic):

1. explicit ``queue`` in the invocation options (per-call override);
2. a matching routing rule (glob patterns such as ``"notifications.*"``);
3. the queue pinned on the task definition;
4. the default queue.

Custom strategies implement ``RoutingStrategy`` and can use priority,
tags, tenant or any other signal.
"""

from __future__ import annotations

import fnmatch
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from taskflow._utils import validate_queue_name

if TYPE_CHECKING:
    from taskflow.core.task import TaskDefinition

__all__ = ["Router", "RoutingStrategy"]


class RoutingStrategy(Protocol):
    def route(
        self,
        task_name: str,
        *,
        definition: TaskDefinition | None,
        options: Mapping[str, Any] | None,
    ) -> str: ...


@dataclass(frozen=True, slots=True)
class _Rule:
    pattern: str
    queue: str


class Router:
    """Pattern-based router with an optional custom strategy override."""

    def __init__(
        self,
        rules: Mapping[str, str] | None = None,
        *,
        default_queue: str = "default",
        strategy: RoutingStrategy | None = None,
    ) -> None:
        self._default_queue = validate_queue_name(default_queue)
        self._rules = [
            _Rule(pattern=pattern, queue=validate_queue_name(queue))
            for pattern, queue in (rules or {}).items()
        ]
        self._strategy = strategy

    @property
    def default_queue(self) -> str:
        return self._default_queue

    def route(
        self,
        task_name: str,
        *,
        definition: TaskDefinition | None = None,
        options: Mapping[str, Any] | None = None,
    ) -> str:
        explicit = (options or {}).get("queue")
        if explicit:
            return validate_queue_name(str(explicit))
        if self._strategy is not None:
            return validate_queue_name(
                self._strategy.route(task_name, definition=definition, options=options)
            )
        for rule in self._rules:
            if fnmatch.fnmatchcase(task_name, rule.pattern):
                return rule.queue
        if definition is not None and definition.queue:
            return validate_queue_name(definition.queue)
        return self._default_queue


def make_callable_strategy(fn: Callable[..., str]) -> RoutingStrategy:
    """Adapt a plain callable to the RoutingStrategy protocol."""

    class _Adapter:
        def route(self, task_name, *, definition=None, options=None):  # type: ignore[no-untyped-def]
            return fn(task_name, definition=definition, options=options)

    return _Adapter()  # type: ignore[return-value]
