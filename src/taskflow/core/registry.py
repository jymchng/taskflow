"""Explicit task registry.

Registration is deterministic and validated: names are unique, duplicates are
rejected unless an explicit replacement strategy is configured, and registry
contents never change implicitly from background activity.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Any, Literal

from taskflow.core.task import TaskDefinition
from taskflow.exceptions import DuplicateTaskError, TaskNotFoundError

__all__ = ["TaskRegistry"]


class TaskRegistry:
    """Holds task definitions registered with a scheduler.

    The registry is intentionally *not* global: each ``Scheduler`` owns one,
    which keeps multiple schedulers in one process fully isolated.
    """

    def __init__(self, *, on_duplicate: Literal["error", "replace"] = "error") -> None:
        self._tasks: dict[str, TaskDefinition] = {}
        self._on_duplicate = on_duplicate

    # ------------------------------------------------------------------ #
    def register(
        self,
        definition: TaskDefinition,
        *,
        name: str | None = None,
        on_duplicate: Literal["error", "replace"] | None = None,
    ) -> TaskDefinition:
        """Register a definition under ``name or definition.name``."""
        task_name = name or definition.name
        strategy = on_duplicate or self._on_duplicate
        if task_name in self._tasks and strategy != "replace":
            existing = self._tasks[task_name]
            raise DuplicateTaskError(
                f"task {task_name!r} is already registered (module={existing.module}); "
                'pass on_duplicate="replace" to redefine it'
            )
        if name is not None:
            definition = _rename(definition, name)
        self._tasks[task_name] = definition
        return definition

    def register_function(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        on_duplicate: Literal["error", "replace"] | None = None,
    ) -> TaskDefinition:
        """Register a plain callable (or one decorated with ``@task()``)."""
        definition = getattr(fn, "__taskflow_definition__", None)
        if definition is None:
            from taskflow.core.task import TaskDefinition

            definition = TaskDefinition(
                func=fn,
                name=name or f"{getattr(fn, '__module__', 'app')}.{getattr(fn, '__qualname__', fn.__name__)}",
            )
        return self.register(definition, name=name, on_duplicate=on_duplicate)

    def register_many(self, fns: Sequence[Callable[..., Any]]) -> list[TaskDefinition]:
        return [self.register_function(fn) for fn in fns]

    # ------------------------------------------------------------------ #
    def get(self, name: str) -> TaskDefinition:
        try:
            return self._tasks[name]
        except KeyError:
            raise TaskNotFoundError(f"task {name!r} is not registered") from None

    def get_or_none(self, name: str) -> TaskDefinition | None:
        return self._tasks.get(name)

    def resolve(self, task: str | TaskDefinition | Callable[..., Any]) -> TaskDefinition:
        """Accept a definition, a decorated callable, or a registered name."""
        if isinstance(task, TaskDefinition):
            return task
        definition = getattr(task, "__taskflow_definition__", None)
        if definition is not None:
            return definition
        if not isinstance(task, str):
            raise TaskNotFoundError(f"task {task!r} is not a task name or decorated callable")
        return self.get(task)

    def contains(self, name: str) -> bool:
        return name in self._tasks

    def names(self) -> list[str]:
        return sorted(self._tasks)

    def __iter__(self) -> Iterator[TaskDefinition]:
        return iter(self._tasks.values())

    def __len__(self) -> int:
        return len(self._tasks)

    def manifests(self) -> dict[str, dict[str, Any]]:
        return {name: definition.manifest() for name, definition in self._tasks.items()}


def _rename(definition: TaskDefinition, name: str) -> TaskDefinition:
    """Rebuild a definition under a different registration name.

    ``TaskDefinition`` is slotted; dataclasses.replace cannot override
    init=False fields, so construct explicitly.
    """
    from dataclasses import fields as dc_fields

    kwargs: dict[str, Any] = {"func": definition.func, "name": name}
    for f in dc_fields(TaskDefinition):
        if f.name in ("func", "name", "kind"):
            continue
        kwargs[f.name] = getattr(definition, f.name)
    return TaskDefinition(**kwargs)
