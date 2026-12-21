"""Dependency graph validation (cycle detection, unknown references)."""

from __future__ import annotations

from typing import Any

from taskflow.exceptions import ConfigurationError

__all__ = ["validate_dependency_graph"]


def validate_dependency_graph(steps: list[dict[str, Any]]) -> None:
    """Validate step names and dependency references; raise on cycles.

    Each step dict has ``name`` and ``depends_on`` (list of step names).
    Kahn's algorithm; deterministic error messages.
    """
    names = [step["name"] for step in steps]
    if len(set(names)) != len(names):
        duplicates = sorted({n for n in names if names.count(n) > 1})
        raise ConfigurationError(f"workflow has duplicate step names: {duplicates}")
    known = set(names)
    for step in steps:
        for dep in step.get("depends_on", ()):
            if dep not in known:
                raise ConfigurationError(
                    f"step {step['name']!r} depends on unknown step {dep!r}"
                )
        if step["name"] in step.get("depends_on", ()):
            raise ConfigurationError(f"step {step['name']!r} depends on itself")

    # Kahn's algorithm for cycle detection.
    indegree = {step["name"]: 0 for step in steps}
    adjacency: dict[str, list[str]] = {step["name"]: [] for step in steps}
    for step in steps:
        for dep in step.get("depends_on", ()):
            adjacency[dep].append(step["name"])
            indegree[step["name"]] += 1
    queue = [name for name, degree in indegree.items() if degree == 0]
    visited = 0
    while queue:
        node = queue.pop()
        visited += 1
        for neighbour in adjacency[node]:
            indegree[neighbour] -= 1
            if indegree[neighbour] == 0:
                queue.append(neighbour)
    if visited != len(steps):
        unresolved = sorted(name for name, degree in indegree.items() if degree > 0)
        raise ConfigurationError(f"workflow dependency cycle detected involving: {unresolved}")
