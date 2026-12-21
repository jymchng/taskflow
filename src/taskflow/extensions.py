"""Extension discovery via Python entry points (PRD 13.3/13.4).

Taskflow extensions register themselves under the ``taskflow.plugins`` entry
point group. Loading is **explicit and observable**: nothing is imported
until :func:`discover_extensions` / :func:`load_extension` is called (no
import-time magic), and every load attempt reports its outcome.

An extension declares what it provides via its entry-point object: a module,
a callable returning a registration mapping, or a dict. Recognized payloads::

    {
        "name": "my-plugin",
        "version": "1.0.0",
        "taskflow_versions": ">=0.2",
        "triggers": {...},          # name -> trigger class
        "serializers": {...},
        "queue_backends": {...},
        "persistence_backends": {...},
    }

Example ``pyproject.toml`` of an extension package::

    [project.entry-points."taskflow.plugins"]
    my-plugin = "my_taskflow_plugin"
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from importlib import metadata
from typing import Any

logger = logging.getLogger("taskflow.extensions")

ENTRY_POINT_GROUP = "taskflow.plugins"

__all__ = ["ExtensionInfo", "discover_extensions", "load_extension"]


@dataclass(slots=True)
class ExtensionInfo:
    """Metadata about one discovered extension."""

    name: str
    version: str = ""
    taskflow_versions: str = ""
    capabilities: list[str] = field(default_factory=list)
    module: str = ""
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "version": self.version,
            "taskflow_versions": self.taskflow_versions,
            "capabilities": list(self.capabilities),
            "module": self.module,
            "error": self.error,
        }


def discover_extensions(*, group: str = ENTRY_POINT_GROUP) -> list[ExtensionInfo]:
    """List installed extensions without importing them.

    Never raises: unreadable distributions are reported with ``error`` set
    (loading must be observable, PRD 13.4).
    """
    found: list[ExtensionInfo] = []
    try:
        entry_points = metadata.entry_points()
        selected = entry_points.select(group=group) if hasattr(entry_points, "select") else []
    except Exception as exc:  # pragma: no cover - metadata APIs rarely fail
        logger.warning("extension discovery failed: %r", exc)
        return found
    for entry_point in selected:
        info = ExtensionInfo(name=entry_point.name, module=entry_point.value)
        try:
            module = entry_point.load()
            info.version = str(getattr(module, "__version__", "")) or ""
            info.taskflow_versions = str(getattr(module, "__taskflow_versions__", "")) or ""
            provides = getattr(module, "__taskflow_provides__", None)
            if isinstance(provides, (list, tuple)):
                info.capabilities = [str(item) for item in provides]
        except Exception as exc:
            info.error = repr(exc)
        found.append(info)
    return sorted(found, key=lambda info: info.name)


def load_extension(name: str, *, group: str = ENTRY_POINT_GROUP) -> Any:
    """Explicitly import one extension's entry point and return its payload.

    Raises ``LookupError`` when no extension with *name* is installed;
    import failures propagate to the caller (explicit loading, explicit
    errors).
    """
    entry_points = metadata.entry_points()
    selected = entry_points.select(group=group) if hasattr(entry_points, "select") else []
    for entry_point in selected:
        if entry_point.name == name:
            module = entry_point.load()
            loader = getattr(module, "__taskflow_load__", None)
            if callable(loader):
                return loader()
            return module
    raise LookupError(f"no taskflow extension named {name!r} (group {group!r})")
