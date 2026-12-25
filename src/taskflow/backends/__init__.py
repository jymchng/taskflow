"""Backend implementations: memory, SQLite, Redis, PostgreSQL.

Backends are imported explicitly so the core package stays dependency-free::

    from taskflow.backends.memory import MemoryQueue, MemoryPersistence
    from taskflow.backends.sqlite import SQLiteQueue, SQLitePersistence
    from taskflow.backends.redis import RedisQueue          # needs aiotaskflow[redis]
    from taskflow.backends.postgres import PostgresPersistence  # needs aiotaskflow[postgres]

Each backend family provides up to four components sharing one connection
(queues, persistence, results, coordination primitives); see
``docs/backends/`` for capabilities, limitations and deployment guidance.
"""

from __future__ import annotations

from typing import Any

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "MemoryQueue": ("taskflow.backends.memory", "MemoryQueue"),
    "MemoryPersistence": ("taskflow.backends.memory", "MemoryPersistence"),
    "MemoryResultStore": ("taskflow.backends.memory", "MemoryResultStore"),
    "MemoryCoordination": ("taskflow.backends.memory", "MemoryCoordination"),
    "SQLiteQueue": ("taskflow.backends.sqlite", "SQLiteQueue"),
    "SQLitePersistence": ("taskflow.backends.sqlite", "SQLitePersistence"),
    "SQLiteResultStore": ("taskflow.backends.sqlite", "SQLiteResultStore"),
    "SQLiteCoordination": ("taskflow.backends.sqlite", "SQLiteCoordination"),
    "RedisQueue": ("taskflow.backends.redis", "RedisQueue"),
    "RedisPersistence": ("taskflow.backends.redis", "RedisPersistence"),
    "RedisResultStore": ("taskflow.backends.redis", "RedisResultStore"),
    "RedisCoordination": ("taskflow.backends.redis", "RedisCoordination"),
    "PostgresQueue": ("taskflow.backends.postgres", "PostgresQueue"),
    "PostgresPersistence": ("taskflow.backends.postgres", "PostgresPersistence"),
    "PostgresResultStore": ("taskflow.backends.postgres", "PostgresResultStore"),
    "PostgresCoordination": ("taskflow.backends.postgres", "PostgresCoordination"),
    "FenceToken": ("taskflow.backends.base", "FenceToken"),
    "CoordinationBackend": ("taskflow.backends.base", "CoordinationBackend"),
}

__all__ = sorted(_LAZY_EXPORTS)


def __getattr__(name: str) -> Any:
    entry = _LAZY_EXPORTS.get(name)
    if entry is None:
        raise AttributeError(f"module 'taskflow.backends' has no attribute {name!r}")
    import importlib

    module_name, attr = entry
    module = importlib.import_module(module_name)
    return getattr(module, attr)
