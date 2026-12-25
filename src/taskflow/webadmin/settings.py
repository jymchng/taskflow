"""Environment-driven configuration for the taskflow web console backend.

Every option can be set through a ``TASKFLOW_WEBADMIN_*`` environment variable
or passed explicitly when constructing :class:`Settings` (tests do this).

=======================  =========================================  ==========================
Setting                Environment variable                     Default
=======================  =========================================  ==========================
data_dir               TASKFLOW_WEBADMIN_DATA_DIR               ``data``
database_path          TASKFLOW_WEBADMIN_DATABASE               ``<data_dir>/taskflow.sqlite3``
host                   TASKFLOW_WEBADMIN_HOST                   ``127.0.0.1``
port                   TASKFLOW_WEBADMIN_PORT                   ``8000``
cors_origins           TASKFLOW_WEBADMIN_CORS_ORIGINS           empty (same origin only)
web_dist_dir           TASKFLOW_WEBADMIN_WEB_DIST               ``None`` (API only)
tick_interval          TASKFLOW_WEBADMIN_TICK_INTERVAL          ``1.0``
dispatch_batch_size    TASKFLOW_WEBADMIN_DISPATCH_BATCH_SIZE    ``100``
scheduler_enabled      TASKFLOW_WEBADMIN_SCHEDULER              ``true``
title                  TASKFLOW_WEBADMIN_TITLE                  ``taskflow web console``
api_token              TASKFLOW_WEBADMIN_API_TOKEN              ``None`` (open access)
allowed_hosts          TASKFLOW_WEBADMIN_ALLOWED_HOSTS          empty (see below)
=======================  =========================================  ==========================

``api_token`` guards every request that changes something and the remote
submission endpoints; other reads stay open. When it is unset the whole
API stays open, matching the console's documented localhost default; set it
before exposing the service beyond localhost.

``allowed_hosts`` lists the host names the console answers to, besides
``localhost`` and IP addresses. When it is empty, a console without a token
answers to those only and one with a token to any name. ``*`` allows any name.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from taskflow.webadmin.hosts import parse_allowed_hosts

__all__ = ["ENV_PREFIX", "Settings"]

ENV_PREFIX = "TASKFLOW_WEBADMIN_"


def _env(name: str) -> str | None:
    value = os.environ.get(f"{ENV_PREFIX}{name}")
    if value is None:
        return None
    value = value.strip()
    return value or None


def _env_bool(name: str, default: bool) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    lowered = raw.lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{ENV_PREFIX}{name} must be a boolean (true/false), got {raw!r}")


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"{ENV_PREFIX}{name} must be an integer, got {raw!r}") from exc


def _env_float(name: str, default: float) -> float:
    raw = _env(name)
    if raw is None:
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{ENV_PREFIX}{name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True, slots=True)
class Settings:
    """Resolved configuration for :func:`taskflow.webadmin.create_app`."""

    data_dir: Path = Path("data")
    database_path: Path | None = None
    host: str = "127.0.0.1"
    port: int = 8000
    cors_origins: tuple[str, ...] = field(default_factory=tuple)
    web_dist_dir: Path | None = None
    tick_interval: float = 1.0
    dispatch_batch_size: int = 100
    scheduler_enabled: bool = True
    title: str = "taskflow web console"
    api_token: str | None = None
    allowed_hosts: tuple[str, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        # Accept plain strings (env/dicts) while exposing Paths at runtime.
        object.__setattr__(self, "data_dir", Path(self.data_dir))
        if self.database_path is not None:
            object.__setattr__(self, "database_path", Path(self.database_path))
        if self.web_dist_dir is not None:
            object.__setattr__(self, "web_dist_dir", Path(self.web_dist_dir))
        object.__setattr__(self, "cors_origins", tuple(self.cors_origins))
        object.__setattr__(self, "allowed_hosts", parse_allowed_hosts(self.allowed_hosts))
        if self.tick_interval <= 0:
            raise ValueError(f"tick_interval must be positive, got {self.tick_interval!r}")
        if self.dispatch_batch_size <= 0:
            raise ValueError(
                f"dispatch_batch_size must be positive, got {self.dispatch_batch_size!r}"
            )

    @property
    def database(self) -> Path:
        """SQLite database file (explicit path or ``data_dir/taskflow.sqlite3``)."""
        return self.database_path or self.data_dir / "taskflow.sqlite3"

    def ensure_directories(self) -> None:
        """Create the data directory (and the database's parent) if missing."""
        self.data_dir.mkdir(parents=True, exist_ok=True)
        parent = self.database.parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls) -> Settings:
        """Build settings from ``TASKFLOW_WEBADMIN_*`` environment variables."""
        data_dir = Path(_env("DATA_DIR") or "data")
        database = _env("DATABASE")
        dist = _env("WEB_DIST")
        origins_raw = _env("CORS_ORIGINS") or ""
        origins = tuple(origin.strip() for origin in origins_raw.split(",") if origin.strip())
        return cls(
            data_dir=data_dir,
            database_path=Path(database) if database else None,
            host=_env("HOST") or "127.0.0.1",
            port=_env_int("PORT", 8000),
            cors_origins=origins,
            web_dist_dir=Path(dist) if dist else None,
            tick_interval=_env_float("TICK_INTERVAL", 1.0),
            dispatch_batch_size=_env_int("DISPATCH_BATCH_SIZE", 100),
            scheduler_enabled=_env_bool("SCHEDULER", True),
            title=_env("TITLE") or "taskflow web console",
            api_token=_env("API_TOKEN"),
            allowed_hosts=parse_allowed_hosts(_env("ALLOWED_HOSTS") or ""),
        )
