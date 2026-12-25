"""Strongly typed configuration.

Precedence (highest wins), documented and deterministic:

1. explicit keyword arguments to ``Scheduler(...)`` / ``Worker(...)``;
2. environment variables (``TASKFLOW_*`` prefix, scalar fields only);
3. configuration file (TOML by default; JSON; YAML when PyYAML installed);
4. built-in defaults.

Validation runs eagerly — invalid configuration raises
``ConfigurationError`` at construction time, never at first use.
"""

from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Callable
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any

from taskflow.config.validation import one_of, positive, valid_queue, valid_timezone
from taskflow.exceptions import ConfigurationError

__all__ = [
    "AdaptiveConcurrencyConfig",
    "SchedulerConfig",
    "WorkerConfig",
    "load_config_file",
]

ENV_PREFIX = "TASKFLOW_"
WORKER_ENV_PREFIX = "TASKFLOW_WORKER_"


@dataclass(frozen=True, slots=True)
class AdaptiveConcurrencyConfig:
    """Bounds and target for the adaptive worker concurrency controller.

    The controller is an AIMD loop: it grows the pool while the p95 task
    latency stays at or below ``target_latency`` and backs off when it does
    not (or when a task/queue operation fails). ``min_concurrency`` and
    ``max_concurrency`` are hard bounds; the worker's configured concurrency
    is the starting point, clamped into them.

    Disabled by default, so a worker without this config keeps its fixed
    concurrency exactly as before.
    """

    enabled: bool = False
    min_concurrency: int = 1
    max_concurrency: int = 64
    target_latency: float = 0.25
    increase_step: int = 1
    decrease_factor: float = 0.5
    sample_window: int = 50

    def validate(self) -> None:
        if self.min_concurrency < 1:
            raise ConfigurationError(
                "adaptive concurrency min_concurrency must be >= 1 "
                f"(got {self.min_concurrency!r})",
                hint="use 1 or more",
                context={"field": "min_concurrency", "value": self.min_concurrency},
            )
        if self.max_concurrency < self.min_concurrency:
            raise ConfigurationError(
                "adaptive concurrency max_concurrency must be >= min_concurrency "
                f"(got max={self.max_concurrency!r}, min={self.min_concurrency!r})",
                hint="raise max_concurrency or lower min_concurrency",
                context={
                    "field": "max_concurrency",
                    "value": self.max_concurrency,
                    "min_concurrency": self.min_concurrency,
                },
            )
        positive(self, "target_latency", self.target_latency)
        if self.increase_step < 1:
            raise ConfigurationError(
                f"adaptive concurrency increase_step must be >= 1 (got {self.increase_step!r})"
            )
        if not 0.0 < self.decrease_factor < 1.0:
            raise ConfigurationError(
                "adaptive concurrency decrease_factor must be in (0, 1) "
                f"(got {self.decrease_factor!r})"
            )
        if self.sample_window < 2:
            raise ConfigurationError(
                f"adaptive concurrency sample_window must be >= 2 (got {self.sample_window!r})"
            )


@dataclass(slots=True)
class SchedulerConfig:
    """All scheduler-level settings."""

    timezone: str = "UTC"
    default_queue: str = "default"
    default_timeout: float | None = None
    default_retries: int = 0
    worker_concurrency: int = 10
    # Adaptive worker concurrency (AIMD). worker_concurrency is the starting
    # limit, clamped into [worker_min_concurrency, worker_max_concurrency].
    worker_adaptive_concurrency: bool = False
    worker_min_concurrency: int = 1
    worker_max_concurrency: int = 64
    worker_target_latency: float = 0.25
    # Engine
    engine_enabled: bool = True
    tick_interval: float = 1.0
    dispatch_batch_size: int = 100
    # How often an idle engine still runs the authoritative due-scan claim even
    # when its due-schedule min-heap says nothing is due (SCH-011). Bounds how
    # long a schedule changed by another process can go unnoticed.
    due_index_refresh_interval: float = 5.0
    misfire_grace_seconds: float = 60.0
    misfire_catchup_limit: int = 50
    default_misfire_policy: str = "fire_once"
    scheduler_lease_seconds: float = 60.0
    scheduler_leader_lock: bool = False
    queue_recovery_interval: float = 5.0
    cleanup_interval: float = 60.0
    worker_heartbeat_timeout: float = 120.0
    # Results and serialization
    result_retention: float | None = None
    # Permanently delete tasks this many days after they finished; None keeps them.
    retention_days: float | None = None
    result_poll_interval: float = 0.05
    payload_max_bytes: int = 1_000_000
    serialization_allowed_imports: list[str] = field(default_factory=list)
    serialization_allow_all: bool = False
    # Limits
    queue_limits: dict[str, int] = field(default_factory=dict)
    global_concurrency: int | None = None
    rate_wait_timeout: float = 60.0
    # Routing
    routing_rules: dict[str, str] = field(default_factory=dict)
    # Poison-message detection default (PRD 8.5): consecutive identical
    # failures before retries stop regardless of the retry policy.
    poison_threshold_default: int = 5
    # Scheduler-wide failure signature (exception -> str) for poison detection,
    # used when a task does not define its own. Programmatic only: callables
    # cannot be expressed in config files or environment variables.
    poison_signature_default: Callable[[BaseException], str] | None = None
    # Misc
    metrics_enabled: bool = True
    scheduler_id: str | None = None
    # Built-in worker: when True (default), Scheduler.start() runs a worker
    # loop for the configured queues so local/in-process usage executes tasks
    # without a separate worker process (PRD 21.1). Distributed deployments
    # set this to False on the application side and run `taskflow worker`.
    builtin_worker: bool = True

    def validate(self) -> None:
        valid_timezone(self, "timezone", self.timezone)
        valid_queue(self, "default_queue", self.default_queue)
        positive(self, "tick_interval", self.tick_interval)
        positive(self, "dispatch_batch_size", float(self.dispatch_batch_size))
        positive(self, "due_index_refresh_interval", self.due_index_refresh_interval)
        positive(self, "misfire_grace_seconds", self.misfire_grace_seconds)
        positive(self, "misfire_catchup_limit", float(self.misfire_catchup_limit))
        positive(self, "scheduler_lease_seconds", self.scheduler_lease_seconds)
        positive(self, "queue_recovery_interval", self.queue_recovery_interval)
        positive(self, "cleanup_interval", self.cleanup_interval)
        positive(self, "worker_heartbeat_timeout", self.worker_heartbeat_timeout)
        positive(self, "worker_concurrency", float(self.worker_concurrency))
        self.worker_adaptive_config().validate()
        positive(self, "payload_max_bytes", float(self.payload_max_bytes))
        positive(self, "result_poll_interval", self.result_poll_interval)
        positive(self, "rate_wait_timeout", self.rate_wait_timeout)
        if self.default_timeout is not None:
            positive(self, "default_timeout", self.default_timeout)
        if self.retention_days is not None and not 0 < self.retention_days <= 36_500:
            raise ConfigurationError(
                f"SchedulerConfig.retention_days must be > 0 and <= 36500 (got {self.retention_days!r})",
                hint="set the number of days to keep finished tasks, or leave it out to keep them all",
                context={"field": "retention_days", "value": self.retention_days},
            )
        if self.default_retries < 0:
            raise ConfigurationError("default_retries must be >= 0")
        if self.poison_signature_default is not None and not callable(
            self.poison_signature_default
        ):
            raise ConfigurationError("poison_signature_default must be callable or None")
        one_of(
            self,
            "default_misfire_policy",
            self.default_misfire_policy,
            ("skip", "fire_once", "fire_latest", "fire_all"),
        )
        for name, limit in self.queue_limits.items():
            if limit < 1:
                raise ConfigurationError(f"queue limit for {name!r} must be >= 1")
        if self.global_concurrency is not None and self.global_concurrency < 1:
            raise ConfigurationError("global_concurrency must be >= 1")

    # ------------------------------------------------------------------ #
    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SchedulerConfig:
        known = {f.name for f in fields(cls)}
        # Nested sections for other components are allowed in config files.
        nested_sections = {"worker", "backend", "sqlite", "redis", "postgres", "sqlite_path", "redis_url", "postgres_dsn"}
        unknown = sorted(set(data) - known - nested_sections)
        if unknown:
            raise ConfigurationError(f"unknown SchedulerConfig fields: {unknown}")
        filtered = {k: v for k, v in data.items() if k in known}
        return cls(**filtered)

    @classmethod
    def from_env(cls, prefix: str = ENV_PREFIX) -> SchedulerConfig:
        """Build config from TASKFLOW_* environment variables (scalar fields)."""
        return cls.from_dict(env_values(cls, prefix))

    def merged(self, **overrides: Any) -> SchedulerConfig:
        """Return a copy with explicit overrides applied (precedence top)."""
        data = self.to_dict()
        for key, value in overrides.items():
            if key in data and value is not None:
                data[key] = value
        return SchedulerConfig.from_dict(data)

    def worker_adaptive_config(self) -> AdaptiveConcurrencyConfig:
        """Adaptive settings for the built-in worker (validated on use)."""
        return AdaptiveConcurrencyConfig(
            enabled=self.worker_adaptive_concurrency,
            min_concurrency=self.worker_min_concurrency,
            max_concurrency=self.worker_max_concurrency,
            target_latency=self.worker_target_latency,
        )

    def executor_concurrency(self) -> int:
        """Most tasks the worker may ever run at once.

        Sizes the default executor: a smaller one would stop an adaptive
        worker from growing past its starting concurrency.
        """
        if self.worker_adaptive_concurrency:
            return max(self.worker_concurrency, self.worker_max_concurrency)
        return self.worker_concurrency


@dataclass(slots=True)
class WorkerConfig:
    """Worker-level settings."""

    queues: tuple[str, ...] = ("default",)
    concurrency: int = 10
    lease_seconds: float = 300.0
    heartbeat_interval: float = 30.0
    poll_timeout: float = 1.0
    drain_grace: float = 30.0
    name: str | None = None
    # Adaptive concurrency (AIMD); ``concurrency`` is the starting limit.
    adaptive_concurrency: bool = False
    min_concurrency: int = 1
    max_concurrency: int = 64
    target_latency: float = 0.25

    def validate(self) -> None:
        positive(self, "concurrency", float(self.concurrency))
        positive(self, "lease_seconds", self.lease_seconds)
        positive(self, "heartbeat_interval", self.heartbeat_interval)
        positive(self, "poll_timeout", self.poll_timeout)
        positive(self, "drain_grace", self.drain_grace)
        self.adaptive_config().validate()
        if not self.queues:
            raise ConfigurationError("worker needs at least one queue")

    def adaptive_config(self) -> AdaptiveConcurrencyConfig:
        """Build the adaptive controller settings for this worker config."""
        return AdaptiveConcurrencyConfig(
            enabled=self.adaptive_concurrency,
            min_concurrency=self.min_concurrency,
            max_concurrency=self.max_concurrency,
            target_latency=self.target_latency,
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> WorkerConfig:
        unknown = sorted(set(data) - {f.name for f in fields(cls)}, key=str)
        if unknown:
            raise ConfigurationError(f"unknown WorkerConfig fields: {unknown}")
        filtered = dict(data)
        if isinstance(filtered.get("queues"), str):
            filtered["queues"] = tuple(q.strip() for q in filtered["queues"].split(",") if q.strip())
        if isinstance(filtered.get("queues"), list):
            filtered["queues"] = tuple(filtered["queues"])
        return cls(**filtered)

    @classmethod
    def from_env(cls, prefix: str = WORKER_ENV_PREFIX) -> WorkerConfig:
        """Build config from TASKFLOW_WORKER_* environment variables."""
        return cls.from_dict(env_values(cls, prefix))


def load_config_file(path: str | Path) -> dict[str, Any]:
    """Load a TOML / JSON / (optional) YAML configuration file.

    The ``[taskflow]`` table (TOML) or top-level object maps to
    ``SchedulerConfig`` fields; ``[taskflow.worker]`` maps to ``WorkerConfig``.
    """
    path = Path(path)
    if not path.exists():
        raise ConfigurationError(f"config file not found: {path}")
    suffix = path.suffix.lower()
    try:
        if suffix == ".toml":
            raw = tomllib.loads(path.read_text(encoding="utf-8"))
            data = raw.get("taskflow", raw)
        elif suffix == ".json":
            data = json.loads(path.read_text(encoding="utf-8"))
        elif suffix in (".yaml", ".yml"):
            try:
                import yaml
            except ImportError as exc:
                raise ConfigurationError(
                    "YAML configuration requires the optional PyYAML dependency (aiotaskflow[yaml])"
                ) from exc
            raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
            data = raw.get("taskflow", raw)
        else:
            raise ConfigurationError(f"unsupported config format: {suffix}")
    except ConfigurationError:
        raise
    except (OSError, ValueError) as exc:
        raise ConfigurationError(f"failed to load config {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigurationError(f"config root must be a mapping, got {type(data).__name__}")
    return data


def env_values(cls: type[Any], prefix: str) -> dict[str, Any]:
    """The fields of config dataclass *cls* set in the environment, parsed.

    A field is read from ``<prefix><FIELD NAME>``; unset and empty variables
    are left out, so the result can be layered over file values.
    """
    data: dict[str, Any] = {}
    for f in fields(cls):
        env_name = prefix + f.name.upper()
        raw = os.environ.get(env_name)
        if raw:
            data[f.name] = _coerce(_base_type(f.type), raw, env_name)
    return data


def check_types(cls: type[Any], data: dict[str, Any]) -> None:
    """Reject config file values whose type does not match the field of *cls*."""
    for f in fields(cls):
        value = data.get(f.name)
        if value is None:
            continue
        expected = _FILE_TYPES.get(_base_type(f.type))
        if expected is None:
            continue
        types, label = expected
        # bool is an int subclass, but `concurrency = true` is a mistake.
        if not isinstance(value, types) or (isinstance(value, bool) and bool not in types):
            raise ConfigurationError(f"{cls.__name__}.{f.name} must be {label} (got {value!r})")


#: Field type -> (accepted file value types, how to name them in an error).
_FILE_TYPES: dict[str, tuple[tuple[type, ...], str]] = {
    "bool": ((bool,), "true or false"),
    "int": ((int,), "an integer"),
    "float": ((int, float), "a number"),
    "str": ((str,), "a string"),
    "list": ((list, tuple), "a list"),
    "tuple": ((str, list, tuple), "a list or a comma-separated string"),
    "dict": ((dict,), "a table"),
}


def _base_type(annotation: Any) -> str:
    """``"dict[str, int] | None"`` -> ``"dict"``."""
    return str(annotation).split("[")[0].split("|")[0].strip()


def _coerce(target: str, raw: str, env_name: str) -> Any:
    if target == "bool":
        lowered = raw.strip().lower()
        if lowered in ("1", "true", "yes", "on"):
            return True
        if lowered in ("0", "false", "no", "off"):
            return False
        raise ConfigurationError(f"{env_name} must be true or false (got {raw!r})")
    if target == "int":
        try:
            return int(raw)
        except ValueError:
            raise ConfigurationError(f"{env_name} must be an integer (got {raw!r})") from None
    if target == "float":
        try:
            return float(raw)
        except ValueError:
            raise ConfigurationError(f"{env_name} must be a number (got {raw!r})") from None
    if target in ("list", "tuple"):
        return [item.strip() for item in raw.split(",") if item.strip()]
    if target == "dict":
        try:
            value = json.loads(raw)
        except ValueError:
            value = None
        if not isinstance(value, dict):
            raise ConfigurationError(f"{env_name} must be a JSON object (got {raw!r})")
        return value
    return raw
