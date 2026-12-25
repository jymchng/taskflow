"""Command-line interface.

Implemented with the standard library's ``argparse`` so the core package
keeps zero runtime dependencies (see docs/adr/0004-cli-tooling.md; Typer or
Click can be adopted later without changing the command surface).

Exit codes: ``0`` success, ``1`` operational error, ``2`` usage error,
``130`` interrupted (Ctrl+C).
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import sys
from dataclasses import dataclass, fields
from typing import Any

from taskflow._version import __version__
from taskflow.config.settings import (
    ENV_PREFIX,
    WORKER_ENV_PREFIX,
    SchedulerConfig,
    WorkerConfig,
    check_types,
    env_values,
    load_config_file,
)
from taskflow.config.validation import valid_queue
from taskflow.exceptions import (
    BackendUnavailableError,
    ConfigurationError,
    NotFoundError,
    TaskNotFoundError,
    UnsupportedCapabilityError,
)

__all__ = ["main"]

# The program ended while task code was still running.
EXIT_CUT_OFF = 3

#: Minimum interpreter supported by the package (see ``requires-python``).
_REQUIRED_PYTHON = (3, 12)

#: Optional integrations advertised by the package extras, as
#: ``(import name, extra, what it unlocks)``. Kept in sync with pyproject.toml.
_OPTIONAL_INTEGRATIONS: tuple[tuple[str, str, str], ...] = (
    ("croniter", "cron", "cron expressions with seconds/aliases"),
    ("redis", "redis", "Redis queue, coordination and result backends"),
    ("psycopg", "postgres", "PostgreSQL persistence and queue backends"),
    ("pydantic", "pydantic", "pydantic model serialization"),
    ("yaml", "yaml", "YAML configuration files"),
    ("prometheus_client", "metrics", "Prometheus metrics exporter"),
    ("opentelemetry", "tracing", "OpenTelemetry tracing"),
    ("fastapi", "web", "web console and remote submission API"),
    ("uvicorn", "web", "ASGI server for the web console"),
)

#: ``backend`` values the CLI can build a scheduler from.
_CLI_BACKENDS = ("memory", "sqlite")

#: File-only ``[taskflow]`` keys that look settable as ``TASKFLOW_<KEY>``.
_FILE_ONLY_KEYS = ("backend", "sqlite_path")

_EPILOG = """\
examples:
  taskflow version
  taskflow doctor
  taskflow doctor --config taskflow.toml --json
  taskflow --config taskflow.toml worker start --app myapp.tasks --queues default,reports
  taskflow scheduler start --app myapp.tasks
  taskflow web serve --host 127.0.0.1 --port 8000
  taskflow task list --status failed --json
  taskflow task inspect <task-id>
  taskflow queue inspect default --json
  taskflow schedule preview <schedule-id> --occurrences 3
  taskflow remote submit reports.nightly --url http://127.0.0.1:8000 --arg hello --kwargs-json '{"day": "today"}'
  taskflow remote status <submission-id> --url http://127.0.0.1:8000
  taskflow remote list --url http://127.0.0.1:8000 --status failed
  taskflow remote cancel <submission-id> --url http://127.0.0.1:8000
  taskflow diagnose --json
  taskflow backend health --json

exit codes:
  0    success
  1    operational error (bad config, unreachable backend, unknown id)
  2    usage error (bad arguments, destructive command without --yes)
  3    worker or scheduler stopped, but cut off task code that was still running
  130  interrupted (Ctrl+C)

Set TASKFLOW_DEBUG=1 to see a full traceback for unexpected errors.
See docs/cli.md for the complete command reference.
"""


_SHOWN_APP_HELP = "module that defines the tasks; without it all arguments show as ***"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="taskflow",
        description="taskflow CLI: run workers, schedulers and inspect system state",
        epilog=_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"taskflow {__version__}",
        help="print the taskflow version and exit",
    )
    parser.add_argument("--config", "-c", help="path to taskflow.toml/json config", default=None)
    parser.add_argument("--json", action="store_true", help="emit machine-readable JSON output")
    common = argparse.ArgumentParser(add_help=False)
    # SUPPRESS keeps the value of the global option when it is not repeated here.
    common.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS,
        help="emit machine-readable JSON output",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # worker
    worker_parser = sub.add_parser("worker", help="worker operations")
    worker_sub = worker_parser.add_subparsers(dest="action", required=True)
    worker_start = worker_sub.add_parser("start", help="start a worker process")
    worker_start.add_argument("--app", help="module with @task() definitions to register", default=None)
    worker_start.add_argument("--queues", default=None, help="comma-separated queue names")
    worker_start.add_argument("--concurrency", type=int, default=None, help="max concurrent tasks")

    # scheduler
    scheduler_parser = sub.add_parser("scheduler", help="scheduler operations")
    scheduler_sub = scheduler_parser.add_subparsers(dest="action", required=True)
    scheduler_start = scheduler_sub.add_parser("start", help="start a scheduler process")
    scheduler_start.add_argument("--app", help="module with tasks/schedules to register", default=None)

    # web console
    web_parser = sub.add_parser("web", help="web console operations")
    web_sub = web_parser.add_subparsers(dest="action", required=True)
    web_serve = web_sub.add_parser("serve", help="serve the web console (requires the web extra)")
    web_serve.add_argument(
        "--host",
        default=None,
        help="bind host (default: TASKFLOW_WEBADMIN_HOST, then 127.0.0.1)",
    )
    web_serve.add_argument(
        "--port",
        type=int,
        default=None,
        help="bind port (default: TASKFLOW_WEBADMIN_PORT, then 8000)",
    )
    # SUPPRESS keeps the global --config value when this local alias is not used.
    web_serve.add_argument(
        "--config", default=argparse.SUPPRESS, help="path to taskflow.toml/json config"
    )

    # task
    task_parser = sub.add_parser("task", help="task operations")
    task_sub = task_parser.add_subparsers(dest="action", required=True)
    task_list = task_sub.add_parser("list", help="list task invocations", parents=[common])
    task_list.add_argument("--status", default=None)
    task_list.add_argument("--name", default=None, help="filter by task name")
    task_list.add_argument("--queue", default=None)
    task_list.add_argument("--limit", type=int, default=20)
    task_inspect = task_sub.add_parser("inspect", help="inspect one invocation", parents=[common])
    task_inspect.add_argument("task_id")
    task_cancel = task_sub.add_parser("cancel", help="cancel an invocation that has not started")
    task_cancel.add_argument("task_id")
    task_retry = task_sub.add_parser("retry", help="retry a failed invocation")
    task_retry.add_argument("task_id")
    task_history = task_sub.add_parser("history", help="execution attempt history", parents=[common])
    task_history.add_argument("task_id")
    task_history.add_argument("--limit", type=int, default=20)

    # queue
    queue_parser = sub.add_parser("queue", help="queue operations")
    queue_sub = queue_parser.add_subparsers(dest="action", required=True)
    queue_sub.add_parser("list", help="list known queues", parents=[common])
    queue_inspect = queue_sub.add_parser("inspect", help="queue statistics", parents=[common])
    queue_inspect.add_argument("queue_name")
    queue_purge = queue_sub.add_parser("purge", help="drop all messages on a queue")
    queue_purge.add_argument("queue_name")

    # schedule
    schedule_parser = sub.add_parser("schedule", help="schedule operations")
    schedule_sub = schedule_parser.add_subparsers(dest="action", required=True)
    schedule_list = schedule_sub.add_parser("list", help="list schedules", parents=[common])
    schedule_list.add_argument("--status", default=None)
    schedule_pause = schedule_sub.add_parser("pause", help="pause a schedule")
    schedule_pause.add_argument("schedule_id")
    schedule_resume = schedule_sub.add_parser("resume", help="resume a schedule")
    schedule_resume.add_argument("schedule_id")
    schedule_delete = schedule_sub.add_parser("delete", help="delete a schedule")
    schedule_delete.add_argument("schedule_id")
    schedule_delete.add_argument("--yes", action="store_true", help="skip confirmation (non-interactive)")
    schedule_preview = schedule_sub.add_parser("preview", help="preview upcoming fire times (no dispatch)", parents=[common])
    schedule_preview.add_argument("schedule_id")
    schedule_preview.add_argument("--occurrences", type=int, default=5)
    schedule_clone = schedule_sub.add_parser("clone", help="clone a schedule")
    schedule_clone.add_argument("schedule_id")
    schedule_disable = schedule_sub.add_parser("disable", help="disable a schedule")
    schedule_disable.add_argument("schedule_id")
    schedule_enable = schedule_sub.add_parser("enable", help="re-enable a schedule")
    schedule_enable.add_argument("schedule_id")
    schedule_recalc = schedule_sub.add_parser("recalc", help="recalculate next run time", parents=[common])
    schedule_recalc.add_argument("schedule_id")

    # workflow
    workflow_parser = sub.add_parser("workflow", help="workflow operations")
    workflow_sub = workflow_parser.add_subparsers(dest="action", required=True)
    workflow_list = workflow_sub.add_parser("list", help="list workflow executions", parents=[common])
    workflow_list.add_argument("--status", default=None)
    workflow_list.add_argument("--limit", type=int, default=20)
    workflow_inspect = workflow_sub.add_parser("inspect", help="inspect one workflow execution", parents=[common])
    workflow_inspect.add_argument("workflow_id")
    workflow_inspect.add_argument("--app", help=_SHOWN_APP_HELP, default=None)
    workflow_graph = workflow_sub.add_parser("graph", help="render the workflow DAG", parents=[common])
    workflow_graph.add_argument("workflow_id")
    workflow_cancel = workflow_sub.add_parser("cancel", help="cancel a workflow")
    workflow_cancel.add_argument("workflow_id")
    workflow_retry = workflow_sub.add_parser("retry", help="retry failed workflow nodes")
    workflow_retry.add_argument("workflow_id")
    workflow_retry.add_argument("--app", help="module that defines the workflow's tasks", default=None)

    # dead-letter
    dlq_parser = sub.add_parser("dead-letter", help="dead letter operations")
    dlq_sub = dlq_parser.add_subparsers(dest="action", required=True)
    dlq_list = dlq_sub.add_parser("list", help="list dead letters", parents=[common])
    dlq_list.add_argument("--limit", type=int, default=20)
    dlq_list.add_argument("--archived", action="store_true", help="list archived letters")
    dlq_inspect = dlq_sub.add_parser("inspect", help="inspect one dead letter", parents=[common])
    dlq_inspect.add_argument("dead_letter_id")
    dlq_inspect.add_argument("--app", help=_SHOWN_APP_HELP, default=None)
    dlq_retry = dlq_sub.add_parser("retry", help="re-enqueue a dead-lettered task")
    dlq_retry.add_argument("dead_letter_id")
    dlq_discard = dlq_sub.add_parser("discard", help="permanently discard a dead letter")
    dlq_discard.add_argument("dead_letter_id")
    dlq_discard.add_argument("--yes", action="store_true", help="skip confirmation (non-interactive)")
    dlq_archive = dlq_sub.add_parser("archive", help="archive a dead letter")
    dlq_archive.add_argument("dead_letter_id")
    dlq_export = dlq_sub.add_parser("export", help="export dead letters as JSON", parents=[common])
    dlq_export.add_argument("--app", help=_SHOWN_APP_HELP, default=None)

    # diagnose / audit / events / config
    sub.add_parser("diagnose", help="find stalled tasks, expired leases, unpublished outbox, backlogs", parents=[common])
    doctor_parser = sub.add_parser(
        "doctor",
        help="check the local install: Python, taskflow, optional integrations and config",
        parents=[common],
    )
    doctor_parser.add_argument(
        "--config", default=argparse.SUPPRESS, help="path to taskflow.toml/json config"
    )
    audit_parser = sub.add_parser("audit", help="audit log operations")
    audit_sub = audit_parser.add_subparsers(dest="action", required=True)
    audit_list_cmd = audit_sub.add_parser("list", help="list audit records", parents=[common])
    audit_list_cmd.add_argument("--action-filter", default=None, help="filter by action")
    audit_list_cmd.add_argument("--limit", type=int, default=20)
    events_parser = sub.add_parser("events", help="application event operations")
    events_sub = events_parser.add_subparsers(dest="action", required=True)
    events_list = events_sub.add_parser("list", help="list persisted events", parents=[common])
    events_list.add_argument("--type", default=None)
    events_list.add_argument("--dead", action="store_true", help="list dead-lettered events")
    events_list.add_argument("--limit", type=int, default=20)
    events_replay = events_sub.add_parser("replay", help="replay persisted events", parents=[common])
    events_replay.add_argument("--type", default=None)
    events_replay.add_argument("--dry-run", action="store_true")
    events_replay.add_argument("--app", help="module with the event handlers to call", default=None)
    notify_parser = sub.add_parser("notify", help="notification operations")
    notify_sub = notify_parser.add_subparsers(dest="action", required=True)
    notify_test = notify_sub.add_parser(
        "test", help="send a test notification to one channel", parents=[common]
    )
    notify_test.add_argument(
        "--channel", required=True, choices=("discord", "email", "telegram")
    )
    # SUPPRESS keeps the global --config value when this local alias is not used.
    notify_test.add_argument(
        "--config", default=argparse.SUPPRESS, help="path to taskflow.toml/json config"
    )
    notify_channels = notify_sub.add_parser(
        "channels", help="list configured notification channels", parents=[common]
    )
    notify_channels.add_argument(
        "--config", default=argparse.SUPPRESS, help="path to taskflow.toml/json config"
    )
    config_parser = sub.add_parser("config", help="configuration operations")
    config_sub = config_parser.add_subparsers(dest="action", required=True)
    config_sub.add_parser("show", help="print effective configuration", parents=[common])
    config_sub.add_parser("validate", help="validate configuration and exit", parents=[common])

    # remote submission (talks to a running webadmin service over HTTP)
    remote_parser = sub.add_parser(
        "remote", help="submit and inspect tasks on a remote taskflow webadmin service"
    )
    remote_sub = remote_parser.add_subparsers(dest="action", required=True)
    remote_common = argparse.ArgumentParser(add_help=False)
    remote_common.add_argument(
        "--url",
        default=os.environ.get("TASKFLOW_REMOTE_URL"),
        help="webadmin service root, e.g. http://127.0.0.1:8000 (env TASKFLOW_REMOTE_URL)",
    )
    remote_common.add_argument(
        "--token",
        default=os.environ.get("TASKFLOW_REMOTE_TOKEN"),
        help="API token (env TASKFLOW_REMOTE_TOKEN)",
    )
    remote_submit = remote_sub.add_parser(
        "submit", help="submit a task for remote execution", parents=[common, remote_common]
    )
    remote_submit.add_argument("task", help="registered task name")
    remote_submit.add_argument(
        "--arg",
        action="append",
        default=[],
        dest="task_args",
        help="positional argument (repeatable); parsed as JSON when valid, else a string",
    )
    remote_submit.add_argument(
        "--kwargs-json", default=None, help="keyword arguments as a JSON object"
    )
    remote_submit.add_argument("--queue", default=None, help="target queue")
    remote_submit.add_argument("--priority", type=int, default=None, help="dispatch priority")
    remote_submit.add_argument(
        "--delay", type=float, default=None, help="seconds to wait before the task becomes ready"
    )
    remote_submit.add_argument(
        "--idempotency-key", default=None, help="deduplicate repeated submissions"
    )
    remote_status = remote_sub.add_parser(
        "status", help="show one submission", parents=[common, remote_common]
    )
    remote_status.add_argument("submission_id")
    remote_list = remote_sub.add_parser(
        "list", help="list recent submissions", parents=[common, remote_common]
    )
    remote_list.add_argument("--status", default=None, help="filter by invocation status")
    remote_list.add_argument("--task", default=None, help="filter by task name")
    remote_list.add_argument("--limit", type=int, default=50, help="maximum rows (1-500)")
    remote_cancel = remote_sub.add_parser(
        "cancel", help="cancel a pending submission", parents=[common, remote_common]
    )
    remote_cancel.add_argument("submission_id")

    # backend / misc
    backend_parser = sub.add_parser("backend", help="backend operations")
    backend_sub = backend_parser.add_subparsers(dest="action", required=True)
    backend_sub.add_parser("health", help="check backend connectivity", parents=[common])
    backend_sub.add_parser("capabilities", help="declared backend capabilities", parents=[common])
    sub.add_parser("plugins", help="list discovered taskflow extensions", parents=[common])
    sub.add_parser("version", help="print version", parents=[common])
    return parser


@dataclass(slots=True)
class _CliConfig:
    """Effective configuration of one CLI invocation."""

    scheduler: SchedulerConfig
    worker: WorkerConfig
    backend: str
    sqlite_path: str


def _load_config(
    config_path: str | None, worker_flags: dict[str, Any] | None = None
) -> _CliConfig:
    """Resolve and validate the configuration every command shares.

    Precedence: flag > ``TASKFLOW_*`` environment variable > file > default.
    In the file, ``[taskflow.worker]`` wins over the equivalent ``worker_*``
    keys of ``[taskflow]``.
    """
    _warn_unused_variables()
    data = load_config_file(config_path) if config_path else {}
    scheduler_data = _table(data.get("scheduler", data), "scheduler")
    worker_data = _table(data.get("worker", scheduler_data.get("worker", {})), "worker")
    backend = _configured_backend(scheduler_data)
    check_types(SchedulerConfig, scheduler_data)
    check_types(WorkerConfig, worker_data)

    config = SchedulerConfig.from_dict(
        {**scheduler_data, **env_values(SchedulerConfig, ENV_PREFIX)}
    )
    config.builtin_worker = False  # CLI manages worker processes explicitly
    # The worker_* scheduler fields that name a worker setting are its fallback.
    shared = {
        f.name: f"worker_{f.name}"
        for f in fields(WorkerConfig)
        if hasattr(config, f"worker_{f.name}")
    }
    worker = WorkerConfig.from_dict(
        {
            "queues": (config.default_queue,),
            "heartbeat_interval": config.worker_heartbeat_timeout / 4,
            **{name: getattr(config, field) for name, field in shared.items()},
            **worker_data,
            **env_values(WorkerConfig, WORKER_ENV_PREFIX),
            **(worker_flags or {}),
        }
    )
    worker.validate()
    for queue in worker.queues:
        valid_queue(worker, "queues", queue)
    # One source of truth for `config show` and everything built from it.
    for name, field in shared.items():
        setattr(config, field, getattr(worker, name))
    config.validate()
    return _CliConfig(
        scheduler=config,
        worker=worker,
        backend=backend,
        sqlite_path=scheduler_data.get("sqlite_path", "taskflow.sqlite3"),
    )


def _warn_unused_variables() -> None:
    """Warn on stderr about ``TASKFLOW_*`` variables the CLI does not read."""
    for key in _FILE_ONLY_KEYS:
        variable = ENV_PREFIX + key.upper()
        if os.environ.get(variable):
            print(
                f"warning: {variable} is set but not used; "
                f"set `{key}` under [taskflow] in the --config file",
                file=sys.stderr,
            )


def _table(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ConfigurationError(f"config section {name!r} must be a table (got {value!r})")
    return value


def _configured_backend(scheduler_data: dict[str, Any]) -> str:
    """The ``backend`` named by a config file (default ``memory``).

    Anything the CLI cannot build is an error: falling back to memory would
    run a worker that shares nothing with the application and reports healthy.
    """
    backend = scheduler_data.get("backend", "memory")
    if backend not in _CLI_BACKENDS:
        raise ConfigurationError(
            f"unsupported backend {backend!r}: the CLI supports {', '.join(_CLI_BACKENDS)} "
            "(for Redis or PostgreSQL, run the Scheduler and Worker from application code)"
        )
    return str(backend)


def _import_app(app: str | None) -> Any:
    if not app:
        return None
    import importlib
    import sys

    # The app module is expected in the working directory (or on PYTHONPATH).
    if "" not in sys.path and "." not in sys.path:
        sys.path.insert(0, "")
    try:
        return importlib.import_module(app)
    except ImportError:
        import os

        sys.path.insert(0, os.getcwd())
        return importlib.import_module(app)


def _emit(args: argparse.Namespace, payload: Any) -> None:
    if getattr(args, "json", False):
        print(json.dumps(payload, default=str, indent=2))
    else:
        if isinstance(payload, list):
            for item in payload:
                print(_format_row(item))
        elif isinstance(payload, dict):
            print(_format_row(payload))
        else:
            print(payload)


def _format_row(value: Any) -> str:
    if isinstance(value, dict):
        return "  ".join(f"{k}={v}" for k, v in value.items())
    return str(value)


def _fail(message: str, *, hint: str | None = None, code: int = 1) -> int:
    """Print one friendly error (and optional hint) to stderr and return *code*."""
    print(f"error: {message}", file=sys.stderr)
    if hint:
        print(f"hint: {hint}", file=sys.stderr)
    return code


def _hint_for(exc: BaseException) -> str | None:
    """Actionable next step for an expected error, or ``None`` if unknown."""
    if isinstance(exc, ConfigurationError):
        return (
            "check the config file (--config PATH) and the TASKFLOW_* environment variables, "
            "then run `taskflow --config PATH config validate`"
        )
    if isinstance(exc, FileNotFoundError):
        return "check that the path exists and is readable"
    if isinstance(exc, NotFoundError):
        return "list existing ids with `taskflow task list`, `taskflow schedule list` or `taskflow dead-letter list`"
    if isinstance(exc, BackendUnavailableError):
        return "verify the backend connection settings and that the service is running"
    if isinstance(exc, UnsupportedCapabilityError):
        return "the configured backend does not support this; see `taskflow backend capabilities`"
    if isinstance(exc, ImportError):
        return "the --app module must be importable from the working directory or PYTHONPATH"
    if isinstance(exc, ValueError):
        return "invalid value; see `taskflow <command> --help` for accepted values"
    return None


def _probe_module(name: str) -> bool:
    """True when *name* can be imported, without importing it."""
    try:
        return importlib.util.find_spec(name) is not None
    except (ImportError, ValueError):  # a broken parent package can raise
        return False


def _collect_doctor_checks(config_path: str | None) -> dict[str, dict[str, Any]]:
    checks: dict[str, dict[str, Any]] = {}
    required = f"{_REQUIRED_PYTHON[0]}.{_REQUIRED_PYTHON[1]}"
    python_ok = sys.version_info[:2] >= _REQUIRED_PYTHON
    checks["python"] = {
        "status": "ok" if python_ok else "fail",
        "detail": f"{platform.python_version()} (requires >= {required})",
        "hint": None if python_ok else f"install Python {required} or newer and re-run taskflow",
    }
    checks["taskflow"] = {"status": "ok", "detail": __version__, "hint": None}
    for module, extra, purpose in _OPTIONAL_INTEGRATIONS:
        available = _probe_module(module)
        checks[module] = {
            "status": "ok" if available else "optional",
            "detail": purpose if available else f"{purpose} (not installed)",
            "hint": None if available else f"pip install 'aiotaskflow[{extra}]'",
        }
    try:
        _load_config(config_path)
    except Exception as exc:
        checks["config"] = {
            "status": "fail",
            "detail": f"{config_path or 'environment'}: {exc}",
            "hint": (
                "fix the file or the TASKFLOW_* variable, then check it with "
                "`taskflow --config PATH config show`"
            ),
        }
    else:
        if config_path:
            checks["config"] = {"status": "ok", "detail": config_path, "hint": None}
    return checks


def _run_doctor(args: argparse.Namespace) -> int:
    checks = _collect_doctor_checks(getattr(args, "config", None))
    failed = [name for name, check in checks.items() if check["status"] == "fail"]
    optional = [name for name, check in checks.items() if check["status"] == "optional"]
    healthy = not failed
    if getattr(args, "json", False):
        print(
            json.dumps(
                {
                    "healthy": healthy,
                    "checks": checks,
                    "hints": [check["hint"] for check in checks.values() if check.get("hint")],
                },
                indent=2,
            )
        )
    else:
        print(f"taskflow doctor  (taskflow {__version__}, python {platform.python_version()})")
        for name, check in checks.items():
            print(f"  {check['status']:<8} {name:<16} {check['detail']}")
            if check.get("hint"):
                print(f"           {'':<16} hint: {check['hint']}")
        if healthy:
            summary = "core is healthy"
            if optional:
                summary += f"; optional integrations missing: {', '.join(optional)}"
            print(summary)
        else:
            print(f"unhealthy: {len(failed)} check(s) failed: {', '.join(failed)}", file=sys.stderr)
    return 0 if healthy else 1


async def _build_scheduler(loaded: _CliConfig) -> Any:
    from taskflow.scheduler.scheduler import Scheduler

    config = loaded.scheduler
    if loaded.backend != "sqlite":
        return Scheduler(config=config)

    from taskflow.backends.sqlite import (
        SQLiteCoordination,
        SQLitePersistence,
        SQLiteQueue,
        SQLiteResultStore,
    )

    path = loaded.sqlite_path
    # Inject backends at construction: the dispatcher and the limits enforcer
    # capture them there, so assigning attributes afterwards would leave
    # dispatches going to a discarded in-memory queue.
    return Scheduler(
        config=config,
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )


async def _finish_process(args: argparse.Namespace, scheduler: Any) -> int:
    """Exit code after *scheduler* has stopped; may end the process at once.

    Python cannot stop a thread, and waits for it at exit. Task code that is
    still running would therefore keep the drained process alive. The process
    is ended only when it is the ``taskflow`` program itself.
    """
    if not getattr(args, "own_process", False):
        return 0
    import asyncio
    import logging
    import threading
    import warnings

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)  # "did not finish joining"
        await asyncio.get_running_loop().shutdown_default_executor(  # type: ignore[call-arg]
            timeout=1.0
        )
    # Idle threads of the loop's pool have ended by now.
    busy = sum(thread.name.startswith("asyncio_") for thread in threading.enumerate())
    running = busy + scheduler.executor.active_count
    if not running:
        return 0
    print(
        f"warning: stopped, but the code of {running} task(s) was still running and was cut off; "
        "unfinished tasks were requeued",
        file=sys.stderr,
    )
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(EXIT_CUT_OFF)


async def _run_command(args: argparse.Namespace) -> int:
    if args.command == "version":
        if getattr(args, "json", False):
            _emit(args, {"name": "taskflow", "version": __version__, "python": platform.python_version()})
        else:
            print(f"taskflow {__version__}")
        return 0

    if args.command == "doctor":
        return _run_doctor(args)

    if args.command == "remote":
        return _run_remote(args)

    if args.command == "notify":
        return await _run_notify(args)

    if args.command == "worker" and args.action == "start":
        flags: dict[str, Any] = {}
        if args.queues is not None:
            flags["queues"] = args.queues
        if args.concurrency is not None:
            flags["concurrency"] = args.concurrency
        loaded = _load_config(args.config, flags)
        module = _import_app(args.app)
        scheduler = await _build_scheduler(loaded)
        if module is not None:
            scheduler.register_module(module)
        await scheduler.start()
        worker_cfg = loaded.worker
        from taskflow.worker.worker import Worker

        worker = Worker(
            scheduler=scheduler,
            queues=worker_cfg.queues,
            concurrency=worker_cfg.concurrency,
            adaptive=worker_cfg.adaptive_config(),
            lease_seconds=worker_cfg.lease_seconds,
            heartbeat_interval=worker_cfg.heartbeat_interval,
            poll_timeout=worker_cfg.poll_timeout,
            drain_grace=worker_cfg.drain_grace,
            name=worker_cfg.name,
        )
        try:
            await worker.run()
        finally:
            await scheduler.stop()
        return await _finish_process(args, scheduler)

    if args.command == "scheduler" and args.action == "start":
        loaded = _load_config(args.config)
        module = _import_app(args.app)
        scheduler = await _build_scheduler(loaded)
        if module is not None:
            scheduler.register_module(module)
        import asyncio

        from taskflow.worker.shutdown import install_signal_handlers

        stop = asyncio.Event()
        install_signal_handlers(stop.set)
        await scheduler.start()
        print(f"scheduler {scheduler.scheduler_id} running; press Ctrl+C to stop")
        await stop.wait()
        await scheduler.stop(grace=10.0)
        return await _finish_process(args, scheduler)

    scheduler = await _build_scheduler(_load_config(args.config))
    app = _import_app(getattr(args, "app", None))
    if app is not None:
        scheduler.register_module(app)
    await scheduler.start()
    try:
        return await _dispatch_admin(args, scheduler)
    finally:
        await scheduler.stop(grace=5.0)


def _parse_remote_arg(raw: str) -> Any:
    """Parse a CLI ``--arg`` as JSON when possible, else keep it a string."""
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _run_remote(args: argparse.Namespace) -> int:
    """Execute ``taskflow remote ...`` against a running webadmin service."""
    from taskflow.remote import RemoteClient, RemoteError

    if not getattr(args, "url", None):
        return _fail(
            "--url is required (or set TASKFLOW_REMOTE_URL)",
            hint="point it at the webadmin service root, e.g. http://127.0.0.1:8000",
            code=2,
        )
    client = RemoteClient(args.url, getattr(args, "token", None))
    try:
        if args.action == "submit":
            kwargs: dict[str, Any] = {}
            if args.kwargs_json:
                try:
                    parsed = json.loads(args.kwargs_json)
                except json.JSONDecodeError as exc:
                    return _fail(f"--kwargs-json is not valid JSON: {exc}", code=2)
                if not isinstance(parsed, dict):
                    return _fail("--kwargs-json must be a JSON object", code=2)
                kwargs = parsed
            submission = client.submit(
                args.task,
                *[_parse_remote_arg(value) for value in args.task_args],
                kwargs=kwargs,
                queue=args.queue,
                priority=args.priority,
                delay=args.delay,
                idempotency_key=args.idempotency_key,
            )
        elif args.action == "status":
            submission = client.status(args.submission_id)
        elif args.action == "list":
            submissions = client.list(status=args.status, task=args.task, limit=args.limit)
            _emit(args, [item.as_dict() for item in submissions])
            return 0
        elif args.action == "cancel":
            submission = client.cancel(args.submission_id)
        else:  # pragma: no cover - argparse rejects unknown actions
            return _fail(f"unknown remote action: {args.action}", code=2)
    except RemoteError as exc:
        return _fail(str(exc), hint=exc.hint)
    _emit(args, submission.as_dict())
    return 0


def _run_web(args: argparse.Namespace) -> int:
    """Serve the web console with uvicorn (``web`` extra required)."""
    try:
        import uvicorn

        import taskflow.webadmin  # noqa: F401  (fail early when fastapi is missing)
        from taskflow.webadmin.settings import Settings
    except ImportError:
        return _fail(
            "the web console requires the 'web' extra",
            hint="pip install 'aiotaskflow[web]'",
        )
    from taskflow.webadmin.auth import warn_if_open

    settings = Settings.from_env()
    host = settings.host if args.host is None else args.host
    warn_if_open(host, settings.api_token)
    uvicorn.run(
        "taskflow.webadmin:create_app",
        factory=True,
        host=host,
        port=settings.port if args.port is None else args.port,
    )
    return 0


_NOTIFY_HINTS = {
    "discord": "set TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL",
    "email": (
        "set TASKFLOW_NOTIFY_EMAIL_SMTP_HOST, TASKFLOW_NOTIFY_EMAIL_FROM and "
        "TASKFLOW_NOTIFY_EMAIL_TO (plus credentials when the server needs them)"
    ),
    "telegram": (
        "set TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN and TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID"
    ),
}


async def _run_notify(args: argparse.Namespace) -> int:
    from taskflow.notifications import (
        Notification,
        NotificationSettings,
        build_notifiers,
    )

    settings = NotificationSettings.load(getattr(args, "config", None))
    notifiers = build_notifiers(settings)
    if args.action == "channels":
        _emit(
            args,
            {
                "channels": list(notifiers),
                "routing": [rule.to_dict() for rule in settings.routing],
            },
        )
        return 0
    if args.action == "test":
        notifier = notifiers.get(args.channel)
        if notifier is None:
            return _fail(
                f"channel {args.channel!r} is not configured",
                hint=_NOTIFY_HINTS.get(args.channel),
            )
        notification = Notification(
            event="NotificationTest",
            title="taskflow notification test",
            body=f"Test notification from taskflow for the {args.channel} channel.",
            severity="info",
        )
        result = await notifier.send(notification)
        _emit(args, result.to_dict())
        return 0 if result.ok else 1
    return _fail(f"unknown notify action: {args.action}", code=2)


async def _dispatch_admin(args: argparse.Namespace, scheduler: Any) -> int:
    if args.command == "task":
        if args.action == "list":
            from taskflow.core.states import TaskState

            task_status: TaskState | None = TaskState(args.status) if args.status else None
            page = await scheduler.list_tasks(status=task_status, task_name=args.name, queue=args.queue, limit=args.limit)
            _emit(
                args,
                [
                    {
                        "id": inv.id,
                        "task": inv.task_name,
                        "queue": inv.queue,
                        "status": inv.status.value,
                        "attempts": inv.attempts,
                        "arguments_error": inv.arguments_error,
                    }
                    for inv in page.items
                ],
            )
            return 0
        if args.action == "inspect":
            try:
                info = await scheduler.handle_info(args.task_id)
            except Exception as exc:
                return _fail(str(exc), hint=_hint_for(exc))
            if info is None:
                return _fail(
                    f"task {args.task_id} not found",
                    hint="list task ids with `taskflow task list`",
                )
            history = await scheduler.get_execution_history(args.task_id, limit=10)
            info["executions"] = len(history.items)
            _emit(args, info)
            return 0
        if args.action == "cancel":
            ok = await scheduler.handle_cancel(args.task_id)
            _emit(args, {"task_id": args.task_id, "cancelled": ok})
            if ok:
                return 0
            from taskflow.core.states import TaskState

            status = (await scheduler.get_task(args.task_id)).status
            if status in (TaskState.CLAIMED, TaskState.RUNNING):
                return _fail(
                    f"task {args.task_id} is {status.value} and was not cancelled",
                    hint="only the process that runs a task can stop it; it runs on",
                )
            return _fail(f"task {args.task_id} is already {status.value}")
        if args.action == "retry":
            handle = await scheduler.retry_task(args.task_id)
            _emit(args, {"task_id": handle.id, "requeued": True})
            return 0
        if args.action == "history":
            page = await scheduler.get_execution_history(args.task_id, limit=args.limit)
            _emit(
                args,
                [
                    {
                        "id": record.id,
                        "attempt": record.attempt,
                        "status": record.status.value,
                        "worker": record.worker_id,
                        "duration": record.duration,
                        "error": record.error,
                    }
                    for record in page.items
                ],
            )
            return 0

    if args.command == "queue":
        if args.action == "list":
            names = await scheduler.list_queues()
            _emit(args, [{"queue": name} for name in names])
            return 0
        if args.action == "inspect":
            stats = await scheduler.get_queue_stats(args.queue_name)
            _emit(
                args,
                {
                    "queue": stats.name,
                    "ready": stats.ready,
                    "delayed": stats.delayed,
                    "in_flight": stats.in_flight,
                    "paused": stats.paused,
                },
            )
            return 0
        if args.action == "purge":
            count = await scheduler.queue.purge(args.queue_name)
            _emit(args, {"queue": args.queue_name, "purged": count})
            return 0

    if args.command == "schedule":
        from taskflow.core.states import ScheduleStatus

        if args.action == "list":
            status = ScheduleStatus(args.status) if args.status else None
            page = await scheduler.list_schedules(status=status)
            _emit(
                args,
                [
                    {
                        "id": record.id,
                        "task": record.task_name,
                        "status": record.status.value,
                        "next_run": record.next_run_at,
                        "run_count": record.run_count,
                        "overlap": record.overlap_policy,
                        "revision": record.revision,
                        "arguments_error": record.arguments_error,
                    }
                    for record in page.items
                ],
            )
            return 0
        if args.action == "pause":
            await scheduler.pause_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "status": "paused"})
            return 0
        if args.action == "resume":
            await scheduler.resume_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "status": "active"})
            return 0
        if args.action == "delete":
            if not getattr(args, "yes", False):
                return _fail(
                    "destructive command; pass --yes to confirm",
                    hint="re-run with --yes (non-interactive) after checking the schedule id",
                    code=2,
                )
            await scheduler.delete_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "status": "deleted"})
            return 0
        if args.action == "preview":
            times = await scheduler.preview_schedule(args.schedule_id, occurrences=args.occurrences)
            _emit(args, [{"occurrence": t.isoformat()} for t in times])
            return 0
        if args.action == "clone":
            cloned = await scheduler.clone_schedule(args.schedule_id)
            _emit(args, {"cloned_to": cloned.id})
            return 0
        if args.action == "disable":
            await scheduler.disable_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "status": "disabled"})
            return 0
        if args.action == "enable":
            await scheduler.enable_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "status": "active"})
            return 0
        if args.action == "recalc":
            next_run = await scheduler.recalculate_schedule(args.schedule_id)
            _emit(args, {"schedule": args.schedule_id, "next_run": next_run})
            return 0

    if args.command == "workflow":
        if args.action == "list":
            page = await scheduler.list_workflows(status=args.status, limit=args.limit)
            _emit(
                args,
                [
                    {
                        "id": doc.get("id", "?"),
                        "name": doc.get("definition", {}).get("name"),
                        "version": doc.get("definition", {}).get("version"),
                        "status": doc.get("status"),
                    }
                    for doc in page.items
                ],
            )
            return 0
        if args.action == "inspect":
            document = await scheduler.get_workflow(args.workflow_id)
            if document is None:
                return _fail(
                    f"workflow {args.workflow_id} not found",
                    hint="list workflow ids with `taskflow workflow list`",
                )
            from taskflow.workflow.runtime import shown_document

            _emit(args, shown_document(document, scheduler.registry.get_or_none))
            return 0
        if args.action == "graph":
            graph = await scheduler.workflow_graph(args.workflow_id)
            if graph is None:
                return _fail(
                    f"workflow {args.workflow_id} not found",
                    hint="list workflow ids with `taskflow workflow list`",
                )
            if getattr(args, "json", False):
                _emit(args, graph)
            else:
                _print_workflow_graph(graph)
            return 0
        if args.action == "cancel":
            ok = await scheduler.cancel_workflow(args.workflow_id)
            _emit(args, {"workflow": args.workflow_id, "cancelled": ok})
            return 0 if ok else 1
        if args.action == "retry":
            try:
                ok = await scheduler.retry_workflow(args.workflow_id)
            except TaskNotFoundError as exc:
                return _fail(
                    f"{exc}; the workflow was not changed",
                    hint="name the module that defines its tasks with --app",
                )
            _emit(args, {"workflow": args.workflow_id, "retried": ok})
            return 0 if ok else 1

    if args.command == "dead-letter":
        if args.action == "list":
            page = await scheduler.list_dead_letters(limit=args.limit, archived=bool(args.archived))
            _emit(
                args,
                [
                    {
                        "id": record.id,
                        "task": record.task_name,
                        "error": record.error,
                        "attempts": record.attempts,
                        "classification": record.classification,
                        "archived": record.archived,
                    }
                    for record in page.items
                ],
            )
            return 0
        if args.action == "inspect":
            record = await scheduler.get_dead_letter(args.dead_letter_id)
            if record is None:
                return _fail(
                    f"dead letter {args.dead_letter_id} not found",
                    hint="list dead letters with `taskflow dead-letter list`",
                )
            letter_args, letter_kwargs = scheduler.shown_dead_letter_arguments(record)
            _emit(
                args,
                {
                    "id": record.id,
                    "invocation_id": record.invocation_id,
                    "task": record.task_name,
                    "error": record.error,
                    "exc_type": record.exc_type,
                    "attempts": record.attempts,
                    "classification": record.classification,
                    "args": letter_args,
                    "kwargs": letter_kwargs,
                },
            )
            return 0
        if args.action == "retry":
            handle = await scheduler.retry_dead_letter(args.dead_letter_id)
            if handle is None:
                return _fail(
                    f"dead letter {args.dead_letter_id} not found",
                    hint="list dead letters with `taskflow dead-letter list`",
                )
            _emit(args, {"dead_letter": args.dead_letter_id, "requeued": handle.id})
            return 0
        if args.action == "discard":
            if not getattr(args, "yes", False):
                return _fail(
                    "destructive command; pass --yes to confirm",
                    hint="re-run with --yes (non-interactive) after checking the dead letter id",
                    code=2,
                )
            ok = await scheduler.discard_dead_letter(args.dead_letter_id)
            _emit(args, {"dead_letter": args.dead_letter_id, "discarded": ok})
            return 0 if ok else 1
        if args.action == "archive":
            ok = await scheduler.archive_dead_letter(args.dead_letter_id)
            _emit(args, {"dead_letter": args.dead_letter_id, "archived": ok})
            return 0 if ok else 1
        if args.action == "export":
            _emit(args, await scheduler.export_dead_letters())
            return 0

    if args.command == "diagnose":
        report = await scheduler.diagnostics()
        _emit(args, report)
        return 0

    if args.command == "audit" and args.action == "list":
        page = await scheduler.list_audit(action=getattr(args, "action_filter", None), limit=args.limit)
        _emit(
            args,
            [
                {
                    "id": record.id,
                    "at": record.at,
                    "actor": record.actor,
                    "action": record.action,
                    "target": f"{record.target_type}:{record.target_id}",
                }
                for record in page.items
            ],
        )
        return 0

    if args.command == "events":
        if args.action == "list":
            page = await scheduler.event_engine.list_events(
                event_type=args.type, dead_letter=True if args.dead else None, limit=args.limit
            )
            _emit(
                args,
                [
                    {
                        "id": record.id,
                        "type": record.event_type,
                        "occurred_at": record.occurred_at,
                        "dead": record.dead_letter,
                    }
                    for record in page.items
                ],
            )
            return 0
        if args.action == "replay":
            result = await scheduler.event_engine.replay(event_type=args.type, dry_run=args.dry_run)
            _emit(args, result)
            return 0

    if args.command == "config":
        from dataclasses import asdict

        if args.action == "show":
            _emit(args, asdict(scheduler.config))
            return 0
        if args.action == "validate":
            scheduler.config.validate()
            _emit(args, {"valid": True})
            return 0

    if args.command == "backend":
        if args.action == "health":
            report = await scheduler.health()
            _emit(args, report)
            return 0 if report.get("healthy") else 1
        if args.action == "capabilities":
            report = {
                "queue": scheduler.queue.capabilities().to_dict() if hasattr(scheduler.queue, "capabilities") else {},
                "persistence": scheduler.persistence.capabilities().to_dict(),
            }
            _emit(args, report)
            return 0

    if args.command == "plugins":
        from taskflow.extensions import discover_extensions

        _emit(args, [info.to_dict() for info in discover_extensions()])
        return 0

    return _fail(
        f"unknown command: {args.command} {getattr(args, 'action', '')}".rstrip(),
        hint="see `taskflow --help` for the command list",
        code=2,
    )


def _print_workflow_graph(graph: dict[str, Any]) -> None:
    """Minimal ASCII DAG rendering for terminals (PRD 16.4 data, CLI view)."""
    print(f"workflow {graph.get('name')} (v{graph.get('version')}) — status: {graph.get('status')}")
    for node in graph.get("nodes", []):
        status = node.get("status", "?")
        line = f"  [{status:>9}] {node['name']}"
        if node.get("task"):
            line += f"  ({node['task']})"
        if node.get("compensation"):
            line += f"  compensate:{node['compensation']}={node.get('compensation_status')}"
        if node.get("wait_for_event"):
            line += f"  wait:{node['wait_for_event']}"
        print(line)
        for dep in node.get("depends_on", ()):
            print(f"      ^-- depends on {dep}")


def console_main() -> None:
    """The ``taskflow`` program. Unlike :func:`main`, it owns the process."""
    sys.exit(main(own_process=True))


def main(argv: list[str] | None = None, *, own_process: bool = False) -> int:
    """Run one CLI command and return its exit code."""
    import asyncio

    parser = _build_parser()
    args = parser.parse_args(argv)
    args.own_process = own_process
    try:
        if args.command == "web":
            return _run_web(args)  # uvicorn runs its own event loop
        return asyncio.run(_run_command(args))
    except KeyboardInterrupt:  # pragma: no cover
        print("\ninterrupted", file=sys.stderr)
        return 130
    except Exception as exc:
        # Expected user errors get a friendly message + hint, never a traceback.
        # TASKFLOW_DEBUG=1 opts into the full traceback for bug reports.
        if os.environ.get("TASKFLOW_DEBUG"):
            raise
        return _fail(str(exc) or type(exc).__name__, hint=_hint_for(exc))


if __name__ == "__main__":  # pragma: no cover
    console_main()
