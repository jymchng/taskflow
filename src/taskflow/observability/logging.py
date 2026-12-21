"""Structured logging helpers on top of the standard ``logging`` ecosystem.

Taskflow logs are field-formatted (``key=value``) or JSON. Task arguments are
never logged by framework code — only ids, names, queues and attempts (see
``taskflow.secrets.redact_mapping`` for application-side redaction).
"""

from __future__ import annotations

import json
import logging
from typing import Any

__all__ = ["StructuredFormatter", "configure_logging"]

_RESERVED = {
    "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
    "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
    "created", "msecs", "relativeCreated", "thread", "threadName",
    "processName", "process", "taskName", "message", "task",
}


class StructuredFormatter(logging.Formatter):
    """One-JSON-object-per-line formatter including extra log fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S%z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED and not key.startswith("_"):
                try:
                    json.dumps(value)
                    payload[key] = value
                except (TypeError, ValueError):
                    payload[key] = repr(value)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging(
    *,
    level: int = logging.INFO,
    structured: bool = False,
    loggers: list[str] | tuple[str, ...] = ("taskflow",),
) -> None:
    """Configure taskflow loggers on the root handler chain.

    Safe to call multiple times; adds one handler to the first taskflow
    logger only if it has none.
    """
    logger = logging.getLogger(loggers[0])
    if not logger.handlers:
        handler = logging.StreamHandler()
        if structured:
            handler.setFormatter(StructuredFormatter())
        else:
            handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)-7s %(name)s %(message)s")
            )
        logger.addHandler(handler)
    logger.setLevel(level)
    for name in loggers[1:]:
        logging.getLogger(name).setLevel(level)
