"""Persistence abstractions (records, protocol, backend capabilities)."""

from taskflow.persistence.models import (
    DeadLetterRecord,
    ExecutionClaim,
    ExecutionRecord,
    OutboxRecord,
    ScheduleRecord,
    WorkerRecord,
    WorkflowRecord,
)
from taskflow.persistence.protocols import (
    InvocationFilter,
    Page,
    PersistenceBackend,
    PersistenceCapabilities,
)

__all__ = [
    "DeadLetterRecord",
    "ExecutionClaim",
    "ExecutionRecord",
    "InvocationFilter",
    "OutboxRecord",
    "Page",
    "PersistenceBackend",
    "PersistenceCapabilities",
    "ScheduleRecord",
    "WorkerRecord",
    "WorkflowRecord",
]
