"""Task results storage protocol."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

__all__ = ["ResultRecord", "ResultStore"]


@dataclass(slots=True)
class ResultRecord:
    """Persisted outcome of one task invocation.

    ``result_type`` distinguishes successful returns from terminal failure
    markers so callers can reconstruct the right exception.
    """

    invocation_id: str
    payload: bytes
    format: str
    result_type: str  # "return" | "exception" | "cancelled" | "timeout"
    created_at: datetime | None = None
    expires_at: datetime | None = None


@runtime_checkable
class ResultStore(Protocol):
    """Stores task results decoupled from message transport.

    Implementations may share infrastructure with persistence backends but
    remain a logically separate interface.
    """

    async def connect(self) -> None: ...
    async def close(self) -> None: ...

    async def save_result(self, record: ResultRecord) -> None:
        """Persist (or overwrite) the result for an invocation."""
        ...

    async def get_result(self, invocation_id: str) -> ResultRecord | None:
        """Return the result record, or ``None`` while not yet available."""
        ...

    async def delete_result(self, invocation_id: str) -> None: ...

    async def delete_results(self, invocation_ids: Sequence[str]) -> None:
        """Delete several results at once.

        Optional. Without it ``retention_days`` calls ``delete_result`` for each.
        """
        ...

    async def purge_expired(self, now: datetime) -> int:
        """Delete results past their expiry; returns count."""
        ...

    async def health(self) -> dict[str, Any]: ...
