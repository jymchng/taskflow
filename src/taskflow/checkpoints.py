"""Execution checkpoints: resumable progress for long-running tasks (PRD 5.5).

A task opts in with ``@task(checkpointing=True)`` and persists progress via
``context.checkpoint.save(payload)``; on the next attempt (retry, lease
recovery, manual retry) ``context.checkpoint.load()`` returns the last
committed payload.

Semantics (explicit, documented):

* Checkpoints are stored **per invocation** through the persistence backend;
  every retry of the same invocation sees the same checkpoint chain.
* ``save`` is an atomic upsert — the latest committed checkpoint wins.
* Payloads are JSON-serializable (the default JSON serializer governs what is
  allowed). Version payloads explicitly with ``save(payload, version=n)``;
  ``load()`` returns ``(payload, version)`` so tasks can migrate formats.
* Checkpoint writes are best-effort from the task's point of view: a failure
  to persist raises ``CheckpointError`` — tasks that cannot tolerate losing
  progress should catch it and abort (fail) rather than continue silently.
* Compatibility after task code changes is the task author's responsibility
  (the stored ``version`` field is the mechanism; taskflow never interprets
  payload contents).
"""

from __future__ import annotations

import json
import logging
from typing import Any, Protocol

logger = logging.getLogger("taskflow.checkpoints")

__all__ = ["Checkpoint", "CheckpointError", "CheckpointManager"]


class CheckpointError(RuntimeError):
    """A checkpoint could not be persisted."""


class _Store(Protocol):
    async def save_checkpoint(self, record: Any) -> None: ...
    async def get_checkpoint(self, invocation_id: str) -> Any | None: ...
    async def delete_checkpoint(self, invocation_id: str) -> bool: ...


class Checkpoint:
    """One loaded checkpoint: payload + schema version."""

    __slots__ = ("payload", "version")

    def __init__(self, payload: Any, version: int) -> None:
        self.payload = payload
        self.version = version

    def __repr__(self) -> str:
        return f"Checkpoint(version={self.version}, payload={type(self.payload).__name__})"


class CheckpointManager:
    """Save/load/delete checkpoints for one invocation."""

    def __init__(
        self,
        *,
        invocation_id: str,
        task_name: str,
        store: _Store,
    ) -> None:
        self._invocation_id = invocation_id
        self._task_name = task_name
        self._store = store

    async def save(self, payload: Any, *, version: int = 1) -> None:
        """Atomically persist *payload* (JSON-serializable) as the latest checkpoint."""
        from taskflow.persistence.models import CheckpointRecord

        try:
            text = json.dumps(payload)
        except (TypeError, ValueError) as exc:
            raise CheckpointError(
                f"checkpoint payload for {self._task_name} is not JSON-serializable: {exc}"
            ) from exc
        record = CheckpointRecord(
            invocation_id=self._invocation_id,
            task_name=self._task_name,
            version=version,
            payload_json=text,
        )
        try:
            await self._store.save_checkpoint(record)
        except Exception as exc:
            raise CheckpointError(f"checkpoint save failed for invocation {self._invocation_id}: {exc}") from exc

    async def load(self) -> Checkpoint | None:
        """Return the last committed checkpoint, or ``None`` for a fresh run."""
        record = await self._store.get_checkpoint(self._invocation_id)
        if record is None:
            return None
        try:
            payload = json.loads(record.payload_json or "{}")
        except ValueError as exc:
            raise CheckpointError(
                f"stored checkpoint for {self._invocation_id} is corrupt: {exc}"
            ) from exc
        return Checkpoint(payload=payload, version=int(record.version))

    async def clear(self) -> bool:
        """Delete the stored checkpoint (e.g. after successful completion)."""
        return bool(await self._store.delete_checkpoint(self._invocation_id))
