"""Dispatcher: delivers due invocations to queue backends.

Two paths:

* **Immediate**: the scheduler hands the dispatcher a message right after
  persisting the invocation record. Transport failures are retried with
  backoff; persistent failure raises ``BackpressureError``/``QueueError`` to
  the caller.
* **Transactional outbox** (backends with the ``outbox`` capability): the
  invocation record and its dispatch intent are committed in one transaction
  by ``save_invocation(..., dispatch=message)``; the engine drains the outbox
  and relays messages to the queue. Until the relay happens, dispatch is
  *pending but durable* — this prevents committing a task record with no
  corresponding dispatch intent (PRD 31.5). The relay itself remains
  at-least-once: a crash between enqueue and mark-sent can duplicate a
  delivery, which downstream idempotency handles (documented).
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import time
from datetime import datetime
from typing import Any

from taskflow._utils import new_id
from taskflow.core.messages import TaskMessage
from taskflow.exceptions import BackpressureError, QueueError

logger = logging.getLogger("taskflow.dispatcher")

__all__ = ["Dispatcher"]

# How long a relay may hold outbox records before others take them over.
_OUTBOX_LEASE_SECONDS = 30.0


class Dispatcher:
    """Moves messages from taskflow into a queue backend."""

    def __init__(
        self,
        queue: Any,
        persistence: Any,
        *,
        enqueue_retries: int = 3,
        enqueue_retry_delay: float = 0.5,
    ) -> None:
        self._queue = queue
        self._persistence = persistence
        self._enqueue_retries = enqueue_retries
        self._enqueue_retry_delay = enqueue_retry_delay
        self._relay_id = new_id("relay")

    @property
    def uses_outbox(self) -> bool:
        capabilities = self._persistence.capabilities()
        return bool(getattr(capabilities, "outbox", False))

    # ------------------------------------------------------------------ #
    async def enqueue_message(self, message: TaskMessage) -> None:
        """Enqueue with bounded retry; raises after exhausting attempts."""
        last_error: Exception | None = None
        for attempt in range(1, self._enqueue_retries + 1):
            try:
                await self._queue.enqueue(message)
                return
            except QueueError as exc:
                last_error = exc
                if attempt < self._enqueue_retries:
                    await asyncio.sleep(self._enqueue_retry_delay * attempt)
        if isinstance(last_error, BackpressureError) or (last_error is not None and type(last_error).__name__ == "QueueFullError"):
            raise BackpressureError(
                f"queue {message.queue!r} stayed at capacity after {self._enqueue_retries} attempts"
            ) from last_error
        raise QueueError(f"failed to enqueue message {message.id}: {last_error}") from last_error

    # ------------------------------------------------------------------ #
    async def drain_outbox(self, *, limit: int = 200) -> int:
        """Relay pending outbox records to the queue; returns relayed count.

        Records are claimed under a lease, so several schedulers never relay the
        same one. If this process dies, others relay its records after the lease.
        """
        if not self.uses_outbox:
            return 0
        claimed_at = time.monotonic()
        records = await self._persistence.consume_outbox(
            limit=limit, claimed_by=self._relay_id, lease_seconds=_OUTBOX_LEASE_SECONDS
        )
        if not records:
            return 0
        sent_ids: list[str] = []
        unsent_reason = ""
        for record in records:
            if time.monotonic() - claimed_at > _OUTBOX_LEASE_SECONDS / 2:
                # A slow queue: stop well before others may claim the rest.
                unsent_reason = "relay ran out of lease time"
                break
            try:
                message = _message_from_json(record.message_json)
            except Exception:
                logger.exception(
                    "outbox record %s (invocation %s) has an undecodable message; dropping",
                    record.id,
                    record.invocation_id,
                )
                sent_ids.append(record.id)
                continue
            try:
                await self.enqueue_message(message)
            except Exception as exc:
                logger.warning(
                    "could not relay outbox record %s yet; it will be retried on the next tick",
                    record.id,
                )
                unsent_reason = f"{type(exc).__name__}: {exc}"
                break  # keep ordering; retry next tick
            sent_ids.append(record.id)
        if sent_ids:
            await self._persistence.mark_outbox_sent(sent_ids)
        if len(sent_ids) < len(records):
            # Release our claims, so that the next tick does not wait for the lease.
            unsent = [record.id for record in records[len(sent_ids) :]]
            await self._persistence.record_outbox_failure(unsent, unsent_reason)
        return len(sent_ids)


def _message_from_json(raw: str) -> TaskMessage:
    data = json.loads(raw)
    ready_at = data.get("ready_at")
    created_at = data.get("created_at")
    return TaskMessage(
        id=data["id"],
        invocation_id=data["invocation_id"],
        task_name=data["task_name"],
        queue=data["queue"],
        priority=int(data.get("priority", 0)),
        attempt=int(data.get("attempt", 0)),
        payload=base64.b64decode(data.get("payload", "")),
        format=data.get("format", "json"),
        headers=dict(data.get("headers", {})),
        ready_at=datetime.fromisoformat(ready_at) if ready_at else None,
        created_at=datetime.fromisoformat(created_at) if created_at else None,
        delivery_count=int(data.get("delivery_count", 0)),
    )


def message_to_json(message: TaskMessage) -> str:
    data: dict[str, Any] = {
        "id": message.id,
        "invocation_id": message.invocation_id,
        "task_name": message.task_name,
        "queue": message.queue,
        "priority": message.priority,
        "attempt": message.attempt,
        "payload": base64.b64encode(message.payload).decode("ascii"),
        "format": message.format,
        "headers": dict(message.headers),
        "ready_at": message.ready_at.isoformat() if message.ready_at else None,
        "created_at": message.created_at.isoformat() if message.created_at else None,
        "delivery_count": message.delivery_count,
    }
    return json.dumps(data, separators=(",", ":"))
