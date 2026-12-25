"""Queue backend protocol and capability requirement checks."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

from taskflow.core.messages import ClaimedMessage, QueueStats, TaskMessage
from taskflow.exceptions import UnsupportedCapabilityError
from taskflow.queue.capabilities import QueueCapabilities

__all__ = ["QueueBackend", "require_capabilities"]


@runtime_checkable
class QueueBackend(Protocol):
    """Transport for task messages.

    Implementations own the delivery lifecycle: enqueue, atomic claim (dequeue
    with a lease), acknowledgement, negative acknowledgement and recovery of
    leases expired by crashed workers. Backends must be safe for concurrent
    use by multiple workers and (where ``distributed`` is declared) across
    processes and hosts.

    Concurrency expectations: every method is async and may be awaited from
    multiple tasks simultaneously; implementations must serialize internally
    where required.
    """

    async def connect(self) -> None:
        """Open connections / prepare resources. Idempotent."""
        ...

    async def close(self) -> None:
        """Release resources. Idempotent; safe after failures."""
        ...

    async def now(self) -> datetime:
        """Backend clock (used to tolerate clock drift between hosts)."""
        ...

    async def enqueue(self, message: TaskMessage) -> None:
        """Place a message on the queue.

        Raises ``QueueFullError`` when a configured capacity is exhausted
        (backpressure). Message ``ready_at`` in the future requests delayed
        delivery (``delayed_delivery`` capability).
        """
        ...

    async def dequeue(
        self,
        *,
        queues: Sequence[str],
        timeout: float | None = None,
        lease_seconds: float = 300.0,
    ) -> ClaimedMessage | None:
        """Atomically claim the next ready message from *queues*.

        Priority order (when supported): higher ``priority`` first, FIFO
        within the same priority. The claim holds a lease of ``lease_seconds``
        that must be released via :meth:`acknowledge` or :meth:`reject`, and
        is reclaimed by :meth:`recover_expired` if the owner disappears.
        Returns ``None`` after *timeout* seconds (``None`` = wait indefinitely
        is NOT required; backends may cap the wait and return ``None``).
        """
        ...

    async def renew_lease(self, claimed: ClaimedMessage, *, lease_seconds: float) -> datetime:
        """Extend the lease of a claimed message; returns the new expiry.

        Raises ``MessageNotFoundError`` when the message is no longer in flight
        and, with the ``fenced_claims`` capability, when it was claimed again.
        """
        ...

    async def acknowledge(
        self, message_id: str, *, queue: str, claim: ClaimedMessage | None = None
    ) -> None:
        """Confirm successful processing; removes the message permanently.

        *claim* is what :meth:`dequeue` returned. With it, a caller whose lease
        was lost and whose message was claimed again gets
        ``MessageNotFoundError`` and nothing changes; without it, whichever
        claim is in flight is settled. Workers pass it only to backends that
        declare the ``fenced_claims`` capability, so others may omit the
        parameter.
        """
        ...

    async def reject(
        self,
        message_id: str,
        *,
        queue: str,
        requeue: bool = False,
        delay: float | None = None,
        claim: ClaimedMessage | None = None,
    ) -> None:
        """Negative acknowledgement: discard, requeue immediately, or requeue
        after *delay* seconds (when ``delayed_delivery`` is supported).

        *claim* works as in :meth:`acknowledge`.
        """
        ...

    async def recover_expired(self) -> int:
        """Requeue messages whose leases expired (crashed owners). Returns count."""
        ...

    async def purge(self, queue: str) -> int:
        """Drop all messages (ready + delayed + in-flight). Returns count."""
        ...

    async def pause(self, queue: str) -> None: ...
    async def resume(self, queue: str) -> None: ...

    async def stats(self, queue: str) -> QueueStats: ...

    async def depths(self, queues: Sequence[str]) -> dict[str, int]:
        """Total pending messages (ready + delayed + in-flight) per queue."""
        ...

    def capabilities(self) -> QueueCapabilities: ...

    async def health(self) -> dict[str, Any]:
        """Connectivity/liveness probe: ``{"healthy": bool, "detail": ...}``."""
        ...


def require_capabilities(
    capabilities: QueueCapabilities,
    required: Sequence[str],
    *,
    backend_name: str = "",
) -> None:
    """Raise ``UnsupportedCapabilityError`` when any feature is missing."""
    missing = capabilities.supports(*required)
    if missing:
        prefix = f"{backend_name}: " if backend_name else ""
        raise UnsupportedCapabilityError(
            f"{prefix}backend does not support required features: {', '.join(sorted(missing))}"
        )
