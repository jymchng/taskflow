"""Finding ``QUEUED`` invocations whose queue message is gone.

A worker only learns of an invocation from its message. Without one, in the
queue or on its way there in the outbox, the invocation stays ``QUEUED``
forever. That happens when a process dies between saving an invocation and
enqueueing it (backends without an outbox), when a queue is purged, or when the
queue was kept in the memory of a process that is gone.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from taskflow.exceptions import UnsupportedCapabilityError
from taskflow.persistence.models import QueuedInvocation

__all__ = ["LostMessages", "find_lost_messages"]

# An invocation is saved before its message is enqueued, so a new one may have
# none yet.
MIN_AGE_SECONDS = 30.0
# Pause before the second look: longer than an enqueue is retried for.
SECOND_LOOK_SECONDS = 2.0
# Most invocations one check looks up, oldest first, and most it returns.
SCAN_LIMIT = 10_000
REPORT_LIMIT = 200


@dataclass(frozen=True, slots=True)
class LostMessages:
    invocations: list[QueuedInvocation]
    #: How many invocations were looked up in the queue.
    checked: int
    queues: list[str]
    #: Whether a limit left some out.
    truncated: bool


async def find_lost_messages(
    persistence: Any, queue: Any, *, invocation_ids: Sequence[str] | None = None
) -> LostMessages:
    """Queued invocations that have no message, oldest first. Changes nothing.

    One is reported if two looks, some time apart, find no message for it while
    it stays queued with the same number of attempts. Raises
    :class:`UnsupportedCapabilityError` if the backends cannot tell.
    """
    find_undispatched = getattr(persistence, "find_undispatched", None)
    if find_undispatched is None:
        raise UnsupportedCapabilityError(
            f"{type(persistence).__name__} does not implement find_undispatched()"
        )
    capabilities = queue.capabilities()
    if not getattr(capabilities, "message_lookup", False):
        raise UnsupportedCapabilityError(
            f"{type(queue).__name__} does not declare the message_lookup capability"
        )
    if not capabilities.distributed and persistence.capabilities().distributed:
        raise UnsupportedCapabilityError(
            f"{type(queue).__name__} only sees the messages of this process, but others may "
            "have enqueued these tasks"
        )

    cutoff = await persistence.now() - timedelta(seconds=MIN_AGE_SECONDS)
    # The persistence first: a message moves from the outbox to the queue.
    queued: list[QueuedInvocation] = await find_undispatched(
        created_before=cutoff, limit=SCAN_LIMIT, invocation_ids=invocation_ids
    )
    suspects = await _without_message(queue, queued)
    if suspects:
        await asyncio.sleep(SECOND_LOOK_SECONDS)
        suspects = await _without_message(queue, suspects)
    if suspects:
        # The persistence last: a run may have started and ended meanwhile.
        still_queued = await find_undispatched(
            created_before=cutoff, limit=SCAN_LIMIT, invocation_ids=[s.id for s in suspects]
        )
        attempts = {current.id: current.attempts for current in still_queued}
        suspects = [s for s in suspects if attempts.get(s.id) == s.attempts]
    return LostMessages(
        invocations=suspects[:REPORT_LIMIT],
        checked=len(queued),
        queues=sorted({invocation.queue for invocation in queued}),
        truncated=len(queued) >= SCAN_LIMIT or len(suspects) > REPORT_LIMIT,
    )


async def _without_message(
    queue: Any, invocations: Sequence[QueuedInvocation]
) -> list[QueuedInvocation]:
    by_queue: dict[str, list[str]] = {}
    for invocation in invocations:
        by_queue.setdefault(invocation.queue, []).append(invocation.id)
    present: set[str] = set()
    for name, ids in by_queue.items():
        present |= await queue.find_messages(name, ids)
    return [invocation for invocation in invocations if invocation.id not in present]
