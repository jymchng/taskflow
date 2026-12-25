"""Queue capability declarations.

Backends differ; taskflow never pretends a capability exists. Features are
checked against these declarations at scheduler construction time and raise
``UnsupportedCapabilityError`` loudly instead of failing mysteriously later.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

__all__ = ["QueueCapabilities"]


@dataclass(frozen=True, slots=True)
class QueueCapabilities:
    """What a queue backend can and cannot do.

    Defaults describe the least capable backend; every implementation must
    declare its real support explicitly.
    """

    delayed_delivery: bool = False
    priority: bool = False
    fifo: bool = False
    visibility_timeout: bool = False
    acknowledgement: bool = False
    nack_requeue: bool = False
    dead_letter: bool = False
    transactions: bool = False
    distributed: bool = False
    durable: bool = False
    at_least_once: bool = False
    at_most_once: bool = False
    queue_pause: bool = False
    purge: bool = False
    capacity_limits: bool = False
    # ``renew_lease``, ``acknowledge(claim=...)`` and ``reject(claim=...)`` atomically
    # refuse a claim that is no longer current.
    fenced_claims: bool = False
    # ``find_messages(queue, invocation_ids) -> set[str]`` returns those of the
    # given invocations that have a message in the queue: ready, delayed or in flight.
    message_lookup: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def supports(self, *features: str) -> list[str]:
        """Return the subset of *features* that are NOT supported."""
        return [feature for feature in features if not getattr(self, feature, False)]
