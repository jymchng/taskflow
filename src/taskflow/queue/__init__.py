"""Queue subsystem: transport protocol and capability model."""

from taskflow.queue.capabilities import QueueCapabilities
from taskflow.queue.protocols import QueueBackend, require_capabilities

__all__ = ["QueueBackend", "QueueCapabilities", "require_capabilities"]
