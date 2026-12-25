"""Lease renewal decisions of the worker heartbeat."""

from types import SimpleNamespace

from taskflow.worker.heartbeat import HeartbeatManager


class _Queue:
    def __init__(self) -> None:
        self.renewed: list[str] = []

    async def renew_lease(self, claimed, *, lease_seconds):
        self.renewed.append(claimed.message.id)


class _Persistence:
    def __init__(self, answer) -> None:
        self.answer = answer
        self.calls: list[tuple[str, int, float]] = []

    async def renew_execution_lease(self, execution_id, *, fence, lease_seconds):
        self.calls.append((execution_id, fence, lease_seconds))
        return self.answer() if callable(self.answer) else self.answer


class _Context:
    cancelled = False

    def request_cancellation(self) -> None:
        self.cancelled = True


def _tracked(persistence):
    queue, context = _Queue(), _Context()
    manager = HeartbeatManager(persistence=persistence, queue=queue, worker_id="w")
    claimed = SimpleNamespace(message=SimpleNamespace(id="m"), lease=SimpleNamespace(fence=3))
    manager.track(claimed, context, lease_seconds=30, execution_id="e")
    return manager, queue, context


async def test_renews_the_execution_record_and_the_message():
    persistence = _Persistence(True)
    manager, queue, context = _tracked(persistence)
    await manager._renew_leases()
    assert persistence.calls == [("e", 3, 30)]
    assert queue.renewed == ["m"]
    assert not context.cancelled


async def test_failed_fence_means_ownership_is_lost():
    persistence = _Persistence(False)
    manager, queue, context = _tracked(persistence)
    await manager._renew_leases()
    await manager._renew_leases()
    assert context.cancelled
    assert manager.failures == 1
    # The message lease is left to expire so the new owner can receive it.
    assert queue.renewed == []
    assert len(persistence.calls) == 1


async def test_attempt_finishing_during_renewal_is_not_reported_lost():
    def finished():
        manager.untrack("e")
        return False

    manager, queue, context = _tracked(_Persistence(finished))
    await manager._renew_leases()
    assert not context.cancelled
    assert manager.failures == 0
    assert queue.renewed == []


async def test_backend_without_record_renewal_still_renews_the_message():
    manager, queue, context = _tracked(SimpleNamespace())
    await manager._renew_leases()
    assert queue.renewed == ["m"]
    assert not context.cancelled


async def test_attempts_of_one_message_are_tracked_separately():
    """A worker can claim its own message again while the old attempt lives on."""
    persistence = _Persistence(True)
    manager, queue, _ = _tracked(persistence)
    claimed = SimpleNamespace(message=SimpleNamespace(id="m"), lease=SimpleNamespace(fence=4))
    second = _Context()
    manager.track(claimed, second, lease_seconds=30, execution_id="e2")

    manager.untrack("e")  # the old attempt ends
    await manager._renew_leases()

    assert persistence.calls == [("e2", 4, 30)]
    assert queue.renewed == ["m"]
    assert not second.cancelled


async def test_refused_old_attempt_does_not_stop_the_new_one():
    class Persistence(_Persistence):
        async def renew_execution_lease(self, execution_id, *, fence, lease_seconds):
            await super().renew_execution_lease(
                execution_id, fence=fence, lease_seconds=lease_seconds
            )
            if execution_id == "e" and len(self.calls) == 1:
                # The worker claims the message again while this one is asked.
                manager.track(claimed, second, lease_seconds=30, execution_id="e2")
            return execution_id == "e2"

    persistence, second = Persistence(True), _Context()
    manager, queue, first = _tracked(persistence)
    claimed = SimpleNamespace(message=SimpleNamespace(id="m"), lease=SimpleNamespace(fence=4))
    await manager._renew_leases()
    await manager._renew_leases()

    assert first.cancelled and not second.cancelled
    assert [call[0] for call in persistence.calls] == ["e", "e2"]
    assert queue.renewed == ["m"]
