"""Contract test suite for QueueBackend implementations.

Every queue backend must pass these tests; third-party backends can reuse the
suite directly (see docs/development/custom_backend.md).

Hermetic backends (memory, SQLite, fakeredis) always run. The ``postgres`` and
``redis-live`` variants run when ``TASKFLOW_TEST_POSTGRES_URL`` /
``TASKFLOW_TEST_REDIS_URL`` are set and skip otherwise (see
``tests/contract/services.py``).
"""

import asyncio
from datetime import timedelta

import pytest
from tests.contract.services import (
    fake_redis_client,
    live_redis_client,
    require_postgres,
    reset_postgres,
)

from taskflow.core.messages import TaskMessage
from taskflow.exceptions import MessageNotFoundError

QUEUE_BACKENDS = [
    "memory",
    "sqlite",
    "redis",
    pytest.param("redis-live", marks=pytest.mark.redis),
    pytest.param("postgres", marks=pytest.mark.postgres),
]

# These tests use real clocks and must pass on a machine that stalls for
# seconds. So "not yet" is only asserted for times that never come within a
# test, and waiting ends as soon as the message is there.
NOT_DUE = 3600.0
PATIENCE = 60.0


def make_message(message_id: str, queue: str = "q", priority: int = 0, delay: float | None = None) -> TaskMessage:
    from taskflow._utils import utcnow

    return TaskMessage(
        id=message_id,
        invocation_id=f"inv-{message_id}",
        task_name="demo",
        queue=queue,
        priority=priority,
        payload=message_id.encode(),
        ready_at=utcnow() + timedelta(seconds=delay) if delay else None,
        created_at=utcnow(),
    )


@pytest.fixture
async def queue(request):
    param = request.param
    if param == "redis-live":
        from taskflow.backends.redis import RedisQueue

        async with live_redis_client() as (client, prefix):
            q = RedisQueue(client=client, prefix=prefix)
            await q.connect()
            yield q
            await q.close()
        return
    if param == "memory":
        from taskflow.backends.memory import MemoryQueue

        q = MemoryQueue()
    elif param == "sqlite":
        from taskflow.backends.sqlite import SQLiteQueue

        q = SQLiteQueue(":memory:")
    elif param == "redis":
        from taskflow.backends.redis import RedisQueue

        q = RedisQueue(client=fake_redis_client())
    elif param == "postgres":
        from taskflow.backends.postgres import PostgresQueue

        dsn = require_postgres()
        await reset_postgres(dsn)
        q = PostgresQueue(dsn)
    else:
        raise ValueError(f"unknown queue backend {param}")
    await q.connect()
    yield q
    await q.close()


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_fifo_within_same_priority(queue):
    for i in range(5):
        await queue.enqueue(make_message(f"m{i}"))
    seen = []
    for _ in range(5):
        claimed = await queue.dequeue(queues=["q"], timeout=1.0)
        assert claimed is not None
        seen.append(claimed.message.id)
        await queue.acknowledge(claimed.message.id, queue="q")
    assert seen == ["m0", "m1", "m2", "m3", "m4"]


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_priority_ordering(queue):
    await queue.enqueue(make_message("low", priority=1))
    await queue.enqueue(make_message("high", priority=9))
    await queue.enqueue(make_message("mid", priority=5))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed.message.id == "high"
    await queue.acknowledge("high", queue="q")
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed.message.id == "mid"
    await queue.acknowledge("mid", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_delayed_delivery(queue):
    await queue.enqueue(make_message("much-later", delay=NOT_DUE))
    assert await queue.dequeue(queues=["q"], timeout=0.1) is None
    later = make_message("later", delay=0.3)
    due = later.ready_at  # the memory backend clears it on delivery
    await queue.enqueue(later)
    claimed = await queue.dequeue(queues=["q"], timeout=PATIENCE)
    assert claimed is not None and claimed.message.id == "later"
    assert await queue.now() >= due


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_lease_expiry_recovers_for_redelivery(queue):
    await queue.enqueue(make_message("leased-2"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.2)
    assert claimed is not None
    await asyncio.sleep(0.3)  # let the lease lapse without acking (simulated crash)
    recovered = await queue.recover_expired()
    assert recovered >= 1
    redelivered = await queue.dequeue(queues=["q"], timeout=1.0)
    assert redelivered is not None and redelivered.message.id == "leased-2"
    assert redelivered.message.delivery_count >= 1
    await queue.acknowledge("leased-2", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_lease_renewal_extends_visibility(queue):
    await queue.enqueue(make_message("renew"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.4)
    assert claimed is not None
    await queue.renew_lease(claimed, lease_seconds=NOT_DUE)
    await asyncio.sleep(0.5)  # past the end of the first lease
    recovered = await queue.recover_expired()
    assert recovered == 0  # renewed lease must NOT be recovered
    # cleanup
    await queue.acknowledge("renew", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_reject_requeues(queue):
    await queue.enqueue(make_message("rejected"))
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    await queue.reject(claimed.message.id, queue="q", requeue=True)
    again = await queue.dequeue(queues=["q"], timeout=1.0)
    assert again is not None and again.message.id == "rejected"
    await queue.reject(again.message.id, queue="q", requeue=False)
    assert await queue.dequeue(queues=["q"], timeout=0.1) is None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_unknown_message_ack_raises(queue):
    from taskflow.exceptions import MessageNotFoundError

    with pytest.raises(MessageNotFoundError):
        await queue.acknowledge("does-not-exist", queue="q")


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_pause_skips_and_resume_restores(queue):
    await queue.enqueue(make_message("paused-msg"))
    await queue.pause("q")
    assert await queue.dequeue(queues=["q"], timeout=0.15) is None
    await queue.resume("q")
    claimed = await queue.dequeue(queues=["q"], timeout=1.0)
    assert claimed is not None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_purge_drops_everything(queue):
    await queue.enqueue(make_message("p1"))
    await queue.enqueue(make_message("p2", delay=5))
    count = await queue.purge("q")
    assert count >= 2
    assert await queue.dequeue(queues=["q"], timeout=0.1) is None


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_stats_and_depths(queue):
    await queue.enqueue(make_message("s1"))
    await queue.enqueue(make_message("s2", delay=5))
    stats = await queue.stats("q")
    assert stats.ready + stats.delayed + stats.in_flight == 2
    depths = await queue.depths(["q"])
    assert depths["q"] == 2


@pytest.mark.parametrize(
    "queue", ["redis", pytest.param("redis-live", marks=pytest.mark.redis)], indirect=True
)
async def test_redis_stats_count_a_message_that_moves_meanwhile(queue):
    """It returns from an expired lease before the first, second, ... command."""
    client = queue.client

    class Client:
        def __init__(self, moves_before: int) -> None:
            self.commands_left = moves_before

        def __getattr__(self, name):
            async def command(*args, **kwargs):
                if self.commands_left == 0:
                    queue._client = client
                    assert await queue.recover_queue("q") == 1
                self.commands_left -= 1
                return await getattr(client, name)(*args, **kwargs)

            return command

    await queue.enqueue(make_message("moves", priority=3))
    counts, moved = [], True
    while moved:
        assert await queue.dequeue(queues=["q"], timeout=PATIENCE, lease_seconds=-1)
        queue._client = Client(len(counts))
        stats = await queue.stats("q")
        moved, queue._client = queue.client is client, client
        counts.append((stats.ready + stats.delayed + stats.in_flight, stats.ready))
        await queue.recover_queue("q")
    assert {total for total, _ in counts} == {1}
    assert {ready for _, ready in counts} == {0, 1}


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_concurrent_claim_no_duplicates(queue):
    """Two concurrent consumers must claim different messages."""
    for i in range(6):
        await queue.enqueue(make_message(f"c{i}"))
    claimed_ids: list[str] = []

    async def consumer():
        while True:
            claimed = await queue.dequeue(queues=["q"], timeout=0.15)
            if claimed is None:
                return
            claimed_ids.append(claimed.message.id)
            await queue.acknowledge(claimed.message.id, queue="q")

    await asyncio.gather(consumer(), consumer())
    assert len(claimed_ids) == 6
    assert len(set(claimed_ids)) == 6


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_reject_with_delay_redelivers_only_after_the_delay(queue):
    await queue.enqueue(make_message("deferred"))
    claimed = await queue.dequeue(queues=["q"], timeout=2.0, lease_seconds=30)
    assert claimed is not None
    rejected_at = await queue.now()
    await queue.reject(claimed.message.id, queue="q", requeue=True, delay=0.3)
    again = await queue.dequeue(queues=["q"], timeout=PATIENCE, lease_seconds=30)
    assert again is not None
    assert again.message.id == claimed.message.id
    assert await queue.now() >= rejected_at + timedelta(seconds=0.3)

    await queue.reject(again.message.id, queue="q", requeue=True, delay=NOT_DUE)
    assert await queue.dequeue(queues=["q"], timeout=0.1, lease_seconds=30) is None


# -- Redis priority index ---------------------------------------------------
REDIS_BACKENDS = ["redis", pytest.param("redis-live", marks=pytest.mark.redis)]


async def _push_like_older_version(queue, message: TaskMessage) -> None:
    """Older versions push without recording the priority in the index."""
    await queue.client.lpush(
        queue.key("q", message.queue, "ready", str(message.priority)), queue._encode_message(message)
    )


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_claim_cost_is_independent_of_other_keys(queue, monkeypatch):
    from taskflow.backends import redis as redis_backend

    # The periodic scan for messages of older versions is not a claim's cost.
    monkeypatch.setattr(redis_backend, "_PRIORITY_SCAN_INTERVAL", NOT_DUE)
    calls: list[str] = []
    original = queue.client.execute_command

    async def counting(*args, **kwargs):
        calls.append(str(args[0]))
        return await original(*args, **kwargs)

    monkeypatch.setattr(queue.client, "execute_command", counting)

    async def claim_commands() -> int:
        calls.clear()
        assert await queue.dequeue(queues=["q"], timeout=0) is None
        return len(calls)

    await claim_commands()  # first use looks for messages of older versions
    empty = await claim_commands()
    for start in range(0, 5000, 1000):
        pipe = queue.client.pipeline(transaction=False)
        for index in range(start, start + 1000):
            pipe.set(queue.key("inv", str(index)), "x")
        await pipe.execute()
    assert await claim_commands() == empty
    assert "SCAN" not in calls


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_finds_messages_pushed_by_older_versions(queue, monkeypatch):
    from taskflow.backends import redis as redis_backend

    monkeypatch.setattr(redis_backend, "_PRIORITY_SCAN_INTERVAL", 0.3, raising=False)
    # Already waiting before this instance first claims.
    await _push_like_older_version(queue, make_message("before", priority=4))
    claimed = await queue.dequeue(queues=["q"], timeout=0)
    assert claimed is not None and claimed.message.id == "before"
    # The default priority and known priorities are found right away.
    for message_id, priority in (("default", 0), ("known", 4)):
        await _push_like_older_version(queue, make_message(message_id, priority=priority))
        claimed = await queue.dequeue(queues=["q"], timeout=0)
        assert claimed is not None and claimed.message.id == message_id
    # An unknown priority is found by the next periodic scan, on any queue.
    await _push_like_older_version(queue, make_message("unknown", queue="a:b", priority=-7))
    claimed = await queue.dequeue(queues=["a:b"], timeout=PATIENCE)
    assert claimed is not None and claimed.message.id == "unknown"


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_requeue_paths_record_the_priority(queue, monkeypatch):
    """Without any scan: enqueue, promotion, recovery and reject index the message."""

    async def no_scan(*args, **kwargs):
        raise AssertionError("unexpected SCAN")

    crashed = type(queue)(client=queue.client, prefix=queue._prefix)
    assert await crashed.dequeue(queues=["q"], timeout=0) is None
    assert await queue.dequeue(queues=["q"], timeout=0) is None
    monkeypatch.setattr(queue.client, "scan", no_scan)
    index_key = queue.key("q", "q", "priorities")

    async def forget_then_claim(owner=queue, lease_seconds: float = 30.0):
        claimed = await owner.dequeue(
            queues=["q"], timeout=PATIENCE, lease_seconds=lease_seconds
        )
        assert claimed is not None and claimed.message.priority == 10**15
        await queue.client.delete(index_key)

    await queue.enqueue(make_message("m", priority=10**15, delay=0.2))
    await forget_then_claim(crashed, lease_seconds=0.1)  # promoted from the delayed set
    await asyncio.sleep(0.2)
    assert await queue.recover_expired() == 1
    await forget_then_claim()
    await queue.reject("m", queue="q", requeue=True)
    await forget_then_claim()
    assert (await queue.stats("q")).in_flight == 1


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_priority_index_stays_bounded(queue):
    for priority in range(1, 101):
        await queue.enqueue(make_message(f"m{priority}", priority=priority))
    seen = []
    while (claimed := await queue.dequeue(queues=["q"], timeout=0)) is not None:
        seen.append(claimed.message.priority)
        await queue.acknowledge(claimed.message.id, queue="q")
    assert seen == list(range(100, 0, -1))
    assert await queue.client.zcard(queue.key("q", "q", "priorities")) <= 64


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_purge_drops_messages_of_older_versions(queue):
    assert await queue.dequeue(queues=["q"], timeout=0) is None
    await queue.enqueue(make_message("new", priority=1))
    await _push_like_older_version(queue, make_message("old", priority=6))
    assert await queue.purge("q") == 2
    assert await queue.client.exists(queue.key("q", "q", "ready", "6")) == 0


async def _claim_twice(queue, lease_seconds: float = 60):
    """Two claims of one message: the lease of the first expired."""
    await queue.enqueue(make_message("m"))
    stale = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=0.05)
    await asyncio.sleep(0.1)
    await queue.recover_expired()
    current = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=lease_seconds)
    assert stale is not None and current is not None
    return stale, current


STALE_REJECTS = [{"requeue": True}, {"requeue": True, "delay": 5.0}, {"requeue": False}]


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_stale_reject_changes_nothing(queue):
    assert queue.capabilities().fenced_claims
    stale, current = await _claim_twice(queue)
    for kwargs in STALE_REJECTS * 2:  # retrying does not help either
        with pytest.raises(MessageNotFoundError):
            await queue.reject("m", queue="q", claim=stale, **kwargs)
        stats = await queue.stats("q")
        assert (stats.in_flight, stats.ready, stats.delayed) == (1, 0, 0)
    await queue.renew_lease(current, lease_seconds=60)
    await queue.acknowledge("m", queue="q")


@pytest.mark.parametrize("kwargs", STALE_REJECTS, ids=["requeue", "delay", "drop"])
@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_current_owner_reject_is_never_refused(queue, kwargs):
    """Also when the same queue object made both claims."""
    _stale, current = await _claim_twice(queue)
    await queue.reject("m", queue="q", claim=current, **kwargs)
    stats = await queue.stats("q")
    expected = (0, int(kwargs["requeue"] and "delay" not in kwargs), int("delay" in kwargs))
    assert (stats.in_flight, stats.ready, stats.delayed) == expected
    # Settled: the same claim cannot be used again.
    with pytest.raises(MessageNotFoundError):
        await queue.reject("m", queue="q", claim=current, **kwargs)


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_reject_without_a_claim_settles_the_message_in_flight(queue):
    await _claim_twice(queue)
    await queue.reject("m", queue="q", requeue=True)
    assert (await queue.stats("q")).ready == 1
    with pytest.raises(MessageNotFoundError):
        await queue.reject("m", queue="q", requeue=True)


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_stale_acknowledge_changes_nothing(queue):
    stale, current = await _claim_twice(queue)
    for _ in range(2):  # retrying does not help either
        with pytest.raises(MessageNotFoundError):
            await queue.acknowledge("m", queue="q", claim=stale)
        assert (await queue.stats("q")).in_flight == 1
    await queue.acknowledge("m", queue="q", claim=current)
    assert (await queue.depths(["q"])) == {"q": 0}
    with pytest.raises(MessageNotFoundError):
        await queue.acknowledge("m", queue="q", claim=current)


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_stale_renewal_changes_nothing(queue):
    stale, _current = await _claim_twice(queue, lease_seconds=0.3)
    with pytest.raises(MessageNotFoundError):
        await queue.renew_lease(stale, lease_seconds=60)
    await asyncio.sleep(0.4)
    # The refused renewal did not extend the lease of the new owner.
    assert await queue.recover_expired() == 1


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_acknowledge_without_a_claim_settles_the_message_in_flight(queue):
    await _claim_twice(queue)
    await queue.acknowledge("m", queue="q")
    assert (await queue.depths(["q"])) == {"q": 0}


async def _assert_refused(queue, stale):
    with pytest.raises(MessageNotFoundError):
        await queue.reject("m", queue="q", requeue=True, claim=stale)
    with pytest.raises(MessageNotFoundError):
        await queue.renew_lease(stale, lease_seconds=60)
    with pytest.raises(MessageNotFoundError):
        await queue.acknowledge("m", queue="q", claim=stale)
    assert (await queue.stats("q")).in_flight == 1


@pytest.mark.parametrize("queue", QUEUE_BACKENDS, indirect=True)
async def test_old_claim_does_not_match_a_message_enqueued_again(queue):
    """A duplicate relay from the outbox enqueues a settled message id again."""
    stale, current = await _claim_twice(queue)
    await queue.acknowledge("m", queue="q", claim=current)
    await queue.enqueue(make_message("m"))
    again = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=60)
    assert again.message.delivery_count == 1  # counted from the start, like the stale claim
    await _assert_refused(queue, stale)
    await queue.renew_lease(again, lease_seconds=60)
    await queue.acknowledge("m", queue="q", claim=again)


async def _claim_like_older_version(queue) -> None:
    """Versions without the claims hash record only the lease and the count."""
    client, processing = queue.client, queue.key("q", "q", "processing")
    raw = await client.rpop(queue.key("q", "q", "ready", "0"))
    assert raw is not None
    await client.incr(processing + ":fence")
    await client.zadd(processing, {raw: (await queue.now()).timestamp() + 60})
    await client.hincrby(queue.key("q", "q", "deliveries"), "m", 1)


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_claims_shared_with_older_versions(queue):
    await queue.enqueue(make_message("m"))
    stale = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=60)
    await queue.reject("m", queue="q", requeue=True)
    await _claim_like_older_version(queue)
    await _assert_refused(queue, stale)

    # The older version's worker goes away; its message is claimed here again.
    processing = queue.key("q", "q", "processing")
    [raw] = await queue.client.zrange(processing, 0, -1)
    await queue.client.zadd(processing, {raw: 1})
    assert await queue.recover_expired() == 1
    current = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=60)
    await _assert_refused(queue, stale)
    await queue.renew_lease(current, lease_seconds=60)
    # A late acknowledge by an older version removes only the delivery count.
    await queue.client.hdel(queue.key("q", "q", "deliveries"), "m")
    await queue.acknowledge("m", queue="q", claim=current)


@pytest.mark.parametrize("queue", REDIS_BACKENDS, indirect=True)
async def test_redis_forgets_the_claims_of_settled_messages(queue):
    for index, settle in enumerate(("ack", "drop", "requeue", "purge")):
        await queue.enqueue(make_message(f"m{index}"))
        claimed = await queue.dequeue(queues=["q"], timeout=1.0, lease_seconds=60)
        assert await queue.client.hlen(queue.key("q", "q", "claims")) == 1
        if settle == "ack":
            await queue.acknowledge(claimed.message.id, queue="q", claim=claimed)
        elif settle == "purge":
            await queue.purge("q")
        else:
            await queue.reject(
                claimed.message.id, queue="q", requeue=settle == "requeue", claim=claimed
            )
        assert await queue.client.exists(queue.key("q", "q", "claims")) == 0
        await queue.purge("q")
