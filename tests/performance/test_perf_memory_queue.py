"""Microbenchmarks for the memory queue and the JSON serializer.

Run with::

    pytest tests/performance/test_perf_memory_queue.py -m perf -s

Every test prints its number. The assertions are sanity floors only: this
file records throughput, it never claims a specific number is guaranteed
(machine load makes microbenchmarks noisy).
"""

from __future__ import annotations

import time

import pytest

from taskflow._utils import new_id, utcnow
from taskflow.backends.memory import MemoryQueue
from taskflow.core.messages import TaskMessage
from taskflow.serialization.json_serializer import JSONSerializer

pytestmark = pytest.mark.perf


def _message(
    queue: str = "default",
    *,
    priority: int = 0,
    payload: bytes = b'{"args": [], "kwargs": {}}',
) -> TaskMessage:
    return TaskMessage(
        id=new_id("msg"),
        invocation_id=new_id("inv"),
        task_name="bench.noop",
        queue=queue,
        priority=priority,
        payload=payload,
        created_at=utcnow(),
    )


async def _enqueue_throughput(count: int) -> float:
    queue = MemoryQueue()
    await queue.connect()
    messages = [_message() for _ in range(count)]
    start = time.perf_counter()
    for message in messages:
        await queue.enqueue(message)
    duration = time.perf_counter() - start
    await queue.close()
    return count / duration


async def _claim_ack_throughput(count: int) -> float:
    queue = MemoryQueue()
    await queue.connect()
    for _ in range(count):
        await queue.enqueue(_message())
    start = time.perf_counter()
    for _ in range(count):
        claimed = await queue.dequeue(queues=["default"], lease_seconds=30)
        assert claimed is not None
        await queue.acknowledge(claimed.message.id, queue="default")
    duration = time.perf_counter() - start
    await queue.close()
    return count / duration


async def _delayed_enqueue_throughput(count: int) -> float:
    queue = MemoryQueue()
    await queue.connect()
    future = utcnow().replace(year=utcnow().year + 1)
    messages = []
    for _ in range(count):
        message = _message()
        message.ready_at = future
        messages.append(message)
    start = time.perf_counter()
    for message in messages:
        await queue.enqueue(message)
    duration = time.perf_counter() - start
    await queue.close()
    return count / duration


async def test_memory_enqueue_throughput():
    throughput = await _enqueue_throughput(2000)
    print(f"\n[bench] memory enqueue throughput: {throughput:.0f} msg/s")
    assert throughput > 500  # sanity floor, not a performance claim


async def test_memory_delayed_enqueue_throughput():
    throughput = await _delayed_enqueue_throughput(2000)
    print(f"\n[bench] memory delayed enqueue throughput: {throughput:.0f} msg/s")
    assert throughput > 500


async def test_memory_claim_ack_throughput():
    throughput = await _claim_ack_throughput(2000)
    print(f"\n[bench] memory claim+ack throughput: {throughput:.0f} msg/s")
    assert throughput > 500


async def test_json_serializer_encode_throughput():
    serializer = JSONSerializer()
    value = {
        "args": [1, 2, 3, "text", None, True],
        "kwargs": {"a": 1, "b": [1.5, 2.5], "c": {"nested": "yes"}},
    }
    count = 5000
    start = time.perf_counter()
    for _ in range(count):
        serializer.serialize(value)
    duration = time.perf_counter() - start
    throughput = count / duration
    print(f"\n[bench] json encode throughput: {throughput:.0f} payloads/s")
    assert throughput > 500


async def test_json_serializer_decode_throughput():
    serializer = JSONSerializer()
    value = {
        "args": [1, 2, 3, "text", None, True],
        "kwargs": {"a": 1, "b": [1.5, 2.5], "c": {"nested": "yes"}},
    }
    payload = serializer.serialize(value)
    count = 5000
    start = time.perf_counter()
    for _ in range(count):
        serializer.deserialize(payload)
    duration = time.perf_counter() - start
    throughput = count / duration
    print(f"\n[bench] json decode throughput: {throughput:.0f} payloads/s")
    assert throughput > 500
