"""Advanced taskflow features — 0.2.0 enhancement showcase.

Run:  python examples/advanced/advanced_features.py

Demonstrates:
1. Event-driven execution (@event_handler + emit_event)
2. Circuit breakers around a failing dependency
3. Poison-message detection (retry loop stopped early)
4. Saga workflow with reverse-order compensation
5. Workflow suspension on an external event (wait_for_event)
6. Map fan-out/fan-in
"""

from __future__ import annotations

import asyncio

from taskflow import (
    CircuitBreakerSpec,
    Step,
    Workflow,
    event_handler,
    task,
)
from taskflow.app_events import ApplicationEvent
from taskflow.scheduler.scheduler import Scheduler


async def section(title: str) -> None:
    print(f"\n=== {title} ===")


async def main() -> None:
    scheduler = Scheduler()
    events_seen: list[str] = []

    @event_handler("customer.created")
    async def welcome(event: ApplicationEvent) -> None:
        events_seen.append(f"welcome for {event.payload['customer_id']}")

    @scheduler.task()
    async def flaky_dependency() -> str:
        raise RuntimeError("gateway down")

    @scheduler.task(circuit_breaker=CircuitBreakerSpec(name="gateway", failure_threshold=2))
    async def guarded_call() -> str:
        return await flaky_dependency()

    @scheduler.task(retries=20, retry_backoff="fixed", retry_initial_delay=0.01, poison_threshold=3)
    async def parse_bad_payload(payload: str = "bad") -> str:
        raise ValueError(f"cannot parse {payload!r}")

    @scheduler.task()
    async def reserve() -> str:
        return "reserved"

    @scheduler.task()
    async def charge(prev: str) -> str:
        return "charged"

    @scheduler.task()
    async def ship(prev: str) -> str:
        raise RuntimeError("carrier unavailable")

    @scheduler.task()
    async def refund() -> str:
        return "refunded"

    @scheduler.task()
    async def release() -> str:
        return "released"

    @scheduler.task()
    async def approve(id: int) -> int:
        return id

    @scheduler.task()
    async def finish(prev: int) -> str:
        return f"onboarded customer {prev}"

    @scheduler.task()
    async def price(item: int) -> int:
        return item * 10

    scheduler.register(welcome)

    await scheduler.start()

    # -- 1. application events ----------------------------------------- #
    await section("1. Application events (durable log + handlers)")
    await scheduler.emit_event("customer.created", {"customer_id": 42})
    print("handler saw:", events_seen)
    print("event log size:", (await scheduler.event_engine.list_events()).total)

    # -- 2. circuit breaker --------------------------------------------- #
    await section("2. Circuit breaker (opens after 2 failures)")
    for _ in range(3):
        handle = await scheduler.enqueue(guarded_call)
        await handle.wait(timeout=10)
    print("breaker state:", scheduler.circuit_breakers.snapshot()["gateway"]["state"])

    # -- 3. poison detection -------------------------------------------- #
    await section("3. Poison message (stops at 3 identical failures)")
    handle = await scheduler.enqueue(parse_bad_payload)
    await handle.wait(timeout=20)
    letters = await scheduler.list_dead_letters(limit=5)
    poison = [letter for letter in letters.items if letter.classification == "poison"]
    print("dead letters:", [(letter.task_name.split(".")[-1], letter.classification) for letter in poison])

    # -- 4. saga --------------------------------------------------------- #
    await section("4. Saga workflow (reverse-order compensation)")
    saga = Workflow(
        name="order_saga",
        version=1,
        steps=[
            Step(task=reserve, name="reserve", compensation=release),
            Step(task=charge, name="charge", compensation=refund),
            Step(task=ship, name="ship"),
        ],
    )
    handle = await scheduler.run_workflow(saga)
    state = await handle.wait(timeout=30, poll=0.1)
    print("saga status:", state["status"], "| compensated:", state["state"]["compensated"])

    # -- 5. suspension ---------------------------------------------------- #
    await section("5. Workflow suspension (wait_for_event)")
    onboarding = Workflow(
        name="onboarding",
        steps=[
            Step(task=approve, args=(7,)),
            Step(task=finish, wait_for_event="approval.received"),
        ],
    )
    handle = await scheduler.run_workflow(onboarding)
    state = await handle.wait(timeout=20, poll=0.1)
    print("while waiting:", state["status"])
    await scheduler.emit_event("approval.received", {"approver": "ops"})
    state = await handle.wait(timeout=20, poll=0.1)
    print("after event:", state["status"])

    # -- 6. map ----------------------------------------------------------- #
    await section("6. Map fan-out/fan-in")
    pricing = Workflow(steps=[Step(task=price, name="price", map_over=[1, 2, 3])])
    handle = await scheduler.run_workflow(pricing)
    state = await handle.wait(timeout=20, poll=0.1)
    print("map status:", state["status"])

    await scheduler.stop(grace=10.0)
    print("\nAll advanced features exercised.")


if __name__ == "__main__":
    asyncio.run(main())
