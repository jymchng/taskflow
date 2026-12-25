"""Integration: application event engine (PRD 7 / EVT-001..006)."""

from __future__ import annotations

import asyncio

import pytest

from taskflow.app_events import ApplicationEvent, event_handler
from taskflow.exceptions import ConfigurationError


@pytest.mark.integration
async def test_event_persisted_and_handlers_routed(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    received: list[ApplicationEvent] = []

    @event_handler("customer.created")
    async def welcome(event: ApplicationEvent) -> None:
        received.append(event)

    scheduler.event_engine.register(welcome)
    await scheduler.start()  # ensure engine cache initialized

    event = await scheduler.emit_event("customer.created", {"customer_id": 42})
    await asyncio.sleep(0.05)
    assert len(received) == 1
    assert received[0].payload == {"customer_id": 42}
    assert received[0].event_id == event.event_id
    # The event log persisted the event.
    page = await scheduler.event_engine.list_events(event_type="customer.created")
    assert page.total == 1


@pytest.mark.integration
async def test_wildcard_routing(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    hits: list[str] = []

    @event_handler("order.*")
    async def any_order(event: ApplicationEvent) -> None:
        hits.append(event.event_type)

    scheduler.event_engine.register(any_order)
    await scheduler.emit_event("order.placed", {})
    await scheduler.emit_event("order.paid", {})
    await scheduler.emit_event("customer.created", {})
    await asyncio.sleep(0.05)
    assert sorted(hits) == ["order.paid", "order.placed"]


@pytest.mark.integration
async def test_dedup_prevents_double_processing(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    calls = {"n": 0}

    @event_handler("inventory.reserved", dedup=True, name="stock-check")
    async def once(event: ApplicationEvent) -> None:
        calls["n"] += 1

    scheduler.event_engine.register(once)
    event = await scheduler.emit_event("inventory.reserved", {"sku": "X"})
    # Replay of the SAME event id through the same consumer is deduplicated.
    await scheduler.event_engine.emit(event)
    await asyncio.sleep(0.05)
    assert calls["n"] == 1


@pytest.mark.integration
async def test_failing_handler_dead_letters_event(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @event_handler("payment.failed", retries=1, name="alerter")
    async def broken(event: ApplicationEvent) -> None:
        raise RuntimeError("webhook down")

    scheduler.event_engine.register(broken)
    await scheduler.emit_event("payment.failed", {"order": 9})
    await asyncio.sleep(0.2)
    page = await scheduler.event_engine.list_events(dead_letter=True)
    assert page.total == 1
    record = page.items[0]
    assert record.event_type == "payment.failed"
    assert "webhook down" in (record.delivery_error or "")


@pytest.mark.integration
async def test_replay_dry_run_and_dispatch(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler
    seen: list[ApplicationEvent] = []

    @event_handler("order.placed")
    async def handle(event: ApplicationEvent) -> None:
        seen.append(event)

    scheduler.event_engine.register(handle)
    await scheduler.emit_event("order.placed", {"id": 1})
    await scheduler.emit_event("order.placed", {"id": 2})
    seen.clear()

    dry = await scheduler.event_engine.replay(event_type="order.placed", dry_run=True)
    assert dry["dry_run"] is True
    assert dry["matched"] == 2
    assert len(seen) == 0  # nothing dispatched

    result = await scheduler.event_engine.replay(event_type="order.placed")
    assert result["delivered"] == 2
    await asyncio.sleep(0.05)
    assert len(seen) == 2
    # Replay is audited (EVT-004).
    audit = await scheduler.list_audit(limit=50)
    assert any(record.action == "events.replay" for record in audit.items)


@pytest.mark.integration
async def test_emit_event_resumes_suspended_workflow(memory_sandbox) -> None:
    """WF-006: suspended workflows resume when their event arrives."""
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def start_onboarding(customer_id: int) -> int:
        return customer_id

    @scheduler.task()
    async def finish_onboarding(customer_id: int) -> str:
        return f"onboarded-{customer_id}"

    from taskflow import Step, Workflow

    workflow = Workflow(
        name="onboarding",
        version=1,
        steps=[
            Step(task=start_onboarding, args=(7,)),
            Step(task=finish_onboarding, wait_for_event="approval.received"),
        ],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=10, poll=0.05)
    assert state["status"] == "suspended"
    waiting = state["state"]["waiting_on"]
    assert waiting["event_type"] == "approval.received"

    # Emitting the awaited event resumes the workflow; the wait step yields
    # the event payload to downstream chaining.
    await scheduler.emit_event("approval.received", {"approver": "alice"})
    state = await handle.wait(timeout=10, poll=0.05)
    assert state["status"] == "completed"
    steps = state["state"]["steps"]
    assert steps["finish_onboarding"]["status"] == "succeeded"


@pytest.mark.integration
async def test_manual_resume_of_suspended_workflow(memory_sandbox) -> None:
    scheduler = memory_sandbox.scheduler

    @scheduler.task()
    async def noop() -> str:
        return "ok"

    from taskflow import Step, Workflow

    workflow = Workflow(
        steps=[Step(task=noop), Step(task=noop, wait_for_event="signal.x")],
    )
    handle = await scheduler.run_workflow(workflow)
    state = await handle.wait(timeout=10, poll=0.05)
    assert state["status"] == "suspended"
    assert await scheduler.resume_workflow(handle.id) is True
    state = await handle.wait(timeout=10, poll=0.05)
    assert state["status"] == "completed"


@pytest.mark.integration
async def test_unnamed_dedup_handlers_of_one_event_type_are_rejected(memory_sandbox) -> None:
    """They would share one consumer identity, so only the first would ever run."""
    engine = memory_sandbox.scheduler.event_engine
    calls: list[str] = []

    @event_handler("order.paid", dedup=True)
    async def send_receipt(event: ApplicationEvent) -> None:
        calls.append("receipt")

    @event_handler("order.shipped")
    @event_handler("order.paid", dedup=True)
    async def update_ledger(event: ApplicationEvent) -> None:
        calls.append("ledger")

    engine.register(send_receipt)
    with pytest.raises(ConfigurationError, match=r"send_receipt.*update_ledger.*name=") as error:
        engine.register(update_ledger)
    assert error.value.context["consumer"] == "order.paid"
    # Nothing of the rejected handler was registered.
    assert [item["name"] for item in engine.registered_handlers()] == ["send_receipt"]


@pytest.mark.integration
async def test_named_dedup_handlers_of_one_event_type_all_run_once(memory_sandbox) -> None:
    engine = memory_sandbox.scheduler.event_engine
    calls: list[str] = []

    @event_handler("order.paid", dedup=True)
    async def unnamed(event: ApplicationEvent) -> None:
        calls.append("unnamed")

    @event_handler("order.paid", dedup=True, name="ledger")
    async def ledger(event: ApplicationEvent) -> None:
        calls.append("ledger")

    @event_handler("order.paid")
    async def no_dedup(event: ApplicationEvent) -> None:
        calls.append("no_dedup")

    for handler in (unnamed, ledger, no_dedup):
        engine.register(handler)
    engine.register(unnamed)  # the same handler again is harmless
    event = await engine.emit(ApplicationEvent("order.paid"))
    await engine.emit(event)
    assert sorted(calls) == ["ledger", "no_dedup", "no_dedup", "unnamed"]


@pytest.mark.integration
async def test_unnamed_dedup_identity_is_unchanged(memory_sandbox) -> None:
    """Events consumed before an upgrade must not be processed again after it."""
    scheduler = memory_sandbox.scheduler
    calls: list[str] = []

    @event_handler("order.paid", dedup=True)
    async def handler(event: ApplicationEvent) -> None:
        calls.append(event.event_id)

    scheduler.event_engine.register(handler)
    event = ApplicationEvent("order.paid")
    await scheduler.persistence.mark_event_consumed("order.paid", event.event_id)
    await scheduler.event_engine.emit(event)
    assert calls == []
