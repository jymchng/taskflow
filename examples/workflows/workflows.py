"""Workflow example: order pipeline with sequential and parallel steps.

Run: python -m examples.workflows.workflows
"""

import asyncio

from taskflow import Scheduler, task
from taskflow.workflow import ParallelGroup, Workflow


@task(name="ex.create_order")
async def create_order(order_id: int) -> dict:
    return {"order_id": order_id, "status": "created"}


@task(name="ex.charge_payment")
async def charge_payment(order: dict) -> dict:
    return {**order, "charged": True}


@task(name="ex.audit")
async def audit(order: dict) -> str:
    return f"audited order {order['order_id']}"


@task(name="ex.send_confirmation")
async def send_confirmation(parents: list) -> str:
    order = next(p for p in parents if "order_id" in p)
    return f"confirmation sent for {order['order_id']}"


async def main() -> None:
    scheduler = Scheduler(config={"tick_interval": 0.05})
    for fn in (create_order, charge_payment, audit, send_confirmation):
        scheduler.register(fn)
    await scheduler.start()

    workflow = Workflow(
        name="order-pipeline",
        steps=[
            create_order,                       # receives workflow inputs
            ParallelGroup([charge_payment, audit]),  # fan-out
            send_confirmation,                  # joins after the whole group
        ],
    )
    handle = await scheduler.run_workflow(workflow, order_id=42)
    final = await handle.wait(timeout=30)
    print("workflow status:", final["status"])
    for name, info in (await handle.steps()).items():
        print(f"  {name}: {info['status']}")

    await scheduler.stop()


if __name__ == "__main__":
    asyncio.run(main())
