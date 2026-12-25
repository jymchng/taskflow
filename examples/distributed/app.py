"""Distributed example: SQLite-backed scheduler + separate worker processes.

Terminal 1 (enqueue from the "application"):
    python -m examples.distributed.app

Terminal 2 (worker process):
    taskflow --config examples/distributed/taskflow.toml worker start \
        --app examples.distributed.tasks --queues default,reports
"""

import asyncio
from pathlib import Path

from taskflow import Scheduler
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)

DB_PATH = Path(__file__).parent / "distributed.sqlite3"


def build_scheduler(**config_overrides):
    """Same wiring the worker CLI uses (backend = sqlite)."""
    config = {"tick_interval": 0.1, "builtin_worker": False, **config_overrides}
    return Scheduler(
        config=config,
        queue=SQLiteQueue(DB_PATH),
        persistence=SQLitePersistence(DB_PATH),
        results=SQLiteResultStore(DB_PATH),
        coordination=SQLiteCoordination(DB_PATH),
    )


async def main() -> None:
    scheduler = build_scheduler()
    scheduler.register_module("examples.distributed.tasks")
    await scheduler.start()

    handle = await scheduler.enqueue("reports.generate", report_id=42)
    print("queued reports.generate ->", handle.id, "(a worker process will run it)")

    # an idempotent enqueue: running this script twice does not duplicate work
    payment = await scheduler.enqueue(
        "payments.charge", order_id=7, idempotency_key="charge-7"
    )
    print("idempotent payment ->", payment.id)

    for handle_id in (handle.id, payment.id):
        rebound = scheduler.task_handle(handle_id)
        try:
            print(handle_id, "->", await rebound.result(timeout=30))
        except TimeoutError:
            print(handle_id, "-> still pending; start the worker (see module docstring)")

    await scheduler.stop()


if __name__ == "__main__":
    asyncio.run(main())
