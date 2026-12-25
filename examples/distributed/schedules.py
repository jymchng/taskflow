"""Create the example's schedule once, before the scheduler process starts.

    python -m examples.distributed.schedules /data/taskflow.sqlite3

A database keeps its schedules across restarts, while a ``@schedule()``
decorator adds another copy on every scheduler start. With a persistent store,
create schedules from a step like this one, which checks first. Run one copy
of it at a time: the check and the creation are separate steps.
"""

import asyncio
import sys
from pathlib import Path

from taskflow import Scheduler
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)

TASK_NAME = "reports.generate"


async def ensure_schedules(path: str | Path) -> bool:
    """Schedule the demo report every 10 seconds; False if it already is."""
    scheduler = Scheduler(
        config={"engine_enabled": False, "builtin_worker": False},
        queue=SQLiteQueue(path),
        persistence=SQLitePersistence(path),
        results=SQLiteResultStore(path),
        coordination=SQLiteCoordination(path),
    )
    scheduler.register_module("examples.distributed.tasks")
    await scheduler.start()
    try:
        existing = await scheduler.list_schedules(limit=500)
        if any(record.task_name == TASK_NAME for record in existing.items):
            return False
        await scheduler.schedule_interval(TASK_NAME, every=10, kwargs={"report_id": 42})
        return True
    finally:
        await scheduler.stop()


if __name__ == "__main__":
    created = asyncio.run(ensure_schedules(sys.argv[1]))
    print(f"{TASK_NAME}: {'schedule created' if created else 'already scheduled'}")
