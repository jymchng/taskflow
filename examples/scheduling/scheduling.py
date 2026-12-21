"""Scheduling example: interval, cron, one-shot, pause/resume.

Run: python -m examples.scheduling.scheduling
"""

import asyncio
from datetime import UTC, datetime, timedelta

from taskflow import Scheduler, task


@task()
async def tick() -> int:
    return 1


@task()
async def nightly() -> str:
    return "nightly ran"


async def main() -> None:
    scheduler = Scheduler(
        # fast ticks so the example finishes quickly; default is 1s
        config={"tick_interval": 0.1, "misfire_grace_seconds": 1.0},
    )
    scheduler.register(tick)
    scheduler.register(nightly)
    await scheduler.start()

    # 1) recurring interval, capped at 3 runs
    every = await scheduler.schedule_interval(tick, every=0.2, max_runs=3)
    print("interval schedule:", every.id, "next:", every.next_run_at)

    # 2) cron in a named timezone (stored; first fire is tomorrow 06:00 UTC)
    cron = await scheduler.schedule_cron(nightly, cron="0 6 * * *", timezone="UTC")
    print("cron schedule:", cron.id, "next:", cron.next_run_at)

    # 3) one-shot 0.5s from now
    run_at = datetime.now(tz=UTC) + timedelta(seconds=0.5)
    handle = await scheduler.schedule_once(tick, run_at=run_at)
    print("once result:", await handle.result(timeout=10))

    # 4) management API
    await every.pause()
    await every.resume()
    await cron.delete()

    # wait for the capped interval schedule to complete
    while True:
        record = await scheduler.get_schedule_record(every.id)
        if record is not None and record.run_count >= 3:
            print("interval completed after", record.run_count, "runs")
            break
        await asyncio.sleep(0.1)

    await scheduler.stop()


if __name__ == "__main__":
    asyncio.run(main())
