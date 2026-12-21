"""Basic example: define a task, run it, get the result.

Run: python -m examples.basic.basic
"""

import asyncio

from taskflow import Scheduler, task


@task()
async def send_email(user_id: int, template: str = "welcome") -> dict:
    """A tiny stand-in for real work."""
    await asyncio.sleep(0.05)
    return {"user_id": user_id, "template": template, "sent": True}


@task(retries=2, retry_backoff="fixed", retry_initial_delay=0.1, retry_jitter=False)
async def flaky_api() -> str:
    """Fails once, then succeeds — demonstrates retries."""
    state: dict = getattr(flaky_api, "_state", {"calls": 0})
    state["calls"] += 1
    setattr(flaky_api, "_state", state)
    if state["calls"] < 2:
        raise RuntimeError("transient network error")
    return "recovered"


async def main() -> None:
    scheduler = Scheduler()
    scheduler.register(send_email)
    scheduler.register(flaky_api)
    await scheduler.start()

    handle = await scheduler.enqueue(send_email, user_id=123)
    print("task id:", handle.id)
    print("result:", await handle.result(timeout=10))

    retry_handle = await scheduler.enqueue(flaky_api)
    print("retry result:", await retry_handle.result(timeout=10))

    await scheduler.stop()


if __name__ == "__main__":
    asyncio.run(main())
