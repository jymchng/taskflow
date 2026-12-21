"""Task definitions for the distributed example."""

from taskflow import task


@task(name="reports.generate", queue="reports", retries=2, timeout=120)
async def generate_report(report_id: int) -> dict:
    return {"report_id": report_id, "rows": report_id * 10}


@task(name="payments.charge", queue="default")
async def charge_payment(order_id: int) -> dict:
    return {"order_id": order_id, "charged": True}
