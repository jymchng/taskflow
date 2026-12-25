"""Typed task arguments on Redis next to instances and records of older versions.

Older versions know only the plain ``args``/``kwargs`` hash fields: they read
those, and a save by them rewrites those without touching any other field.
"""

import json
from datetime import UTC, datetime

import pytest
from tests.contract.services import fake_redis_client
from tests.fixtures.typed_args import TYPED_VALUES, describe

from taskflow.backends.redis import RedisPersistence
from taskflow.core.invocation import TaskInvocation
from taskflow.core.states import TaskState
from taskflow.persistence.models import ScheduleRecord

WHEN = datetime(2026, 1, 2, tzinfo=UTC)


class Records:
    """Save and load invocations or schedules, also the way older versions do."""

    def __init__(self, kind: str) -> None:
        self.client = fake_redis_client()
        self.persistence = RedisPersistence(client=self.client)
        self.kind = kind
        self.key = "taskflow:inv:r" if kind == "invocation" else "taskflow:sch:r"

    async def save(self, *args, **kwargs) -> None:
        if self.kind == "invocation":
            await self.persistence.save_invocation(
                TaskInvocation(
                    id="r", task_name="t", args=args, kwargs=kwargs, queue="q",
                    status=TaskState.QUEUED, created_at=WHEN,
                )
            )
        else:
            await self.persistence.save_schedule(
                ScheduleRecord(
                    id="r", task_name="t", args=args, kwargs=kwargs,
                    trigger={"type": "interval", "every": 10},
                )
            )

    async def load(self):
        if self.kind == "invocation":
            record = await self.persistence.get_invocation("r")
        else:
            record = await self.persistence.get_schedule("r")
        return record.args, record.kwargs

    async def old_load(self):
        args, kwargs = await self.client.hmget(self.key, "args", "kwargs")
        return json.loads(args), json.loads(kwargs)

    async def old_save(self, args, kwargs) -> None:
        await self.client.hset(
            self.key,
            mapping={
                "args": json.dumps(list(args), default=str),
                "kwargs": json.dumps(kwargs, default=str),
            },
        )


@pytest.fixture(params=["invocation", "schedule"])
def records(request):
    return Records(request.param)


async def test_old_instance_reads_what_it_always_read(records):
    await records.save(*TYPED_VALUES.values(), **TYPED_VALUES)
    args, kwargs = await records.old_load()
    assert repr(args) == repr(json.loads(json.dumps(list(TYPED_VALUES.values()), default=str)))
    assert repr(kwargs) == repr(json.loads(json.dumps(TYPED_VALUES, default=str)))


async def test_types_survive_an_old_instance_saving_unchanged_arguments(records):
    await records.save(*TYPED_VALUES.values(), **TYPED_VALUES)
    await records.old_save(*await records.old_load())
    args, kwargs = await records.load()
    assert describe(args) == describe(tuple(TYPED_VALUES.values()))
    assert describe(kwargs) == describe(TYPED_VALUES)


async def test_arguments_changed_by_an_old_instance_win(records):
    await records.save(WHEN, when=WHEN, n=1)
    args, kwargs = await records.old_load()
    await records.old_save(args, {**kwargs, "n": 2})
    # Only the changed field falls back to what the old instance stored.
    assert await records.load() == ((WHEN,), {"when": str(WHEN), "n": 2})


async def test_records_of_older_versions_load(records):
    await records.save()
    await records.client.hdel(records.key, "args_typed", "kwargs_typed")
    await records.old_save([1, (2, 3)], {"when": WHEN})
    assert await records.load() == ((1, [2, 3]), {"when": str(WHEN)})


async def test_plain_arguments_need_no_typed_copy(records):
    await records.save(WHEN, when=WHEN)
    await records.save(1, "a", x=[1, {"y": None}])
    assert await records.client.hmget(records.key, "args_typed", "kwargs_typed") == ["null", "null"]
    assert await records.load() == ((1, "a"), {"x": [1, {"y": None}]})


@pytest.mark.parametrize("value", [{"__tf": 1}, {"__tf": "tuple", "v": [1]}])
async def test_user_data_that_looks_like_a_type_tag_is_left_alone(records, value):
    await records.save(value, x=value)
    assert await records.load() == ((value,), {"x": value})


async def test_values_without_a_typed_form_are_still_stored_as_before(records):
    class Custom:
        def __str__(self) -> str:
            return "custom"

    await records.save(Custom(), x={1: WHEN})
    assert await records.load() == (("custom",), {"x": {"1": str(WHEN)}})
