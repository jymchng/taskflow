"""User values keep their types through a stored workflow (#306)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, ClassVar
from uuid import UUID

import pytest
from tests.contract.services import require_postgres, require_redis, reset_postgres
from tests.fixtures.helpers import Sandbox, fast_config

from taskflow import Scheduler, Step, Workflow
from taskflow._utils import new_id
from taskflow.backends.sqlite import (
    SQLiteCoordination,
    SQLitePersistence,
    SQLiteQueue,
    SQLiteResultStore,
)
from taskflow.persistence.workflow_documents import (
    dump_workflow_document,
    load_workflow_document,
)
from taskflow.secrets import SecretRef

pytestmark = pytest.mark.integration


class Color(Enum):
    RED = "red"


@dataclass
class Point:
    x: int
    at: datetime


@dataclass
class Amount:
    value: int
    limit: ClassVar[int] = 100

    def __post_init__(self) -> None:
        if self.value > self.limit:
            raise ValueError(f"{self.value} is over the limit")


WHEN = datetime(2027, 3, 14, 9, 30, tzinfo=UTC)
VALUES: dict[str, Any] = {
    "datetime": WHEN,
    "naive": datetime(2027, 1, 1),
    "date": date(2027, 1, 1),
    "bytes": b"\x00\xff",
    "tuple": (1, (2.0, "x")),
    "set": {1, 2},
    "decimal": Decimal("1.10"),
    "uuid": UUID(int=7),
    "infinity": float("inf"),
    "enum": Color.RED,
    "dataclass": Point(1, WHEN),
    "nested": {"list": [WHEN, {"deep": (b"x",)}], "plain": [1, 1.5, 1e16, None, "é"]},
}
# The PostgreSQL event log, unlike the workflow, cannot store infinity.
PAYLOAD = {name: value for name, value in VALUES.items() if name != "infinity"}


def same(left: Any, right: Any) -> bool:
    """Equal including the types of nested values."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(same(left[k], right[k]) for k in left)
    if isinstance(left, list | tuple):
        return len(left) == len(right) and all(map(same, left, right))
    return bool(left == right)


async def _stores(backend: str, tmp_path: Any) -> dict[str, Any]:
    if backend == "memory":
        return {}
    classes: tuple[Any, ...]
    options: dict[str, Any] = {}
    if backend == "sqlite":
        target = tmp_path / "types.sqlite3"
        classes = (SQLiteQueue, SQLitePersistence, SQLiteResultStore, SQLiteCoordination)
    elif backend == "redis":
        from taskflow.backends import redis

        target, options = require_redis(), {"prefix": new_id("types")}
        classes = (
            redis.RedisQueue,
            redis.RedisPersistence,
            redis.RedisResultStore,
            redis.RedisCoordination,
        )
    else:
        from taskflow.backends import postgres

        target, options = require_postgres(), {"pool_size": 2}
        await reset_postgres(target)
        classes = (
            postgres.PostgresQueue,
            postgres.PostgresPersistence,
            postgres.PostgresResultStore,
            postgres.PostgresCoordination,
        )
    names = ("queue", "persistence", "results", "coordination")
    return {name: cls(target, **options) for name, cls in zip(names, classes, strict=True)}


@pytest.fixture(
    params=[
        "memory",
        "sqlite",
        pytest.param("redis", marks=pytest.mark.redis),
        pytest.param("postgres", marks=pytest.mark.postgres),
    ]
)
async def scheduler(request: pytest.FixtureRequest, tmp_path: Any) -> AsyncIterator[Scheduler]:
    built = Scheduler(
        config=fast_config(builtin_worker=False), **await _stores(request.param, tmp_path)
    )
    async with Sandbox(scheduler=built) as sandbox:
        yield sandbox.scheduler


@pytest.fixture
def received(scheduler: Scheduler) -> dict[str, Any]:
    """What each task was called with, by task name; "fail" raises."""
    calls: dict[str, Any] = {}

    def register(name: str) -> None:
        async def body(*args: Any, **kwargs: Any) -> None:
            calls.setdefault(name, []).append((args, kwargs))
            if name == "fail":
                raise RuntimeError("no")

        scheduler.register(body, name=name)

    for name in ("entry", "args", "each", "approve", "after", "undo", "fail"):
        register(name)
    return calls


async def _until(handle: Any, *statuses: str) -> dict[str, Any]:
    async with asyncio.timeout(60):
        while (state := await handle.status())["status"] not in statuses:
            await asyncio.sleep(0.02)
    return state


# -- a full run ----------------------------------------------------------------------
async def test_tasks_receive_the_values_they_were_given(scheduler, received) -> None:
    values = list(VALUES.values())
    workflow = Workflow(
        steps=[
            Step(task="entry"),
            Step(task="args", args=tuple(values), kwargs={"value": VALUES["nested"]}),
            Step(task="each", map_over=values),
            Step(task="approve", wait_for_event="ok"),
            Step(name="gate", wait_for_event="payload"),
            Step(task="after"),
        ]
    )
    handle = await scheduler.run_workflow(workflow, first=VALUES["tuple"], second=VALUES["bytes"])
    await _until(handle, "suspended")
    await scheduler.emit_event("payload", PAYLOAD)  # kept for the second wait
    await scheduler.emit_event("ok", PAYLOAD)
    await _until(handle, "completed")

    assert same(received["entry"], [((VALUES["tuple"], VALUES["bytes"]), {})])
    assert same(received["args"], [(tuple(values), {"value": VALUES["nested"]})])
    items = [args[0] for args, _ in received["each"]]
    assert all(any(same(value, item) for item in items) for value in values)
    assert len(items) == len(values)
    assert same(received["approve"], [((PAYLOAD,), {})])
    assert same(received["after"], [((PAYLOAD,), {})])


async def test_compensation_receives_typed_arguments(scheduler, received) -> None:
    kwargs = {"at": WHEN, "pair": (1, 2)}
    handle = await scheduler.run_workflow(
        Workflow(
            steps=[
                Step(task="entry", compensation="undo", compensation_kwargs=kwargs),
                Step(task="fail"),
            ]
        )
    )
    await _until(handle, "failed")
    assert same(received["undo"], [((), kwargs)])


async def test_secret_references_survive(scheduler, received) -> None:
    secret = SecretRef("env:TOKEN")
    handle = await scheduler.run_workflow(Workflow(steps=[Step(task="args", args=(secret,))]))
    document = await _until(handle, "completed")
    [stored] = document["definition"]["steps"][0]["args"]
    assert isinstance(stored, SecretRef) and stored.reference == secret.reference


# -- the stored form --------------------------------------------------------------------
def _older_version_load(stored: str) -> dict[str, Any]:
    return dict(json.loads(stored))


def _older_version_save(document: dict[str, Any]) -> str:
    return json.dumps(document, default=str)


def _document(**values: Any) -> dict[str, Any]:
    return {
        "id": "wf_1",
        "definition": {"steps": [{"name": "a", "args": [values]}], "inputs": [1]},
        "state": {"steps": {"a": {"status": "running"}}},
        "status": "running",
        "revision": 3,
    }


def test_plain_documents_are_stored_as_before() -> None:
    document = _document(text="x", number=1, items=[1.5, None], tagged={"__tf": "x", "v": 1})
    assert dump_workflow_document(document) == _older_version_save(document)


def test_values_that_look_like_a_type_tag_are_left_alone() -> None:
    document = _document(at=WHEN, tagged={"__tf": "tuple", "v": [1]}, bad={"__tf": "x"})
    assert same(load_workflow_document(dump_workflow_document(document)), document)


def test_float_subclasses_stay_numbers() -> None:
    class Ratio(float): ...  # like numpy.float64

    loaded = load_workflow_document(dump_workflow_document(_document(ratio=Ratio(1.5))))
    assert same(loaded, _document(ratio=1.5))
    [values] = json.loads(dump_workflow_document(_document(ratio=Ratio(1.5))))["definition"][
        "steps"
    ][0]["args"]
    assert values == {"ratio": 1.5}


def test_older_versions_read_the_plain_values_they_know() -> None:
    document = _document(**{k: v for k, v in VALUES.items() if k not in ("set", "infinity")})
    seen = _older_version_load(dump_workflow_document(document))
    seen.pop("typed")
    assert seen == _older_version_load(_older_version_save(document))


def test_types_survive_a_save_by_an_older_version() -> None:
    document = _document(at=WHEN, pair=(1, 2))
    seen = _older_version_load(dump_workflow_document(document))
    seen["state"]["steps"]["a"]["status"] = "succeeded"
    loaded = load_workflow_document(_older_version_save(seen))
    document["state"]["steps"]["a"]["status"] = "succeeded"
    assert same(loaded, document)


def test_a_value_changed_by_an_older_version_wins() -> None:
    seen = _older_version_load(dump_workflow_document(_document(at=WHEN, pair=(1, 2))))
    seen["definition"]["steps"][0]["args"][0]["at"] = "tomorrow"
    seen["definition"]["steps"][0]["args"][0].pop("pair")
    loaded = load_workflow_document(_older_version_save(seen))
    assert same(loaded, _document(at="tomorrow"))


def test_documents_of_earlier_versions_load() -> None:
    document = _document(at=WHEN, pair=(1, 2))
    loaded = load_workflow_document(_older_version_save(document))
    assert same(loaded, _document(at="2027-03-14 09:30:00+00:00", pair=[1, 2]))


def test_unknown_class_stays_plain_and_is_not_lost(monkeypatch) -> None:
    stored = dump_workflow_document(_document(color=Color.RED, at=WHEN))
    with monkeypatch.context() as elsewhere:
        elsewhere.delattr(f"{__name__}.Color")  # this process does not have the class
        loaded = load_workflow_document(stored)
        [values] = loaded["definition"]["steps"][0]["args"]
        assert values == {"color": "Color.RED", "at": WHEN}
        saved = dump_workflow_document(loaded)
    assert same(load_workflow_document(saved), _document(color=Color.RED, at=WHEN))


def test_value_its_class_no_longer_accepts_stays_plain_and_is_not_lost(monkeypatch, caplog) -> None:
    stored = dump_workflow_document(_document(amount=Amount(50)))
    with monkeypatch.context() as stricter:
        stricter.setattr(Amount, "limit", 10)
        loaded = load_workflow_document(stored)
        assert loaded["definition"]["steps"][0]["args"] == [{"amount": "Amount(value=50)"}]
        assert "stays plain: ValueError" in caplog.text
        assert "50" not in caplog.text  # the log never shows stored values
        saved = dump_workflow_document(loaded)
    assert same(load_workflow_document(saved), _document(amount=Amount(50)))


async def test_unreadable_value_does_not_affect_other_workflows(scheduler, monkeypatch) -> None:
    unreadable = await scheduler.run_workflow(
        Workflow(
            name="unreadable",
            steps=[
                Step(wait_for_event="other", name="wait"),
                Step("later", name="later", args=(Amount(50),)),
            ],
        )
    )
    waiting = await scheduler.run_workflow(
        Workflow(name="waiting", steps=[Step(wait_for_event="go", name="wait")])
    )
    monkeypatch.setattr(Amount, "limit", 10)
    await scheduler.emit_event("go", {})
    assert (await waiting.status())["status"] == "completed"
    assert (await scheduler.list_workflows()).total == 2
    await scheduler._workflows.recover()
    assert (await unreadable.status())["status"] == "suspended"


def test_values_without_a_typed_form_are_stored_as_text() -> None:
    class Custom:
        def __str__(self) -> str:
            return "custom"

    loaded = load_workflow_document(dump_workflow_document(_document(x=Custom(), n={1: "a"})))
    assert same(loaded, _document(x="custom", n={"1": "a"}))
