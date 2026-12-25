"""Sensitive task arguments stay hidden however they were passed and wherever they are shown."""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
from collections.abc import Callable
from typing import Any

import pytest

from taskflow import task
from taskflow.admin import AdminAPI
from taskflow.authz import DefaultAuthorizer, Principal, Role
from taskflow.cli.main import main as cli
from taskflow.core.context import TaskContext
from taskflow.core.unreadable import UnreadableValue
from taskflow.scheduler.scheduler import Scheduler
from taskflow.secrets import SecretRef
from taskflow.workflow.workflow import Step, Workflow

VIEWER = Principal("viewer", roles=(Role.VIEWER,))
OPERATOR = Principal("operator", roles=(Role.OPERATOR,))


async def by_name(user: str, password: str = "", note: str = "") -> None: ...
async def declared(user: str, card: str) -> None: ...
async def context_first(context: TaskContext, user: str, password: str) -> None: ...
async def typed_context(ctx: TaskContext, user: str, password: str) -> None: ...
async def many(user: str, *tokens: str) -> None: ...
async def plain_many(user: str, *rest: str) -> None: ...
async def keyword_only(user: str, *, card: str = "") -> None: ...


def wrapped(*args: Any, **kwargs: Any) -> None:
    """A decorator without functools.wraps hides the parameter names."""


@pytest.fixture
def scheduler(memory_sandbox: Any) -> Scheduler:
    return memory_sandbox.scheduler


async def _inspect(scheduler: Scheduler, func: Callable[..., Any], *args: Any, **options: Any) -> list[str]:
    definition = scheduler.register(task(name="work", **options)(func))
    handle = await scheduler.enqueue(definition, *args, delay=3600)
    info = await AdminAPI(scheduler, authorizer=DefaultAuthorizer()).inspect_task(VIEWER, handle.id)
    return info["args"]


@pytest.mark.parametrize(
    ("func", "sensitive", "args", "shown"),
    [
        (by_name, (), ("bob", "hunter2", "x"), ["'bob'", "***", "'x'"]),
        (by_name, (), ("bob", None), ["'bob'", "None"]),
        (declared, ("card",), ("bob", "hunter2"), ["'bob'", "***"]),
        (declared, ("CARD",), ("bob", 4111), ["'bob'", "***"]),
        (declared, (), ("bob", "4111"), ["'bob'", "'4111'"]),
        (declared, (), ({"password": "hunter2"}, 1), ["{'password': '***'}", "1"]),
        (context_first, (), ("bob", "hunter2"), ["'bob'", "***"]),
        (typed_context, (), ("bob", "hunter2"), ["'bob'", "***"]),
        (many, (), ("bob", "hunter2", "hunter3"), ["'bob'", "***", "***"]),
        (plain_many, ("rest",), ("bob", "hunter2"), ["'bob'", "***"]),
        (plain_many, (), ("bob", "x"), ["'bob'", "'x'"]),
        (keyword_only, ("card",), ("bob", "surplus"), ["'bob'", "***"]),
        (wrapped, ("password",), ("bob", "hunter2"), ["***", "***"]),
        (declared, (), (SecretRef("env:hunter2"), "x"), ["***", "'x'"]),
    ],
)
async def test_positional_arguments_follow_the_rule_for_keywords(
    scheduler: Scheduler, func: Any, sensitive: tuple[str, ...], args: tuple[Any, ...], shown: list[str]
) -> None:
    result = await _inspect(scheduler, func, *args, sensitive_args=sensitive)
    assert result == shown
    assert "hunter" not in str(result)


@pytest.fixture
async def stored(scheduler: Scheduler) -> dict[str, str]:
    """A delayed run, a schedule and a dead letter of a task with a secret."""

    @task(name="login", retries=0, sensitive_args=("card",))
    async def login(user: str, password: str, card: str = "") -> None:
        raise RuntimeError("no")

    definition = scheduler.register(login)
    waiting = await scheduler.enqueue(definition, "bob", "hunter2", card="hunter3", delay=3600)
    await scheduler.schedule_interval(
        definition, every=3600, args=("bob", "hunter2"), kwargs={"card": "hunter3"}
    )
    failed = await scheduler.enqueue(definition, "bob", "hunter2", card="hunter3")
    with pytest.raises(Exception):  # noqa: B017 - any failure ends the run
        await failed.result(timeout=30)
    [letter] = (await scheduler.list_dead_letters()).items
    return {"task": waiting.id, "letter": letter.id}


@pytest.mark.parametrize("registered", [True, False])
async def test_every_listing_hides_them(
    scheduler: Scheduler, stored: dict[str, str], registered: bool
) -> None:
    if not registered:
        del scheduler.registry._tasks["login"]
    admin = AdminAPI(scheduler, authorizer=DefaultAuthorizer())
    user = "bob" if registered else "***"

    info = await admin.inspect_task(VIEWER, stored["task"])
    assert info["args"] == ["'bob'" if registered else "***", "***"]
    assert info["kwargs"] == {"card": "***"}
    for page in (await admin.list_tasks(VIEWER), await admin.list_schedules(VIEWER)):
        assert page.items
        for record in page.items:
            assert record.args == (user, "***")
            assert record.kwargs == {"card": "***"}
    [letter] = (await admin.list_dead_letters(OPERATOR)).items
    assert json.loads(letter.args_json) == [user, "***"]
    assert json.loads(letter.kwargs_json) == {"card": "***"}
    [exported] = await scheduler.export_dead_letters()
    assert exported["args"] == [user, "***"]
    assert exported["kwargs"] == {"card": "***"}

    # The stored arguments, which a run or a retry uses, are untouched.
    invocation = await scheduler.get_task(stored["task"])
    assert tuple(invocation.args) == ("bob", "hunter2")
    assert invocation.kwargs == {"card": "hunter3"}
    [raw] = (await scheduler.list_dead_letters()).items
    assert json.loads(raw.args_json) == ["bob", "hunter2"]


async def test_a_hidden_unreadable_argument_keeps_its_reason_but_not_its_data(
    scheduler: Scheduler, stored: dict[str, str]
) -> None:
    invocation = await scheduler.get_task(stored["task"])
    broken = UnreadableValue({"__tf": "enum", "cls": "gone.X", "v": "hunter2"}, "cannot import 'gone.X'")
    await scheduler.persistence.save_invocation(invocation.copy_with(args=("bob", broken)))
    page = await AdminAPI(scheduler, authorizer=DefaultAuthorizer()).list_tasks(VIEWER)
    [record] = [item for item in page.items if item.id == stored["task"]]
    assert record.arguments_error == "cannot import 'gone.X'"
    assert record.args[1].raw == {}


TASKS = """
from taskflow import task

@task(name="login", retries=0, sensitive_args=("card",))
async def login(user, password, card=""):
    raise RuntimeError("no")
"""


@pytest.mark.parametrize("command", ["inspect", "export"])
@pytest.mark.parametrize("app", [True, False])
def test_cli_dead_letters_hide_them(
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    command: str,
    app: bool,
) -> None:
    from taskflow._utils import utcnow
    from taskflow.backends.sqlite import SQLitePersistence
    from taskflow.persistence.models import DeadLetterRecord

    database = tmp_path / "tasks.sqlite3"

    async def store() -> None:
        persistence = SQLitePersistence(database)
        await persistence.connect()
        await persistence.save_dead_letter(
            DeadLetterRecord(
                id="dlq_1",
                invocation_id="inv_1",
                task_name="login",
                queue="default",
                error="RuntimeError: no",
                exc_type="RuntimeError",
                attempts=1,
                created_at=utcnow(),
                args_json='["bob", "hunter2"]',
                kwargs_json='{"card": "hunter3"}',
            )
        )
        await persistence.close()

    asyncio.run(store())
    (tmp_path / "login_tasks.py").write_text(TASKS)
    monkeypatch.syspath_prepend(str(tmp_path))
    config = tmp_path / "taskflow.toml"
    config.write_text(f'[scheduler]\nbackend = "sqlite"\nsqlite_path = "{database}"\n')
    argv = ["--config", str(config), "dead-letter", command, "--json"]
    argv += ["dlq_1"] if command == "inspect" else []
    argv += ["--app", "login_tasks"] if app else []

    assert cli(argv) == 0
    output = json.loads(capsys.readouterr().out)
    [letter] = output if command == "export" else [output]
    assert letter["args"] == ["bob" if app else "***", "***"]
    assert letter["kwargs"] == {"card": "***"}


WORKFLOW_TASKS = """
from taskflow import task

@task(name="login", sensitive_args=("card",))
async def login(user="", password="", card=""): ...

@task(name="undo", sensitive_args=("card",))
async def undo(user="", card=""): ...

@task(name="each")
async def each(item): ...
"""


@pytest.mark.parametrize("app", [True, False])
async def test_cli_workflow_inspect_hides_them(
    sqlite_sandbox: Any,
    tmp_path: Any,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    app: bool,
) -> None:
    module = tmp_path / "workflow_tasks.py"
    module.write_text(WORKFLOW_TASKS)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "workflow_tasks", raising=False)
    scheduler = sqlite_sandbox.scheduler
    scheduler.register_module(importlib.import_module("workflow_tasks"))
    workflow = Workflow(
        steps=[
            Step(
                task="login",
                args=("bob", "hunter2"),
                kwargs={"card": "hunter3"},
                compensation="undo",
                compensation_kwargs={"user": "bob", "card": "hunter4"},
            ),
            Step(task="each", map_over=["hunter5", "hunter6"]),
            Step(name="gate", wait_for_event="paid"),
            Step(task="each", name="last", wait_for_event="shipped"),
        ]
    )
    handle = await scheduler.run_workflow(workflow, secret="hunter7")
    async with asyncio.timeout(60):
        while (await handle.status())["status"] != "suspended":
            await asyncio.sleep(0.02)
        await scheduler.emit_event("paid", {"iban": "hunter8"})
        while (await handle.status())["state"]["steps"]["gate"]["status"] != "succeeded":
            await asyncio.sleep(0.02)
    stored = await scheduler.get_workflow(handle.id)
    assert all(f"hunter{n}" in json.dumps(stored) for n in range(2, 9))

    config = tmp_path / "taskflow.toml"
    config.write_text(
        f'[scheduler]\nbackend = "sqlite"\nsqlite_path = "{tmp_path / "taskflow.sqlite3"}"\n'
    )
    argv = ["--config", str(config), "workflow", "inspect", handle.id, "--json"]
    assert await asyncio.to_thread(cli, argv + (["--app", "workflow_tasks"] if app else [])) == 0
    output = capsys.readouterr().out
    assert "hunter" not in output

    shown = json.loads(output)
    user = "bob" if app else "***"
    first, each, gate, _ = shown["definition"]["steps"]
    assert first["args"] == [user, "***"]
    assert first["kwargs"] == {"card": "***"}
    assert first["compensation_kwargs"] == {"user": user, "card": "***"}
    assert each["map_over"] == ["***", "***"]
    assert shown["definition"]["inputs"] == ["***"]
    assert gate["wait_for_event"] == "paid"
    assert shown["id"] == handle.id
    assert shown["status"] == stored["status"]
    for name, info in stored["state"]["steps"].items():
        assert shown["state"]["steps"][name]["status"] == info["status"]
        assert shown["state"]["steps"][name]["invocation_id"] == info["invocation_id"]
    fanout = shown["state"]["steps"]["each"]["fanout"]
    assert [(member["status"], member["item"]) for member in fanout] == [("succeeded", "***")] * 2


def test_unknown_fields_of_a_workflow_document_are_hidden() -> None:
    from taskflow.workflow.runtime import shown_document

    step = {"name": "a", "task": "login", "args": [], "kwargs": {}, "new": "hunter2"}
    info = {
        "status": "failed",
        "error": "RuntimeError: no",
        "early_event": {"x": "hunter3"},
        "event_payload": "hunter4",
        "new": ["hunter5"],
    }
    document = {
        "id": "wf_1",
        "status": "failed",
        "definition": {"name": "w", "version": 1, "steps": [step]},
        "state": {"steps": {"a": info}, "failed_by": ["a"], "new": "hunter6"},
    }
    before = json.dumps(document)
    shown = shown_document(document, lambda name: None)
    assert "hunter" not in json.dumps(shown)
    assert shown["state"]["steps"]["a"]["error"] == "RuntimeError: no"
    assert shown["state"]["failed_by"] == ["a"]
    assert json.dumps(document) == before
