"""Sensitive task arguments stay hidden however they were passed and wherever they are shown."""

from __future__ import annotations

import asyncio
import json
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
