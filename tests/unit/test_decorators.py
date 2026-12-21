"""Decorator convention tests (PRD 4): parentheses are mandatory."""

import functools

import pytest

from taskflow import middleware, on_event, schedule, task, worker
from taskflow.core.task import CallableKind, TaskDefinition
from taskflow.events.events import TaskSucceeded


def test_bare_task_usage_is_prohibited():
    # Bare application passes the function as a positional argument; the
    # factory is keyword-only, so Python itself raises a TypeError.
    with pytest.raises(TypeError, match="positional"):
        @task  # type: ignore[misc] # intentionally testing the prohibited form
        async def bare(): ...


def test_bare_schedule_usage_prohibited():
    with pytest.raises(TypeError):
        @schedule  # type: ignore[misc] # bare usage: factory receives positional fn
        def noop(): ...


def test_middleware_decorator_sets_attributes():
    @middleware(priority=100, enabled=True)
    class LoggingMiddleware:
        async def before_execution(self, context, definition): ...

    assert LoggingMiddleware.priority == 100
    assert LoggingMiddleware.enabled is True


def test_task_with_empty_parentheses():
    @task()
    async def send_email(user_id: int) -> dict:
        return {"user_id": user_id}

    definition = send_email.__taskflow_definition__
    assert isinstance(definition, TaskDefinition)
    assert definition.is_async
    assert definition.retries == 0
    # identity and metadata preserved
    assert send_email.__name__ == "send_email"
    assert callable(send_email)


def test_task_with_keyword_configuration():
    @task(
        name="notifications.send_email",
        queue="notifications",
        retries=3,
        timeout=30,
        priority=5,
        tags=("email",),
    )
    async def send_email(user_id: int) -> dict:
        return {}

    definition: TaskDefinition = send_email.__taskflow_definition__
    assert definition.name == "notifications.send_email"
    assert definition.queue == "notifications"
    assert definition.retries == 3
    assert definition.timeout == 30
    assert definition.priority == 5
    assert definition.tags == ("email",)


def test_task_preserves_function_identity_and_metadata():
    def base_impl():
        return 42

    wrapped = functools.wraps(base_impl)(lambda *a, **k: base_impl())

    @task()
    def my_task(): ...

    decorated = my_task
    assert decorated.__name__ == "my_task"
    _ = wrapped


def test_task_rejects_generator_functions():
    with pytest.raises(Exception, match="generator"):
        @task()
        def gen():  # pragma: no cover
            yield 1


def test_callable_kind_classification():
    @task()
    async def async_fn(): ...

    @task()
    def sync_fn(): ...

    class AsyncCallable:
        async def __call__(self): ...

    class SyncCallable:
        def __call__(self): ...

    assert classify(async_fn) is CallableKind.ASYNC_FUNCTION
    assert classify(sync_fn) is CallableKind.SYNC_FUNCTION
    assert classify(AsyncCallable()) is CallableKind.ASYNC_CALLABLE_OBJECT
    assert classify(SyncCallable()) is CallableKind.SYNC_CALLABLE_OBJECT

    partial_async = functools.partial(async_fn)
    assert classify(partial_async) is CallableKind.ASYNC_FUNCTION


def classify(fn) -> CallableKind:
    from taskflow.core.task import classify_callable

    return classify_callable(fn)


def test_schedule_decorator_attaches_spec():
    @schedule(cron="0 */6 * * *", timezone="Asia/Singapore")
    async def periodic_cleanup(): ...

    specs = periodic_cleanup.__taskflow_schedules__
    assert len(specs) == 1
    spec = specs[0]
    assert spec.trigger["type"] == "cron"
    assert spec.trigger["expression"] == "0 */6 * * *"
    assert spec.timezone == "Asia/Singapore"

    @schedule(every=300, fixed_rate=False)
    @schedule(cron="0 0 * * *")
    async def multi(): ...

    assert len(multi.__taskflow_schedules__) == 2


def test_schedule_requires_exactly_one_trigger():
    with pytest.raises(ValueError, match="exactly one trigger"):
        schedule()

    with pytest.raises(ValueError, match="exactly one trigger"):
        schedule(cron="* * * * *", every=10)


def test_worker_decorator_records_config():
    @worker(queues=("reports",), concurrency=4)
    class ReportWorker: ...

    config = ReportWorker.__taskflow_worker__
    assert config["queues"] == ("reports",)
    assert config["concurrency"] == 4


def test_on_event_decorator_marks_handlers():
    @on_event(TaskSucceeded)
    async def record_completion(event: TaskSucceeded) -> None: ...

    assert record_completion.__taskflow_event_handlers__ == (TaskSucceeded,)
    with pytest.raises(ValueError):
        on_event()
