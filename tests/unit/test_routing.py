"""Routing tests."""

from taskflow import task
from taskflow.dispatcher.routing import Router, make_callable_strategy


@task(queue="definition_queue")
async def pinned(): ...


@task()
async def unpinned(): ...


@task(name="notify.user")
async def notify_user(): ...


def test_explicit_option_wins():
    router = Router({"notify.*": "notification_queue"}, default_queue="default")
    assert router.route("notify.user", definition=None, options={"queue": "override"}) == "override"


def test_glob_rule_beats_definition_queue():
    router = Router({"notify.*": "notification_queue"}, default_queue="default")
    assert router.route("notify.user", definition=None) == "notification_queue"
    assert router.route("notify.user", definition=pinned.__taskflow_definition__) == "notification_queue"


def test_definition_queue_fallback():
    router = Router(default_queue="default")
    assert router.route("pinned", definition=pinned.__taskflow_definition__) == "definition_queue"


def test_default_queue_last():
    router = Router(default_queue="fallback")
    assert router.route("unpinned", definition=unpinned.__taskflow_definition__) == "fallback"


def test_callable_strategy():
    def route_by_tenant(task_name, *, definition=None, options=None):
        return "tenant_a" if task_name.startswith("notify") else "tenant_b"

    router = Router(default_queue="default", strategy=make_callable_strategy(route_by_tenant))
    assert router.route("notify.user") == "tenant_a"
    assert router.route("other_task") == "tenant_b"


def test_invalid_queue_names_rejected():
    try:
        Router(default_queue="bad queue!")
    except Exception as exc:
        assert "invalid queue name" in str(exc)
    else:
        raise AssertionError("invalid queue name accepted")
