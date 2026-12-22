"""Routing rules: event/severity selection, ordering and channel filtering."""

from __future__ import annotations

from tests.notifications.fakes import FakeNotifier

from taskflow.notifications import NotificationService, RoutingRule, resolve_channels


def test_first_matching_rule_wins() -> None:
    rules = (
        RoutingRule(("telegram",), severities=("critical",)),
        RoutingRule(("discord",), events=("Task*",)),
        RoutingRule(("email",)),
    )
    assert resolve_channels(rules, "TaskFailed", "critical") == ("telegram",)
    assert resolve_channels(rules, "TaskRetried", "warning") == ("discord",)
    assert resolve_channels(rules, "SomethingElse", "info") == ("email",)


def test_no_rules_means_no_channels() -> None:
    assert resolve_channels((), "TaskFailed", "error") == ()


def test_rule_with_both_selectors_requires_both() -> None:
    rule = RoutingRule(("discord",), events=("TaskFailed",), severities=("error",))
    assert rule.matches("TaskFailed", "error")
    assert not rule.matches("TaskFailed", "warning")
    assert not rule.matches("WorkerStopped", "error")


def test_service_routing_skips_unconfigured_channels() -> None:
    service = NotificationService(
        {"discord": FakeNotifier("discord")},
        rules=(RoutingRule(("discord", "email")),),
    )
    assert service.routing("TaskFailed", "error") == ("discord",)
