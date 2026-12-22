"""CLI surface for notifications: ``notify channels`` and ``notify test``."""

from __future__ import annotations

import json

import pytest

from taskflow.cli.main import main
from taskflow.notifications import DeliveryResult, Notification


def _run(capsys, *argv: str) -> tuple[int, str, str]:
    code = main(list(argv))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


class FakeNotifier:
    name = "discord"

    def __init__(self) -> None:
        self.sent: list[Notification] = []

    async def send(self, message: Notification) -> DeliveryResult:
        self.sent.append(message)
        return DeliveryResult(channel=self.name, notification_id=message.id, ok=True)


def test_notify_channels_lists_configured_channels(monkeypatch, capsys) -> None:
    monkeypatch.setenv("TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL", "https://discord.test/hook")
    monkeypatch.setenv("TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN", "token")
    monkeypatch.setenv("TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID", "42")
    monkeypatch.delenv("TASKFLOW_NOTIFY_EMAIL_SMTP_HOST", raising=False)

    code, out, err = _run(capsys, "notify", "channels")

    assert code == 0
    assert "discord" in out
    assert "telegram" in out
    assert err == ""


def test_notify_channels_json(monkeypatch, capsys) -> None:
    monkeypatch.setenv("TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL", "https://discord.test/hook")
    monkeypatch.delenv("TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.delenv("TASKFLOW_NOTIFY_EMAIL_SMTP_HOST", raising=False)

    code, out, _ = _run(capsys, "notify", "channels", "--json")

    assert code == 0
    payload = json.loads(out)
    assert payload["channels"] == ["discord"]
    assert payload["routing"]


def test_notify_test_unconfigured_channel(monkeypatch, capsys) -> None:
    monkeypatch.delenv("TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL", raising=False)

    code, out, err = _run(capsys, "notify", "test", "--channel", "discord")

    assert code == 1
    assert out == ""
    assert "not configured" in err
    assert "TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL" in err


def test_notify_test_sends_and_reports_json(monkeypatch, capsys) -> None:
    notifier = FakeNotifier()
    monkeypatch.setattr(
        "taskflow.notifications.build_notifiers", lambda settings: {"discord": notifier}
    )

    code, out, _ = _run(
        capsys, "notify", "test", "--channel", "discord", "--json"
    )

    assert code == 0
    payload = json.loads(out)
    assert payload["channel"] == "discord"
    assert payload["ok"] is True
    assert notifier.sent[0].title == "taskflow notification test"


def test_notify_test_reads_config_file(tmp_path, monkeypatch, capsys) -> None:
    config = tmp_path / "taskflow.toml"
    config.write_text(
        '[notifications]\ntelegram_chat_id = "file-chat"\n', encoding="utf-8"
    )
    monkeypatch.setenv("TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN", "token")
    seen: dict[str, str] = {}

    def fake_build(settings):
        seen["chat_id"] = settings.telegram_chat_id
        return {"telegram": FakeNotifier()}

    monkeypatch.setattr("taskflow.notifications.build_notifiers", fake_build)

    code, _, _ = _run(
        capsys,
        "notify",
        "test",
        "--channel",
        "telegram",
        "--config",
        str(config),
    )

    assert code == 0
    assert seen["chat_id"] == "file-chat"


def test_notify_test_unknown_channel_is_usage_error(capsys) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(["notify", "test", "--channel", "slack"])
    assert excinfo.value.code == 2
