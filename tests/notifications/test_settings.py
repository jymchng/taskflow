"""NotificationSettings: env/file parsing, validation and secret masking."""

from __future__ import annotations

import pytest

from taskflow.exceptions import ConfigurationError
from taskflow.notifications import NotificationSettings, RoutingRule


def test_from_env_reads_every_channel() -> None:
    settings = NotificationSettings.from_env(
        {
            "TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL": "https://discord.test/hook",
            "TASKFLOW_NOTIFY_EMAIL_SMTP_HOST": "smtp.test",
            "TASKFLOW_NOTIFY_EMAIL_FROM": "from@test",
            "TASKFLOW_NOTIFY_EMAIL_TO": "one@test, two@test",
            "TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN": "token",
            "TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID": "42",
            "TASKFLOW_NOTIFY_MAX_ATTEMPTS": "5",
            "TASKFLOW_NOTIFY_RETRY_BASE_DELAY": "0.25",
        }
    )
    assert settings.email_to == ("one@test", "two@test")
    assert settings.email_smtp_port == 587
    assert settings.max_attempts == 5
    assert settings.retry_base_delay == 0.25
    assert settings.channels() == ("discord", "email", "telegram")


def test_from_env_parses_routing_json() -> None:
    settings = NotificationSettings.from_env(
        {
            "TASKFLOW_NOTIFY_ROUTES": (
                '[{"events": ["TaskFailed"], "channels": ["telegram"]}]'
            )
        }
    )
    assert settings.routing == (RoutingRule(("telegram",), events=("TaskFailed",)),)


def test_empty_env_keeps_defaults_and_no_channels() -> None:
    settings = NotificationSettings.from_env({})
    assert settings.channels() == ()
    assert settings.routing == NotificationSettings().routing


def test_repr_and_dict_mask_secrets() -> None:
    settings = NotificationSettings(
        discord_webhook_url="https://discord.test/secret",
        email_password="hunter2",
        telegram_bot_token="bot-secret",
        telegram_chat_id="42",
    )
    text = repr(settings)
    assert "discord.test" not in text
    assert "hunter2" not in text
    assert "bot-secret" not in text
    assert text.count("***") == 3
    assert settings.masked()["email_password"] == "***"
    assert settings.to_dict()["telegram_bot_token"] == "***"
    assert settings.to_dict(mask_secrets=False)["telegram_bot_token"] == "bot-secret"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_attempts": 0},
        {"attempt_timeout": 0},
        {"email_smtp_port": 0},
        {"email_smtp_port": 70000},
        {"retry_base_delay": -1},
        {"retry_max_delay": 0.1, "retry_base_delay": 1.0},
        {"log_capacity": 0},
        {"dedup_window": -1},
    ],
)
def test_invalid_values_raise(kwargs: dict) -> None:
    with pytest.raises(ConfigurationError):
        NotificationSettings(**kwargs).validate()


def test_unknown_routing_channel_raises() -> None:
    settings = NotificationSettings(routing=(RoutingRule(("slack",)),))
    with pytest.raises(ConfigurationError, match="unknown channel"):
        settings.validate()


def test_incomplete_channel_settings_raise() -> None:
    with pytest.raises(ConfigurationError, match="telegram_chat_id"):
        NotificationSettings(telegram_bot_token="token").validate()
    with pytest.raises(ConfigurationError, match="telegram_bot_token"):
        NotificationSettings(telegram_chat_id="42").validate()
    with pytest.raises(ConfigurationError, match="email_from"):
        NotificationSettings(email_smtp_host="smtp.test").validate()
    with pytest.raises(ConfigurationError, match="email_to"):
        NotificationSettings(email_smtp_host="smtp.test", email_from="a@test").validate()


def test_invalid_env_value_raises() -> None:
    with pytest.raises(ConfigurationError, match="max_attempts"):
        NotificationSettings.from_env({"TASKFLOW_NOTIFY_MAX_ATTEMPTS": "nope"})
    with pytest.raises(ConfigurationError, match="email_use_ssl"):
        NotificationSettings.from_env({"TASKFLOW_NOTIFY_EMAIL_USE_SSL": "maybe"})


def test_unknown_setting_raises() -> None:
    with pytest.raises(ConfigurationError, match="unknown notification settings"):
        NotificationSettings.from_mapping({"discord_webhook": "x"})


def test_load_file_then_environment_wins(tmp_path) -> None:
    path = tmp_path / "taskflow.toml"
    path.write_text(
        '[notifications]\ntelegram_chat_id = "file-chat"\ndedup_window = 10\n',
        encoding="utf-8",
    )
    settings = NotificationSettings.load(
        path,
        environ={
            "TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN": "token",
            "TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID": "env-chat",
        },
    )
    assert settings.telegram_chat_id == "env-chat"
    assert settings.telegram_bot_token == "token"
    assert settings.dedup_window == 10.0


def test_load_taskflow_config_without_notifications_section(tmp_path) -> None:
    path = tmp_path / "taskflow.toml"
    path.write_text('[taskflow]\ntimezone = "UTC"\n', encoding="utf-8")
    settings = NotificationSettings.load(path, environ={})
    assert settings.channels() == ()


def test_routing_rule_matching() -> None:
    rule = RoutingRule(("discord",), events=("Task*",), severities=("error",))
    assert rule.matches("TaskFailed", "error")
    assert not rule.matches("TaskFailed", "warning")
    assert not rule.matches("WorkerStopped", "error")
    fallback = RoutingRule(("email",))
    assert fallback.matches("Anything", "info")
