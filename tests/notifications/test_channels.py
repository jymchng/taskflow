"""Channel adapters with fake transports: payloads, errors and secret masking."""

from __future__ import annotations

import traceback

import pytest
from tests.notifications.fakes import (
    SmtpRecorder,
    discord_transport,
    telegram_transport,
)

from taskflow.notifications import (
    DiscordNotifier,
    EmailNotifier,
    Notification,
    NotificationError,
    TelegramNotifier,
)


# --------------------------------------------------------------------- #
# Discord
# --------------------------------------------------------------------- #
async def test_discord_posts_json_payload() -> None:
    calls: list = []
    notifier = DiscordNotifier(
        "https://discord.test/api/webhooks/abc",
        transport=discord_transport(calls),
        timeout=3.5,
    )
    result = await notifier.send(Notification(title="Hello", body="World"))

    assert result.ok is True
    assert result.channel == "discord"
    url, payload, headers, timeout = calls[0]
    assert url == "https://discord.test/api/webhooks/abc"
    assert payload["content"] == "**Hello**\nWorld"
    assert headers["Content-Type"] == "application/json"
    assert timeout == 3.5


async def test_discord_non_2xx_raises() -> None:
    def transport(url, data, headers, timeout):
        return 500, "server exploded"

    notifier = DiscordNotifier("https://discord.test/hook", transport=transport)
    with pytest.raises(NotificationError, match="HTTP 500"):
        await notifier.send(Notification(title="t", body="b"))


async def test_discord_text_cannot_mention_anyone() -> None:
    calls: list = []
    notifier = DiscordNotifier("https://discord.test/hook", transport=discord_transport(calls))
    await notifier.send(Notification(title="t", body="@everyone"))
    assert calls[0][1]["allowed_mentions"] == {"parse": []}


def test_discord_repr_masks_webhook() -> None:
    notifier = DiscordNotifier("https://discord.test/secret-hook")
    assert "secret-hook" not in repr(notifier)
    assert "***" in repr(notifier)


def test_discord_requires_webhook() -> None:
    with pytest.raises(NotificationError, match="webhook URL is required"):
        DiscordNotifier("   ")


# --------------------------------------------------------------------- #
# Telegram
# --------------------------------------------------------------------- #
async def test_telegram_sends_message() -> None:
    calls: list = []
    notifier = TelegramNotifier(
        "123:secret-token", "-10042", transport=telegram_transport(calls), timeout=2.0
    )
    result = await notifier.send(Notification(title="Title", body="Body"))

    assert result.ok is True
    url, payload, _, timeout = calls[0]
    assert url == "https://api.telegram.org/bot123:secret-token/sendMessage"
    assert payload["chat_id"] == "-10042"
    assert payload["text"] == "Title\n\nBody"
    assert payload["disable_web_page_preview"] is True
    assert timeout == 2.0


async def test_telegram_api_rejection_raises() -> None:
    notifier = TelegramNotifier(
        "token",
        "chat",
        transport=telegram_transport(
            [], response='{"ok": false, "description": "chat not found"}'
        ),
    )
    with pytest.raises(NotificationError, match="chat not found"):
        await notifier.send(Notification(title="t", body="b"))


async def test_telegram_http_error_raises() -> None:
    notifier = TelegramNotifier(
        "token", "chat", transport=telegram_transport([], status=401, response="nope")
    )
    with pytest.raises(NotificationError, match="HTTP 401"):
        await notifier.send(Notification(title="t", body="b"))


def test_telegram_repr_masks_token() -> None:
    notifier = TelegramNotifier("super-secret-token", "chat")
    assert "super-secret-token" not in repr(notifier)
    assert "***" in repr(notifier)


# --------------------------------------------------------------------- #
# Email
# --------------------------------------------------------------------- #
async def test_email_sends_plain_text_and_html_alternative() -> None:
    recorder = SmtpRecorder()
    notifier = EmailNotifier(
        host="smtp.test",
        port=587,
        sender="from@test",
        recipients=["one@test", "two@test"],
        username="user",
        password="password",
        smtp_factory=recorder,
    )
    result = await notifier.send(Notification(title="Subject", body="line1\nline2"))

    assert result.ok is True
    smtp = recorder.instances[0]
    assert smtp.host == "smtp.test"
    assert smtp.port == 587
    assert smtp.ehlo_calls == 2
    assert smtp.started_tls is True
    assert smtp.tls_context is not None
    assert smtp.login_args == ("user", "password")
    assert smtp.quit_called is True
    message = smtp.messages[0]
    assert message["Subject"] == "Subject"
    assert message["From"] == "from@test"
    assert message["To"] == "one@test, two@test"
    plain = message.get_body(("plain",))
    html = message.get_body(("html",))
    assert plain is not None and "line1" in plain.get_content()
    assert html is not None and "line1<br>" in html.get_content()


async def test_email_ssl_skips_starttls() -> None:
    recorder = SmtpRecorder()
    notifier = EmailNotifier(
        host="smtp.test",
        sender="from@test",
        recipients=["to@test"],
        use_ssl=True,
        smtp_factory=recorder,
    )
    await notifier.send(Notification(title="t", body="b"))
    assert recorder.instances[0].started_tls is False


async def test_email_send_failure_raises_and_closes() -> None:
    recorder = SmtpRecorder(fail_send=True)
    notifier = EmailNotifier(
        host="smtp.test",
        sender="from@test",
        recipients=["to@test"],
        smtp_factory=recorder,
    )
    with pytest.raises(NotificationError, match="email delivery failed"):
        await notifier.send(Notification(title="t", body="b"))
    assert recorder.instances[0].quit_called is True


def test_email_repr_masks_password() -> None:
    notifier = EmailNotifier(
        host="smtp.test",
        sender="from@test",
        recipients=["to@test"],
        password="hunter2",
    )
    assert "hunter2" not in repr(notifier)
    assert "***" in repr(notifier)


def test_email_requires_recipients() -> None:
    with pytest.raises(NotificationError, match="recipient"):
        EmailNotifier(host="smtp.test", sender="from@test", recipients=[])


async def test_email_title_with_line_breaks_is_sent_on_one_line() -> None:
    recorder = SmtpRecorder()
    notifier = EmailNotifier(
        host="smtp.test", sender="a@test", recipients=["b@test"], smtp_factory=recorder
    )
    result = await notifier.send(Notification(title="Failed: one\r\nBcc: x@test\ntwo", body="b"))
    assert result.ok is True
    message = recorder.instances[0].messages[0]
    assert message["Subject"] == "Failed: one Bcc: x@test two"
    assert message["Bcc"] is None


@pytest.mark.parametrize(
    "notifier",
    [
        TelegramNotifier("123:SEC RET", "1"),
        TelegramNotifier("123:SEC\nRET", "1"),
        TelegramNotifier("123:SEC\u00e9RET", "1"),
        DiscordNotifier("discord.test/api/webhooks/1/SECRET"),
        DiscordNotifier("https://discord.test:x/api/webhooks/1/SEC RET"),
        DiscordNotifier("https://127.0.0.1:1/api/webhooks/1/SEC RET"),
    ],
    ids=["space", "newline", "non-ascii", "no-scheme", "bad-port", "discord-space"],
)
async def test_an_unusable_address_is_reported_without_the_secret(notifier) -> None:
    with pytest.raises(NotificationError, match="not valid") as caught:
        await notifier.send(Notification(title="t", body="b"))
    shown = "".join(traceback.format_exception(caught.value))
    assert "SEC" not in shown
    assert "RET" not in shown
