"""Fakes shared by the notification tests (no network, no real SMTP)."""

from __future__ import annotations

import asyncio
import json
import smtplib
from collections.abc import Callable
from dataclasses import dataclass, field
from email.message import EmailMessage
from typing import Any

from taskflow.notifications import DeliveryResult, Notification, NotificationError


class FakeNotifier:
    """In-memory Notifier that fails the first *failures* attempts."""

    def __init__(
        self,
        name: str = "discord",
        *,
        failures: int = 0,
        delay: float = 0.0,
        error: str = "boom",
    ) -> None:
        self.name = name
        self.failures = failures
        self.delay = delay
        self.error = error
        self.calls: list[Notification] = []

    async def send(self, message: Notification) -> DeliveryResult:
        self.calls.append(message)
        if self.delay:
            await asyncio.sleep(self.delay)
        if len(self.calls) <= self.failures:
            raise NotificationError(self.error)
        return DeliveryResult(
            channel=self.name, notification_id=message.id, ok=True
        )


def discord_transport(
    calls: list[tuple[str, dict[str, Any], dict[str, str], float]],
) -> Callable[[str, bytes, dict[str, str], float], tuple[int, str]]:
    def transport(
        url: str, data: bytes, headers: dict[str, str], timeout: float
    ) -> tuple[int, str]:
        calls.append((url, json.loads(data), headers, timeout))
        return 204, ""

    return transport


def telegram_transport(
    calls: list[tuple[str, dict[str, Any], dict[str, str], float]],
    *,
    status: int = 200,
    response: str = '{"ok": true}',
) -> Callable[[str, bytes, dict[str, str], float], tuple[int, str]]:
    def transport(
        url: str, data: bytes, headers: dict[str, str], timeout: float
    ) -> tuple[int, str]:
        calls.append((url, json.loads(data), headers, timeout))
        return status, response

    return transport


class RecordingSMTP:
    """Minimal ``smtplib.SMTP`` stand-in that records the conversation."""

    def __init__(
        self,
        host: str,
        port: int,
        timeout: float | None,
        *,
        fail_send: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.fail_send = fail_send
        self.ehlo_calls = 0
        self.started_tls = False
        self.tls_context: Any = None
        self.login_args: tuple[str, str] | None = None
        self.messages: list[EmailMessage] = []
        self.quit_called = False
        self.closed = False

    def ehlo(self) -> None:
        self.ehlo_calls += 1

    def starttls(self, context: Any = None) -> None:
        self.started_tls = True
        self.tls_context = context

    def login(self, username: str, password: str) -> None:
        self.login_args = (username, password)

    def send_message(self, message: EmailMessage) -> None:
        if self.fail_send:
            raise smtplib.SMTPException("send failed")
        self.messages.append(message)

    def quit(self) -> None:
        self.quit_called = True

    def close(self) -> None:
        self.closed = True


@dataclass
class SmtpRecorder:
    """Callable SMTP factory exposing every connection it created."""

    fail_send: bool = False
    instances: list[RecordingSMTP] = field(default_factory=list)

    def __call__(
        self, host: str, port: int, timeout: float | None = None
    ) -> RecordingSMTP:
        smtp = RecordingSMTP(host, port, timeout, fail_send=self.fail_send)
        self.instances.append(smtp)
        return smtp
