"""Email channel: SMTP with STARTTLS or implicit SSL.

Sends a ``multipart/alternative`` message with a plain-text body and a simple
HTML rendering. The SMTP password is a secret and never appears in reprs,
results or error messages.
"""

from __future__ import annotations

import html
import smtplib
import ssl
import time
from collections.abc import Callable, Sequence
from email.message import EmailMessage
from typing import Any

from taskflow.notifications._blocking import BlockingCalls
from taskflow.notifications.protocols import (
    DeliveryResult,
    Notification,
    NotificationError,
)

__all__ = ["EmailNotifier"]

#: ``factory(host, port, timeout=...)`` returning an ``smtplib``-like object.
SmtpFactory = Callable[..., Any]


def _html_body(message: Notification) -> str:
    paragraph = "<br>\n".join(html.escape(line) for line in message.body.splitlines())
    return (
        "<html><body>"
        f"<h2>{html.escape(message.title)}</h2>"
        f"<p>{paragraph or '&nbsp;'}</p>"
        "</body></html>"
    )


class EmailNotifier:
    """Deliver notifications over SMTP."""

    name = "email"

    def __init__(
        self,
        *,
        host: str,
        sender: str,
        recipients: Sequence[str],
        port: int = 587,
        username: str | None = None,
        password: str | None = None,
        use_ssl: bool = False,
        starttls: bool = True,
        timeout: float = 10.0,
        smtp_factory: SmtpFactory | None = None,
    ) -> None:
        if not host:
            raise NotificationError("SMTP host is required")
        if not sender:
            raise NotificationError("email sender is required")
        if not recipients:
            raise NotificationError("at least one email recipient is required")
        self._host = host
        self._port = port
        self._sender = sender
        self._recipients = tuple(recipients)
        self._username = username
        self._password = password
        self._use_ssl = use_ssl
        self._starttls = starttls
        self._timeout = timeout
        self._smtp_factory = smtp_factory
        self._blocking = BlockingCalls(self.name)

    def __repr__(self) -> str:
        password = "***" if self._password else None
        return (
            f"EmailNotifier(host={self._host!r}, port={self._port!r}, "
            f"sender={self._sender!r}, recipients={self._recipients!r}, "
            f"username={self._username!r}, password={password!r}, "
            f"use_ssl={self._use_ssl!r}, starttls={self._starttls!r}, "
            f"timeout={self._timeout!r})"
        )

    def _build_message(self, message: Notification) -> EmailMessage:
        msg = EmailMessage()
        msg["Subject"] = " ".join(message.title.splitlines())  # a header is one line
        msg["From"] = self._sender
        msg["To"] = ", ".join(self._recipients)
        msg.set_content(message.body)
        msg.add_alternative(_html_body(message), subtype="html")
        return msg

    def _connect(self) -> Any:
        factory = self._smtp_factory
        if factory is not None:
            return factory(self._host, self._port, timeout=self._timeout)
        if self._use_ssl:
            return smtplib.SMTP_SSL(self._host, self._port, timeout=self._timeout)
        return smtplib.SMTP(self._host, self._port, timeout=self._timeout)

    async def send(self, message: Notification) -> DeliveryResult:
        started = time.monotonic()
        msg = self._build_message(message)
        await self._blocking.run(lambda: self._deliver(msg))
        return DeliveryResult(
            channel=self.name,
            notification_id=message.id,
            ok=True,
            duration=time.monotonic() - started,
        )

    def _deliver(self, msg: EmailMessage) -> None:
        """One blocking SMTP session."""
        smtp = self._connect()
        try:
            if not self._use_ssl and self._starttls:
                smtp.ehlo()
                smtp.starttls(context=ssl.create_default_context())
                smtp.ehlo()
            if self._username:
                smtp.login(self._username, self._password or "")
            smtp.send_message(msg)
        except (smtplib.SMTPException, OSError) as exc:
            raise NotificationError(
                f"email delivery failed: {type(exc).__name__}: {exc}"
            ) from exc
        finally:
            try:
                smtp.quit()
            except Exception:
                try:
                    smtp.close()
                except Exception:
                    pass
