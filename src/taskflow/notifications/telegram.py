"""Telegram channel: call the Bot API ``sendMessage`` endpoint.

Uses only the standard library (``urllib``). The bot token is a secret and is
never included in reprs, results or error messages.
"""

from __future__ import annotations

import http.client
import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

from taskflow.notifications._blocking import BlockingCalls
from taskflow.notifications.protocols import (
    DeliveryResult,
    Notification,
    NotificationError,
)

__all__ = ["TelegramNotifier"]

#: (url, body, headers, timeout) -> (http status, response text)
TelegramTransport = Callable[[str, bytes, dict[str, str], float], tuple[int, str]]

_MAX_TEXT = 4096


def _urllib_post(
    url: str, data: bytes, headers: dict[str, str], timeout: float
) -> tuple[int, str]:
    try:
        request = urllib.request.Request(url, data=data, headers=headers, method="POST")
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace") if exc.fp else ""
        raise NotificationError(
            f"telegram API returned HTTP {exc.code}: {detail[:200]}"
        ) from exc
    except urllib.error.URLError as exc:
        raise NotificationError(f"telegram API unreachable: {exc.reason}") from exc
    except OSError as exc:
        raise NotificationError(f"telegram API failed: {exc}") from exc
    except (ValueError, http.client.InvalidURL):
        # These errors quote the URL, which contains the secret.
        raise NotificationError("the telegram bot token is not valid") from None


class TelegramNotifier:
    """Deliver notifications through a Telegram bot to one chat."""

    name = "telegram"

    def __init__(
        self,
        bot_token: str,
        chat_id: str,
        *,
        timeout: float = 10.0,
        transport: TelegramTransport | None = None,
    ) -> None:
        if not isinstance(bot_token, str) or not bot_token.strip():
            raise NotificationError("telegram bot token is required")
        if not isinstance(chat_id, str) or not chat_id.strip():
            raise NotificationError("telegram chat id is required")
        self._bot_token = bot_token.strip()
        self._chat_id = chat_id.strip()
        self._timeout = timeout
        self._transport: TelegramTransport = transport or _urllib_post
        self._blocking = BlockingCalls(self.name)

    def __repr__(self) -> str:
        return (
            f"TelegramNotifier(bot_token='***', chat_id={self._chat_id!r}, "
            f"timeout={self._timeout!r})"
        )

    @property
    def _url(self) -> str:
        return f"https://api.telegram.org/bot{self._bot_token}/sendMessage"

    def _payload(self, message: Notification) -> dict[str, Any]:
        text = f"{message.title}\n\n{message.body}"
        return {
            "chat_id": self._chat_id,
            "text": text[:_MAX_TEXT],
            "disable_web_page_preview": True,
        }

    async def send(self, message: Notification) -> DeliveryResult:
        started = time.monotonic()
        data = json.dumps(self._payload(message)).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "taskflow-notify",
        }
        status, body = await self._blocking.run(
            lambda: self._transport(self._url, data, headers, self._timeout)
        )
        if not 200 <= status < 300:
            raise NotificationError(f"telegram API returned HTTP {status}: {body[:200]}")
        try:
            payload = json.loads(body) if body else {}
        except ValueError:
            payload = {}
        if isinstance(payload, dict) and payload.get("ok") is False:
            description = payload.get("description", "request rejected")
            raise NotificationError(f"telegram API rejected the message: {description}")
        return DeliveryResult(
            channel=self.name,
            notification_id=message.id,
            ok=True,
            duration=time.monotonic() - started,
        )
