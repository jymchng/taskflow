"""Discord channel: POST a JSON message to an incoming webhook.

Uses only the standard library (``urllib``) and never logs the webhook URL,
which is a bearer-style secret: anyone holding it can post to the channel.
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

__all__ = ["DiscordNotifier"]

#: (url, body, headers, timeout) -> (http status, response text)
DiscordTransport = Callable[[str, bytes, dict[str, str], float], tuple[int, str]]

_MAX_CONTENT = 2000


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
            f"discord webhook returned HTTP {exc.code}: {detail[:200]}"
        ) from exc
    except urllib.error.URLError as exc:
        raise NotificationError(f"discord webhook unreachable: {exc.reason}") from exc
    except OSError as exc:
        raise NotificationError(f"discord webhook failed: {exc}") from exc
    except (ValueError, http.client.InvalidURL):
        # These errors quote the URL, which contains the secret.
        raise NotificationError("the discord webhook URL is not valid") from None


class DiscordNotifier:
    """Deliver notifications to a Discord incoming webhook."""

    name = "discord"

    def __init__(
        self,
        webhook_url: str,
        *,
        timeout: float = 10.0,
        transport: DiscordTransport | None = None,
        username: str | None = None,
    ) -> None:
        if not isinstance(webhook_url, str) or not webhook_url.strip():
            raise NotificationError("discord webhook URL is required")
        self._webhook_url = webhook_url.strip()
        self._timeout = timeout
        self._transport: DiscordTransport = transport or _urllib_post
        self._blocking = BlockingCalls(self.name)
        self._username = username

    def __repr__(self) -> str:
        return (
            f"DiscordNotifier(webhook_url='***', timeout={self._timeout!r}, "
            f"username={self._username!r})"
        )

    def _payload(self, message: Notification) -> dict[str, Any]:
        content = f"**{message.title}**\n{message.body}"
        payload: dict[str, Any] = {
            "content": content[:_MAX_CONTENT],
            # Error texts may contain "@everyone"; show it, but notify nobody.
            "allowed_mentions": {"parse": []},
        }
        if self._username:
            payload["username"] = self._username
        return payload

    async def send(self, message: Notification) -> DeliveryResult:
        started = time.monotonic()
        data = json.dumps(self._payload(message)).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "taskflow-notify",
        }
        status, body = await self._blocking.run(
            lambda: self._transport(self._webhook_url, data, headers, self._timeout)
        )
        if not 200 <= status < 300:
            raise NotificationError(f"discord webhook returned HTTP {status}: {body[:200]}")
        return DeliveryResult(
            channel=self.name,
            notification_id=message.id,
            ok=True,
            duration=time.monotonic() - started,
        )
