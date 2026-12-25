"""Refuse requests addressed to a host name that is not the console's.

A website can point its own domain at 127.0.0.1 (DNS rebinding). The browser
then treats the console as part of that site and lets its scripts read and
change everything that needs no token. What gives it away is the ``Host``
header, which still carries the site's domain. ``localhost`` and IP addresses
are always accepted: no website can be served under them this way, and health
checks use them.
"""

from __future__ import annotations

import re
from ipaddress import ip_address

from fastapi.responses import JSONResponse
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from taskflow.webadmin.errors import error_payload

__all__ = ["AllowedHosts", "parse_allowed_hosts"]

_NAME = re.compile(r"(\*\.)?[a-z0-9_-]+(\.[a-z0-9_-]+)*")
_PORT = re.compile(r":[0-9]*$")


def parse_allowed_hosts(value: str | tuple[str, ...] | list[str]) -> tuple[str, ...]:
    """Normalize host names, given as a sequence or separated by commas."""
    entries = value.split(",") if isinstance(value, str) else value
    hosts = tuple(entry.strip().lower().rstrip(".") for entry in entries if entry.strip())
    for host in hosts:
        if host != "*" and not _NAME.fullmatch(host) and not _is_local(host):
            raise ValueError(
                "allowed_hosts (TASKFLOW_WEBADMIN_ALLOWED_HOSTS) takes host names without "
                f"scheme, port or path, such as console.example.com or *.example.com; got {host!r}"
            )
    return hosts


def _is_local(name: str) -> bool:
    """Whether *name* is ``localhost``, below it, or an IP address."""
    if name == "localhost" or name.endswith(".localhost"):
        return True
    try:
        ip_address(name.removeprefix("[").removesuffix("]"))
    except ValueError:
        return False
    return True


class AllowedHosts:
    """Middleware answering 400 for a ``Host`` that is not allowed.

    Browsers always send the header, so a request without one (an HTTP/1.0
    health check) passes.
    """

    def __init__(self, app: ASGIApp, names: tuple[str, ...]) -> None:
        self._app = app
        self._names = names

    def _allows(self, header: str) -> bool:
        name = _PORT.sub("", header.strip().lower()).removesuffix(".")
        return _is_local(name) or any(
            name.endswith(allowed[1:]) if allowed.startswith("*.") else name == allowed
            for allowed in self._names
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            for host in Headers(scope=scope).getlist("host"):
                if not self._allows(host):
                    content = error_payload(
                        "host_not_allowed",
                        f"this console does not answer to the host name {host!r}",
                        "add the name to TASKFLOW_WEBADMIN_ALLOWED_HOSTS on the server, or use "
                        "localhost or the server's IP address",
                    )
                    await JSONResponse(content, 400)(scope, receive, send)
                    return
        await self._app(scope, receive, send)
