"""Refuse request bodies far larger than any task payload could need."""

from __future__ import annotations

from collections.abc import Callable, Coroutine
from typing import Any

from fastapi import HTTPException, Request
from fastapi.routing import APIRoute
from starlette.responses import Response
from starlette.types import Message

__all__ = ["LimitedBodyRoute"]

#: JSON escapes can make text three times longer than the UTF-8 that
#: ``payload_max_bytes`` counts (six bytes for a two-byte character).
_ESCAPED_SIZE = 3
#: Room for the other fields of a request.
_OTHER_FIELDS = 65_536


class LimitedBodyRoute(APIRoute):
    """A route that answers 413 instead of reading an oversized body.

    The scheduler checks ``payload_max_bytes`` too, but only once the whole
    body is in memory and parsed.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handle = super().get_route_handler()

        async def handle_limited(request: Request) -> Response:
            config = request.app.state.service.scheduler.config
            limit = config.payload_max_bytes * _ESCAPED_SIZE + _OTHER_FIELDS
            too_large = HTTPException(413, f"the request body exceeds {limit} bytes")
            length = request.headers.get("content-length", "")
            if length.isdecimal() and int(length) > limit:
                raise too_large
            read = 0

            async def receive() -> Message:
                nonlocal read
                message = await request.receive()
                read += len(message.get("body", b""))
                if read > limit:
                    raise too_large
                return message

            return await handle(Request(request.scope, receive))

        return handle_limited
