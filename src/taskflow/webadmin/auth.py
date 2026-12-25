"""API token authentication for the web console API.

The console is a single-tenant service and authentication is opt-in: when
``TASKFLOW_WEBADMIN_API_TOKEN`` is not configured the API stays open (the
documented localhost default). When a token *is* configured, every request
that can change something and every submission endpoint requires it, presented
either as ``Authorization: Bearer <token>`` or ``X-API-Key: <token>``.

Changes are recognized by their HTTP method in :class:`TokenForChanges`, not
route by route, so a new endpoint is covered without doing anything for it.

Comparison uses :func:`hmac.compare_digest` so a wrong token cannot be
recovered by timing the responses. Missing credentials are ``401``;
credentials that are present but wrong are ``403``; both use the console's
standard error envelope.
"""

from __future__ import annotations

import hmac
import ipaddress
import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.routing import get_route_path
from starlette.types import ASGIApp, Receive, Scope, Send

from taskflow.webadmin.errors import ApiError, error_payload

__all__ = ["TokenForChanges", "document_api_token", "require_api_token", "warn_if_open"]

logger = logging.getLogger("taskflow.webadmin")

#: Methods that only read. Everything else counts as a change.
_READ_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def _presented_token(request: Request) -> tuple[str | None, str]:
    """Return ``(scheme, token)`` from the request headers."""
    header = request.headers.get("authorization")
    if header:
        scheme, _, value = header.partition(" ")
        return scheme.strip().lower(), value.strip()
    api_key = request.headers.get("x-api-key")
    if api_key:
        return "x-api-key", api_key.strip()
    return None, ""


def require_api_token(request: Request) -> None:
    """FastAPI dependency enforcing the configured API token.

    A no-op when no token is configured, so local development and the bundled
    console keep working without credentials.
    """
    expected: str | None = getattr(request.app.state.settings, "api_token", None)
    if not expected:
        return
    scheme, presented = _presented_token(request)
    if scheme is None or not presented:
        raise ApiError(
            401,
            "authentication_required",
            "this endpoint requires an API token",
            hint=(
                "send 'Authorization: Bearer <token>' (or X-API-Key); the token "
                "is configured with TASKFLOW_WEBADMIN_API_TOKEN"
            ),
        )
    if scheme not in ("bearer", "x-api-key"):
        raise ApiError(
            401,
            "invalid_auth_scheme",
            "unsupported authorization scheme",
            hint="use 'Authorization: Bearer <token>' or 'X-API-Key: <token>'",
        )
    if not hmac.compare_digest(presented.encode("utf-8"), expected.encode("utf-8")):
        raise ApiError(403, "invalid_token", "the API token is invalid")


def warn_if_open(host: str, api_token: str | None) -> None:
    """Warn when others can reach the API on *host* and no token is configured."""
    try:
        local = ipaddress.ip_address(host).is_loopback
    except ValueError:
        local = host == "localhost"
    if api_token or local:
        return
    logger.warning(
        "the web console listens on %s without an API token: anyone who can reach it can "
        "submit tasks and change schedules; set TASKFLOW_WEBADMIN_API_TOKEN",
        host or "every address",
    )


class TokenForChanges:
    """Middleware requiring the API token for every ``/api`` request but reads.

    It runs before routing, so a refused request has no body parsed and nothing
    changed.
    """

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] == "http"
            and scope["method"] not in _READ_METHODS
            and get_route_path(scope).startswith("/api/")
        ):
            try:
                require_api_token(Request(scope))
            except ApiError as exc:
                content = error_payload(exc.code, exc.message, exc.hint)
                await JSONResponse(content, exc.status_code)(scope, receive, send)
                return
        await self._app(scope, receive, send)


def document_api_token(app: FastAPI) -> None:
    """Add the token and its refusals to the OpenAPI operations that need it."""
    generate = app.openapi

    def openapi() -> dict[str, Any]:
        if app.openapi_schema:
            return app.openapi_schema
        schema = generate()
        schema["components"]["securitySchemes"] = {
            "bearerToken": {"type": "http", "scheme": "bearer"},
            "apiKey": {"type": "apiKey", "in": "header", "name": "X-API-Key"},
        }
        error = {"application/json": {"schema": {"$ref": "#/components/schemas/ErrorResponse"}}}
        for path, operations in schema["paths"].items():
            for method, operation in operations.items():
                if method.upper() in _READ_METHODS and not path.startswith("/api/submissions"):
                    continue
                # The empty entry: open while no token is configured.
                operation["security"] = [{"bearerToken": []}, {"apiKey": []}, {}]
                operation["responses"] |= {
                    "401": {"description": "The API token is missing.", "content": error},
                    "403": {"description": "The API token is wrong.", "content": error},
                }
        return schema

    app.openapi = openapi  # type: ignore[method-assign]
