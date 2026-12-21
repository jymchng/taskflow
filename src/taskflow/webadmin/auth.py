"""API token authentication for remote task submission.

The console is a single-tenant service and authentication is opt-in: when
``TASKFLOW_WEBADMIN_API_TOKEN`` is not configured the API stays open (the
documented localhost default). When a token *is* configured, every
submission endpoint requires it, presented either as
``Authorization: Bearer <token>`` or ``X-API-Key: <token>``.

Comparison uses :func:`hmac.compare_digest` so a wrong token cannot be
recovered by timing the responses. Missing credentials are ``401``;
credentials that are present but wrong are ``403``; both use the console's
standard error envelope.
"""

from __future__ import annotations

import hmac

from fastapi import Request

from taskflow.webadmin.errors import ApiError

__all__ = ["require_api_token"]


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
            f"unsupported authorization scheme {scheme!r}",
            hint="use 'Authorization: Bearer <token>' or 'X-API-Key: <token>'",
        )
    if not hmac.compare_digest(presented.encode("utf-8"), expected.encode("utf-8")):
        raise ApiError(403, "invalid_token", "the API token is invalid")
