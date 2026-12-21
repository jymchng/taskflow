"""Error type and JSON envelope shared by the web console API.

Every failure the API produces (handled or not) is rendered as::

    {"error": {"code": "...", "message": "...", "hint": "..."}}

``hint`` is optional and only present when it adds actionable information.
"""

from __future__ import annotations

from typing import Any

__all__ = ["ApiError", "error_payload"]


class ApiError(Exception):
    """An error that maps directly onto an HTTP response."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        hint: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.hint = hint


def error_payload(code: str, message: str, hint: str | None = None) -> dict[str, Any]:
    """Build the documented error envelope."""
    error: dict[str, Any] = {"code": code, "message": message}
    if hint:
        error["hint"] = hint
    return {"error": error}
