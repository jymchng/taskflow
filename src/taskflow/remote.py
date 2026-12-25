"""Python client for the taskflow web console submission API.

The client talks to a running ``taskflow.webadmin`` service over HTTP::

    from taskflow.remote import RemoteClient

    client = RemoteClient("http://127.0.0.1:8000", token="...")
    submission = client.submit("reports.nightly", kwargs={"day": "today"})
    print(client.status(submission.id))
    for item in client.list(status="failed"):
        print(item.id, item.task_name)

It uses only the standard library (``urllib``) so the zero-dependency core
stays zero-dependency; the transport is injectable for tests or custom
networking. Errors raised by the service are surfaced as :class:`RemoteError`
carrying the HTTP status, the service's error code and its hint.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

__all__ = ["RemoteClient", "RemoteError", "Submission", "Transport"]

#: ``(method, url, headers, body, timeout) -> (status, raw_body)``.
Transport = Callable[
    [str, str, Mapping[str, str], bytes | None, float],
    tuple[int, bytes],
]


class RemoteError(Exception):
    """A failed remote call (HTTP error envelope or connection failure)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        hint: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.hint = hint


@dataclass(frozen=True, slots=True)
class Submission:
    """Typed view of one submission returned by the service.

    ``id`` is the submission identifier and ``invocation_id`` the underlying
    taskflow invocation; the service currently maps one submission onto one
    invocation, so the two values are equal.
    """

    id: str
    invocation_id: str
    task_name: str
    status: str
    queue: str = "default"
    priority: int = 0
    submitted_at: datetime | None = None
    scheduled_at: datetime | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    attempts: int = 0
    result: Any = None
    error: str | None = None
    extra: dict[str, Any] = field(default_factory=dict, repr=False)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Submission:
        known = {
            "id",
            "invocation_id",
            "task_name",
            "status",
            "queue",
            "priority",
            "submitted_at",
            "scheduled_at",
            "started_at",
            "finished_at",
            "attempts",
            "result",
            "error",
        }
        return cls(
            id=str(data.get("id", "")),
            invocation_id=str(data.get("invocation_id") or data.get("id") or ""),
            task_name=str(data.get("task_name", "")),
            status=str(data.get("status", "unknown")),
            queue=str(data.get("queue") or "default"),
            priority=int(data.get("priority") or 0),
            submitted_at=_parse_datetime(data.get("submitted_at")),
            scheduled_at=_parse_datetime(data.get("scheduled_at")),
            started_at=_parse_datetime(data.get("started_at")),
            finished_at=_parse_datetime(data.get("finished_at")),
            attempts=int(data.get("attempts") or 0),
            result=data.get("result"),
            error=data.get("error"),
            extra={key: value for key, value in data.items() if key not in known},
        )

    def as_dict(self) -> dict[str, Any]:
        """Plain dict (for CLI output or logging)."""
        data = asdict(self)
        data.pop("extra", None)
        return data


def _parse_datetime(value: Any) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def _server(url: str) -> tuple[str, str | None, int | None]:
    parts = urllib.parse.urlsplit(url)
    return parts.scheme, parts.hostname, parts.port or {"http": 80, "https": 443}.get(parts.scheme)


class _SameServerToken(urllib.request.HTTPRedirectHandler):
    """Drop the token when a redirect leads to another server.

    An upgrade from http to https on the standard ports of one host keeps it.
    """

    def redirect_request(
        self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> urllib.request.Request | None:
        redirected = super().redirect_request(req, fp, code, msg, headers, newurl)
        if redirected is not None:
            source, target = _server(req.full_url), _server(newurl)
            upgraded = source[0::2] == ("http", 80) and target == ("https", source[1], 443)
            if source != target and not upgraded:
                redirected.remove_header("Authorization")
        return redirected


def _urllib_transport(
    method: str,
    url: str,
    headers: Mapping[str, str],
    body: bytes | None,
    timeout: float,
) -> tuple[int, bytes]:
    request = urllib.request.Request(
        url, data=body, headers=dict(headers), method=method
    )
    try:
        opener = urllib.request.build_opener(_SameServerToken)
        with opener.open(request, timeout=timeout) as response:
            return int(response.status), response.read()
    except urllib.error.HTTPError as exc:
        # Error responses carry the JSON envelope; let the caller decode it.
        return int(exc.code), exc.read()


class RemoteClient:
    """Synchronous client for ``/api/submissions``.

    ``url`` is the service root (for example ``http://127.0.0.1:8000``) and
    ``token`` is the ``TASKFLOW_WEBADMIN_API_TOKEN`` value, sent as a bearer
    token. ``transport`` exists for tests and custom networking; the default
    uses :mod:`urllib`.
    """

    def __init__(
        self,
        url: str,
        token: str | None = None,
        *,
        timeout: float = 30.0,
        transport: Transport | None = None,
    ) -> None:
        self.url = url.rstrip("/")
        self.token = token
        self.timeout = timeout
        self._transport: Transport = transport or _urllib_transport

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #
    def submit(
        self,
        task_name: str,
        *args: Any,
        kwargs: Mapping[str, Any] | None = None,
        queue: str | None = None,
        priority: int | None = None,
        delay: float | None = None,
        idempotency_key: str | None = None,
    ) -> Submission:
        """Submit a registered task; returns the created (or replayed) submission."""
        payload: dict[str, Any] = {
            "task_name": task_name,
            "args": list(args),
            "kwargs": dict(kwargs or {}),
        }
        optional = {
            "queue": queue,
            "priority": priority,
            "delay": delay,
            "idempotency_key": idempotency_key,
        }
        payload.update({key: value for key, value in optional.items() if value is not None})
        data = self._request("POST", "/submissions", payload=payload)
        return Submission.from_dict(data if isinstance(data, Mapping) else {})

    def status(self, submission_id: str) -> Submission:
        """Current status, result/error and timestamps of one submission."""
        data = self._request("GET", f"/submissions/{submission_id}")
        return Submission.from_dict(data if isinstance(data, Mapping) else {})

    def list(
        self,
        *,
        status: str | None = None,
        task: str | None = None,
        limit: int | None = None,
    ) -> list[Submission]:
        """Recent submissions, newest first, optionally filtered."""
        params: dict[str, Any] = {"status": status, "task": task, "limit": limit}
        data = self._request("GET", "/submissions", params=params)
        if not isinstance(data, list):
            return []
        return [
            Submission.from_dict(item) for item in data if isinstance(item, Mapping)
        ]

    def cancel(self, submission_id: str) -> Submission:
        """Cancel a pending submission; returns its updated state.

        A submission running in the service's own process is only asked to stop,
        so it may still be ``running`` in the returned state. One that runs in
        another worker process is refused with ``not_cancellable``.
        """
        data = self._request("DELETE", f"/submissions/{submission_id}")
        return Submission.from_dict(data if isinstance(data, Mapping) else {})

    # ------------------------------------------------------------------ #
    # Plumbing
    # ------------------------------------------------------------------ #
    def _request(
        self,
        method: str,
        path: str,
        *,
        payload: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        url = f"{self.url}/api{path}"
        if params:
            filtered = {key: value for key, value in params.items() if value is not None}
            if filtered:
                url = f"{url}?{urllib.parse.urlencode(filtered)}"
        headers: dict[str, str] = {"Accept": "application/json"}
        body: bytes | None = None
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        try:
            status_code, raw = self._transport(method, url, headers, body, self.timeout)
        except (urllib.error.URLError, OSError) as exc:
            raise RemoteError(
                f"could not reach {url}: {exc}", code="connection_error"
            ) from exc
        data: Any = None
        if raw:
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                data = None
        if status_code >= 400:
            error = data.get("error") if isinstance(data, dict) else None
            if not isinstance(error, dict):
                error = {}
            raise RemoteError(
                str(error.get("message") or f"HTTP {status_code}"),
                status_code=status_code,
                code=error.get("code"),
                hint=error.get("hint"),
            )
        return data
