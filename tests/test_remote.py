"""Tests for the remote submission client (taskflow.remote).

A tiny in-process HTTP server stands in for the webadmin service so the
client's real ``urllib`` transport, auth header, JSON encoding and error
envelope handling are exercised without external services.
"""

from __future__ import annotations

import json
import socket
import threading
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from taskflow.cli.main import main as cli_main
from taskflow.remote import RemoteClient, RemoteError, Submission

TOKEN = "secret-token"


@dataclass
class StubState:
    submissions: dict[str, dict[str, Any]] = field(default_factory=dict)
    requests: list[dict[str, Any]] = field(default_factory=list)
    next_id: int = 0


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int]) -> None:
        super().__init__(address, _Handler)
        self.state = StubState()


class _Handler(BaseHTTPRequestHandler):
    server: _Server

    def log_message(self, *args: Any) -> None:  # silence test output
        pass

    # -- helpers ---------------------------------------------------------
    def _send_json(self, status: int, payload: Any) -> None:
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _error(self, status: int, code: str, message: str, hint: str | None = None) -> None:
        error: dict[str, Any] = {"code": code, "message": message}
        if hint:
            error["hint"] = hint
        self._send_json(status, {"error": error})

    def _body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if not length:
            return {}
        return json.loads(self.rfile.read(length))

    def _record(self, body: Any = None) -> None:
        self.server.state.requests.append(
            {
                "method": self.command,
                "path": self.path,
                "headers": dict(self.headers),
                "body": body,
            }
        )

    def _authorized(self) -> bool:
        header = self.headers.get("Authorization")
        if not header:
            self._error(401, "authentication_required", "missing token")
            return False
        scheme, _, value = header.partition(" ")
        if scheme.lower() != "bearer" or value != TOKEN:
            self._error(403, "invalid_token", "bad token")
            return False
        return True

    # -- routes ----------------------------------------------------------
    def do_POST(self) -> None:
        body = self._body()
        self._record(body)
        if not self._authorized():
            return
        if urllib.parse.urlsplit(self.path).path != "/api/submissions":
            self._error(404, "not_found", "no route")
            return
        state = self.server.state
        submission_id = f"inv_{state.next_id}"
        state.next_id += 1
        record = {
            "id": submission_id,
            "invocation_id": submission_id,
            "task_name": body["task_name"],
            "status": "queued",
            "queue": body.get("queue") or "default",
            "priority": body.get("priority") or 0,
            "submitted_at": "2026-12-21T12:00:00Z",
            "scheduled_at": None,
            "started_at": None,
            "finished_at": None,
            "attempts": 0,
            "result": None,
            "error": None,
        }
        state.submissions[submission_id] = record
        self._send_json(201, record)

    def do_GET(self) -> None:
        self._record()
        if not self._authorized():
            return
        parsed = urllib.parse.urlsplit(self.path)
        state = self.server.state
        if parsed.path == "/api/submissions":
            query = urllib.parse.parse_qs(parsed.query)
            items = list(state.submissions.values())
            if "status" in query:
                items = [item for item in items if item["status"] == query["status"][0]]
            if "task" in query:
                items = [item for item in items if item["task_name"] == query["task"][0]]
            self._send_json(200, list(reversed(items)))
            return
        prefix = "/api/submissions/"
        if parsed.path.startswith(prefix):
            submission_id = parsed.path[len(prefix) :]
            record = state.submissions.get(submission_id)
            if record is None:
                self._error(404, "submission_not_found", f"{submission_id} does not exist")
            else:
                self._send_json(200, record)
            return
        self._error(404, "not_found", "no route")

    def do_DELETE(self) -> None:
        self._record()
        if not self._authorized():
            return
        parsed = urllib.parse.urlsplit(self.path)
        prefix = "/api/submissions/"
        if not parsed.path.startswith(prefix):
            self._error(404, "not_found", "no route")
            return
        submission_id = parsed.path[len(prefix) :]
        record = self.server.state.submissions.get(submission_id)
        if record is None:
            self._error(404, "submission_not_found", f"{submission_id} does not exist")
            return
        if record["status"] in ("succeeded", "failed", "cancelled", "timed_out"):
            self._error(
                409,
                "not_cancellable",
                f"already {record['status']}",
                hint="only pending, queued or retrying submissions can be cancelled",
            )
            return
        record["status"] = "cancelled"
        self._send_json(200, record)


@pytest.fixture
def server() -> Iterator[_Server]:
    httpd = _Server(("127.0.0.1", 0))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield httpd
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


@pytest.fixture
def base_url(server: _Server) -> str:
    host, port = server.server_address[:2]
    return f"http://{host}:{port}"


@pytest.fixture
def client(base_url: str) -> RemoteClient:
    return RemoteClient(base_url, TOKEN)


def test_submit_sends_payload_and_auth(client: RemoteClient, server: _Server) -> None:
    submission = client.submit(
        "echo",
        "hello",
        5,
        kwargs={"times": 2},
        queue="batch",
        priority=3,
        delay=1.5,
        idempotency_key="key-1",
    )
    assert isinstance(submission, Submission)
    assert submission.id == "inv_0"
    assert submission.invocation_id == "inv_0"
    assert submission.task_name == "echo"
    assert submission.status == "queued"
    assert submission.queue == "batch"
    assert submission.priority == 3
    assert submission.submitted_at is not None
    assert submission.submitted_at.tzinfo is not None

    request = server.state.requests[-1]
    assert request["method"] == "POST"
    assert request["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert request["body"] == {
        "task_name": "echo",
        "args": ["hello", 5],
        "kwargs": {"times": 2},
        "queue": "batch",
        "priority": 3,
        "delay": 1.5,
        "idempotency_key": "key-1",
    }


def test_status_list_and_cancel(client: RemoteClient, server: _Server) -> None:
    first = client.submit("echo", "a")
    second = client.submit("boom")

    assert client.status(first.id).id == first.id
    assert {item.id for item in client.list()} == {first.id, second.id}
    assert [item.id for item in client.list(task="boom")] == [second.id]
    client.list(limit=1)
    assert "limit=1" in server.state.requests[-1]["path"]

    cancelled = client.cancel(first.id)
    assert cancelled.status == "cancelled"
    with pytest.raises(RemoteError) as caught:
        client.cancel(first.id)
    assert caught.value.status_code == 409
    assert caught.value.code == "not_cancellable"


def test_missing_token_is_reported(base_url: str) -> None:
    with pytest.raises(RemoteError) as caught:
        RemoteClient(base_url).submit("echo", "x")
    assert caught.value.status_code == 401
    assert caught.value.code == "authentication_required"


def test_wrong_token_is_reported(base_url: str) -> None:
    with pytest.raises(RemoteError) as caught:
        RemoteClient(base_url, "wrong").submit("echo", "x")
    assert caught.value.status_code == 403
    assert caught.value.code == "invalid_token"


def test_error_envelope_is_mapped(client: RemoteClient) -> None:
    with pytest.raises(RemoteError) as caught:
        client.status("inv_missing")
    assert caught.value.status_code == 404
    assert caught.value.code == "submission_not_found"
    assert "inv_missing" in str(caught.value)


def test_connection_error_is_wrapped() -> None:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    with pytest.raises(RemoteError) as caught:
        RemoteClient(f"http://127.0.0.1:{port}", TOKEN).status("x")
    assert caught.value.code == "connection_error"


def test_submission_from_dict_tolerates_unknown_fields() -> None:
    submission = Submission.from_dict(
        {
            "id": "inv_1",
            "task_name": "echo",
            "status": "succeeded",
            "submitted_at": "2026-12-21T12:00:00Z",
            "result": "ok",
            "future_field": 42,
        }
    )
    assert submission.invocation_id == "inv_1"
    assert submission.submitted_at is not None
    assert submission.result == "ok"
    assert submission.extra == {"future_field": 42}


# --------------------------------------------------------------------- #
# CLI: taskflow remote cancel
# --------------------------------------------------------------------- #
def _run_cli(capsys: pytest.CaptureFixture[str], *argv: str) -> tuple[int, str, str]:
    code = cli_main(list(argv))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def _unused_base_url() -> str:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return f"http://127.0.0.1:{port}"


def test_cli_cancel_prints_updated_submission(
    base_url: str, client: RemoteClient, server: _Server, capsys: pytest.CaptureFixture[str]
) -> None:
    submission = client.submit("echo", "x")

    code, out, err = _run_cli(
        capsys, "remote", "cancel", submission.id, "--url", base_url, "--token", TOKEN
    )

    assert code == 0
    assert err == ""
    assert f"id={submission.id}" in out
    assert "status=cancelled" in out
    assert server.state.requests[-1]["method"] == "DELETE"


def test_cli_cancel_json_is_machine_readable(
    base_url: str, client: RemoteClient, capsys: pytest.CaptureFixture[str]
) -> None:
    submission = client.submit("echo", "x")

    code, out, err = _run_cli(
        capsys,
        "remote",
        "cancel",
        submission.id,
        "--url",
        base_url,
        "--token",
        TOKEN,
        "--json",
    )

    assert code == 0
    assert err == ""
    payload = json.loads(out)
    assert payload["id"] == submission.id
    assert payload["status"] == "cancelled"


def test_cli_cancel_not_cancellable_exits_1_with_hint(
    base_url: str, client: RemoteClient, capsys: pytest.CaptureFixture[str]
) -> None:
    submission = client.submit("echo", "x")
    client.cancel(submission.id)

    code, out, err = _run_cli(
        capsys, "remote", "cancel", submission.id, "--url", base_url, "--token", TOKEN
    )

    assert code == 1
    assert out == ""
    assert err.startswith("error:")
    assert "not_cancellable" not in err  # the friendly message, not the code
    assert "already cancelled" in err
    assert "hint:" in err
    assert "Traceback" not in err


def test_cli_cancel_connection_error_exits_1(capsys: pytest.CaptureFixture[str]) -> None:
    code, out, err = _run_cli(
        capsys, "remote", "cancel", "inv_1", "--url", _unused_base_url()
    )

    assert code == 1
    assert out == ""
    assert err.startswith("error:")
    assert "could not reach" in err
    assert "Traceback" not in err


def test_cli_cancel_without_url_is_a_usage_error(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TASKFLOW_REMOTE_URL", raising=False)

    code, out, err = _run_cli(capsys, "remote", "cancel", "inv_1")

    assert code == 2
    assert out == ""
    assert "--url is required" in err
    assert "hint:" in err


@pytest.fixture
def redirecting() -> Iterator[Callable[[str], str]]:
    """Start servers that redirect every GET to a given root."""
    servers: list[ThreadingHTTPServer] = []

    def start(target: str) -> str:
        class Redirect(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                self.send_response(302)
                self.send_header("Location", target + self.path)
                self.end_headers()

            def log_message(self, *args: Any) -> None:
                pass

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), Redirect)
        servers.append(httpd)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{httpd.server_address[1]}"

    yield start
    for httpd in servers:
        httpd.shutdown()
        httpd.server_close()


def test_token_is_not_sent_to_the_target_of_a_redirect(
    base_url: str, server: _Server, redirecting: Callable[[str], str]
) -> None:
    with pytest.raises(RemoteError) as caught:
        RemoteClient(redirecting(base_url), TOKEN).list()
    assert caught.value.status_code == 401
    [request] = server.state.requests
    assert request["path"] == "/api/submissions"
    assert "Authorization" not in request["headers"]


@pytest.mark.parametrize(
    ("source", "target", "kept"),
    [
        ("https://a.test/x", "https://a.test/y", True),
        ("https://a.test/x", "https://a.test:443/y", True),
        ("http://a.test/x", "https://A.test/x", True),
        ("http://a.test:8000/x", "http://a.test:9000/x", False),
        ("http://a.test:8000/x", "https://a.test/x", False),
        ("https://a.test/x", "http://a.test/x", False),
        ("https://a.test/x", "https://b.test/x", False),
        ("https://a.test/x", "https://a.test.b.test/x", False),
    ],
)
def test_token_stays_with_the_same_server(source: str, target: str, kept: bool) -> None:
    from taskflow.remote import _SameServerToken

    request = urllib.request.Request(source, headers={"Authorization": f"Bearer {TOKEN}"})
    redirected = _SameServerToken().redirect_request(request, None, 302, "", {}, target)
    assert redirected is not None
    assert redirected.has_header("Authorization") is kept
