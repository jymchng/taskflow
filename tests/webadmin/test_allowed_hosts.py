"""The console answers only to its own host names (DNS rebinding)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings

LOCAL = [
    "localhost",
    "localhost:8000",
    "LOCALHOST.:8000",
    "console.localhost:3000",
    "127.0.0.1:8000",
    "192.168.1.5",
    "[::1]:8000",
    "[fe80::1]",
]
FOREIGN = [
    "evil.example",
    "evil.example:8000",
    "localhost.evil.example",
    "127.0.0.1.evil.example",
    "evillocalhost",
    "web:8000",
    "[::1].evil.example",
    "127.0.0.1:8000.evil.example",
    "localhost@evil.example",
    "",
]
NAMED = ("console.example", "*.internal.example")


def _client(tmp_path: Path, **options: Any) -> TestClient:
    return TestClient(create_app(Settings(data_dir=tmp_path / "data", **options)))


def _status(client: TestClient, host: str) -> int:
    return client.get("/api/openapi.json", headers={"Host": host}).status_code


@pytest.mark.parametrize("host", LOCAL)
@pytest.mark.parametrize("options", [{}, {"allowed_hosts": NAMED}, {"api_token": "t"}])
def test_localhost_and_addresses_always_pass(
    tmp_path: Path, options: dict[str, Any], host: str
) -> None:
    assert _status(_client(tmp_path, **options), host) == 200


@pytest.mark.parametrize("host", FOREIGN)
def test_other_names_are_refused_without_a_token(tmp_path: Path, host: str) -> None:
    client = _client(tmp_path)
    for method, path in (
        ("GET", "/api/openapi.json"),
        ("POST", "/api/submissions"),
        ("GET", "/"),
        ("GET", "/schedules"),
    ):
        response = client.request(method, path, headers={"Host": host})
        assert response.status_code == 400, response.text
        error = response.json()["error"]
        assert error["code"] == "host_not_allowed"
        assert "TASKFLOW_WEBADMIN_ALLOWED_HOSTS" in error["hint"]


@pytest.mark.parametrize("token", [None, "t"])
@pytest.mark.parametrize(
    ("host", "status"),
    [
        ("console.example", 200),
        ("Console.Example:443", 200),
        ("a.internal.example", 200),
        ("a.b.internal.example", 200),
        ("internal.example", 400),
        ("evilinternal.example", 400),
        ("sub.console.example", 400),
        ("evil.example", 400),
    ],
)
def test_the_setting_decides_with_and_without_a_token(
    tmp_path: Path, token: str | None, host: str, status: int
) -> None:
    client = _client(tmp_path, api_token=token, allowed_hosts=NAMED)
    assert _status(client, host) == status


@pytest.mark.parametrize("options", [{"api_token": "t"}, {"allowed_hosts": ("*",)}])
def test_a_token_or_a_star_allows_any_name(tmp_path: Path, options: dict[str, Any]) -> None:
    assert _status(_client(tmp_path, **options), "evil.example") == 200


def test_a_console_on_another_origin_can_read_the_refusal(tmp_path: Path) -> None:
    client = _client(tmp_path, cors_origins=("https://ui.example",))
    response = client.get(
        "/api/health", headers={"Host": "evil.example", "Origin": "https://ui.example"}
    )
    assert response.status_code == 400
    assert response.headers["access-control-allow-origin"] == "https://ui.example"


def test_hosts_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TASKFLOW_WEBADMIN_ALLOWED_HOSTS", " Web, *.Example.com. ,")
    assert Settings.from_env().allowed_hosts == ("web", "*.example.com")
    monkeypatch.setenv("TASKFLOW_WEBADMIN_ALLOWED_HOSTS", "")
    assert Settings.from_env().allowed_hosts == ()
    assert Settings(allowed_hosts=("::1", "[::1]", "10.0.0.5")).allowed_hosts
    assert Settings(allowed_hosts="web").allowed_hosts == ("web",)  # type: ignore[arg-type]


@pytest.mark.parametrize("host", ["https://a.example", "a.example:8000", "a.example/x", "a*.b"])
def test_an_entry_that_could_never_match_is_refused(host: str) -> None:
    with pytest.raises(ValueError, match="TASKFLOW_WEBADMIN_ALLOWED_HOSTS"):
        Settings(allowed_hosts=(host,))
