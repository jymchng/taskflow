"""SPA serving tests: production is a single process."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from taskflow.webadmin import create_app
from taskflow.webadmin.settings import Settings


def _dist(tmp_path: Path) -> Path:
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text('<!doctype html><div id="app"></div>', encoding="utf-8")
    (dist / "assets" / "app.js").write_text("console.log('hello')", encoding="utf-8")
    return dist


def test_spa_fallback_and_assets(tmp_path: Path) -> None:
    settings = Settings(
        data_dir=tmp_path / "data",
        web_dist_dir=_dist(tmp_path),
        scheduler_enabled=False,
    )
    app = create_app(settings)
    with TestClient(app, base_url="http://localhost") as client:
        root = client.get("/")
        assert root.status_code == 200
        assert 'id="app"' in root.text
        deep = client.get("/schedules/abc")
        assert deep.status_code == 200
        assert 'id="app"' in deep.text
        asset = client.get("/assets/app.js")
        assert asset.status_code == 200
        assert "console.log" in asset.text
        api = client.get("/api/unknown")
        assert api.status_code == 404
        assert api.json()["error"]["code"] == "not_found"


def test_missing_dist_returns_error_envelope(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path / "data", scheduler_enabled=False)
    app = create_app(settings)
    with TestClient(app, base_url="http://localhost") as client:
        response = client.get("/dashboard")
        assert response.status_code == 404
        assert response.json()["error"]["code"] == "not_found"


def test_cache_headers_for_shell_and_hashed_assets(tmp_path: Path) -> None:
    settings = Settings(
        data_dir=tmp_path / "data",
        web_dist_dir=_dist(tmp_path),
        scheduler_enabled=False,
    )
    app = create_app(settings)
    with TestClient(app, base_url="http://localhost") as client:
        asset = client.get("/assets/app.js")
        assert asset.status_code == 200
        assert asset.headers["cache-control"] == "public, max-age=31536000, immutable"

        # The shell is revalidated on every load: a deploy changes index.html
        # under a stable URL, so it must never be served heuristically from cache.
        for path in ("/", "/schedules/abc", "/index.html"):
            shell = client.get(path)
            assert shell.status_code == 200, path
            assert shell.headers["cache-control"] == "no-cache", path

        # no-cache still allows cheap 304 revalidation through the ETag.
        etag = client.get("/").headers["etag"]
        revalidated = client.get("/", headers={"if-none-match": etag})
        assert revalidated.status_code == 304


@pytest.mark.parametrize("prefix", ["/", "/schedules/", "/assets/"])
@pytest.mark.parametrize("name", ["%00", "a%00b", "a" * 5000], ids=["nul", "inner-nul", "long"])
def test_a_path_no_file_can_have_is_not_found(tmp_path: Path, prefix: str, name: str) -> None:
    settings = Settings(
        data_dir=tmp_path / "data", web_dist_dir=_dist(tmp_path), scheduler_enabled=False
    )
    with TestClient(
        create_app(settings), base_url="http://localhost", raise_server_exceptions=False
    ) as client:
        response = client.get(prefix + name)
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "not_found"
