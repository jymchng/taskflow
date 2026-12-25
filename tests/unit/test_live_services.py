"""Live tests skip without services, except in the CI job that must run them."""

from __future__ import annotations

from pathlib import Path

import pytest
from tests.contract import services

HELPERS = pytest.mark.parametrize(
    ("require", "url_env"),
    [
        pytest.param(services.require_redis, services.REDIS_URL_ENV, marks=pytest.mark.redis),
        pytest.param(
            services.require_postgres, services.POSTGRES_URL_ENV, marks=pytest.mark.postgres
        ),
    ],
)


@HELPERS
@pytest.mark.parametrize("missing", ["unset", "empty", "driver"])
def test_missing_service_skips_unless_required(monkeypatch, require, url_env, missing):
    monkeypatch.setenv(url_env, "" if missing == "empty" else "scheme://host/0")
    if missing == "unset":
        monkeypatch.delenv(url_env)
    elif missing == "driver":
        monkeypatch.setattr("importlib.util.find_spec", lambda name: None)
    reason = "install" if missing == "driver" else url_env

    monkeypatch.delenv(services.REQUIRE_ENV, raising=False)
    with pytest.raises(pytest.skip.Exception, match=reason):
        require()
    monkeypatch.setenv(services.REQUIRE_ENV, "1")
    with pytest.raises(pytest.fail.Exception, match=reason):
        require()


@pytest.mark.parametrize("require", [services.require_redis, services.require_postgres])
def test_live_test_without_its_marker_fails(require):
    with pytest.raises(pytest.fail.Exception, match=r"pytest\.mark\."):
        require()


def test_ci_runs_all_live_tests_and_requires_the_services():
    yaml = pytest.importorskip("yaml")
    path = Path(__file__).parents[2] / ".github/workflows/ci.yml"
    job = yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"]["contract-services"]
    assert job["env"][services.REQUIRE_ENV] == "1"
    assert job["env"][services.REDIS_URL_ENV] and job["env"][services.POSTGRES_URL_ENV]
    [command] = [step["run"] for step in job["steps"] if "pytest" in step.get("run", "")]
    assert 'pytest tests -m "redis or postgres"' in command
