"""Backend health reports and connection errors never show the password."""

from __future__ import annotations

import pytest
from tests.contract.services import fake_redis_client

from taskflow import Scheduler
from taskflow.exceptions import BackendUnavailableError
from taskflow.secrets import redact_url


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        ("redis://localhost:6379/0", "redis://localhost:6379/0"),
        ("redis://:S3cret@cache:6379/0", "redis://:***@cache:6379/0"),
        ("rediss://app:S3cret@cache/0", "rediss://app:***@cache/0"),
        ("redis://cache/0?password=S3cret&db=1", "redis://cache/0?password=***&db=1"),
        ("postgresql://app@db/x", "postgresql://app@db/x"),
        # Not escaped as it should be: still hidden as a whole.
        ("postgresql://app:S3@cr/et@db/x", "postgresql://app:***@db/x"),
        ("host=db password=S3cret dbname=x", "host=db password=*** dbname=x"),
        (r"password = 'S3 \'cret' host=db", "password = *** host=db"),
        ("host=db password = 'S3://cret@x'", "host=db password = ***"),
        (r"password=S3\ cret host=db", "password=*** host=db"),
    ],
)
def test_redact_url_hides_only_the_password(url: str, shown: str) -> None:
    assert redact_url(url) == shown


async def test_redis_health_hides_the_password() -> None:
    from taskflow.backends.redis import RedisQueue

    queue = RedisQueue("redis://:S3cret@cache:6379/0", client=fake_redis_client())
    report = await Scheduler(queue=queue).health()
    assert report["checks"]["queue"] == {
        "healthy": True,
        "backend": "redis",
        "url": "redis://:***@cache:6379/0",
    }


async def test_redis_connection_error_hides_the_password() -> None:
    from taskflow.backends.redis import RedisQueue

    queue = RedisQueue("redis://:S3cret@127.0.0.1:1/0")  # nothing listens there
    with pytest.raises(BackendUnavailableError, match="cannot reach Redis at") as caught:
        await queue.connect()
    assert "S3cret" not in str(caught.value)


async def test_postgres_connection_error_hides_the_password(monkeypatch) -> None:
    psycopg_pool = pytest.importorskip("psycopg_pool")
    from taskflow.backends.postgres import PostgresQueue

    class UnreachablePool:
        def __init__(self, *args: object, **kwargs: object) -> None: ...

        async def open(self, **kwargs: object) -> None:
            raise TimeoutError("pool initialization incomplete after 15.0 sec")

    monkeypatch.setattr(psycopg_pool, "AsyncConnectionPool", UnreachablePool)
    queue = PostgresQueue("postgresql://app:S3cret@db:5432/x")
    with pytest.raises(BackendUnavailableError, match="cannot reach PostgreSQL at") as caught:
        await queue.connect()
    assert "S3cret" not in str(caught.value)
    assert "S3cret" not in str(await queue.health())
