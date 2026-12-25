"""``connect()`` of the Redis backends names the real cause of a failure."""

from __future__ import annotations

from typing import Any

import pytest

from taskflow.exceptions import BackendUnavailableError

redis_exceptions = pytest.importorskip("redis.exceptions")

from taskflow.backends.redis import RedisQueue  # noqa: E402


class _Client:
    """Answers PING; EVAL raises *error*."""

    def __init__(self, error: Exception) -> None:
        self._error = error

    async def ping(self) -> bool:
        return True

    async def eval(self, *args: Any) -> None:
        raise self._error


async def _connect_error(error: Exception) -> str:
    with pytest.raises(BackendUnavailableError) as excinfo:
        await RedisQueue(client=_Client(error)).connect()
    assert excinfo.value.__cause__ is error
    return str(excinfo.value)


@pytest.mark.parametrize(
    "reply",
    [
        "unknown command 'EVAL', with args beginning with: 'return 1' '0' ",
        "unknown command `eval`, with args beginning with: `return 1`, `0`, ",
    ],
)
async def test_missing_lua_is_reported_as_such(reply: str) -> None:
    message = await _connect_error(redis_exceptions.ResponseError(reply))
    assert "Lua scripting is not available" in message


@pytest.mark.parametrize(
    "error",
    [
        redis_exceptions.TimeoutError("Timeout reading from redis"),
        redis_exceptions.ConnectionError("Connection closed by server."),
        redis_exceptions.NoPermissionError(
            "this user has no permissions to run the 'eval' command"
        ),
    ],
)
async def test_other_errors_keep_their_cause(error: Exception) -> None:
    message = await _connect_error(error)
    assert "not available" not in message
    assert str(error) in message
