"""Unit tests: checkpoints (PRD 5.5) + payload redaction (SEC-004)."""

from __future__ import annotations

import pytest

from taskflow.backends.memory import MemoryPersistence
from taskflow.checkpoints import CheckpointError, CheckpointManager
from taskflow.secrets import SecretRef, redact_mapping


@pytest.fixture
def store() -> MemoryPersistence:
    return MemoryPersistence()


async def test_save_and_load_round_trip(store: MemoryPersistence) -> None:
    manager = CheckpointManager(invocation_id="inv1", task_name="import", store=store)
    assert await manager.load() is None  # fresh run: no checkpoint
    await manager.save({"batch": 42, "processed": 1000})
    checkpoint = await manager.load()
    assert checkpoint is not None
    assert checkpoint.payload == {"batch": 42, "processed": 1000}
    assert checkpoint.version == 1


async def test_atomic_upsert_latest_wins(store: MemoryPersistence) -> None:
    manager = CheckpointManager(invocation_id="inv2", task_name="import", store=store)
    await manager.save({"position": 1})
    await manager.save({"position": 2})
    checkpoint = await manager.load()
    assert checkpoint is not None
    assert checkpoint.payload == {"position": 2}


async def test_versioned_payloads(store: MemoryPersistence) -> None:
    manager = CheckpointManager(invocation_id="inv3", task_name="import", store=store)
    await manager.save({"format": "legacy"}, version=1)
    await manager.save({"format": "v2"}, version=2)
    checkpoint = await manager.load()
    assert checkpoint is not None
    assert checkpoint.version == 2


async def test_unserializable_payload_raises_checkpoint_error(store: MemoryPersistence) -> None:
    manager = CheckpointManager(invocation_id="inv4", task_name="import", store=store)
    with pytest.raises(CheckpointError, match="not JSON-serializable"):
        await manager.save({"bad": object()})


async def test_clear(store: MemoryPersistence) -> None:
    manager = CheckpointManager(invocation_id="inv5", task_name="import", store=store)
    await manager.save({"done": True})
    assert await manager.clear() is True
    assert await manager.load() is None


# -- redaction ---------------------------------------------------------------- #
def test_redact_declared_sensitive_keys() -> None:
    values = {"user_id": 7, "api_token": "super-secret", "note": "safe"}
    out = redact_mapping(values, sensitive_keys={"api_token"})
    assert out["api_token"] == "***"
    assert out["user_id"] == 7
    assert out["note"] == "safe"


def test_redact_secret_refs_and_heuristic_keys() -> None:
    values = {"password": "hunter2", "credentials": SecretRef("env:TOKEN"), "plain": "x"}
    out = redact_mapping(values)
    assert out["password"] == "***"
    assert out["credentials"] == "***"
    assert out["plain"] == "x"


def test_redact_is_case_insensitive_on_declared_keys() -> None:
    out = redact_mapping({"API_KEY": "v"}, sensitive_keys={"api_key"})
    assert out["API_KEY"] == "***"


@pytest.mark.parametrize("value", ["x", 4111, 1.5, ["abc"], ("abc",), {"v": "hunter2"}, [{"v": "x"}]])
@pytest.mark.parametrize("nested", [False, True])
def test_redact_hides_a_sensitive_value_of_any_type(value: object, nested: bool) -> None:
    values: dict[str, object] = {"password": value, "Tokens": value, "card": value, "plain": value}
    out = redact_mapping({"outer": values} if nested else values, sensitive_keys={"card"})
    shown = out["outer"] if nested else out
    assert shown == {"password": "***", "Tokens": "***", "card": "***", "plain": value}


def test_redact_shows_that_a_sensitive_looking_value_is_unset() -> None:
    values = {"password": None, "has_token": False}
    assert redact_mapping(values) == values
