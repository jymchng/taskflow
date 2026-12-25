"""CLI configuration: flag > environment > file > default, for every command."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from pathlib import Path
from typing import Any

import pytest

from taskflow.config.settings import SchedulerConfig, WorkerConfig
from taskflow.exceptions import ConfigurationError

cli_module = importlib.import_module("taskflow.cli.main")
worker_module = importlib.import_module("taskflow.worker.worker")

#: setting -> (built-in default, file value, environment text, its parsed value)
WORKER_SETTINGS: dict[str, tuple[Any, Any, str, Any]] = {
    "queues": (("default",), ["a", "b"], "c, d", ("c", "d")),
    "concurrency": (10, 3, "7", 7),
    "lease_seconds": (300.0, 60.0, "90", 90.0),
    "heartbeat_interval": (30.0, 5.0, "7.5", 7.5),
    "poll_timeout": (1.0, 0.5, "0.25", 0.25),
    "drain_grace": (30.0, 12.0, "15", 15.0),
    "name": (None, "from-file", "from-env", "from-env"),
    "adaptive_concurrency": (False, True, "false", False),
    "min_concurrency": (1, 2, "3", 3),
    "max_concurrency": (64, 32, "48", 48),
    "target_latency": (0.25, 0.5, "0.75", 0.75),
}


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("TASKFLOW_"):
            monkeypatch.delenv(name)


@pytest.fixture
def write_config(tmp_path: Path):
    def _write(content: str) -> str:
        path = tmp_path / "taskflow.toml"
        path.write_text(content, encoding="utf-8")
        return str(path)

    return _write


@pytest.fixture(autouse=True)  # a missed validation must fail, not run a worker
def started_worker(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Run ``worker start`` up to the worker loop and record its settings."""
    seen: dict[str, Any] = {}
    original = worker_module.Worker.__init__

    def record(self, **kwargs: Any) -> None:
        adaptive = kwargs["adaptive"]
        seen.update(
            {name: kwargs[name] for name in WORKER_SETTINGS if name in kwargs},
            adaptive_concurrency=adaptive.enabled,
            min_concurrency=adaptive.min_concurrency,
            max_concurrency=adaptive.max_concurrency,
            target_latency=adaptive.target_latency,
        )
        original(self, **kwargs)

    async def stop_immediately(self) -> None:
        return None

    monkeypatch.setattr(worker_module.Worker, "__init__", record)
    monkeypatch.setattr(worker_module.Worker, "run", stop_immediately)
    return seen


def test_every_worker_setting_is_covered() -> None:
    assert set(WORKER_SETTINGS) == set(WorkerConfig.__dataclass_fields__)


@pytest.mark.parametrize("setting", WORKER_SETTINGS)
def test_worker_setting_precedence(setting, write_config, started_worker, monkeypatch) -> None:
    default, file_value, env_text, env_value = WORKER_SETTINGS[setting]

    assert cli_module.main(["worker", "start"]) == 0
    assert started_worker[setting] == default

    path = write_config(f"[taskflow.worker]\n{setting} = {json.dumps(file_value)}\n")
    assert cli_module.main(["--config", path, "worker", "start"]) == 0
    expected = tuple(file_value) if isinstance(file_value, list) else file_value
    assert started_worker[setting] == expected

    monkeypatch.setenv(f"TASKFLOW_WORKER_{setting.upper()}", env_text)
    assert cli_module.main(["--config", path, "worker", "start"]) == 0
    assert started_worker[setting] == env_value


def test_worker_flags_win(write_config, started_worker, monkeypatch) -> None:
    path = write_config('[taskflow.worker]\nconcurrency = 3\nqueues = ["a"]\n')
    monkeypatch.setenv("TASKFLOW_WORKER_CONCURRENCY", "7")
    monkeypatch.setenv("TASKFLOW_WORKER_QUEUES", "b")
    argv = ["--config", path, "worker", "start", "--concurrency", "9", "--queues", "c, d"]
    assert cli_module.main(argv) == 0
    assert started_worker["concurrency"] == 9
    assert started_worker["queues"] == ("c", "d")


def test_worker_falls_back_to_scheduler_settings(write_config, started_worker, monkeypatch) -> None:
    path = write_config(
        '[taskflow]\ndefault_queue = "reports"\nworker_concurrency = 4\n'
        "worker_heartbeat_timeout = 40\n"
    )
    assert cli_module.main(["--config", path, "worker", "start"]) == 0
    assert started_worker["queues"] == ("reports",)
    assert started_worker["concurrency"] == 4
    assert started_worker["heartbeat_interval"] == 10

    monkeypatch.setenv("TASKFLOW_DEFAULT_QUEUE", "urgent")
    assert cli_module.main(["--config", path, "worker", "start"]) == 0
    assert started_worker["queues"] == ("urgent",)


@pytest.mark.parametrize(
    ("section", "limit"),
    [
        ("concurrency = 25", 25),
        ("concurrency = 4\nadaptive_concurrency = true\nmax_concurrency = 32", 32),
    ],
)
async def test_executor_allows_the_configured_concurrency(write_config, section, limit) -> None:
    path = write_config(f"[taskflow.worker]\n{section}\n")
    scheduler = await cli_module._build_scheduler(cli_module._load_config(path))
    running = 0
    everyone = asyncio.Event()

    async def attempt() -> None:
        nonlocal running
        async with scheduler.executor._semaphore:
            running += 1
            if running == limit:
                everyone.set()
            await everyone.wait()

    await asyncio.wait_for(asyncio.gather(*(attempt() for _ in range(limit))), timeout=5)


@pytest.mark.parametrize("command", ["worker", "scheduler"])
def test_start_commands_read_scheduler_environment(command, monkeypatch) -> None:
    """``scheduler start`` and ``worker start`` both honour ``TASKFLOW_*``."""
    seen: list[SchedulerConfig] = []

    class Built(Exception):
        pass

    async def capture(loaded: Any) -> None:
        seen.append(loaded.scheduler)
        raise Built("stop here")

    monkeypatch.setattr(cli_module, "_build_scheduler", capture)
    monkeypatch.setenv("TASKFLOW_TICK_INTERVAL", "0.2")
    assert cli_module.main([command, "start"]) == 1
    assert seen[0].tick_interval == 0.2


def test_config_show_merges_environment_and_file(write_config, capsys, monkeypatch) -> None:
    path = write_config(
        '[taskflow]\ndefault_queue = "file"\ntick_interval = 2.5\n[taskflow.worker]\nconcurrency = 3\n'
    )
    monkeypatch.setenv("TASKFLOW_DEFAULT_QUEUE", "env")
    monkeypatch.setenv("TASKFLOW_QUEUE_LIMITS", '{"env": 2}')
    assert cli_module.main(["--config", path, "config", "show", "--json"]) == 0
    shown = json.loads(capsys.readouterr().out)
    assert shown["default_queue"] == "env"
    assert shown["queue_limits"] == {"env": 2}
    assert shown["tick_interval"] == 2.5
    assert shown["worker_concurrency"] == 3


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("TASKFLOW_WORKER_CONCURRENCY", "many", "TASKFLOW_WORKER_CONCURRENCY must be an integer"),
        ("TASKFLOW_WORKER_CONCURRENCY", "0", "concurrency must be > 0"),
        ("TASKFLOW_WORKER_POLL_TIMEOUT", "soon", "TASKFLOW_WORKER_POLL_TIMEOUT must be a number"),
        ("TASKFLOW_WORKER_ADAPTIVE_CONCURRENCY", "maybe", "must be true or false"),
        ("TASKFLOW_WORKER_QUEUES", "bad queue", "not a valid queue name"),
        ("TASKFLOW_QUEUE_LIMITS", "3", "TASKFLOW_QUEUE_LIMITS must be a JSON object"),
    ],
)
@pytest.mark.parametrize("command", [("worker", "start"), ("config", "validate")], ids=" ".join)
def test_invalid_environment_is_rejected(
    command, name, value, message, capsys, monkeypatch
) -> None:
    monkeypatch.setenv(name, value)
    _assert_rejected(capsys, message, *command)
    assert cli_module.main(["doctor"]) == 1
    assert message in capsys.readouterr().out


@pytest.mark.parametrize(
    ("content", "message"),
    [
        (
            '[taskflow.worker]\nconcurrency = "three"\n',
            "WorkerConfig.concurrency must be an integer",
        ),
        ("[taskflow.worker]\nconcurrency = true\n", "WorkerConfig.concurrency must be an integer"),
        ("[taskflow.worker]\nconcurrency = 0\n", "concurrency must be > 0"),
        ("[taskflow.worker]\nqueues = []\n", "at least one queue"),
        ("[taskflow.worker]\nmin_concurrency = 9\nmax_concurrency = 8\n", "max_concurrency"),
        ("[taskflow]\nworker = 3\n", "'worker' must be a table"),
        ('[taskflow]\ntick_interval = "fast"\n', "SchedulerConfig.tick_interval must be a number"),
    ],
)
def test_invalid_file_value_is_rejected(content, message, write_config, capsys) -> None:
    _assert_rejected(capsys, message, "--config", write_config(content), "worker", "start")


@pytest.mark.parametrize("flags", [("--concurrency", "0"), ("--queues", ",")], ids=" ".join)
def test_invalid_flag_is_rejected(flags, capsys) -> None:
    _assert_rejected(
        capsys, "WorkerConfig" if flags[1] == "0" else "queue", "worker", "start", *flags
    )


@pytest.mark.parametrize("command", [("worker", "start"), ("config", "validate")], ids=" ".join)
def test_unknown_worker_key_is_rejected(write_config, command, capsys) -> None:
    path = write_config("[taskflow.worker]\nconcurency = 3\nqueue = 'a'\n")
    message = "unknown WorkerConfig fields: ['concurency', 'queue']"
    _assert_rejected(capsys, message, "--config", path, *command)
    assert cli_module.main(["--config", path, "doctor"]) == 1
    assert message in capsys.readouterr().out


UNUSED_VARIABLES = {"TASKFLOW_BACKEND": "backend", "TASKFLOW_SQLITE_PATH": "sqlite_path"}


@pytest.mark.parametrize("variable", UNUSED_VARIABLES)
@pytest.mark.parametrize("command", [("config", "show"), ("doctor",), ("task", "list")])
def test_unused_backend_variable_warns(variable, command, monkeypatch, capsys) -> None:
    assert cli_module.main([*command, "--json"]) == 0
    before = capsys.readouterr()
    assert "warning:" not in before.err

    monkeypatch.setenv(variable, "secret-value")
    assert cli_module.main([*command, "--json"]) == 0
    captured = capsys.readouterr()
    assert json.loads(captured.out) == json.loads(before.out)
    assert captured.err.count("warning:") == 1
    assert f"warning: {variable} is set but not used" in captured.err
    assert f"`{UNUSED_VARIABLES[variable]}`" in captured.err
    assert "secret-value" not in captured.err


def test_empty_backend_variable_does_not_warn(monkeypatch, capsys) -> None:
    monkeypatch.setenv("TASKFLOW_BACKEND", "")
    assert cli_module.main(["config", "validate"]) == 0
    assert capsys.readouterr().err == ""


def _assert_rejected(capsys, message: str, *argv: str) -> None:
    assert cli_module.main(list(argv)) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("error: ")
    assert message in captured.err
    assert "hint:" in captured.err


def test_library_env_loaders_share_the_parser(monkeypatch) -> None:
    monkeypatch.setenv("TASKFLOW_QUEUE_LIMITS", '{"reports": 2}')
    monkeypatch.setenv("TASKFLOW_WORKER_QUEUES", "a,b")
    monkeypatch.setenv("TASKFLOW_WORKER_CONCURRENCY", "6")
    assert SchedulerConfig.from_env().queue_limits == {"reports": 2}
    assert WorkerConfig.from_env() == WorkerConfig(queues=("a", "b"), concurrency=6)
    monkeypatch.setenv("TASKFLOW_ENGINE_ENABLED", "maybe")
    with pytest.raises(ConfigurationError, match="TASKFLOW_ENGINE_ENABLED"):
        SchedulerConfig.from_env()
