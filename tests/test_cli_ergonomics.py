"""Ergonomics of the ``taskflow`` CLI: version, doctor, --json, errors and help."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import re
import sys
from pathlib import Path

import pytest

from taskflow import __version__

# Import the module itself (``taskflow.cli`` re-exports the ``main`` function).
cli_module = importlib.import_module("taskflow.cli.main")
cli_main = cli_module.main


def _run(capsys, *argv):
    code = cli_main(list(argv))
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_version_command_plain(capsys):
    code, out, err = _run(capsys, "version")
    assert code == 0
    assert out.strip() == f"taskflow {__version__}"
    assert err == ""


def test_version_command_json(capsys):
    code, out, _ = _run(capsys, "version", "--json")
    assert code == 0
    payload = json.loads(out)
    assert payload["name"] == "taskflow"
    assert payload["version"] == __version__
    assert "python" in payload


def _leaf_commands(parser, path=()):
    """Every complete command of the CLI with the arguments it requires."""
    groups = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not groups:
        required = []
        for action in parser._actions:
            if action.required:
                required += [*action.option_strings[:1], (action.choices or ["x"])[0]]
        yield [*path, *required]
    for group in groups:
        for name, sub in group.choices.items():
            yield from _leaf_commands(sub, (*path, name))


@pytest.mark.parametrize("command", list(_leaf_commands(cli_module._build_parser())), ids=" ".join)
def test_json_and_config_before_the_subcommand_reach_it(command):
    args = cli_module._build_parser().parse_args(["--json", "--config", "a.toml", *command])
    assert args.json is True
    assert args.config == "a.toml"
    args = cli_module._build_parser().parse_args(command)
    assert args.json is False
    assert args.config is None


def test_json_before_the_subcommand_prints_json(capsys):
    code, out, _ = _run(capsys, "--json", "version")
    assert code == 0
    assert json.loads(out)["version"] == __version__


def test_doctor_accepts_config_after_the_subcommand(capsys, tmp_path):
    config = tmp_path / "taskflow.toml"
    config.write_text("[taskflow]\nno_such_key = 1\n", encoding="utf-8")
    code, out, _ = _run(capsys, "doctor", "--config", str(config), "--json")
    assert code == 1
    assert "no_such_key" in json.dumps(json.loads(out)["checks"]["config"])


def test_version_flag(capsys):
    with pytest.raises(SystemExit) as excinfo:
        cli_main(["--version"])
    assert excinfo.value.code == 0
    assert capsys.readouterr().out.strip() == f"taskflow {__version__}"


def test_help_has_examples_and_exit_codes(capsys):
    with pytest.raises(SystemExit) as excinfo:
        cli_main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    assert "examples:" in out
    assert "taskflow doctor" in out
    assert "exit codes:" in out
    assert "TASKFLOW_DEBUG" in out
    codes = out.partition("exit codes:")[2].split("\n\n")[0]
    assert re.findall(r"^  (\d+) ", codes, re.M) == ["0", "1", "2", "3", "130"]


def test_doctor_reports_python_and_taskflow(capsys, monkeypatch):
    monkeypatch.setattr(cli_module, "_probe_module", lambda name: True)
    code, out, err = _run(capsys, "doctor")
    assert code == 0
    assert "python" in out
    assert __version__ in out
    assert "core is healthy" in out
    assert err == ""


def test_doctor_json_shape(capsys, monkeypatch):
    monkeypatch.setattr(cli_module, "_probe_module", lambda name: True)
    code, out, _ = _run(capsys, "doctor", "--json")
    assert code == 0
    payload = json.loads(out)
    assert payload["healthy"] is True
    assert payload["checks"]["python"]["status"] == "ok"
    assert payload["checks"]["taskflow"]["detail"] == __version__
    assert payload["hints"] == []


def test_doctor_missing_integrations_are_not_fatal(capsys, monkeypatch):
    monkeypatch.setattr(cli_module, "_probe_module", lambda name: False)
    code, out, _ = _run(capsys, "doctor")
    assert code == 0
    assert "optional integrations missing" in out
    assert "pip install" in out


def test_doctor_missing_web_and_tracing_extras_are_not_fatal(capsys, monkeypatch):
    missing = {"fastapi", "uvicorn", "opentelemetry"}
    monkeypatch.setattr(cli_module, "_probe_module", lambda name: name not in missing)
    code, out, _ = _run(capsys, "doctor", "--json")
    assert code == 0
    payload = json.loads(out)
    assert payload["healthy"] is True
    checks = payload["checks"]
    assert checks["fastapi"]["status"] == "optional"
    assert checks["fastapi"]["hint"] == "pip install 'aiotaskflow[web]'"
    assert checks["uvicorn"]["status"] == "optional"
    assert checks["uvicorn"]["hint"] == "pip install 'aiotaskflow[web]'"
    assert checks["opentelemetry"]["status"] == "optional"
    assert checks["opentelemetry"]["hint"] == "pip install 'aiotaskflow[tracing]'"
    assert "pip install 'aiotaskflow[web]'" in payload["hints"]
    assert "pip install 'aiotaskflow[tracing]'" in payload["hints"]


def test_doctor_text_lists_web_and_tracing_extras(capsys, monkeypatch):
    missing = {"fastapi", "uvicorn", "opentelemetry"}
    monkeypatch.setattr(cli_module, "_probe_module", lambda name: name not in missing)
    code, out, _ = _run(capsys, "doctor")
    assert code == 0
    assert "optional integrations missing" in out
    assert "pip install 'aiotaskflow[web]'" in out
    assert "pip install 'aiotaskflow[tracing]'" in out


def test_doctor_fails_on_unsupported_python(capsys, monkeypatch):
    monkeypatch.setattr(cli_module, "_REQUIRED_PYTHON", (99, 0))
    code, out, err = _run(capsys, "doctor")
    assert code == 1
    assert "python" in out
    assert "fail" in out
    assert "unhealthy" in err


def test_doctor_reports_invalid_config(tmp_path, capsys):
    config = tmp_path / "bad.toml"
    config.write_text("[taskflow]\ntimezone = 'Not/AZone'\n", encoding="utf-8")
    code, out, err = _run(capsys, "--config", str(config), "doctor")
    assert code == 1
    assert "config" in out
    assert str(config) in out
    assert "unhealthy" in err


def test_invalid_status_is_friendly(capsys):
    code, out, err = _run(capsys, "task", "list", "--status", "bogus")
    assert code == 1
    assert out == ""
    assert err.startswith("error:")
    assert "bogus" in err
    assert "hint:" in err
    assert "Traceback" not in err


def test_missing_task_is_friendly(capsys):
    code, out, err = _run(capsys, "task", "inspect", "no-such-id")
    assert code == 1
    assert out == ""
    assert err.startswith("error:")
    assert "not found" in err
    assert "Traceback" not in err


def test_destructive_schedule_delete_needs_yes(capsys):
    code, out, err = _run(capsys, "schedule", "delete", "no-such-id")
    assert code == 2
    assert out == ""
    assert "--yes" in err


def test_json_diagnose_is_machine_readable(capsys):
    code, out, _ = _run(capsys, "diagnose", "--json")
    assert code == 0
    payload = json.loads(out)
    assert isinstance(payload, dict)
    assert "generated_at" in payload


def test_config_validate_json(capsys):
    code, out, _ = _run(capsys, "config", "validate", "--json")
    assert code == 0
    assert json.loads(out) == {"valid": True}


def test_web_serve_parser_wiring():
    parser = cli_module._build_parser()
    args = parser.parse_args(["web", "serve"])
    assert args.command == "web"
    assert args.action == "serve"
    assert args.host is None  # decided by the environment, then the defaults
    assert args.port is None
    assert args.config is None


def test_web_serve_parser_accepts_options():
    parser = cli_module._build_parser()
    args = parser.parse_args(
        ["web", "serve", "--host", "0.0.0.0", "--port", "9000", "--config", "taskflow.toml"]
    )
    assert args.host == "0.0.0.0"
    assert args.port == 9000
    assert args.config == "taskflow.toml"


def test_web_serve_help_works_without_web_extra(capsys):
    # argparse handles --help before any uvicorn/webadmin import happens.
    with pytest.raises(SystemExit) as excinfo:
        cli_main(["web", "serve", "--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    assert "--host" in out
    assert "--port" in out
    assert "--config" in out


def test_web_serve_missing_extra_has_hint(capsys, monkeypatch):
    monkeypatch.setitem(sys.modules, "uvicorn", None)
    code, out, err = _run(capsys, "web", "serve")
    assert code == 1
    assert out == ""
    assert err.startswith("error:")
    assert "pip install 'aiotaskflow[web]'" in err
    assert "Traceback" not in err


def test_web_serve_invokes_uvicorn_factory(capsys, monkeypatch):
    import uvicorn

    calls = {}

    async def serve():
        calls["served"] = True

    def fake_run(app, **kwargs):
        calls["app"] = app
        calls.update(kwargs)
        # Like the real one, which cannot start inside a running event loop.
        asyncio.run(serve())

    monkeypatch.setattr(uvicorn, "run", fake_run)
    code, out, err = _run(capsys, "web", "serve", "--host", "0.0.0.0", "--port", "9000")
    assert code == 0
    assert out == ""
    assert err == ""
    assert calls == {
        "app": "taskflow.webadmin:create_app",
        "factory": True,
        "host": "0.0.0.0",
        "port": 9000,
        "served": True,
    }


@pytest.mark.parametrize("backend", ["redis", "postgres", "sqllite"])
@pytest.mark.parametrize(
    "command",
    [
        ("backend", "health"),
        ("config", "validate"),
        ("task", "list"),
        ("worker", "start"),
        ("scheduler", "start"),
    ],
    ids=" ".join,
)
def test_unsupported_backend_is_rejected(tmp_path, capsys, monkeypatch, command, backend):
    async def unexpected_start(self):
        raise AssertionError("the scheduler must not start")

    monkeypatch.setattr("taskflow.scheduler.scheduler.Scheduler.start", unexpected_start)
    config = tmp_path / "taskflow.toml"
    config.write_text(f'[taskflow]\nbackend = "{backend}"\n', encoding="utf-8")
    code, out, err = _run(capsys, "--config", str(config), *command)
    assert code == 1
    assert out == ""
    assert err.startswith(f"error: unsupported backend '{backend}'")
    assert "memory, sqlite" in err
    assert "hint:" in err


def test_doctor_reports_unsupported_backend(tmp_path, capsys):
    config = tmp_path / "taskflow.toml"
    config.write_text('[taskflow]\nbackend = "redis"\n', encoding="utf-8")
    code, out, _ = _run(capsys, "--config", str(config), "doctor", "--json")
    assert code == 1
    check = json.loads(out)["checks"]["config"]
    assert check["status"] == "fail"
    assert "unsupported backend 'redis'" in check["detail"]


@pytest.mark.parametrize("content", ["", 'backend = "memory"\n'])
def test_memory_backend_config_is_accepted(tmp_path, capsys, content):
    config = tmp_path / "taskflow.toml"
    config.write_text(f"[taskflow]\n{content}", encoding="utf-8")
    code, out, _ = _run(capsys, "--config", str(config), "config", "validate", "--json")
    assert code == 0
    assert json.loads(out) == {"valid": True}


@pytest.mark.parametrize(
    "path", ["deploy/compose/taskflow.toml", "examples/distributed/taskflow.toml"]
)
def test_shipped_configs_are_accepted(capsys, path):
    config = Path(__file__).resolve().parents[1] / path
    code, out, _ = _run(capsys, "--config", str(config), "doctor", "--json")
    assert code == 0
    assert json.loads(out)["checks"]["config"]["status"] == "ok"


@pytest.mark.parametrize(
    ("env", "argv", "expected"),
    [
        ({}, [], ("127.0.0.1", 8000)),
        ({"HOST": "0.0.0.0", "PORT": "9100"}, [], ("0.0.0.0", 9100)),
        ({"HOST": "0.0.0.0", "PORT": "9100"}, ["--port", "9200"], ("0.0.0.0", 9200)),
        ({"HOST": "0.0.0.0", "PORT": "9100"}, ["--host", "::1", "--port", "0"], ("::1", 0)),
    ],
)
def test_web_serve_address_is_flag_then_environment_then_default(
    capsys, monkeypatch, env, argv, expected
):
    import uvicorn

    calls = {}
    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: calls.update(kwargs))
    for name in ("HOST", "PORT"):
        monkeypatch.delenv(f"TASKFLOW_WEBADMIN_{name}", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(f"TASKFLOW_WEBADMIN_{name}", value)

    code, _, err = _run(capsys, "web", "serve", *argv)

    assert (code, err) == (0, "")
    assert (calls["host"], calls["port"]) == expected


def test_web_serve_reports_an_invalid_port_variable(capsys, monkeypatch):
    import uvicorn

    monkeypatch.setattr(uvicorn, "run", lambda app, **kwargs: None)
    monkeypatch.setenv("TASKFLOW_WEBADMIN_PORT", "http")
    code, _, err = _run(capsys, "web", "serve")
    assert code == 1
    assert err.startswith("error:")
    assert "TASKFLOW_WEBADMIN_PORT" in err
