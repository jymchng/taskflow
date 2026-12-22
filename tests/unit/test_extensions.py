"""Extension discovery and loading over the ``taskflow.plugins`` entry points."""

from __future__ import annotations

import json
from importlib import metadata
from types import ModuleType

import pytest

from taskflow.extensions import (
    ENTRY_POINT_GROUP,
    ExtensionInfo,
    discover_extensions,
    load_extension,
)


class _EntryPoint:
    """Minimal stand-in for :class:`importlib.metadata.EntryPoint`."""

    def __init__(
        self,
        name: str,
        value: str,
        group: str = ENTRY_POINT_GROUP,
        payload: object = None,
        error: Exception | None = None,
    ) -> None:
        self.name = name
        self.value = value
        self.group = group
        self._payload = payload
        self._error = error
        self.load_calls = 0

    def load(self) -> object:
        self.load_calls += 1
        if self._error is not None:
            raise self._error
        return self._payload


class _EntryPoints(list):
    """Minimal stand-in for :class:`importlib.metadata.EntryPoints`."""

    def select(self, *, group: str) -> _EntryPoints:
        return _EntryPoints(entry for entry in self if entry.group == group)


def _module(name: str, **attributes: object) -> ModuleType:
    module = ModuleType(name)
    for attribute, value in attributes.items():
        setattr(module, attribute, value)
    return module


def _install(monkeypatch: pytest.MonkeyPatch, *entry_points: _EntryPoint) -> None:
    collection = _EntryPoints(entry_points)
    monkeypatch.setattr(metadata, "entry_points", lambda: collection)


# -- discovery ---------------------------------------------------------------


def test_discover_empty_group(monkeypatch):
    _install(monkeypatch)
    assert discover_extensions() == []


def test_discover_reports_metadata(monkeypatch):
    module = _module(
        "example_plugin",
        __version__="1.2.3",
        __taskflow_versions__=">=0.2,<1",
        __taskflow_provides__=["triggers", "serializers"],
    )
    _install(monkeypatch, _EntryPoint("example", "example_plugin", payload=module))

    infos = discover_extensions()

    assert infos == [
        ExtensionInfo(
            name="example",
            version="1.2.3",
            taskflow_versions=">=0.2,<1",
            capabilities=["triggers", "serializers"],
            module="example_plugin",
        )
    ]
    assert infos[0].to_dict() == {
        "name": "example",
        "version": "1.2.3",
        "taskflow_versions": ">=0.2,<1",
        "capabilities": ["triggers", "serializers"],
        "module": "example_plugin",
        "error": None,
    }


def test_discover_defaults_when_metadata_is_absent(monkeypatch):
    _install(monkeypatch, _EntryPoint("bare", "bare_plugin", payload=_module("bare_plugin")))

    (info,) = discover_extensions()

    assert info.version == ""
    assert info.taskflow_versions == ""
    assert info.capabilities == []
    assert info.error is None


def test_discover_normalizes_metadata_types(monkeypatch):
    module = _module(
        "typed_plugin",
        __version__=2,
        __taskflow_versions__=0.2,
        __taskflow_provides__=("triggers", 3),
    )
    _install(monkeypatch, _EntryPoint("typed", "typed_plugin", payload=module))

    (info,) = discover_extensions()

    assert info.version == "2"
    assert info.taskflow_versions == "0.2"
    assert info.capabilities == ["triggers", "3"]


def test_discover_ignores_non_sequence_provides(monkeypatch):
    module = _module("string_plugin", __taskflow_provides__="triggers")
    _install(monkeypatch, _EntryPoint("string", "string_plugin", payload=module))

    (info,) = discover_extensions()

    assert info.capabilities == []


def test_discover_broken_entry_point_is_reported_without_raising(monkeypatch):
    error = ModuleNotFoundError("No module named 'missing_plugin'")
    _install(
        monkeypatch,
        _EntryPoint("broken", "missing_plugin", error=error),
        _EntryPoint("healthy", "healthy_plugin", payload=_module("healthy_plugin")),
    )

    infos = discover_extensions()

    assert [info.name for info in infos] == ["broken", "healthy"]
    assert infos[0].error == repr(error)
    assert infos[0].version == ""
    assert infos[1].error is None


def test_discover_sorts_by_name(monkeypatch):
    _install(
        monkeypatch,
        _EntryPoint("zeta", "zeta_plugin", payload=_module("zeta_plugin")),
        _EntryPoint("alpha", "alpha_plugin", payload=_module("alpha_plugin")),
    )

    assert [info.name for info in discover_extensions()] == ["alpha", "zeta"]


def test_discover_custom_group(monkeypatch):
    _install(
        monkeypatch,
        _EntryPoint("default", "default_plugin", payload=_module("default_plugin")),
        _EntryPoint(
            "custom", "custom_plugin", group="acme.plugins", payload=_module("custom_plugin")
        ),
    )

    default_infos = discover_extensions()
    custom_infos = discover_extensions(group="acme.plugins")

    assert [info.name for info in default_infos] == ["default"]
    assert [info.name for info in custom_infos] == ["custom"]


def test_discover_returns_empty_when_metadata_fails(monkeypatch):
    def boom():
        raise RuntimeError("metadata is unavailable")

    monkeypatch.setattr(metadata, "entry_points", boom)

    assert discover_extensions() == []


def test_discover_returns_empty_when_entry_points_cannot_select(monkeypatch):
    class _LegacyEntryPoints(dict):
        pass

    monkeypatch.setattr(metadata, "entry_points", lambda: _LegacyEntryPoints())

    assert discover_extensions() == []


# -- loading -----------------------------------------------------------------


def test_load_returns_module(monkeypatch):
    module = _module("plain_plugin")
    _install(monkeypatch, _EntryPoint("plain", "plain_plugin", payload=module))

    assert load_extension("plain") is module


def test_load_honors_taskflow_load(monkeypatch):
    calls: list[str] = []

    def loader() -> dict[str, str]:
        calls.append("called")
        return {"name": "loaded-plugin"}

    module = _module("loaded_plugin", __taskflow_load__=loader)
    _install(monkeypatch, _EntryPoint("loaded", "loaded_plugin", payload=module))

    assert load_extension("loaded") == {"name": "loaded-plugin"}
    assert calls == ["called"]


def test_load_ignores_non_callable_taskflow_load(monkeypatch):
    module = _module("attr_plugin", __taskflow_load__={"not": "callable"})
    _install(monkeypatch, _EntryPoint("attr", "attr_plugin", payload=module))

    assert load_extension("attr") is module


def test_load_unknown_name_raises_lookup_error(monkeypatch):
    _install(monkeypatch, _EntryPoint("known", "known_plugin", payload=_module("known_plugin")))

    with pytest.raises(LookupError, match="no taskflow extension named 'missing'"):
        load_extension("missing")


def test_load_propagates_import_error(monkeypatch):
    error = ImportError("plugin import failed")
    _install(monkeypatch, _EntryPoint("broken", "broken_plugin", error=error))

    with pytest.raises(ImportError, match="plugin import failed"):
        load_extension("broken")


def test_load_custom_group(monkeypatch):
    module = _module("custom_plugin")
    _install(
        monkeypatch,
        _EntryPoint("custom", "custom_plugin", group="acme.plugins", payload=module),
    )

    assert load_extension("custom", group="acme.plugins") is module
    with pytest.raises(LookupError):
        load_extension("custom")


# -- CLI ---------------------------------------------------------------------


def test_plugins_cli_json(monkeypatch, capsys):
    from taskflow.cli.main import main

    module = _module(
        "cli_plugin",
        __version__="0.3.0",
        __taskflow_versions__=">=0.2",
        __taskflow_provides__=["triggers"],
    )
    _install(monkeypatch, _EntryPoint("cli", "cli_plugin", payload=module))

    code = main(["plugins", "--json"])
    captured = capsys.readouterr()

    assert code == 0
    assert captured.err == ""
    assert json.loads(captured.out) == [
        {
            "name": "cli",
            "version": "0.3.0",
            "taskflow_versions": ">=0.2",
            "capabilities": ["triggers"],
            "module": "cli_plugin",
            "error": None,
        }
    ]


def test_plugins_cli_plain(monkeypatch, capsys):
    from taskflow.cli.main import main

    _install(monkeypatch, _EntryPoint("plain", "plain_plugin", payload=_module("plain_plugin")))

    code = main(["plugins"])
    captured = capsys.readouterr()

    assert code == 0
    assert captured.err == ""
    assert "name=plain" in captured.out
    assert "module=plain_plugin" in captured.out
