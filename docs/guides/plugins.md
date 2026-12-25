# Guides: extensions and plugins

A taskflow extension is a Python distribution that registers itself under
the `taskflow.plugins` entry-point group. Discovery and loading are
**explicit and observable**: nothing is imported at taskflow import time, and
every load attempt either returns a payload or reports an error. The
implementation lives in `src/taskflow/extensions.py`.

## Authoring an extension package

An extension is an ordinary Python package with one entry point. There is no
base class to inherit and no registration decorator.

```text
my-taskflow-plugin/
├── pyproject.toml
└── src/
    └── my_taskflow_plugin/
        └── __init__.py
```

```toml
# pyproject.toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "my-taskflow-plugin"
version = "1.0.0"
dependencies = ["aiotaskflow>=0.4"]

[project.entry-points."taskflow.plugins"]
my-plugin = "my_taskflow_plugin"
```

The package on PyPI is named `aiotaskflow`; a dependency on `taskflow` would
install OpenStack's library over it. The entry-point group stays `taskflow.plugins`.

Install it (`pip install -e .`) and taskflow can discover it. The entry-point
name (`my-plugin`) is the identity used by `load_extension()`, and the value is
whatever `importlib.metadata.EntryPoint.load()` can resolve: a module
(`my_taskflow_plugin`) or an attribute (`my_taskflow_plugin:extension`).

## Payload contract

The object resolved by the entry point is the extension payload. It is
usually a module, but any object works. Discovery reads these optional
attributes from it:

| Attribute | Type | Effect |
|---|---|---|
| `__version__` | any | Stringified into `ExtensionInfo.version`; `""` when absent. |
| `__taskflow_versions__` | any | Stringified into `ExtensionInfo.taskflow_versions`; a specifier string such as `">=0.2,<1"` is conventional. taskflow reports it but does not enforce it, so check it yourself if compatibility matters. |
| `__taskflow_provides__` | list or tuple | Each item is stringified into `ExtensionInfo.capabilities`. Other types (for example a bare string) are ignored. |
| `__taskflow_load__` | callable | When present and callable, `load_extension()` returns `__taskflow_load__()` instead of the payload object. |

A conventional registration mapping returned by `__taskflow_load__` looks
like this:

```python
# my_taskflow_plugin/__init__.py
__version__ = "1.0.0"
__taskflow_versions__ = ">=0.2"
__taskflow_provides__ = ["triggers", "serializers"]


def __taskflow_load__():
    return {
        "name": "my-plugin",
        "version": __version__,
        "taskflow_versions": __taskflow_versions__,
        "triggers": {"business_days": BusinessDaysTrigger},
        "serializers": {"msgpack": MsgpackSerializer},
        "queue_backends": {},
        "persistence_backends": {},
    }
```

The core does not validate or register those mapping keys; it returns the
mapping to the caller unchanged, and the application decides how to consume
it. Without `__taskflow_load__`, `load_extension()` simply returns the payload
object (typically the module).

## Discovering and loading from Python

```python
from taskflow.extensions import discover_extensions, load_extension

for info in discover_extensions():
    state = f"error: {info.error}" if info.error else f"v{info.version}"
    print(info.name, state, info.capabilities)

payload = load_extension("my-plugin")   # dict from __taskflow_load__, else the module
```

Both functions accept a custom entry-point group:

```python
infos = discover_extensions(group="myapp.plugins")
payload = load_extension("my-plugin", group="myapp.plugins")
```

Behavior to rely on:

- `discover_extensions()` returns `ExtensionInfo` records sorted by name. Each
  record carries `name`, `version`, `taskflow_versions`, `capabilities`,
  `module` (the entry-point value) and `error`.
- Discovery never raises. An entry point that fails to import or resolve is
  kept in the list with `error` set to `repr(exception)`; other extensions are
  still reported.
- `load_extension(name)` raises `LookupError` when no entry point with that
  name is installed in the group, and import errors from the extension
  propagate unchanged to the caller.
- Repeated calls re-read the installed entry points; there is no cache.

`ExtensionInfo.to_dict()` gives the JSON-ready shape used by the CLI.

## Inspecting extensions with the CLI

```bash
taskflow plugins
taskflow plugins --json
```

```json
[
  {
    "name": "my-plugin",
    "version": "1.0.0",
    "taskflow_versions": ">=0.2",
    "capabilities": ["triggers", "serializers"],
    "module": "my_taskflow_plugin",
    "error": null
  }
]
```

The plain form prints one row per extension as `key=value` pairs. A broken
extension appears with its `error` string instead of failing the command:

```json
{"name": "broken", "version": "", "taskflow_versions": "", "capabilities": [],
 "module": "missing_plugin", "error": "ModuleNotFoundError(\"No module named 'missing_plugin'\")"}
```
