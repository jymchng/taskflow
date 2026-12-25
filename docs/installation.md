# Installation

taskflow needs **Python 3.12-3.15**. You have two ways to install it:

- the **installer** (`scripts/install.sh`) - works even on a machine with no
  Python at all, needs no root for the default install, and gives you a
  `taskflow` executable;
- **pip / uv** directly, if you already manage your own Python environment.

## Quick install (installer)

From a checkout of the repository:

```bash
git clone https://github.com/jymchng/taskflow.git
cd taskflow
./scripts/install.sh
```

The script prints the platform it detected, installs everything it needs, and
finishes by verifying `taskflow --version`. If `~/.local/bin` is not on your
`PATH` it prints the exact `export PATH=...` line to add.

### What it does

1. Detects the OS, architecture and Linux distribution family (or macOS / WSL).
2. Looks for a Python >= 3.12. If one exists it is used as-is.
3. Otherwise it bootstraps [`uv`](https://docs.astral.sh/uv/) with the official
   installer (downloaded to a temporary file, shown, then run - never piped
   straight into a shell), and lets uv fetch a managed Python 3.12. No sudo.
4. Installs taskflow as an isolated `uv` tool and exposes the `taskflow`
   executable in `<prefix>/bin`.

### What it installs where

With the default prefix (`~/.local`):

| Thing | Location |
| --- | --- |
| `uv` (only if it was missing) | `~/.local/bin/uv` |
| uv-managed Python 3.12 (only if no usable Python) | `~/.local/share/uv/python/` |
| taskflow tool environment | `~/.local/share/uv/tools/aiotaskflow/` |
| `taskflow` executable | `~/.local/bin/taskflow` |

With `--no-uv` and no `uv`, the environment is a virtualenv in
`~/.local/share/taskflow/venv/` instead.

The installer is idempotent: re-running it reuses or upgrades the existing
tool instead of creating duplicates. It replaces a broken virtualenv only if it
made that one itself; otherwise it stops and names the directory. An install by
0.3.0 or earlier, which had the package name `taskflow`, is replaced.

## Options

```
--version <ver>     install this release from GitHub, e.g. 0.4.0
--from-source <p>   install from this checkout (default: the one install.sh is in)
--prefix <dir>      install prefix (default: ~/.local)
--system            opt in to a system-wide install using sudo/root
--dry-run           show what would happen without changing anything
--no-uv             never bootstrap uv; fail if no Python >= 3.12
-h, --help          show help
```

Examples:

```bash
./scripts/install.sh                          # the checkout the script is in
./scripts/install.sh --version 0.4.0          # a pinned release
./scripts/install.sh --from-source ../other   # another checkout, built as a wheel
./scripts/install.sh --prefix "$HOME/.taskflow"  # everything under a custom prefix
./scripts/install.sh --dry-run                # print the plan, change nothing
```

`--prefix` controls where the executable and the tool environment live. The
`uv` binary and the managed Python stay in `~/.local` unless they already
exist elsewhere on `PATH`.

## The no-root model

The default install writes only inside your home directory and never calls
`sudo`. If you point `--prefix` at a directory you cannot write to, the
installer stops with an explanation before it downloads anything.

`--system` is the explicit opt-in for a machine-wide install. It re-runs the
script through `sudo` (or requires root) and defaults the prefix to
`/usr/local`. Every user can run the result: a Python inside a private home
directory is not used, and a uv-managed one goes to `<prefix>/share/taskflow/`.
If `uv` is missing it goes to root's home directory. Use `--system` for a shared
server or a container image; use the default for your own account.

## PATH setup

If `<prefix>/bin` is not on your `PATH`:

```bash
export PATH="$HOME/.local/bin:$PATH"
```

Add that line to `~/.bashrc` or `~/.zshrc` to make it permanent. Then check the
install:

```bash
taskflow --version
```

## Uninstall

For the default uv-based install:

```bash
UV_TOOL_DIR="$HOME/.local/share/uv/tools" UV_TOOL_BIN_DIR="$HOME/.local/bin" \
  uv tool uninstall aiotaskflow
```

or simply remove the two paths:

```bash
rm -rf "$HOME/.local/share/uv/tools/aiotaskflow" "$HOME/.local/bin/taskflow"
```

After a `--system` install, run these as root with `/usr/local` (or your prefix)
in place of `$HOME/.local`, and also remove `/usr/local/share/taskflow`, which
holds the managed Python if one was needed.

If the installer fell back to pip (only possible with `--no-uv` and no `uv`),
remove the dedicated virtual environment instead:

```bash
rm -rf "$HOME/.local/share/taskflow" "$HOME/.local/bin/taskflow"
```

A release before 0.4.0 has the package name `taskflow`; use that in place of
`aiotaskflow`.

The installer prints the exact uninstall command for the method it used.

## pip / uv

The package is named `aiotaskflow`. The import, the command, the environment
variables and the repository keep the name `taskflow`.

If you already have Python 3.12+:

```bash
pip install -e .                     # core: memory + SQLite, no dependencies
pip install -e ".[web]"              # web console / remote submission API
pip install -e ".[all]"              # every runtime integration
```

Without a checkout, install a release by its tag:

```bash
pip install "aiotaskflow[redis] @ https://github.com/jymchng/taskflow/archive/refs/tags/v0.4.0.tar.gz"
```

`aiotaskflow` is not on PyPI yet, so `pip install aiotaskflow` finds nothing in a
new environment. Once it is installed, `pip install "aiotaskflow[redis]"`, as the
CLI's hints suggest, adds the packages of that extra.

> **Do not install OpenStack's TaskFlow in the same environment.** It is the
> package `taskflow` on PyPI, and both provide `import taskflow`. pip does not
> notice the conflict: the files of one replace those of the other, and
> uninstalling either breaks both. Keep them in separate virtual environments.

Releases before 0.4.0 were named `taskflow` too. Uninstall one before you install
`aiotaskflow`; see [upgrading.md](upgrading.md#during).

See [getting_started.md](getting_started.md) for the first task and [pyproject.toml](../pyproject.toml) for the full extras list.

## Troubleshooting

**No network / proxy**
The installer needs to download `uv` (and a Python build the first time).
Set `https_proxy` / `http_proxy` if you are behind a proxy, or pre-install
`uv` and a Python 3.12+ interpreter and rerun.

**No `curl` or `wget`**
Install one first, e.g. `apt-get install curl ca-certificates`, then rerun.

**Python too old**
An existing `python3` older than 3.12 is reported and skipped; the installer
fetches a managed 3.12 instead. Use `--no-uv` only if you have fixed the
interpreter yourself.

**Permission denied**
`--prefix` points somewhere you cannot write. Choose a directory under your
home, or use `--system`.

**Unsupported OS**
Only Linux (including WSL) and macOS are supported. On other systems use
[pip](#pip--uv) with your own Python 3.12+.

**Want to see the plan first?**
Run with `--dry-run`; nothing is downloaded or written.
