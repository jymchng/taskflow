"""What ``scripts/install.sh`` promises about its prefix, reruns and dry runs.

Every program that would download or install something is a stand-in, and
``PATH`` holds nothing else but the basic tools the script needs.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "install.sh"
TOOLS = (
    "awk basename bash cat chmod cut dirname env grep head ln ls mkdir mktemp rm sed sh tr uname wc"
)
MARKER = ".created-by-taskflow-installer"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")

# A Python whose venv module works only once $HOME/venv-works exists, like
# Debian's before python3-venv is installed: the failure leaves a broken venv.
PYTHON = f"""
case "$1 $2" in
"-m venv")
    mkdir -p "$3/bin"
    printf '#!/bin/sh\\n[ -e "$HOME/venv-works" ] || exit 1\\n' > "$3/bin/python"
    printf '#!/bin/sh\\necho taskflow 0\\n' > "$3/bin/taskflow"
    chmod +x "$3/bin/python" "$3/bin/taskflow"
    [ -e "$HOME/venv-works" ] ;;
"-m pip") ;;
*) exec "{sys.executable}" "$@" ;;
esac
"""


class Installer:
    def __init__(self, home: Path) -> None:
        self.home = home
        self.prefix = home / "prefix"
        self.venv = self.prefix / "share" / "taskflow" / "venv"
        self.bin = home / "stubs"
        self.bin.mkdir()
        for tool in TOOLS.split():
            (self.bin / tool).symlink_to(shutil.which(tool) or f"/usr/bin/{tool}")
        self.command("curl", 'echo called >> "$HOME/curl-calls"; exit 1')

    def command(self, name: str, body: str) -> None:
        path = self.bin / name
        path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
        path.chmod(0o755)

    def run(self, *options: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(SCRIPT), "--prefix", str(self.prefix), *options],
            env={"PATH": str(self.bin), "HOME": str(self.home)},
            capture_output=True,
            text=True,
            timeout=60,
        )

    @property
    def downloaded(self) -> bool:
        return (self.home / "curl-calls").exists()


@pytest.fixture
def installer(tmp_path: Path) -> Installer:
    return Installer(tmp_path)


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write anywhere")
def test_unwritable_prefix_is_refused_before_any_download(installer):
    parent = installer.home / "locked"
    parent.mkdir(mode=0o555)
    installer.prefix = parent / "taskflow"
    result = installer.run()
    assert result.returncode == 1
    assert "cannot write to" in result.stderr
    assert not installer.downloaded


def test_missing_prefix_below_a_writable_parent_passes_and_is_not_created(installer):
    installer.prefix = installer.home / "new" / "deep"
    result = installer.run()  # gets as far as the download, which fails
    assert "cannot write to" not in result.stderr
    assert installer.downloaded
    assert not (installer.home / "new").exists()


def test_dry_run_without_python_or_uv_prints_the_plan_and_downloads_nothing(installer):
    before = sorted(installer.home.rglob("*"))
    result = installer.run("--dry-run")
    assert result.returncode == 0, result.stderr
    assert "uv python install" in result.stdout
    assert "tool install" in result.stdout
    assert result.stdout.count("https://astral.sh/uv/install.sh") == 1
    assert sorted(installer.home.rglob("*")) == before


def test_failed_venv_does_not_block_the_next_run(installer):
    installer.command("python3", PYTHON)
    first = installer.run("--no-uv")
    assert first.returncode == 1
    assert "python3-venv" in first.stderr
    assert not installer.venv.exists()

    (installer.home / "venv-works").touch()
    second = installer.run("--no-uv")
    assert second.returncode == 0, second.stderr


@pytest.mark.parametrize("ours", [True, False])
def test_only_its_own_broken_venv_is_replaced(installer, ours):
    installer.command("python3", PYTHON)
    (installer.home / "venv-works").touch()
    installer.venv.mkdir(parents=True)
    keep = installer.venv / "notes.txt"
    keep.write_text("mine", encoding="utf-8")
    if ours:
        (installer.venv / MARKER).touch()

    result = installer.run("--no-uv")

    assert (result.returncode == 0) is ours
    assert keep.exists() is not ours
    if not ours:
        assert str(installer.venv) in result.stderr


def test_system_install_keeps_the_managed_python_in_the_prefix(installer):
    installer.command("id", "echo 0")
    installer.command(
        "uv", 'echo "uv $* python-dir=$UV_PYTHON_INSTALL_DIR umask=$(umask)"; [ "$1" != tool ]'
    )
    result = installer.run("--system")
    install = next(line for line in result.stdout.splitlines() if "uv python install" in line)
    assert f"python-dir={installer.prefix}/share/taskflow/python" in install
    assert install.endswith("umask=0022")


def test_system_install_skips_a_python_only_its_owner_can_reach(installer):
    private = installer.home / "private"
    private.mkdir(mode=0o700)
    installer.command("id", "echo 0")
    installer.command("uv", "echo uv 0")
    installer.command(
        "python3",
        f'if [ "$1" = - ]; then {{ echo "import sys; sys.base_prefix = {str(private)!r}"; cat; }} '
        f'| "{sys.executable}" -; else exec "{sys.executable}" "$@"; fi',
    )
    assert "Using system Python" in installer.run("--dry-run").stdout
    assert "Using system Python" not in installer.run("--dry-run", "--system").stdout


def test_uv_install_replaces_the_one_under_the_old_package_name(installer):
    tools = installer.prefix / "share" / "uv" / "tools"
    for name in ("taskflow", "someone-elses"):
        (tools / name).mkdir(parents=True)
        (tools / name / "uv-receipt.toml").touch()
    installer.command("python3", f'exec "{sys.executable}" "$@"')
    installer.command(
        "uv",
        'echo "uv $*"; [ "$1" != tool ] || { mkdir -p "$UV_TOOL_BIN_DIR"; '
        'printf "#!/bin/sh\\necho taskflow 0\\n" > "$UV_TOOL_BIN_DIR/taskflow"; '
        'chmod +x "$UV_TOOL_BIN_DIR/taskflow"; }',
    )
    assert installer.run("--dry-run").returncode == 0
    assert (tools / "taskflow").exists()

    result = installer.run()

    assert result.returncode == 0, result.stderr
    assert "tool uninstall aiotaskflow" in result.stdout
    assert (installer.prefix / "bin" / "taskflow").exists()
    assert not (tools / "taskflow").exists()
    assert (tools / "someone-elses").exists()


def test_pip_install_removes_the_old_package_name_first(installer):
    installer.command("python3", f'exec "{sys.executable}" "$@"')
    python = installer.venv / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text('#!/bin/sh\necho "pip: $*"\n', encoding="utf-8")
    python.chmod(0o755)
    cli = installer.venv / "bin" / "taskflow"
    cli.write_text("#!/bin/sh\necho taskflow 0\n", encoding="utf-8")
    cli.chmod(0o755)

    result = installer.run("--no-uv")

    assert result.returncode == 0, result.stderr
    calls = [line for line in result.stdout.splitlines() if line.startswith("pip: -m pip")]
    assert calls[0] == "pip: -m pip uninstall --yes taskflow"
    assert calls[1].startswith("pip: -m pip install --upgrade ")
