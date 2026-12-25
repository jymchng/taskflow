"""What ``scripts/install.sh`` installs, read from its ``--dry-run`` plan.

``taskflow`` on PyPI is OpenStack's unrelated library, so the installer must
never pass that bare name to an installer. It was also this project's package
name up to 0.3.0. ``uv`` is a stand-in; nothing is
downloaded or installed.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "install.sh"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


def _dry_run(tmp_path: Path, script: Path, *options: str) -> subprocess.CompletedProcess[str]:
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name, body in (("uv", "echo uv 0"), ("python3", f'exec "{sys.executable}" "$@"')):
        (stubs / name).write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
        (stubs / name).chmod(0o755)
    return subprocess.run(
        ["bash", str(script), "--dry-run", "--prefix", str(tmp_path / "prefix"), *options],
        env={"PATH": f"{stubs}:/usr/bin:/bin", "HOME": str(tmp_path)},
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )


def _requirement(result: subprocess.CompletedProcess[str]) -> str:
    assert result.returncode == 0, result.stderr
    (command,) = (
        line
        for line in result.stdout.splitlines()
        if "[dry-run]" in line and "tool install" in line
    )
    return command.split(f"--python {_stub_python(command)} ", 1)[1]


def _stub_python(command: str) -> str:
    return command.split("--python ", 1)[1].split(" ", 1)[0]


def test_default_installs_the_checkout_the_script_is_in(tmp_path):
    assert _requirement(_dry_run(tmp_path, SCRIPT)) == str(ROOT)


@pytest.mark.parametrize(
    ("version", "package", "minor"),
    [("0.3.0", "taskflow", 3), ("v0.4.0", "aiotaskflow", 4), ("0.10.0", "aiotaskflow", 10)],
)
def test_version_installs_the_release_tag_of_this_project(tmp_path, version, package, minor):
    assert _requirement(_dry_run(tmp_path, SCRIPT, "--version", version)) == (
        f"{package} @ https://github.com/jymchng/taskflow/archive/refs/tags/v0.{minor}.0.tar.gz"
    )


def test_script_outside_a_checkout_asks_what_to_install(tmp_path):
    copy = tmp_path / "install.sh"
    shutil.copy(SCRIPT, copy)
    result = _dry_run(tmp_path, copy)
    assert result.returncode == 1
    assert "--version" in result.stderr
    assert "--from-source" in result.stderr


def test_no_hint_names_the_package_that_belongs_to_openstack():
    """``pip install "taskflow[redis]"`` would install OpenStack's library."""
    hint = re.compile(r"(?<![\w./])taskflow\[[a-z{]")
    files = [ROOT / "README.md", *ROOT.glob("src/**/*.py"), *ROOT.glob("docs/**/*.md")]
    found = [
        f"{path.relative_to(ROOT)}: {line.strip()}"
        for path in files
        if "adr" not in path.parts
        for line in path.read_text(encoding="utf-8").splitlines()
        if hint.search(line)
    ]
    assert found == []
