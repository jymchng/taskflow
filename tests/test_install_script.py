"""``scripts/install.sh``, run with stand-ins for ``sudo`` and ``id``.

Nothing is downloaded or installed: the script stops where it would call sudo.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "install.sh"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")


def _command(directory: Path, name: str, body: str) -> None:
    path = directory / name
    path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    path.chmod(0o755)


def test_system_install_passes_every_option_through_sudo(tmp_path):
    _command(tmp_path, "id", "echo 1000")
    _command(tmp_path, "sudo", 'for arg in "$@"; do echo "sudo-arg:$arg"; done')
    options = ["--system", "--prefix", "/opt/my tools", "--version=0.3.0", "--dry-run"]

    result = subprocess.run(
        ["bash", str(SCRIPT), *options],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin", "HOME": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == 0, result.stderr
    passed = [
        line.removeprefix("sudo-arg:")
        for line in result.stdout.splitlines()
        if line.startswith("sudo-arg:")
    ]
    assert passed[passed.index(str(SCRIPT)) + 1 :] == options
