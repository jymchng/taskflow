"""Import-time regression guard for the lazily resolved public API.

``import taskflow`` must stay cheap: the package root only defines the
public names and imports each subsystem on first access (PEP 562). The
child process measures its own ``process_time`` around the import, so the
number excludes interpreter startup and is unaffected by CI host load.

The ceiling is deliberately generous (a shared CI runner is much slower
than the reference sandbox) while still failing a return to eager root
imports: on the reference sandbox the eager baseline is ~130 ms CPU and
the lazy import is ~2-3 ms CPU.
"""

from __future__ import annotations

import os
import statistics
import subprocess
import sys
from pathlib import Path

_SRC = Path(__file__).parents[1] / "src"

#: Median CPU time allowed for ``import taskflow`` in a child process.
_CEILING_MS = 60.0

#: Number of child runs; the median keeps one noisy sample from failing CI.
_RUNS = 5

_CHILD = (
    "import time; "
    "start = time.process_time(); "
    "import taskflow; "
    "print((time.process_time() - start) * 1000)"
)


def _import_cpu_samples() -> list[float]:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(_SRC), env.get("PYTHONPATH"))))
    samples: list[float] = []
    for _ in range(_RUNS):
        result = subprocess.run(
            [sys.executable, "-c", _CHILD],
            capture_output=True,
            text=True,
            check=True,
            env=env,
            timeout=120,
        )
        samples.append(float(result.stdout.strip()))
    return samples


def test_import_taskflow_stays_lazy() -> None:
    samples = _import_cpu_samples()
    median = statistics.median(samples)
    assert median < _CEILING_MS, (
        f"import taskflow used {median:.1f} ms CPU (median of {_RUNS}: "
        f"{[round(s, 1) for s in samples]}), over the {_CEILING_MS:.0f} ms ceiling. "
        "The package root must resolve public names lazily via __getattr__; "
        "check for a new eager import in src/taskflow/__init__.py."
    )


def test_version_is_available_without_loading_the_api() -> None:
    code = "import taskflow, sys; print(taskflow.__version__); print('taskflow.scheduler.scheduler' in sys.modules)"
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, (str(_SRC), env.get("PYTHONPATH"))))
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env=env,
        timeout=120,
    )
    version, scheduler_loaded = result.stdout.split()
    assert version
    assert scheduler_loaded == "False"
