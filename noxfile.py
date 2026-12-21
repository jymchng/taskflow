"""nox sessions mirroring the CI quality gates.

Usage: nox  (or: nox -s tests-3.12)
"""

from __future__ import annotations

import nox

PYTHON_VERSIONS = ["3.12", "3.13", "3.14", "3.15"]


@nox.session(python=PYTHON_VERSIONS)
def tests(session: nox.Session) -> None:
    session.install("-e", ".[dev]")
    session.run("pytest", "--cov=src/taskflow", "--cov-report=term")


@nox.session(python=PYTHON_VERSIONS[-1])
def lint(session: nox.Session) -> None:
    session.install("-e", ".[dev]")
    session.run("ruff", "check", "src", "tests")


@nox.session(python=PYTHON_VERSIONS[-1])
def types(session: nox.Session) -> None:
    session.install("-e", ".[dev]")
    session.run("mypy", "src/taskflow")


@nox.session
def coverage(session: nox.Session) -> None:
    session.install("-e", ".[dev]")
    session.run(
        "pytest",
        "--cov=src/taskflow",
        "--cov-report=html",
        "--cov-fail-under=70",
    )


@nox.session
def benchmarks(session: nox.Session) -> None:
    """Record performance numbers (never gating)."""
    session.install("-e", ".[dev]")
    session.run("pytest", "-m", "perf", "-s", "tests/performance")
