# Contributing to taskflow

Thank you for contributing! This document describes the conventions that keep
the framework coherent.

## Setup

```bash
git clone <repository-url> && cd taskflow
uv venv && uv pip install -e ".[dev]"     # or: pip install -e ".[dev]"
prek install                               # or: pre-commit install
```

## Branches and commits

- Branch names: `feat/...`, `fix/...`, `chore/...`, `refactor/...`,
  `docs/...`, `test/...`.
- Conventional commits: `feat: add sliding-window limiter`,
  `fix(queue): renew lease on dequeue timeout`, `docs: ...`, `test: ...`,
  `refactor: ...`, `chore: ...`.

## The decorator convention (non-negotiable)

Every decorator in this project is a decorator **factory** and must be invoked
with parentheses — including when it takes no options:

```python
@task()          # correct
async def send_email(): ...

@task            # prohibited; raises TypeError
async def send_email(): ...
```

Never introduce dual-mode decorators, callable-sniffing argument handling, or
examples that show bare usage. Tests in `tests/unit/test_decorators.py` enforce
this; keep them green.

## Engineering rules

- Python 3.12+, modern typing, explicit interfaces, `from __future__ import
  annotations`.
- No blocking calls on the event loop; no hidden background threads; no silent
  exception swallowing; no unexplained `Any`.
- Atomicity comes from the backend (transactions / Lua / CAS), never from
  application-level check-then-write.
- Every public class, method, protocol and decorator has a useful docstring.
- Documentation must reflect reality: mark planned features as planned.

## Quality gates (all must pass before a PR)

```bash
ruff check src tests
mypy src/taskflow
pytest
```

New backends must pass the contract suites in `tests/contract/` — see
[docs/development/custom_backend.md](docs/development/custom_backend.md).

## Tests

- Unit tests per subsystem (`tests/unit/`).
- Integration tests for component combinations (`tests/integration/`).
- Reliability tests inject failures (`tests/reliability/`) — crash windows,
  duplicate delivery, lease expiry, concurrent scheduling, shutdown.
- Benchmarks live in `tests/performance/` (marked `perf`); never assert
  performance claims, only record and sanity-floor them.

## Documentation

- User-facing changes update `docs/` and `README.md`.
- Architecture changes update `docs/architecture/` and, when significant, add
  an ADR under `docs/adr/`.
- Update `CHANGELOG.md` under an *Unreleased* heading.

## Review

PRs require one approval, green CI, and (for reliability-sensitive areas:
claims, leases, acknowledgements, retries, scheduling coordination) a design
note in the PR description explaining the concurrency reasoning.
