# Development: testing

## Commands

```bash
pip install -e ".[dev]"
pytest                     # everything (unit, integration, contract, reliability)
pytest tests/unit -q       # fast loop
pytest -m perf -s          # benchmarks (recorded, not asserted)
pytest --cov=src/taskflow --cov-report=term

# Web console (Vite/React) - separate Node toolchain
cd web && npm ci && npm test && npm run build
```

CI (`.github/workflows/ci.yml`) runs the Python suite on 3.12, 3.13, 3.14 and
3.15, plus the web job (Node 22: tests, build, bundle and Lighthouse budgets).
Pull requests should be gated by CI rather than a local full run.

## Suite layout

| Directory | Scope | Runtime |
|---|---|---|
| `tests/unit/` | subsystems in isolation (states, decorators, registry, serialization, cron, interval, calendar, misfires, retry, routing, middleware, events, executors, config, limits, context) | seconds |
| `tests/integration/` | real component combinations: memory/SQLite end-to-end, scheduling, retries/timeouts, cancellation, workflows, admin APIs | ~20s |
| `tests/contract/` | backend conformance suites, parametrized over memory/sqlite/redis(fakeredis), plus live PostgreSQL/Redis when configured | ~10s |
| `tests/reliability/` | failure injection: abandoned claims, duplicate delivery, stale ownership, lease expiry, dual schedulers, shutdown under load | ~10s |
| `tests/performance/` | benchmarks marked `perf`; print numbers, sanity floors only | ~3s |
| `tests/webadmin/` | FastAPI admin API and SPA serving via `TestClient` (temporary SQLite per test) | seconds |
| `tests/fixtures/helpers.py` | `Sandbox` (scheduler+worker lifecycle), `fast_config` | — |

## Optional live services

Contract, integration and reliability tests accept live backends through
environment variables:

```bash
TASKFLOW_TEST_REDIS_URL=redis://localhost:6379/0 \
TASKFLOW_TEST_POSTGRES_URL=postgresql://taskflow:taskflow@localhost:5432/taskflow_contract \
pytest -m "redis or postgres"
```

Without them the PostgreSQL and live-Redis variants skip; Redis contract
tests still run against `fakeredis` (with Lua via `lupa`). Point both URLs at
disposable instances: the fixtures truncate the `tf_*` tables and delete the
keys they create. CI runs this combination in the `contract-services` job, with
`TASKFLOW_REQUIRE_LIVE_SERVICES=1`: a live test then fails instead of skipping
when its URL or driver is missing.

Mark every live variant with `pytest.mark.redis` or `pytest.mark.postgres` and
get its URL through `tests/contract/services.py`. CI selects live tests by these
markers, and the helpers fail a test that lacks its marker, with or without
services.

## Writing tests

- Failure-path tests live in `tests/reliability/` and must come with the fix
  for the behaviour they pin.
- Never assert wall-clock throughput as a hard threshold (CI variance);
  benchmarks record and print, with only sanity floors.
- Use `Sandbox` for end-to-end tests; prefer `wait_for(predicate)` over sleeps.

# Development: releasing

1. `main` is green: `ruff`, `mypy`, `pytest`.
2. Bump the version in `src/taskflow/_version.py` and `pyproject.toml` (semver),
   regenerate `web/openapi.json`, update CHANGELOG, and name the new tag in the
   install commands of README.md, docs/installation.md and `scripts/install.sh`.
3. `python -m build` → verify sdist/wheel; `twine check dist/*`.
4. Tag `vX.Y.Z` and draft a GitHub release for the tag with the CHANGELOG notes.
   Attach `dist/*`.
5. Publish the GitHub release. **This starts the upload to PyPI**, where the project
   is `aiotaskflow`: `.github/workflows/publish.yml` builds the tag, checks that tag,
   version and package name match, and uploads the result. An uploaded version cannot
   be replaced, only followed by a new one.
   - Once, before the first upload, register the trusted publisher on pypi.org:
     project `aiotaskflow`, owner `jymchng`, repository `taskflow`, workflow
     `publish.yml`, environment `pypi`. No token is stored.
   - If an upload fails, use "Re-run failed jobs" on the workflow run. The workflow can
     also be started by hand with the tag.
6. Check `pip install aiotaskflow==X.Y.Z` and `scripts/install.sh --version X.Y.Z` in
   clean environments, and run the examples. GitHub stays the documented way to
   install until the first upload is confirmed. Then change README.md,
   docs/installation.md, docs/getting_started.md and docs/upgrading.md.
7. Regenerate docs if API changed; update `docs/api/index.md`.

## Compatibility rules between releases

- Public API (docs/api/index.md) follows semver; deprecations warn for one
  minor release.
- The persisted SQLite/PostgreSQL schema is versioned (`user_version`,
  `tf_*` tables); migrations must be additive and tested against the previous
  release's databases.
- The queue message envelope (`schema_version` header) is versioned for
  forward compatibility.
