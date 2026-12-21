## Summary

What changes, and why. Link the issue or ADR when one exists.

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Breaking change (public API, persisted schema, backend protocol)
- [ ] Documentation
- [ ] Refactor / performance
- [ ] Tests only

## How was this tested?

Commands run and what they showed (`pytest`, targeted tests, manual
reproduction, benchmarks).

## Checklist

- [ ] `ruff check src tests` passes
- [ ] `mypy src/taskflow` passes
- [ ] `pytest` passes
- [ ] Tests added or updated for the change
- [ ] Documentation updated (`docs/`, and `docs/api/index.md` for public API changes)
- [ ] `CHANGELOG.md` updated under *Unreleased*
- [ ] New or changed backend behavior runs the contract suites in `tests/contract/`
- [ ] Reliability-sensitive change (claims, leases, acknowledgements, retries,
      scheduling coordination) includes a design note below explaining the
      concurrency reasoning

## Design note

For reliability-sensitive changes: the race or failure being handled, the
invariant preserved, and the tests that pin it.
