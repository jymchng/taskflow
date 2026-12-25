# Releases

Release and tag history for taskflow. The highlights below are drawn from
[CHANGELOG.md](../CHANGELOG.md); see it for the full detail.

## Release history

| Version | Date | Highlight |
| --- | --- | --- |
| [0.1.0](../CHANGELOG.md) | 2026-11-30 | Initial release. The changelog records the version and date but no itemised entries for this release. |
| [0.2.0](../CHANGELOG.md) | 2026-12-01 | Advanced Features and Platform Enhancement release: scheduling reliability, advanced execution, reliability, workflow and event engines, administration and security, an expanded CLI and plugin discovery. Strictly additive over 0.1.0. |
| [0.3.0](../CHANGELOG.md) | 2026-12-21 | Ergonomics and performance release: `managed`/`run_task`/`gather`/`as_completed`/`wait_all`, awaitable handles, context helpers, richer CLI (`version`, `doctor`, `config validate`, `--json`), structured errors, Python 3.14/3.15 support, and measured performance work. Strictly additive over 0.2.0. |
| [0.4.0](../CHANGELOG.md) | not released yet | Package renamed to `aiotaskflow` (still `import taskflow`). Web console, remote submission, notifications, installer, container images and adaptive concurrency, and many fixes for lost, stuck or repeated tasks. **Not strictly additive**: see [upgrading.md](upgrading.md). |

### Why 0.4.0, and why not "strictly additive"

The project is 0.x, where a minor release may break compatibility. 0.4.0 does, in
four ways:

- **Different behaviour for the same code and data**, for example the fire times of
  six-field cron expressions, the arguments of a task after a `map_over` step, and
  the refusal of arguments over `payload_max_bytes`.
- **Configuration that was ignored now applies**, or stops the process when it is
  invalid.
- **Custom persistence backends must change**: `save_workflow_state()` takes
  `expected_revision` and returns whether it saved.
- **The package name changed** from `taskflow` to `aiotaskflow`, because the old one
  belongs to OpenStack's library on PyPI.

It also cannot run next to 0.3.0 on one store without risk. A patch release would
hide all this, and 1.0 would promise a stability the project does not claim yet.

This repository was imported as a **0.2.0 snapshot on 2026-12-21**. Its history
begins from that snapshot rather than from the original development commits.

## Tag scheme

The following tags were published for the 0.2.0 snapshot:

- `v0.1.0`
- `v0.2.0`
- `taskflow-v0.2.0`
- `scheduler-v0.2.0`
- `workflows-v0.2.0`
- `events-v0.2.0`
- `admin-api-v0.2.0`
- `backends-v0.2.0`
- `cli-v0.2.0`
- `reliability-v0.2.0`
- `docs-v0.2.0`

All of these tags point at the same snapshot commit. They are annotated
navigation markers for the project as a whole and for its major areas
(scheduler, workflows, events, admin API, backends, CLI, reliability, docs) --
they do **not** represent separate historical trees or independently versioned
components. Every tag resolves to the identical snapshot.

Later releases follow the same convention (`vX.Y.Z` for the project, plus
area-prefixed tags when published). Check the repository's tags for the
authoritative list; this page only records the 0.2.0 set it was written from.
