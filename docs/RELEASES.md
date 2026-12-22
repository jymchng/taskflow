# Releases

Release and tag history for taskflow. The highlights below are drawn from
[CHANGELOG.md](../CHANGELOG.md); see it for the full detail.

## Release history

| Version | Date | Highlight |
| --- | --- | --- |
| [0.1.0](../CHANGELOG.md) | 2026-11-30 | Initial release. The changelog records the version and date but no itemised entries for this release. |
| [0.2.0](../CHANGELOG.md) | 2026-12-01 | Advanced Features and Platform Enhancement release: scheduling reliability, advanced execution, reliability, workflow and event engines, administration and security, an expanded CLI and plugin discovery. Strictly additive over 0.1.0. |
| [0.3.0](../CHANGELOG.md) | 2026-12-21 | Ergonomics and performance release: `managed`/`run_task`/`gather`/`as_completed`/`wait_all`, awaitable handles, context helpers, richer CLI (`version`, `doctor`, `config validate`, `--json`), structured errors, Python 3.14/3.15 support, and measured performance work. Strictly additive over 0.2.0. |
| Unreleased | — | On `main` after 0.3.0: due-schedule min-heap index, pluggable poison signatures, scheduler introspection, `taskflow remote cancel`, web console tests. See the changelog's **Unreleased** section. |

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
