# Support

## Read the documentation first

The repository ships more documentation than most projects its size, and the
answer is usually already there:

- [README.md](README.md) — what taskflow is, installation, quick start,
  reliability semantics and the backend matrix.
- [docs/index.md](docs/index.md) — the documentation hub: every guide,
  architecture note, backend page, deployment recipe and ADR.
- [docs/getting_started.md](docs/getting_started.md) — install, first task,
  scheduling, and running a separate worker.
- [docs/architecture/guarantees.md](docs/architecture/guarantees.md) — read
  before relying on delivery semantics in production.
- [docs/api/index.md](docs/api/index.md) — the public API surface.
- [docs/FAQ.md](docs/FAQ.md) and [docs/GLOSSARY.md](docs/GLOSSARY.md) — common
  questions and terminology.

The CLI also helps: `taskflow --help`, `taskflow diagnose`,
`taskflow backend capabilities` and `taskflow backend health`.

## I found a bug

Open an issue using the bug report template
([.github/ISSUE_TEMPLATE/bug_report.yml](.github/ISSUE_TEMPLATE/bug_report.yml)):

<https://github.com/jymchng/taskflow/issues/new/choose>

## I want a feature

Use the feature request template
([.github/ISSUE_TEMPLATE/feature_request.yml](.github/ISSUE_TEMPLATE/feature_request.yml)).
Describe the problem and the use case, not only the API you imagine. For
larger changes, open an issue before writing code so the design can be
discussed; see [CONTRIBUTING.md](CONTRIBUTING.md) and
[docs/ROADMAP.md](docs/ROADMAP.md) for what is already delivered or planned.

## I have a question

Use GitHub Discussions:

<https://github.com/jymchng/taskflow/discussions>

If discussions are not available, open an issue and label it as a question in
the title. Please do not use the issue tracker for general debugging of your
own application code unless you can reduce it to a taskflow problem.

## What to include in a report

- taskflow version (`taskflow version`) and how it was installed (pip, editable,
  wheel).
- Python version and operating system.
- The backend combination in use (memory, SQLite, Redis, PostgreSQL, custom),
  and whether workers and scheduler run in separate processes.
- A minimal, runnable reproduction: task definitions, scheduler/worker
  configuration, and the command or code that triggers the problem.
- Expected and actual behavior.
- The full traceback and relevant logs, **redacted** of secrets, tokens,
  connection strings and personal data.
- The relevant configuration (TOML, environment variables), also redacted.
- Whether the problem survives a restart, and whether it is intermittent.

## Security and conduct

- Security vulnerabilities: **do not** open a public issue. Follow
  [SECURITY.md](SECURITY.md) and report privately through GitHub Security
  Advisories.
- Code of conduct concerns: see [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) and
  open an issue with `[conduct]` in the title.

## Supported versions

The latest 0.2.x release is supported. See [SECURITY.md](SECURITY.md) for the
version policy and the pre-1.0 caveats.
