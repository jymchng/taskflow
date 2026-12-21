# ADR 0002: Decorators are factories, parentheses mandatory

**Status:** accepted · **Date:** 2026-11-30 (permanent convention)

## Context

PRD 4 mandates that all decorators require explicit parentheses and forbids
dual-mode implementations (callable detection on the first argument).

## Decision

Every decorator (`task`, `schedule`, `middleware`, `worker`, `on_event`) is a
decorator factory whose parameters are **keyword-only**. Bare application
(`@task`) therefore raises `TypeError: ... takes 0 positional arguments`
immediately, from Python itself — no detection code exists to remove or
break. Tests assert bare usage raises, parenthesized usage works, keyword
configuration works, and function identity/metadata are preserved.

## Consequences

- Slightly noisier minimal examples (`@task()` instead of `@task`) — accepted,
  it is the PRD's explicit requirement and keeps a single code path.
- Future decorators must follow the same shape; the convention is documented
  in CLAUDE.md/AGENTS.md so generated code complies.

