# ADR 0005: CLI on argparse

**Status:** accepted · **Date:** 2026-11-30

## Context

PRD 23 says "Use a suitable CLI library such as Typer or Click" while the
dependency philosophy prefers stdlib and a small footprint.

## Decision

The CLI is implemented on `argparse` with subparsers, a shared `--json`
parent, exit codes (0/1/2), config-file discovery (`--config`, `taskflow.toml`)
and env support. The command surface matches the PRD list exactly.

## Consequences

- `pip install taskflow` includes a working CLI with zero dependencies.
- Adopting Typer/Click later is an isolated change behind `cli/main.py`
  (documented in docs/development/).

