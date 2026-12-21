# ADR 0006: External integrations (RabbitMQ, SQS, Kafka, K8s) are planned, not implemented

**Status:** accepted · **Date:** 2026-11-30

## Context

PRD phase 9 lists external messaging/execution integrations. Implementing all
of them untested would violate the "no placeholder implementations" rule.

## Decision

This release implements phases 1–8 fully (memory/SQLite/Redis/PostgreSQL
backends, scheduling, reliability, workflows, limits, observability, CLI).
Phase 9 integrations are **planned**: their designs follow the existing
protocol families (a `RabbitMQQueue` implements `QueueBackend` with
`delayed_delivery` via dead-letter exchanges + TTL, etc.). Nothing in the core
assumes their existence; capability flags keep unsupported behaviour loud.
Documentation marks them planned everywhere they are mentioned.
