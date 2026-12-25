# ADR 0011: A `@schedule()` declaration owns one stored schedule

**Status:** accepted · **Date:** 2026-12-25

## Context

`scheduler.start()` created every declared schedule anew. With a persistent
store the copies piled up and all fired. A declaration needs an identity that
survives restarts and edits, and applying it must be atomic.

## Decision

- **Identity** is the task name plus `key=`. Without a key it is the content
  last applied, then the position on the task. A content hash alone would turn
  every edit into a new schedule; a position alone would swap the state of
  reordered declarations.
- A **marker** in `ScheduleRecord.options` stores the identity and the values
  last applied. Comparing declared, applied and stored values shows which fields
  the code changed, so console edits to other fields survive. This needs no
  schema change.
- New records get an **id derived from the identity**, and every write goes
  through `PersistenceBackend.compare_and_save_schedule`. Whoever loses a write
  reads the record again and plans anew.
- Schedules without a marker may be old copies or made by hand. One is adopted
  only if it is the only match; otherwise nothing is created and a warning is
  logged. Nothing is ever deleted.
- The schedule of a removed declaration keeps firing, with a warning. Pausing
  it would let a restart of the old code during a rolling deployment switch off
  schedules that only the new code declares.

## Consequences

- Starting reads all stored schedules once.
- Old copies need a manual cleanup, described in the scheduling guide.
- Schedulers running different code against one store overwrite each other's
  declared values; the last start wins.
