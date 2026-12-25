# Errors

Errors raised by taskflow itself derive from `TaskflowError`, with these
exceptions: `AuthorizationError` (a `PermissionError`), `CheckpointError` (a
`RuntimeError`) and `taskflow.remote.RemoteError`. User task code may raise
anything; callers of `TaskHandle.result()` get it as a `TaskExecutionError`
with the original type name, message and traceback, not as the original class.

## Hierarchy

```
TaskflowError
├── ConfigurationError
│   └── ValidationErrors          # several config problems at once
├── ValidationError
├── RegistrationError
│   └── DuplicateTaskError
├── StateError
│   └── InvalidTransitionError
├── SerializationError
│   ├── PayloadTooLargeError      # new work over payload_max_bytes
│   └── DeserializationError
├── BackendError
│   ├── BackendUnavailableError
│   ├── UnsupportedCapabilityError
│   └── QueueError
│       ├── QueueFullError
│       └── MessageNotFoundError
├── NotFoundError
│   ├── TaskNotFoundError
│   ├── ScheduleNotFoundError
│   └── WorkerNotFoundError
├── ExecutionError
│   ├── TaskExecutionError
│   ├── TaskCancelledError
│   ├── TaskTimeoutError
│   ├── RetryExhaustedError
│   └── LeaseError
│       ├── LeaseExpiredError
│       └── LeaseLostError
├── BackpressureError
└── RateLimitExceededError
```

`EventDeliveryError` (application events) also derives from `TaskflowError`.
The hierarchy is stable: new subclasses are added under existing bases, so
broad `except TaskflowError` / `except BackendError` handlers keep working.

## Fields and helpers

Every `TaskflowError` accepts two optional, keyword-only extras:

| Field | Type | Purpose |
|---|---|---|
| `message` | `str` | What went wrong. Unchanged from the original API. |
| `hint` | `str \| None` | What to do about it. |
| `context` | `dict[str, Any]` | Structured details: offending field, value, backend, queue, ... |

```python
from taskflow.exceptions import ConfigurationError

error = ConfigurationError(
    "SchedulerConfig.tick_interval must be > 0 (got 0)",
    hint="set tick_interval to a positive number (for example 1)",
    context={"field": "tick_interval", "value": 0},
)
```

Helpers allow building the same error incrementally:

```python
error = ConfigurationError("queue is full")
error.with_hint("slow down producers").with_context(queue="emails", depth=10)
```

`str(error)` renders the message first, then context and hint:

```
queue is full
  context: queue='emails', depth=10
  hint: slow down producers
```

A plain `TaskflowError("boom")` still renders exactly `boom`; hints and
context are only added when present.

`to_dict()` returns a JSON-friendly view for logs, metrics or an API error
body:

```python
{
    "type": "ConfigurationError",
    "message": "SchedulerConfig.tick_interval must be > 0 (got 0)",
    "hint": "set tick_interval to a positive number (for example 1)",
    "context": {"field": "tick_interval", "value": 0},
}
```

## Configuration validation

The single-value helpers in `taskflow.config.validation` (`positive`,
`non_negative`, `valid_timezone`, `one_of`, `valid_queue`) keep their original
contract: they return the value or raise the first `ConfigurationError`
immediately. Their messages now include the offending field/value and a hint.

To report *every* problem at once, use `ValidationCollector`:

```python
from taskflow.config.validation import ValidationCollector

with ValidationCollector(config) as issues:
    issues.positive("tick_interval", config.tick_interval)
    issues.valid_queue("default_queue", config.default_queue)
    issues.valid_timezone("timezone", config.timezone)
    issues.one_of(
        "default_misfire_policy",
        config.default_misfire_policy,
        ("skip", "fire_once", "fire_latest", "fire_all"),
    )
# raises ValidationErrors when anything was recorded
```

The aggregate renders every issue with its dotted path and hint:

```
4 validation issues found in SchedulerConfig
  - SchedulerConfig.tick_interval: SchedulerConfig.tick_interval must be > 0 (got 0)
    hint: set tick_interval to a positive number (for example 1)
  - SchedulerConfig.default_queue: SchedulerConfig.default_queue is not a valid queue name: 'has spaces!'
    hint: queue names may contain letters, digits, '_', '-' and '.' (1-100 chars)
  ...
```

`ValidationErrors` subclasses `ConfigurationError`, so existing catch sites
are unaffected. Individual problems are exposed as `issues`, each a
`ValidationIssue` with `path`, `message`, `hint` and an optional `value`:

```python
from taskflow.exceptions import ValidationErrors

try:
    with ValidationCollector(config) as issues:
        issues.positive("tick_interval", config.tick_interval)
        issues.valid_queue("default_queue", config.default_queue)
except ValidationErrors as exc:
    for issue in exc.issues:
        print(issue.path, issue.message, issue.hint)
```

You can also record custom issues and raise explicitly:

```python
issues = ValidationCollector(config)
issues.add("queue_limits", "queue limit must be >= 1", hint="use 10", value=0)
issues.raise_if_any()
```

## Catching and reporting

```python
from taskflow.exceptions import ConfigurationError, TaskflowError

try:
    ...
except ConfigurationError as exc:
    # includes ValidationErrors: catch the specific class first
    log.error("%s", exc, extra={"error": exc.to_dict()})
except TaskflowError as exc:
    log.error("%s", exc, extra={"error": exc.to_dict()})
```

Guidelines:

- Catch the most specific class you can handle; fall back to `TaskflowError`
  only at a boundary (CLI, worker loop, API handler).
- Log `exc.to_dict()` rather than parsing `str(exc)` when you need the field,
  value or hint programmatically.
- `hint` and `context` live on the exception instance, not in `args`. `pickle`
  and `copy` keep them; use `to_dict()` for JSON.
- For failures inside user task code, `TaskExecutionError` carries
  `exc_type_name` and the formatted `traceback` in addition to the message.
