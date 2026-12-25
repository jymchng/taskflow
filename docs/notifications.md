# Notifications

The notification subsystem turns taskflow lifecycle events into messages on
external channels. It is **opt-in**, uses only the Python standard library, and
is deliberately best-effort: a slow or broken channel never changes a task's
outcome.

```
EventBus event -> NotificationService -> template -> routing rule -> channel
                                                              |-> retries / timeout
                                                              |-> dedup / delivery log
```

## Quick start

```python
import asyncio

from taskflow import NotificationService, NotificationSettings, Scheduler

async def main() -> None:
    settings = NotificationSettings.from_env()          # TASKFLOW_NOTIFY_*
    service = NotificationService.from_settings(settings)

    scheduler = Scheduler()
    service.subscribe(scheduler.events)                  # all lifecycle events
    await scheduler.start()
    ...
```

`NotificationService.subscribe(source)` accepts the in-process
`EventBus` (`scheduler.events`) and returns an unsubscribe callable. It
registers for every built-in event type. You can also pass an explicit list:

```python
from taskflow.events import TaskFailed, TaskDeadLettered

service.subscribe(scheduler.events, event_types=[TaskFailed, TaskDeadLettered])
```

Events can be handed to the service directly as well:

```python
results = await service.notify(TaskFailed(task_name="send_email", error="boom"))
for result in results:
    print(result.channel, result.ok, result.error)
```

## CLI

```bash
taskflow notify channels                    # configured channels + routing
taskflow notify channels --json
taskflow notify test --channel discord
taskflow notify test --channel email --config taskflow.toml
taskflow notify test --channel telegram --json
```

`notify channels` never contacts a provider. `notify test` sends one plain test
message through the selected channel and exits `1` when the channel is not
configured or the provider rejects the message. The optional `--config` points
at a TOML/JSON/YAML file with a `[notifications]` section (the global
`--config` before the subcommand works too).

## Channels

Each channel is a small adapter implementing the async `Notifier` protocol
(`name`, `send(message) -> DeliveryResult`). Configure only the channels you
need; the rest stay inactive.

### Discord

Create an incoming webhook in the channel settings (Channel settings ->
Integrations -> Webhooks) and copy its URL.

```bash
export TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL="https://discord.com/api/webhooks/..."
```

The adapter POSTs `{"content": "**title**\nbody"}` as JSON to the webhook.
Discord limits message content to 2000 characters; the adapter truncates.
Mentions such as `@everyone` are shown but notify nobody.

### Email (SMTP)

```bash
export TASKFLOW_NOTIFY_EMAIL_SMTP_HOST="smtp.example.com"
export TASKFLOW_NOTIFY_EMAIL_SMTP_PORT="587"          # 587 STARTTLS, 465 SSL, 25 plain
export TASKFLOW_NOTIFY_EMAIL_USERNAME="alerts@example.com"
export TASKFLOW_NOTIFY_EMAIL_PASSWORD="..."           # secret
export TASKFLOW_NOTIFY_EMAIL_FROM="alerts@example.com"
export TASKFLOW_NOTIFY_EMAIL_TO="oncall@example.com,lead@example.com"
# export TASKFLOW_NOTIFY_EMAIL_USE_SSL="true"         # implicit SSL (port 465)
# export TASKFLOW_NOTIFY_EMAIL_STARTTLS="false"        # only for trusted networks
```

Messages are `multipart/alternative`: a plain-text body plus a simple HTML
rendering (escaped, line breaks preserved). STARTTLS uses a default SSL context
and verifies the server certificate.

### Telegram

Create a bot with [@BotFather](https://t.me/BotFather), then find the chat id
(send the bot a message and read `getUpdates`, or use a group/channel id).

```bash
export TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN="123456:ABC..."
export TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID="-1001234567890"
```

The adapter calls `https://api.telegram.org/bot<token>/sendMessage` with
`chat_id`, `text` and `disable_web_page_preview`. Text is truncated to
Telegram's 4096-character limit.

## Environment variables

| Variable | Default | Meaning |
| --- | --- | --- |
| `TASKFLOW_NOTIFY_DISCORD_WEBHOOK_URL` | unset | Discord webhook (secret) |
| `TASKFLOW_NOTIFY_EMAIL_SMTP_HOST` | unset | SMTP server |
| `TASKFLOW_NOTIFY_EMAIL_SMTP_PORT` | `587` | SMTP port |
| `TASKFLOW_NOTIFY_EMAIL_USERNAME` | unset | SMTP login |
| `TASKFLOW_NOTIFY_EMAIL_PASSWORD` | unset | SMTP password (secret) |
| `TASKFLOW_NOTIFY_EMAIL_FROM` | unset | `From:` address |
| `TASKFLOW_NOTIFY_EMAIL_TO` | unset | Comma-separated recipients |
| `TASKFLOW_NOTIFY_EMAIL_USE_SSL` | `false` | Implicit SSL instead of STARTTLS |
| `TASKFLOW_NOTIFY_EMAIL_STARTTLS` | `true` | Upgrade plain SMTP with STARTTLS |
| `TASKFLOW_NOTIFY_TELEGRAM_BOT_TOKEN` | unset | Bot token (secret) |
| `TASKFLOW_NOTIFY_TELEGRAM_CHAT_ID` | unset | Target chat |
| `TASKFLOW_NOTIFY_MAX_ATTEMPTS` | `3` | Attempts per channel, including the first |
| `TASKFLOW_NOTIFY_RETRY_BASE_DELAY` | `0.5` | First backoff delay in seconds |
| `TASKFLOW_NOTIFY_RETRY_MAX_DELAY` | `10` | Backoff cap in seconds |
| `TASKFLOW_NOTIFY_ATTEMPT_TIMEOUT` | `10` | Per-attempt timeout in seconds |
| `TASKFLOW_NOTIFY_LOG_CAPACITY` | `100` | Delivery results kept in memory |
| `TASKFLOW_NOTIFY_DEDUP_WINDOW` | `300` | Duplicate suppression window (seconds) |
| `TASKFLOW_NOTIFY_ROUTES` | built-ins | Routing rules as JSON |

Environment variables override a config file. Invalid values raise
`ConfigurationError` immediately (e.g. `TASKFLOW_NOTIFY_MAX_ATTEMPTS=nope`).

## Config file

```toml
[notifications]
discord_webhook_url = "https://discord.com/api/webhooks/..."
telegram_bot_token = "..."
telegram_chat_id = "-1001234567890"
max_attempts = 4
dedup_window = 120

[[notifications.routing]]
events = ["TaskFailed", "TaskDeadLettered"]
channels = ["discord", "email"]

[[notifications.routing]]
severities = ["critical"]
channels = ["telegram"]
```

`taskflow notify test --channel discord --config taskflow.toml` reads this
section while `TASKFLOW_NOTIFY_*` still wins for any value set in both places.

## Routing

A `RoutingRule` matches on event name (`fnmatch` patterns such as `Task*`),
severity, or both; every non-empty selector must match. Rules are evaluated in
order and the **first match wins**. Channels named by a rule that are not
configured are skipped. With no matching rule the event is not delivered.

Built-in rules:

| Event | Channels | Severity |
| --- | --- | --- |
| `TaskFailed`, `TaskDeadLettered`, `WorkflowFailed` | Discord, email | error / critical |
| `TaskRetried` | Discord | warning |
| `WorkerStopped`, `ScheduleMisfired` | Telegram | warning |

Override programmatically:

```python
from taskflow import NotificationService, RoutingRule

service = NotificationService(
    {"discord": discord, "telegram": telegram},
    rules=(
        RoutingRule(("telegram",), severities=("critical",)),
        RoutingRule(("discord",), events=("Task*", "Workflow*")),
    ),
)
```

Or as JSON in `TASKFLOW_NOTIFY_ROUTES`:

```bash
export TASKFLOW_NOTIFY_ROUTES='[
  {"severities": ["critical"], "channels": ["telegram"]},
  {"events": ["TaskFailed"], "channels": ["discord", "email"]}
]'
```

## Templates

Templates are `str.format` strings rendered with the event name, the event's
dataclass fields and a `details` summary. Missing placeholders render as `-`,
never as an error.

Built-ins cover `TaskFailed`, `TaskRetried`, `TaskDeadLettered`,
`WorkflowFailed`, `WorkerStopped`, `ScheduleMisfired` and a generic fallback.
Override or extend them:

```python
from taskflow import NotificationService, NotificationTemplate

templates = {
    "TaskFailed": NotificationTemplate(
        title=":rotating_light: {task_name} failed",
        body="error: {error}\ninvocation: {invocation_id}",
        severity="critical",
    ),
    "default": NotificationTemplate("{event}", "{details}"),
}
service = NotificationService(notifiers, templates=templates)
```

`WorkflowFailed` and `ScheduleMisfired` are template/routing names: emit them
as application events or call `service.notify(event)` with an object whose
`name` (or class name) is one of those, since the lifecycle bus has no such
class today.

## Delivery semantics

For each targeted channel the service:

1. computes a dedup key (the notification's explicit key, or a SHA-256 of
   event, severity and structured fields excluding timestamps) and suppresses
   repeats inside `dedup_window`;
2. calls `send` with a per-attempt timeout;
3. retries failures with exponential backoff
   (`min(base * 2**(n-1), max)`), up to `max_attempts`;
4. records a `DeliveryResult` (channel, ok, attempts, error, duration,
   deduplicated) in the bounded in-memory log (`service.delivery_log`,
   `service.recent(n)`).

Channels are isolated: an exception, timeout or non-`ok` result from one
adapter never blocks the others or propagates into task lifecycle code.
Notifications are best-effort; there is no durable outbox or exactly-once
delivery.

## Security notes

- Treat the Discord webhook URL, SMTP password and Telegram bot token as
  secrets. `NotificationSettings.__repr__`, `masked()` and `to_dict()` mask
  them, and channel reprs mask them too, so they are safe to log.
- Never put secrets in event fields or template output: fields are used for
  deduplication and appear in the delivery log.
- Prefer environment variables or a file with restrictive permissions over
  committing credentials.
- STARTTLS verifies certificates by default; do not disable TLS on untrusted
  networks.
- Message bodies are sent as plain text (Discord markdown, Telegram without
  `parse_mode`, escaped HTML email), which avoids injection through task names
  or error strings.

## Custom channels

Implement the protocol and pass it to the service:

```python
from taskflow import DeliveryResult, Notification, Notifier

class SlackNotifier:
    name = "slack"

    async def send(self, message: Notification) -> DeliveryResult:
        ...
        return DeliveryResult(channel=self.name, notification_id=message.id, ok=True)

service = NotificationService({"slack": SlackNotifier()})
```

Tests can inject fake transports (`DiscordNotifier(..., transport=...)`,
`TelegramNotifier(..., transport=...)`, `EmailNotifier(..., smtp_factory=...)`),
so no channel test needs the network.

## Limitations

- The delivery log and dedup cache are per-process and in memory; restarting
  loses them.
- Transports are synchronous stdlib I/O. Each built-in channel runs them in up
  to four threads of its own, so a slow or hanging service does not stall the
  event loop or other channels. The per-attempt timeout ends the wait, not the
  call: a request that is merely slow may still be delivered after its attempt
  timed out, and the retry then delivers it again.
- Custom channels run on the event loop: use async I/O or move blocking calls to
  a thread in their `send`.
- No attachments, message editing, threading or provider-specific retry hints.
