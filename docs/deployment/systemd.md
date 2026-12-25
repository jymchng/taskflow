# Deployment: Linux production (systemd)

Reference units: `deploy/systemd/taskflow-worker@.service`,
`taskflow-scheduler@.service`.

## Worker unit (template)

```ini
[Unit]
Description=taskflow worker (%i)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=taskflow
Group=taskflow
WorkingDirectory=/srv/myapp
Environment=TASKFLOW_DEFAULT_QUEUE=default
ExecStart=/srv/myapp/.venv/bin/taskflow --config /etc/myapp/taskflow.toml worker start --app myapp.tasks --queues default,reports --concurrency 10
KillSignal=SIGTERM
TimeoutStopSec=45
SuccessExitStatus=3
Restart=on-failure
RestartSec=5
# Hardening
NoNewPrivileges=true
ProtectSystem=full
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

## Process management

```bash
sudo systemctl enable --now taskflow-worker@1 taskflow-worker@2
sudo systemctl status taskflow-worker@1
sudo systemctl edit taskflow-worker@1        # override TimeoutStopSec etc.
```

- **Worker scaling**: instantiate more template units (`@1..@N`) on the same
  host — claims are atomic, no coordination needed. Additional hosts cannot join
  them: the `taskflow` CLI supports only the memory and SQLite backends, and a
  SQLite file must not be shared between hosts, not even over NFS. To use more
  hosts, run `Scheduler` and `Worker` from your own application code on Redis or
  PostgreSQL.
- **Graceful shutdown**: `TimeoutStopSec` must exceed `drain_grace`; systemd
  sends SIGTERM, workers drain and exit 0. If a synchronous task outlives
  `drain_grace`, the worker requeues it, cuts its code off and exits 3, which
  `SuccessExitStatus=3` marks as a normal stop. Leave at least 10 seconds more
  than `drain_grace`. Tasks still running at SIGKILL are recovered by lease
  expiry (at-least-once).
- **Log management**: units log to journald; ship with
  `journalctl -u taskflow-worker@1 -f` or vector/fluentd. For JSON logs:
  `configure_logging(structured=True)` in the app, or set
  `PYTHONUNBUFFERED=1`.

## Monitoring

- `taskflow backend health` as an ExecStart=preflight or cron check.
- Watch `taskflow_tasks_failed`, queue depths (`taskflow queue inspect`),
  and `WorkerLost` events from your metrics/alerting stack (see
  docs/guides/workers.md#events for the event hooks).

## Upgrades

For 0.3.0 to 0.4.0, stop all processes first: see [upgrading.md](../upgrading.md).
Otherwise a rolling restart is safe: stop workers (drain), deploy, start. Schedules keep
firing — any scheduler instance left running continues dispatching; missed
fires follow the schedule's misfire policy when the scheduler resumes.
