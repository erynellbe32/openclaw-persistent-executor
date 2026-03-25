# OpenClaw Persistent Executor (No Cron)

This repo provides a tiny, durable job queue + executor so OpenClaw agents can complete long-running shell tasks without “forgetting” when a chat turn times out.

## What it is

- A SQLite-backed queue (`jobs.sqlite3`)
- A persistent executor loop (recommended via macOS LaunchAgent)
- A CLI to enqueue, inspect status, view logs, and cancel

## Where SQLite + logs live

Default location:

- DB: `~/.openclaw/job-queue/jobs.sqlite3`
- Logs: `~/.openclaw/job-queue/logs/<jobId>.log`

Override the root directory by setting:

- `OPENCLAW_JOB_QUEUE_ROOT=/path/to/dir`

## Install (macOS LaunchAgent)

```bash
./install.sh
```

This installs:

- CLI wrapper: `~/.local/bin/openclaw-job`
- Script: `~/.local/share/openclaw-persistent-executor/openclaw-jobs.py`
- LaunchAgent: `~/Library/LaunchAgents/com.openclaw.job-executor.plist`

## Usage

Enqueue:

```bash
openclaw-job enqueue --name "download-qwen" --cwd "$HOME/Downloads" --command "bash download.sh"
```

Check status + logs:

```bash
openclaw-job status <jobId>
openclaw-job tail <jobId> -n 120
```

Cancel:

```bash
openclaw-job cancel <jobId>
```

## Uninstall

```bash
./uninstall.sh
```

## Notes

- `sessions_send` timing out does **not** kill the target run; it only stops waiting. Always verify via logs/status.
- This is intentionally minimal and local-first.

