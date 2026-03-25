#!/usr/bin/env python3
"""
openclaw-jobs.py — tiny persistent job queue + executor

Why this exists:
- OpenClaw agent turns are time-bounded (agents.defaults.timeoutSeconds; default 600s).
- Long-running work should be decoupled from a single agent turn.

This script provides:
- A durable SQLite-backed queue for shell commands.
- A long-running executor loop (run it via launchd).
- Status + log inspection commands an agent can call quickly.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import json
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
import uuid
from typing import Any, Dict, Optional, Tuple


DEFAULT_ROOT = os.path.expanduser(os.getenv("OPENCLAW_JOB_QUEUE_ROOT", "~/.openclaw/job-queue"))
DEFAULT_DB = os.path.join(DEFAULT_ROOT, "jobs.sqlite3")
DEFAULT_LOGS = os.path.join(DEFAULT_ROOT, "logs")


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _mkdirp(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def _connect(db_path: str) -> sqlite3.Connection:
    _mkdirp(os.path.dirname(db_path))
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS jobs (
          id TEXT PRIMARY KEY,
          name TEXT,
          command TEXT NOT NULL,
          cwd TEXT,
          env_json TEXT,
          status TEXT NOT NULL, -- queued|running|succeeded|failed|canceled
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL,
          started_at TEXT,
          finished_at TEXT,
          pid INTEGER,
          exit_code INTEGER,
          log_path TEXT,
          last_error TEXT
        );
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_status_created ON jobs(status, created_at);")
    conn.commit()


def _is_pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _kill_pid(pid: int, sig: int) -> None:
    os.kill(pid, sig)


@dataclasses.dataclass(frozen=True)
class Job:
    id: str
    name: Optional[str]
    command: str
    cwd: Optional[str]
    env: Dict[str, str]
    status: str
    created_at: str
    updated_at: str
    started_at: Optional[str]
    finished_at: Optional[str]
    pid: Optional[int]
    exit_code: Optional[int]
    log_path: Optional[str]
    last_error: Optional[str]


def _row_to_job(row: sqlite3.Row) -> Job:
    env_json = row["env_json"]
    env: Dict[str, str] = {}
    if env_json:
        try:
            env = json.loads(env_json)
        except Exception:
            env = {}
    return Job(
        id=row["id"],
        name=row["name"],
        command=row["command"],
        cwd=row["cwd"],
        env=env,
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        started_at=row["started_at"],
        finished_at=row["finished_at"],
        pid=row["pid"],
        exit_code=row["exit_code"],
        log_path=row["log_path"],
        last_error=row["last_error"],
    )


def enqueue_job(
    conn: sqlite3.Connection,
    *,
    name: Optional[str],
    command: str,
    cwd: Optional[str],
    env: Dict[str, str],
) -> Job:
    job_id = str(uuid.uuid4())
    now = _utc_now_iso()
    log_dir = DEFAULT_LOGS
    _mkdirp(log_dir)
    log_path = os.path.join(log_dir, f"{job_id}.log")

    conn.execute(
        """
        INSERT INTO jobs (
          id, name, command, cwd, env_json, status,
          created_at, updated_at, log_path
        ) VALUES (?, ?, ?, ?, ?, 'queued', ?, ?, ?)
        """,
        (job_id, name, command, cwd, json.dumps(env) if env else None, now, now, log_path),
    )
    conn.commit()
    return get_job(conn, job_id)


def get_job(conn: sqlite3.Connection, job_id: str) -> Job:
    row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if not row:
        raise SystemExit(f"Job not found: {job_id}")
    return _row_to_job(row)


def list_jobs(conn: sqlite3.Connection, *, limit: int = 20) -> Tuple[Job, ...]:
    rows = conn.execute(
        "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?",
        (limit,),
    ).fetchall()
    return tuple(_row_to_job(r) for r in rows)


def claim_next_job(conn: sqlite3.Connection) -> Optional[Job]:
    # Single-worker claim: grab the oldest queued job.
    row = conn.execute(
        "SELECT * FROM jobs WHERE status='queued' ORDER BY created_at ASC LIMIT 1"
    ).fetchone()
    if not row:
        return None

    job = _row_to_job(row)
    now = _utc_now_iso()
    conn.execute(
        "UPDATE jobs SET status='running', started_at=?, updated_at=? WHERE id=? AND status='queued'",
        (now, now, job.id),
    )
    conn.commit()
    return get_job(conn, job.id)


def mark_done(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    status: str,
    exit_code: Optional[int],
    last_error: Optional[str],
    pid: Optional[int],
) -> None:
    now = _utc_now_iso()
    conn.execute(
        """
        UPDATE jobs
        SET status=?, finished_at=?, updated_at=?, exit_code=?, last_error=?, pid=?
        WHERE id=?
        """,
        (status, now, now, exit_code, last_error, pid, job_id),
    )
    conn.commit()


def attach_pid(conn: sqlite3.Connection, *, job_id: str, pid: int) -> None:
    now = _utc_now_iso()
    conn.execute("UPDATE jobs SET pid=?, updated_at=? WHERE id=?", (pid, now, job_id))
    conn.commit()


def cancel_job(conn: sqlite3.Connection, job_id: str, *, force: bool = False) -> Job:
    job = get_job(conn, job_id)
    if job.status in {"succeeded", "failed", "canceled"}:
        return job

    if job.pid and _is_pid_alive(job.pid):
        try:
            _kill_pid(job.pid, signal.SIGKILL if force else signal.SIGTERM)
        except Exception as e:
            raise SystemExit(f"Failed to signal PID {job.pid}: {e}")

    now = _utc_now_iso()
    conn.execute(
        "UPDATE jobs SET status='canceled', finished_at=?, updated_at=? WHERE id=?",
        (now, now, job_id),
    )
    conn.commit()
    return get_job(conn, job_id)


def run_one_job(conn: sqlite3.Connection, job: Job) -> None:
    log_path = job.log_path or os.path.join(DEFAULT_LOGS, f"{job.id}.log")
    _mkdirp(os.path.dirname(log_path))

    env = os.environ.copy()
    env.update(job.env or {})

    cwd = job.cwd or os.getcwd()

    with open(log_path, "ab", buffering=0) as log_fp:
        header = f"\n=== {job.id} START { _utc_now_iso() } ===\n".encode("utf-8")
        log_fp.write(header)
        log_fp.write(f"cwd: {cwd}\n".encode("utf-8"))
        log_fp.write(f"command: {job.command}\n".encode("utf-8"))
        log_fp.write(b"\n")

        try:
            proc = subprocess.Popen(
                job.command,
                shell=True,
                cwd=cwd,
                env=env,
                stdout=log_fp,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except Exception as e:
            mark_done(conn, job_id=job.id, status="failed", exit_code=None, last_error=str(e), pid=None)
            return

        attach_pid(conn, job_id=job.id, pid=proc.pid)
        exit_code = proc.wait()

        footer = f"\n=== {job.id} END { _utc_now_iso() } exit_code={exit_code} ===\n".encode("utf-8")
        log_fp.write(footer)

        if exit_code == 0:
            mark_done(conn, job_id=job.id, status="succeeded", exit_code=exit_code, last_error=None, pid=proc.pid)
        else:
            mark_done(
                conn,
                job_id=job.id,
                status="failed",
                exit_code=exit_code,
                last_error=f"Non-zero exit code: {exit_code}",
                pid=proc.pid,
            )


def executor_loop(db_path: str, *, sleep_seconds: float, once: bool) -> None:
    conn = _connect(db_path)
    init_db(conn)

    while True:
        job = claim_next_job(conn)
        if job:
            run_one_job(conn, job)
            if once:
                return
            continue

        if once:
            return
        time.sleep(sleep_seconds)


def _print_job(job: Job, *, json_out: bool) -> None:
    payload: Dict[str, Any] = dataclasses.asdict(job)
    if json_out:
        print(json.dumps(payload, indent=2, sort_keys=True))
        return

    name = f" ({job.name})" if job.name else ""
    print(f"{job.id}{name}")
    print(f"  status: {job.status}")
    if job.cwd:
        print(f"  cwd: {job.cwd}")
    print(f"  command: {job.command}")
    if job.pid is not None:
        print(f"  pid: {job.pid} alive={_is_pid_alive(job.pid) if job.pid else False}")
    if job.exit_code is not None:
        print(f"  exit_code: {job.exit_code}")
    if job.log_path:
        print(f"  log: {job.log_path}")
    if job.last_error:
        print(f"  error: {job.last_error}")
    print(f"  created_at: {job.created_at}")
    if job.started_at:
        print(f"  started_at: {job.started_at}")
    if job.finished_at:
        print(f"  finished_at: {job.finished_at}")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(
        prog="openclaw-jobs.py",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=textwrap.dedent(
            """
            Durable job queue for long-running tasks.

            Typical setup:
              1) python3 openclaw-jobs.py init
              2) python3 openclaw-jobs.py run   # run under launchd
              3) python3 openclaw-jobs.py enqueue --name "Download model" --command "curl ..."
              4) python3 openclaw-jobs.py status <jobId>
            """
        ).strip(),
    )
    parser.add_argument(
        "--db",
        default=DEFAULT_DB,
        help=f"SQLite path (default: {DEFAULT_DB}). Also respects OPENCLAW_JOB_QUEUE_ROOT.",
    )

    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init", help="Initialize job queue database")

    p_enqueue = sub.add_parser("enqueue", help="Enqueue a shell command")
    p_enqueue.add_argument("--name", default=None, help="Optional human-readable name")
    p_enqueue.add_argument("--cwd", default=None, help="Working directory (default: current)")
    p_enqueue.add_argument("--env", action="append", default=[], help="Env override KEY=VALUE (repeatable)")
    p_enqueue.add_argument("--command", required=True, help="Shell command to run")
    p_enqueue.add_argument("--json", action="store_true", help="Output JSON")

    p_status = sub.add_parser("status", help="Show job details")
    p_status.add_argument("job_id")
    p_status.add_argument("--json", action="store_true", help="Output JSON")

    p_list = sub.add_parser("list", help="List recent jobs")
    p_list.add_argument("--limit", type=int, default=20)
    p_list.add_argument("--json", action="store_true", help="Output JSON")

    p_tail = sub.add_parser("tail", help="Show last N log lines for a job")
    p_tail.add_argument("job_id")
    p_tail.add_argument("-n", "--lines", type=int, default=80)

    p_cancel = sub.add_parser("cancel", help="Cancel a job (SIGTERM; SIGKILL with --force)")
    p_cancel.add_argument("job_id")
    p_cancel.add_argument("--force", action="store_true")
    p_cancel.add_argument("--json", action="store_true", help="Output JSON")

    p_run = sub.add_parser("run", help="Run executor loop (intended for launchd)")
    p_run.add_argument("--sleep", type=float, default=2.0, help="Sleep seconds when idle")
    p_run.add_argument("--once", action="store_true", help="Process at most one queued job then exit")

    args = parser.parse_args(argv)

    conn = _connect(args.db)
    init_db(conn)

    if args.cmd == "init":
        print(f"OK: initialized {args.db}")
        return 0

    if args.cmd == "enqueue":
        env: Dict[str, str] = {}
        for kv in args.env:
            if "=" not in kv:
                raise SystemExit(f"--env must be KEY=VALUE, got: {kv}")
            k, v = kv.split("=", 1)
            env[k] = v
        job = enqueue_job(conn, name=args.name, command=args.command, cwd=args.cwd, env=env)
        _print_job(job, json_out=args.json)
        return 0

    if args.cmd == "status":
        job = get_job(conn, args.job_id)
        _print_job(job, json_out=args.json)
        return 0

    if args.cmd == "list":
        jobs = list_jobs(conn, limit=args.limit)
        if args.json:
            print(json.dumps([dataclasses.asdict(j) for j in jobs], indent=2, sort_keys=True))
        else:
            for j in jobs:
                label = (j.name or "").strip()
                label = f" {label}" if label else ""
                print(f"{j.id}  {j.status}{label}")
        return 0

    if args.cmd == "tail":
        job = get_job(conn, args.job_id)
        if not job.log_path:
            raise SystemExit("Job has no log_path")
        if not os.path.exists(job.log_path):
            raise SystemExit(f"Log not found: {job.log_path}")
        # Avoid long-running tail -f in agent turns; show last N lines.
        proc = subprocess.run(["tail", "-n", str(args.lines), job.log_path], check=False)
        return proc.returncode

    if args.cmd == "cancel":
        job = cancel_job(conn, args.job_id, force=args.force)
        _print_job(job, json_out=args.json)
        return 0

    if args.cmd == "run":
        executor_loop(args.db, sleep_seconds=args.sleep, once=args.once)
        return 0

    raise SystemExit(f"Unknown command: {args.cmd}")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
