"""Run Hevy and Liftosaur sync jobs with a common persistent scheduler."""

import argparse
import datetime as dt
import getpass
import json
import os
from pathlib import Path
import sqlite3
import sys
import time
from contextlib import closing

import browser_approval
import hevy
import liftosaur
from mcp_records import ManagedRecords, McpRecords, post_json
from outbox import Outbox
from send import DeliveryError, Intake, RetryLater, server_origin


def secret(job, field):
    name = job.get(field)
    value = os.getenv(name) if isinstance(name, str) else None
    if not value:
        raise DeliveryError(f"missing configured {field}")
    return value


def mcp_bearer(job):
    token_file = job.get("mcp_token_file")
    if token_file:
        return Path(token_file).read_text(encoding="utf-8").strip()
    return secret(job, "mcp_token_env")


def sync_provider(job, records, source, state, verify_scope, cursor, end):
    start = cursor - dt.timedelta(minutes=10) if cursor else end - dt.timedelta(days=job.get("initial_days", 1))
    key_file = job.get("api_key_file")
    key = Path(key_file).read_text(encoding="utf-8").strip() if key_file else secret(job, "api_key_env")
    if job["provider"] == "hevy":
        account = hevy.identifier(job["account_id"])
        state.bind("hevy_account", account)
        client = hevy.Hevy(key, account)
        workouts = hevy.Workouts(records, source, state)
        if cursor:
            changed = sum(workouts.apply(row)
                          for row in client.pages("/workouts/events", "events", verify_scope, start))
        else:
            changed = sum(workouts.store(row, start, end)
                          for row in client.pages("/workouts", "workouts", verify_scope))
        return changed, end

    client = liftosaur.Liftosaur(key)
    state.bind("liftosaur_credential", liftosaur.digest(client.key))
    end = min(end, start + dt.timedelta(days=7))
    workouts = liftosaur.Workouts(records, source)
    return sum(workouts.store(row, start, end) for row in client.pages(start, end, verify_scope)), end


def run_job(job):
    origin = server_origin(job["origin"])
    token = Path(job["source_token_file"]).read_text(encoding="utf-8").strip()
    intake = Intake(origin, token)
    subject, domain, source = scope = intake.source_scope()
    if (domain, source) != (job["domain_id"], job["source_id"]):
        raise DeliveryError("source token belongs to a different connection")
    state = Outbox(job["state_db"])
    if job["mode"] == "managed":
        records = ManagedRecords(origin, token, domain, job["record_type"])
    else:
        records = McpRecords(origin, mcp_bearer(job), subject, domain, job["record_type"],
                             source_token=token)

    def verify_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("source scope changed")

    with state.writer_lock():
        state.bind("watch_tower_source", (origin, *scope))
        state.bind("record_type", job["record_type"])
        state.bind("sync_provider", job["provider"])
        with closing(state.connect()) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS sync_cursor (id INTEGER PRIMARY KEY CHECK(id=1), value TEXT NOT NULL)")
            row = db.execute("SELECT value FROM sync_cursor WHERE id=1").fetchone()
        cursor = dt.datetime.fromisoformat(row[0]) if row else None
        end = dt.datetime.now(dt.timezone.utc)
        if cursor is not None and cursor >= end:
            return 0
        changed, cursor = sync_provider(job, records, source, state, verify_scope, cursor, end)
        with closing(state.connect()) as db, db:
            db.execute("INSERT OR REPLACE INTO sync_cursor(id,value) VALUES (1,?)", (cursor.isoformat(),))
        return changed


def load_jobs(path):
    jobs = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(jobs, list) or not jobs:
        raise DeliveryError("the manifest must contain at least one source job")
    states, sources = set(), set()
    for job in jobs:
        if (not isinstance(job, dict) or job.get("provider") not in ("hevy", "liftosaur")
                or job.get("mode") not in ("external", "managed")):
            raise DeliveryError("each job needs a supported provider and mode")
        for key in ("origin", "domain_id", "source_id", "source_token_file", "record_type", "state_db"):
            if not isinstance(job.get(key), str) or not job[key]:
                raise DeliveryError(f"each job needs {key}")
        if job["mode"] == "external":
            options = [job.get(name) for name in ("mcp_token_file", "mcp_token_env") if name in job]
            if len(options) != 1 or not isinstance(options[0], str) or not options[0].strip():
                raise DeliveryError("each external job needs one MCP token file or environment variable")
        days, interval = job.get("initial_days", 1), job.get("interval_seconds", 300)
        if type(days) is not int or not 1 <= days <= 7 or type(interval) is not int or interval < 30:
            raise DeliveryError("initial_days must be 1–7 and interval_seconds at least 30")
        state = Path(job["state_db"]).resolve()
        source = (server_origin(job["origin"]), job["domain_id"], job["source_id"])
        if state in states or source in sources or state == Path(job["source_token_file"]).resolve():
            raise DeliveryError("each source requires a distinct connection and state database")
        states.add(state)
        sources.add(source)
    return jobs


def save_private(path, value):
    path = Path(path)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            output.write(value + "\n")
            output.flush()
            os.fsync(output.fileno())
    except Exception:
        path.unlink()
        raise


def claim_token(origin, mode, code, token_file):
    Intake(origin, code)
    path = Path(token_file)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            token = post_json(origin, "/ingest/v1/connections/claim", code, {"mode": mode}).get("token")
            Intake(origin, token)
            output.write(token + "\n")
            output.flush()
            os.fsync(output.fileno())
    except Exception:
        path.unlink()
        raise


def claim(args):
    origin = server_origin(args.origin)
    if args.browser_key_file:
        key_path = Path(args.browser_key_file)
        if key_path.resolve() == Path(args.token_file).resolve():
            raise DeliveryError("choose different paths for the provider key and source token")

        def submit(code, key):
            try:
                if not key or not key.isascii() or not key.isprintable() or any(ch.isspace() for ch in key):
                    return False
                save_private(key_path, key)
                try:
                    claim_token(origin, args.mode, code, args.token_file)
                except Exception:
                    key_path.unlink()
                    raise
            except (OSError, DeliveryError):
                return False
            return True

        if not browser_approval.approve(submit, publish=lambda url: print("Open " + url, flush=True)):
            raise DeliveryError("browser approval expired")
    else:
        if not sys.stdin.isatty():
            raise DeliveryError("enter the claim code in an interactive terminal")
        code = getpass.getpass("Watch Tower claim code: ").strip()
        claim_token(origin, args.mode, code, args.token_file)
    print("Connection claimed")


def run(args):
    jobs = load_jobs(args.manifest)
    due = [0.0] * len(jobs)
    failed = False
    while True:
        for index, job in enumerate(jobs):
            if time.monotonic() < due[index]:
                continue
            interval = job.get("interval_seconds", 300)
            try:
                changed = run_job(job)
                print(f"{job['provider']} job {index + 1}: {changed} changed", flush=True)
            except (DeliveryError, OSError, ValueError, KeyError, sqlite3.Error) as error:
                failed = True
                print(f"{job['provider']} job {index + 1}: sync did not complete", file=sys.stderr, flush=True)
                if isinstance(error, RetryLater):
                    interval = max(interval, error.retry_after)
            due[index] = time.monotonic() + interval
        if args.once:
            return int(failed)
        time.sleep(max(0, min(due) - time.monotonic()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    link = commands.add_parser("claim")
    link.add_argument("origin")
    link.add_argument("mode", choices=["external", "managed"])
    link.add_argument("token_file")
    link.add_argument("--browser-key-file", metavar="PATH", help="approve on a loopback page and save the provider API key")
    execute = commands.add_parser("run")
    execute.add_argument("manifest")
    execute.add_argument("--once", action="store_true")
    args = parser.parse_args()
    return claim(args) if args.operation == "claim" else run(args)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (DeliveryError, OSError, ValueError) as error:
        sys.exit(str(error) if isinstance(error, DeliveryError) else "could not load or save worker configuration")

