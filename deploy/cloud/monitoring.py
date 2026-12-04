"""Export customer metrics without exposing a public monitoring endpoint."""

from datetime import datetime
import json
import subprocess
import time

from customer import atomic_text


CAPABILITIES = ("read_storage", "read_authorization", "event_ingest", "event_writer", "rule_processing")


def collect(customer, target):
    project = customer.spec["customer"]
    metrics = {"monitor_timestamp_seconds": int(time.time())}
    try:
        readiness = customer.capabilities()
        metrics["ready"] = int(readiness["status"] == "ready")
        metrics.update({name: int(readiness["capabilities"].get(name) is True) for name in CAPABILITIES})
    except (OSError, RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError):
        metrics.update({name: 0 for name in ("ready", *CAPABILITIES)})
    metrics["last_backup_timestamp_seconds"] = 0
    if value := customer.info.get("last_backup_at"):
        metrics["last_backup_timestamp_seconds"] = int(datetime.fromisoformat(value).timestamp())
    if customer.info.get("offsite_backup_expected"):
        value = customer.info.get("last_offsite_backup_at")
        metrics["last_offsite_backup_timestamp_seconds"] = int(datetime.fromisoformat(value).timestamp()) if value else 0
    try:
        queued = customer.psql("watchtower", """
SELECT json_build_object(
    'queued_events', count(*),
    'oldest_queued_event_seconds', COALESCE(GREATEST(0, EXTRACT(EPOCH FROM now() - min(queued_at))), 0)
)
FROM watch_tower.ingest_event_key
WHERE queued_at IS NOT NULL AND NOT persisted AND storage_failed_at IS NULL;
""")
        metrics.update(json.loads(queued))
        metrics["queue_probe"] = 1
    except (OSError, RuntimeError, subprocess.TimeoutExpired, json.JSONDecodeError):
        metrics["queue_probe"] = 0
    try:
        result = customer.compose("exec", "-T", "watch-tower-postgres", "df", "-Pk", "/var/lib/postgresql/data")
        metrics["database_disk_used_ratio"] = int(result.splitlines()[-1].split()[-2].rstrip("%")) / 100
        metrics["disk_probe"] = 1
    except (OSError, RuntimeError, subprocess.TimeoutExpired, IndexError, ValueError):
        metrics["disk_probe"] = 0
    atomic_text(target, "".join(f'super_tower_{name}{{customer="{project}"}} {value}\n'
                               for name, value in sorted(metrics.items())), 0o644)
