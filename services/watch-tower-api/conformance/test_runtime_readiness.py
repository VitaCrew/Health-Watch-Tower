"""End-to-end probe for an API executable and a disposable PostgreSQL container.

Run after building the API. Pass a PostgreSQL container with the postgres role
and its published loopback port. This test creates a new database and NATS
container and removes both on exit.
"""
import argparse
import contextlib
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

from verify_contract_matrix import verify


def loopback_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def docker(*args):
    return subprocess.run(
        ["docker", *args], check=True, text=True, capture_output=True, timeout=35
    ).stdout.strip()


def retry(condition, label, seconds=25):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if result := condition():
                return result
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.25)
    raise AssertionError(f"Timed out waiting for {label}")


def run(args):
    fixture = "wt_readiness_" + secrets.token_hex(5)
    api_port = loopback_port()
    nats_port = loopback_port()
    read_token = secrets.token_urlsafe(32)
    admin = secrets.token_urlsafe(32)

    def psql(sql, database=fixture):
        return docker("exec", args.postgres_container, "psql", "-X", "-v", "ON_ERROR_STOP=1",
                      "-U", "postgres", "-d", database, "-Atc", sql)

    def request(path, token=None, json_body=None, extra=None):
        headers = {"Accept": "application/json", **(extra or {})}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        body = None
        if json_body is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(json_body).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{api_port}{path}", body, headers)
        try:
            response = urllib.request.urlopen(req, timeout=12)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response) if response.headers.get_content_type() == "application/json" else response.read()

    def ready(broker):
        status, data = request("/readyz")
        assert status == 200 and data["capabilities"]["read_storage"], data
        return data if data["capabilities"]["event_ingest"] is broker else None

    def assert_mcp_reads():
        status, result = request("/mcp", read_token, {"jsonrpc": "2.0", "id": 1,
                                 "method": "tools/list", "params": {}})
        assert status == 200 and isinstance(result["result"]["tools"], list), result
        for version in ("2025-03-26", "2025-06-18"):
            status, response = request("/mcp", read_token, {
                "jsonrpc": "2.0", "id": 2, "method": "initialize",
                "params": {"protocolVersion": version},
            })
            assert status == 200 and response["result"]["protocolVersion"] == version, response
            info = response["result"]["serverInfo"]
            assert info["name"] == "health-watch-tower", info
            if version == "2025-03-26":
                assert set(info) == {"name", "version"}, info
            else:
                assert info["title"] == "Super Planet", info

    env = {name: value for name, value in os.environ.items()
           if not name.upper().startswith(("WATCH_TOWER_", "OPENFGA_"))}
    env.update(
        WATCH_TOWER_DATABASE_URL=f"postgresql://postgres@127.0.0.1:{args.postgres_port}/{fixture}",
        WATCH_TOWER_NATS_URL=f"nats://127.0.0.1:{nats_port}",
        WATCH_TOWER_BIND_ADDRESS=f"127.0.0.1:{api_port}",
        WATCH_TOWER_SERVICE_READ_TOKEN=read_token,
        WATCH_TOWER_SERVICE_CONTROL_TOKEN=admin,
    )
    psql(f"CREATE DATABASE {fixture} TEMPLATE template0", "postgres")
    nats_added = False
    try:
        with tempfile.TemporaryFile() as logs:
            api = subprocess.Popen([str(args.api.resolve())], env=env, stdout=logs, stderr=logs,
                                   creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            try:
                assert retry(lambda: ready(False), "degraded API")["status"] == "degraded"
                assert_mcp_reads()
                psql("INSERT INTO watch_tower.subject(id,timezone) VALUES ('probe','UTC')")
                code, registered = request("/ingest/v1/types", admin, {
                    "domain_id": "probe", "kind": "measure", "unit": "count",
                    "retention_seconds": 86400, "schema": {"type": "object"}
                })
                assert code == 200, registered
                code, source = request("/ingest/v1/sources", admin, {
                    "subject_id": "probe", "domain_id": "probe", "source_id": "device",
                    "allowed_kinds": ["measure"]
                })
                assert code == 200, source
                token = source["token"]
                matrix = json.loads(Path(__file__).with_name("contract_matrix.fixture.json").read_text(encoding="utf-8"))
                credentials = {"reader": read_token, "source": token, None: None}
                invoke = lambda path, name, body, headers: request(path, credentials[name], body, headers)
                assert len(verify(matrix, "fixture", invoke)) == 3
                matrix["contracts"][0]["cases"][0]["response"]["source_id"] = "incompatible"
                try:
                    verify(matrix, "fixture", invoke)
                except ValueError as error:
                    assert "source_id" in str(error)
                else:
                    raise AssertionError("incompatible consumer contract was accepted")
                event = {"kind": "measure", "event_key": "retry-1", "payload": {"value": 1},
                         "schema_version": registered["schema_version"],
                         "occurred_at": datetime.now(timezone.utc).isoformat(timespec="microseconds")}
                code, degraded = request("/ingest/v1/events", token, event)
                assert code == 503 and degraded["code"] == "event_ingest_temporarily_unavailable", degraded
                psql("UPDATE watch_tower.ingest_event_key SET reserved_at=now()-interval '6 minutes' "
                     "WHERE event_key='retry-1'")
                scan = {"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {
                    "name": "get_runtime_reconciliation", "arguments": {
                        "subject_id": "probe", "domain_id": "probe",
                        "start": event["occurred_at"], "end": datetime.now(timezone.utc).isoformat(),
                    }
                }}
                status, response = request("/mcp", admin, scan)
                assert status == 200, response
                items = response["result"]["structuredContent"]["items"]
                assert len(items) == 1 and items[0]["status"] == "publication_unconfirmed", items
                docker("run", "-d", "--name", fixture, "-p", f"127.0.0.1:{nats_port}:4222",
                       "nats:2.12.15-alpine", "-js")
                nats_added = True
                retry(lambda: ready(True), "NATS writer")
                code, receipt = request("/ingest/v1/events", token, event, {"X-Watch-Tower-Include-Trace":"true"})
                assert code == 202 and receipt["trace_id"], receipt
                retry(lambda: psql("SELECT count(*) FROM watch_tower.retained_ingest_event "
                                   "WHERE event_key='retry-1'") == "1", "committed event")
                code, trace = request("/mcp", admin, {"jsonrpc":"2.0","id":3,"method":"tools/call","params":{
                    "name":"get_processing_trace","arguments":{"domain_id":"probe","subject_id":"probe","trace_id":receipt["trace_id"]}}})
                assert code == 200, trace
                stages = trace["result"]["structuredContent"]
                assert stages["stored_at"] and stages["broker_confirmed_at"], trace
                assert not {"payload", "event_key", "source_id"} & stages.keys()

                candidate = secrets.token_urlsafe(32)
                rotation_path = "/ingest/v1/sources/device/rotation"
                rotation = {"subject_id": "probe", "domain_id": "probe", "next_token": candidate,
                            "operation": "stage", "overlap_seconds": 300}
                assert request(rotation_path, admin, rotation)[0] == 200
                rotation["operation"] = "finalize"
                assert request(rotation_path, admin, rotation)[0] == 409

                docker("stop", fixture)
                retry(lambda: ready(False), "broker outage status")
                assert_mcp_reads()
                event["event_key"] = "retry-2"
                code, degraded = request("/ingest/v1/events", candidate, event)
                assert code == 503 and degraded["retryable"], degraded
                docker("start", fixture)
                retry(lambda: ready(True), "writer reconnection")
                assert request("/ingest/v1/events", candidate, event)[0] == 202
                retry(lambda: psql("SELECT count(*) FROM watch_tower.retained_ingest_event "
                                   "WHERE event_key='retry-2'") == "1", "event after reconnection")
                assert request(rotation_path, admin, rotation)[0] == 200
                assert request("/ingest/v1/source", token)[0] == 401
                assert request("/ingest/v1/source", candidate)[0] == 200
                psql("""CREATE FUNCTION watch_tower.slow_probe() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.event_key LIKE 'slow-probe-%' THEN PERFORM pg_sleep(0.40); END IF;
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER test_slow_probe BEFORE INSERT ON watch_tower.ingest_event
                    FOR EACH ROW EXECUTE FUNCTION watch_tower.slow_probe();
                """)
                for prefix, count, expected in (("slow", 2, 1), ("fast", 6, 2)):
                    for index in range(count):
                        event["event_key"] = f"{prefix}-probe-{index}"
                        assert request("/ingest/v1/events", candidate, event)[0] == 202
                        retry(lambda: psql("SELECT count(*) FROM watch_tower.retained_ingest_event "
                                           f"WHERE event_key='{event['event_key']}'") == "1", "committed probe event")
                    retry(lambda: request("/readyz")[1]["capabilities"]["backfill_concurrency"] == expected,
                          f"adaptive concurrency {expected}")
                assert api.poll() is None
                print("Readiness, broker recovery, contracts, trace and adaptive backfill passed.")
            except Exception:
                logs.seek(0)
                print(logs.read().decode(errors="replace"))
                raise
            finally:
                api.terminate()
                api.wait(timeout=10)
    finally:
        if nats_added:
            with contextlib.suppress(subprocess.SubprocessError):
                docker("rm", "-f", fixture)
        psql(f"DROP DATABASE {fixture} WITH (FORCE)", "postgres")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("api", type=Path)
    parser.add_argument("postgres_container")
    parser.add_argument("postgres_port", type=int)
    run(parser.parse_args())
