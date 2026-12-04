"""Exercise the NGINX HTTP gateway with disposable services and a local API binary."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


API_DIR = Path(__file__).resolve().parents[1]
ROOT = API_DIR.parents[1]
GATEWAY_IMAGE = "nginx:1.30.8-alpine@sha256:8eb04fe3b385090e9aa02961f77398ad09b6bf33ab07f6669a5bb7acce22c0d3"
EVENT_KIND = "http.smoke.event"
SERIES_KIND = "http.smoke.series"
SUBJECT = "scope-a"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def retry(predicate, message, seconds=35):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        try:
            if predicate():
                return
        except (URLError, OSError):
            pass
        sleep(0.25)
    raise RuntimeError(message)


def docker(*args, check_exit=True):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=45)
    if check_exit:
        check(result.returncode == 0, f"Docker {args[0]} failed")
    return result


def stop_container(name):
    docker("rm", "-f", "-v", name, check_exit=False)


def stop_api(process):
    if process.poll() is None:
        process.terminate()
        process.wait(timeout=10)


class Fixture:
    def __init__(self, stack, directory, binary):
        self.stack = stack
        self.directory = directory
        self.binary = binary
        self.project = f"wt-gateway-smoke-{secrets.token_hex(5)}"
        self.control, db_password = (secrets.token_hex(32) for _ in range(2))
        docker("network", "create", self.project)
        stack.callback(docker, "network", "rm", self.project, check_exit=False)
        self.db = self.start("db", "-e", f"POSTGRES_PASSWORD={db_password}", "-p", "127.0.0.1::5432",
                             "timescale/timescaledb:2.31.2-pg17-oss")
        self.nats = self.start("nats", "-p", "127.0.0.1::4222", "nats:2.12.15-alpine", "-js")
        retry(lambda: docker("exec", self.db, "pg_isready", "-h", "127.0.0.1", "-U", "postgres",
                             check_exit=False).returncode == 0, "fixture database unavailable")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.api_port = listener.getsockname()[1]
        self.base = f"http://127.0.0.1:{self.api_port}"
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("WATCH_TOWER_", "OPENFGA_"))}
        self.env.update(
            WATCH_TOWER_DATABASE_URL=f"postgres://postgres:{db_password}@127.0.0.1:{self.port(self.db, '5432/tcp')}/postgres",
            WATCH_TOWER_NATS_URL=f"nats://127.0.0.1:{self.port(self.nats, '4222/tcp')}",
            WATCH_TOWER_BIND_ADDRESS=f"127.0.0.1:{self.api_port}",
            WATCH_TOWER_SERVICE_READ_TOKEN=secrets.token_hex(32),
            WATCH_TOWER_SERVICE_CONTROL_TOKEN=self.control,
            WATCH_TOWER_ALLOW_PRIVATE_SERVICE_BEARERS="1",
            WATCH_TOWER_ALLOW_DEV_BEARERS="0",
        )

    def start(self, suffix, *args, network=None):
        name = f"{self.project}-{suffix}"
        self.stack.callback(stop_container, name)
        docker("run", "-d", "--name", name, "--network", network or self.project, *args)
        return name

    @staticmethod
    def port(container, service):
        return int(docker("port", container, service).stdout.strip().rsplit(":", 1)[1])

    def request(self, path, bearer=None, body=None):
        headers = {"Content-Type": "application/json"}
        if bearer:
            headers["Authorization"] = f"Bearer {bearer}"
        data = None if body is None else json.dumps(body).encode()
        with urlopen(Request(self.base + path, data=data, headers=headers), timeout=20) as response:
            return json.load(response)

    def start_api(self):
        log = self.stack.enter_context((self.directory / "api.log").open("ab"))
        self.api = subprocess.Popen([str(self.binary)], env=self.env, stdout=log, stderr=log)
        self.stack.callback(stop_api, self.api)
        retry(lambda: self.request("/healthz"), "fixture API unavailable")

    def sql(self, query):
        return docker("exec", self.db, "psql", "-U", "postgres", "-d", "postgres", "-At",
                      "-v", "ON_ERROR_STOP=1", "-c", query).stdout.strip()

    def start_gateway(self):
        network = None
        api_host = "host.docker.internal"
        listen = 8080
        expose = ("-p", "127.0.0.1::8080")
        if sys.platform.startswith("linux"):
            network = "host"
            api_host = "127.0.0.1"
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listen = listener.getsockname()[1]
        template = ROOT / "services/gateway/default.conf.template"
        gateway = self.start(
            "gateway", *expose,
            "-e", "NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1",
            "-e", f"WATCH_TOWER_GATEWAY_PORT={listen}",
            "-e", f"WATCH_TOWER_GATEWAY_API={api_host}:{self.api_port}",
            "-v", f"{template}:/etc/nginx/templates/default.conf.template:ro", GATEWAY_IMAGE,
            network=network,
        )
        port = listen if network else self.port(gateway, "8080/tcp")
        return f"http://127.0.0.1:{port}"

    def seed(self):
        self.sql("INSERT INTO watch_tower.subject(id,timezone) VALUES ('scope-a','UTC')")
        self.request("/ingest/v1/types", self.control, {
            "domain_id": "fixture", "kind": EVENT_KIND, "unit": "count",
            "retention_seconds": 86400, "schema": {"type": "object"},
        })
        self.sql(
            "INSERT INTO watch_tower.series_profile(domain_id,kind,unit,retention,sample_schema,requires_record)"
            f" VALUES ('fixture','{SERIES_KIND}','count','1 day','{{\"type\":\"object\"}}',false)"
        )

def event(when, key):
    return {"kind": EVENT_KIND, "schema_version": 1, "event_key": key,
            "occurred_at": when, "payload": {"nested": [1, "text"]}}


def series(when, key):
    return {"kind": SERIES_KIND, "request_key": key, "samples": [
        {"sample_key": key, "occurred_at": when, "value": {"nested": [2, "text"]}},
    ]}


def upload(base, path, body=None, token=None, content_type="application/json"):
    headers = {}
    if content_type is not None:
        headers["Content-Type"] = content_type
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    request = Request(base + path, data=body, headers=headers)
    if body is not None and content_type is None:
        # urllib adds a default Content-Type to POST bodies. An empty value
        # exercises the same Axum rejection as an absent media type.
        request.add_header("Content-Type", "")
    try:
        response = urlopen(request, timeout=15)
    except HTTPError as error:
        response = error
    with response:
        return response.code, response.headers.get("Content-Type"), response.read()


def check_http_uploads(fixture, public, when):
    token = fixture.request("/ingest/v1/sources", fixture.control, {
        "subject_id": SUBJECT, "domain_id": "fixture", "source_id": "http-gateway",
        "allowed_kinds": [EVENT_KIND], "allowed_series_kinds": [SERIES_KIND],
    })["token"]
    retry(lambda: upload(public, "/healthz")[0] == 200, "public gateway did not reach the API")
    for route, payload, status in (("events", event(when, "http-upload"), 202),
                                   ("series", series(when, "http-upload"), 200)):
        path = f"/ingest/v1/{route}"
        body = json.dumps(payload).encode()
        response = upload(public, path, body, token)
        check(response[:2] == (status, "application/json"),
              f"{route} upload returned {response!r}")
        if route == "events":
            check(json.loads(response[2])["event_key"] == "http-upload", "event receipt changed")
        else:
            check(json.loads(response[2]) == {"status": "accepted", "sample_count": 1, "inserted_count": 1},
                  "series receipt changed")
        check(upload(public, path, body, token)[0] == status, f"{route} replay failed")
        check(upload(public, path, body, token) == upload(fixture.base, path, body, token),
              f"{route} replay response differs from direct API response")

        invalid = {**payload, "payload": []} if route == "events" else {**payload, "samples": ["invalid"]}
        cases = [
            (401, body, None, "application/json"),
            (401, body, secrets.token_hex(32), "application/json"),
            (403, json.dumps({**payload, "kind": "ungranted"}).encode(), token, "application/json"),
            (400, b"{", token, "application/json"),
            (413, body + b" " * (256 * 1024), token, "application/json"),
            (415, body, token, None),
            (415, body, token, "multipart/form-data; boundary=fixture"),
            (422, json.dumps(invalid).encode(), token, "application/json"),
        ]
        for expected, data, bearer, media_type in cases:
            direct = upload(fixture.base, path, data, bearer, media_type)
            routed = upload(public, path, data, bearer, media_type)
            check(direct[0] == expected and routed == direct,
                  f"{route} expected identical {expected} responses, got {direct!r} and {routed!r}")
        check(upload(public, path) == upload(fixture.base, path), f"{route} method rejection changed")
        check(upload(public, f"{path}?Authorization=Bearer%20{token}", body)[0] == 401,
              f"{route} accepted credentials from the query string")

    too_large = b"{}" + b" " * (8 * 1024 * 1024)
    event_path = "/ingest/v1/events"
    check(upload(public, event_path, too_large, token) == upload(fixture.base, event_path, too_large, token),
          "gateway size limit changed the upload rejection")

    retry(lambda: fixture.sql("""
        SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id='fixture'
          AND subject_id='scope-a' AND source_id='http-gateway' AND event_key='http-upload'
          AND payload='{"nested":[1,"text"]}'::jsonb
    """) == "1", "public HTTP event did not persist exactly once")
    check(fixture.sql("""
        SELECT count(*) FROM watch_tower.series_sample WHERE domain_id='fixture'
          AND subject_id='scope-a' AND source_id='http-gateway' AND sample_key='http-upload'
          AND value='{"nested":[2,"text"]}'::jsonb
    """) == "1", "public HTTP series did not persist exactly once")
    print("HTTP events and series persisted, with identical success, replay, and rejection responses.", flush=True)


def smoke(fixture):
    fixture.start_api()
    fixture.seed()
    when = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    check_http_uploads(fixture, fixture.start_gateway(), when)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    suffix = ".exe" if sys.platform == "win32" else ""
    parser.add_argument("--api-bin", type=Path, default=API_DIR / "target" / "debug" / f"watch-tower-api{suffix}")
    args = parser.parse_args()
    binary = args.api_bin.resolve()
    check(binary.is_file(), "build the Super Planet API before running the ingestion smoke test")
    with TemporaryDirectory(prefix="wt-gateway-smoke-") as directory, ExitStack() as stack:
        smoke(Fixture(stack, Path(directory), binary))


if __name__ == "__main__":
    main()
