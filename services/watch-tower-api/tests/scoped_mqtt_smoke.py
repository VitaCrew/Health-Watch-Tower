"""Exercise Bento MQTT and Hevy sync with disposable services and a local API binary."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen


API_DIR = Path(__file__).resolve().parents[1]
ROOT = API_DIR.parents[1]
BENTO_IMAGE = "health-watch-tower-bento:smoke"
EVENT_KIND = "mqtt.smoke.event"
SERIES_KIND = "mqtt.smoke.series"
SUBJECTS = ("scope-a", "scope-b")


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
        self.project = f"wt-scoped-smoke-{secrets.token_hex(5)}"
        self.admin, self.control, self.bridge_token, self.bridge_password, db_password = (
            secrets.token_hex(32) for _ in range(5)
        )
        self.mqtt_password = secrets.token_hex(32)
        docker("network", "create", self.project)
        stack.callback(docker, "network", "rm", self.project, check_exit=False)
        self.db = self.start("db", "-e", f"POSTGRES_PASSWORD={db_password}", "-p", "127.0.0.1::5432",
                             "timescale/timescaledb:2.31.2-pg17-oss")
        self.nats = self.start("nats", "-p", "127.0.0.1::4222", "nats:2.12.15-alpine", "-js")
        conf = API_DIR / "mosquitto" / "scoped.conf"
        self.broker = self.start(
            "broker", "--network-alias", "watch-tower-mosquitto-scoped", "-p", "127.0.0.1::1883",
            "-e", f"FIXTURE_ADMIN={self.admin}", "-v", f"{conf}:/mosquitto/config/scoped.conf:ro",
            "eclipse-mosquitto:2.0.23", "sh", "-ec",
            'mosquitto_ctrl dynsec init /mosquitto/data/dynamic-security.json watchtower-admin "$FIXTURE_ADMIN"'
            " && chown 1883:1883 /mosquitto/data/dynamic-security.json"
            " && exec mosquitto -c /mosquitto/config/scoped.conf",
        )
        mqtt_conf = API_DIR / "mosquitto" / "mosquitto.conf"
        self.single_broker = self.start(
            "single-broker", "--network-alias", "watch-tower-mosquitto", "-p", "127.0.0.1::1883",
            "-e", f"FIXTURE_MQTT_PASSWORD={self.mqtt_password}", "-v", f"{mqtt_conf}:/mosquitto/config/mqtt.conf:ro",
            "eclipse-mosquitto:2.0.23", "sh", "-ec",
            'mosquitto_passwd -b -c /mosquitto/data/passwd watchtower "$FIXTURE_MQTT_PASSWORD"'
            " && chown 1883:1883 /mosquitto/data/passwd"
            " && exec mosquitto -c /mosquitto/config/mqtt.conf",
        )
        retry(lambda: docker("exec", self.db, "pg_isready", "-h", "127.0.0.1", "-U", "postgres",
                             check_exit=False).returncode == 0, "fixture database unavailable")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            self.api_port = listener.getsockname()[1]
        self.base = f"http://127.0.0.1:{self.api_port}"
        self.broker_port = self.port(self.broker, "1883/tcp")
        self.single_broker_port = self.port(self.single_broker, "1883/tcp")
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith(("WATCH_TOWER_", "OPENFGA_"))}
        self.env.update(
            WATCH_TOWER_DATABASE_URL=f"postgres://postgres:{db_password}@127.0.0.1:{self.port(self.db, '5432/tcp')}/postgres",
            WATCH_TOWER_NATS_URL=f"nats://127.0.0.1:{self.port(self.nats, '4222/tcp')}",
            WATCH_TOWER_BIND_ADDRESS=f"127.0.0.1:{self.api_port}",
            WATCH_TOWER_SERVICE_READ_TOKEN=secrets.token_hex(32),
            WATCH_TOWER_SERVICE_CONTROL_TOKEN=self.control,
            WATCH_TOWER_MQTT_BRIDGE_TOKEN=self.bridge_token,
            WATCH_TOWER_SCOPED_MQTT_HOST="127.0.0.1",
            WATCH_TOWER_SCOPED_MQTT_PORT=str(self.broker_port),
            WATCH_TOWER_SCOPED_MQTT_ADMIN_PASSWORD=self.admin,
            WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD=self.bridge_password,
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

    def expect_status(self, path, bearer, body, status):
        try:
            self.request(path, bearer, body)
        except HTTPError as error:
            check(error.code == status, f"{path} returned {error.code}, expected {status}")
        else:
            raise RuntimeError(f"{path} succeeded, expected {status}")

    def start_api(self):
        log = self.stack.enter_context((self.directory / "api.log").open("ab"))
        self.api = subprocess.Popen([str(self.binary)], env=self.env, stdout=log, stderr=log)
        self.stack.callback(stop_api, self.api)
        retry(lambda: self.request("/healthz"), "fixture API unavailable")

    def sql(self, query):
        return docker("exec", self.db, "psql", "-U", "postgres", "-d", "postgres", "-At",
                      "-v", "ON_ERROR_STOP=1", "-c", query).stdout.strip()

    def start_bridge(self, provider_port, mqtt_token, hevy_token, liftosaur_token, api_key, webhook_secret):
        network = None
        api_host = "host.docker.internal"
        broker = "watch-tower-mosquitto-scoped:1883"
        single_broker = "watch-tower-mosquitto:1883"
        expose = ("-p", "127.0.0.1::4195")
        if sys.platform.startswith("linux"):
            network = "host"
            api_host = "127.0.0.1"
            broker = f"127.0.0.1:{self.broker_port}"
            single_broker = f"127.0.0.1:{self.single_broker_port}"
            expose = ()
        container = self.start(
            "bridge", *expose,
            "-e", f"WATCH_TOWER_BENTO_API=http://{api_host}:{self.api_port}",
            "-e", f"WATCH_TOWER_BENTO_SCOPED_BROKER=tcp://{broker}",
            "-e", f"WATCH_TOWER_BENTO_MQTT_BROKER=tcp://{single_broker}",
            "-e", f"WATCH_TOWER_MQTT_SOURCE_TOKEN={mqtt_token}",
            "-e", f"WATCH_TOWER_MQTT_PASSWORD={self.mqtt_password}",
            "-e", f"WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD={self.bridge_password}",
            "-e", f"WATCH_TOWER_MQTT_BRIDGE_TOKEN={self.bridge_token}",
            "-e", "WATCH_TOWER_TELEGRAF_INTAKE=1",
            "-e", "WATCH_TOWER_HEVY_SYNC=1",
            "-e", f"WATCH_TOWER_HEVY_API=http://{api_host}:{provider_port}/v1",
            "-e", f"WATCH_TOWER_HEVY_API_KEY={api_key}",
            "-e", f"WATCH_TOWER_HEVY_WEBHOOK_SECRET={webhook_secret}",
            "-e", f"WATCH_TOWER_HEVY_SOURCE_TOKEN={hevy_token}",
            "-e", "WATCH_TOWER_HEVY_ACCOUNT_ID=fixture-account",
            "-e", "WATCH_TOWER_HEVY_DOMAIN=hevy-fixture",
            "-e", "WATCH_TOWER_HEVY_SOURCE_ID=connector",
            "-e", "WATCH_TOWER_HEVY_RECORD_TYPE=activity",
            "-e", "WATCH_TOWER_HEVY_POLL_INTERVAL=1s",
            "-e", "WATCH_TOWER_LIFTOSAUR_SYNC=1",
            "-e", f"WATCH_TOWER_LIFTOSAUR_API=http://{api_host}:{provider_port}/v1",
            "-e", f"WATCH_TOWER_LIFTOSAUR_API_KEY={api_key}",
            "-e", f"WATCH_TOWER_LIFTOSAUR_SOURCE_TOKEN={liftosaur_token}",
            "-e", "WATCH_TOWER_LIFTOSAUR_DOMAIN=liftosaur-fixture",
            "-e", "WATCH_TOWER_LIFTOSAUR_SOURCE_ID=connector",
            "-e", "WATCH_TOWER_LIFTOSAUR_RECORD_TYPE=activity",
            "-e", "WATCH_TOWER_LIFTOSAUR_POLL_INTERVAL=1s",
            BENTO_IMAGE,
            network=network,
        )
        port = 4195 if network else self.port(container, "4195/tcp")
        self.bento_url = f"http://127.0.0.1:{port}"
        self.webhook_url = self.bento_url + "/webhooks/hevy"
        return container

    def seed_managed(self, provider, token):
        token_hash = hashlib.sha256(token.encode()).hexdigest()
        self.sql(f"""
            INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
                VALUES ('fixture-issuer','fixture-client','fixture-account','scope-a') ON CONFLICT DO NOTHING;
            INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
                VALUES ('{provider}-write','scope-a','fixture-client','{provider}-fixture.write',1,'fixture-account');
            INSERT INTO watch_tower.timetable_record_type(id,domain_id,record_schema,item_schema)
                VALUES ('activity','{provider}-fixture','{{"type":"object"}}','{{"type":"object"}}');
            INSERT INTO watch_tower.data_connection
                (subject_id,domain_id,source_id,mode,issuer,issuer_client_id,issuer_subject,write_grant_id,scope,expires_at,claimed_at)
                VALUES ('scope-a','{provider}-fixture','connector','managed','fixture-issuer','fixture-client',
                    'fixture-account','{provider}-write','{{}}',now() + interval '1 day',now());
            INSERT INTO watch_tower.ingest_source
                (token_hash,subject_id,domain_id,source_id,allowed_kinds,allowed_record_types,issuer,issuer_client_id,issuer_subject,write_grant_id)
                VALUES (decode('{token_hash}','hex'),'scope-a','{provider}-fixture','connector','{{}}','{{activity}}',
                    'fixture-issuer','fixture-client','fixture-account','{provider}-write');
        """)

    def seed(self):
        self.sql("INSERT INTO watch_tower.subject(id,timezone) VALUES ('scope-a','UTC'),('scope-b','UTC')")
        self.request("/ingest/v1/types", self.control, {
            "domain_id": "fixture", "kind": EVENT_KIND, "unit": "count",
            "retention_seconds": 86400, "schema": {"type": "object"},
        })
        self.sql(
            "INSERT INTO watch_tower.series_profile(domain_id,kind,unit,retention,sample_schema,requires_record)"
            f" VALUES ('fixture','{SERIES_KIND}','count','1 day','{{\"type\":\"object\"}}',false)"
        )
        source_scope = {
            "domain_id": "fixture", "source_id": "gateway", "mqtt": True,
            "allowed_kinds": [EVENT_KIND], "allowed_series_kinds": [SERIES_KIND],
        }
        first = self.request("/ingest/v1/sources", self.control, {
            **source_scope, "subject_id": SUBJECTS[0],
        })
        code = secrets.token_hex(32)
        code_hash = hashlib.sha256(code.encode()).hexdigest()
        # A pending MCP connection for the second subject, with its linked identity and consent.
        self.sql(f"""
            INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id)
                VALUES ('fixture-issuer','fixture-client','second-fixture-account','scope-b');
            INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity)
                VALUES ('scope-b-write','scope-b','fixture-client','fixture.write',1,'second-fixture-account');
            INSERT INTO watch_tower.data_connection
                (subject_id,domain_id,source_id,mode,issuer,issuer_client_id,issuer_subject,write_grant_id,scope,code_hash,expires_at)
                VALUES ('scope-b','fixture','gateway','external','fixture-issuer','fixture-client',
                    'second-fixture-account','scope-b-write','{json.dumps(source_scope)}',
                    decode('{code_hash}','hex'),now() + interval '10 minutes');
        """)
        claim_path = "/ingest/v1/connections/claim"
        claim_request = {"mode": "external"}
        docker("pause", self.broker)
        try:
            self.expect_status(claim_path, code, claim_request, 503)
            check(self.sql("""SELECT count(*) FROM watch_tower.ingest_source
                WHERE subject_id='scope-b' AND domain_id='fixture'""") == "0",
                "failed claim left an active source")
        finally:
            docker("unpause", self.broker)
        second = self.request(claim_path, code, claim_request)
        self.expect_status(claim_path, code, claim_request, 401)
        check(first["mqtt"]["event_topic"] != second["mqtt"]["event_topic"],
              "registration and claim returned the same publisher topic")
        print("Registration and claim provisioned separate brokers; a failed claim stayed retryable.", flush=True)
        return first["mqtt"], second["mqtt"]

    def seed_single_mqtt(self):
        return self.request("/ingest/v1/sources", self.control, {
            "subject_id": "scope-a", "domain_id": "fixture", "source_id": "single-gateway",
            "allowed_kinds": [EVENT_KIND],
        })["token"]

    def publish_single(self, body):
        result = docker("exec", self.single_broker, "mosquitto_pub", "-h", "127.0.0.1", "-q", "1",
                        "-u", "watchtower", "-P", self.mqtt_password, "-t", f"watchtower/{EVENT_KIND}",
                        "-m", json.dumps(body), check_exit=False)
        return result.returncode == 0

    def publish(self, binding, topic, body):
        auth = binding["broker"]
        result = docker("exec", self.broker, "mosquitto_pub", "-h", "127.0.0.1", "-V", "mqttv5", "-q", "1",
                        "-u", auth["username"], "-P", auth["password"], "-t", topic,
                        "-m", json.dumps(body), check_exit=False)
        output = (result.stdout + result.stderr).lower()
        return result.returncode == 0 and "not authorised" not in output and "not authorized" not in output

    def stored_in(self, table):
        return self.sql(f"SELECT coalesce(string_agg(subject_id,',' ORDER BY subject_id),'') "
                        f"FROM watch_tower.{table} WHERE domain_id='fixture'")


def event(when, key):
    return {"kind": EVENT_KIND, "schema_version": 1, "event_key": key,
            "occurred_at": when, "payload": {"nested": [1, "text"]}}


def series(when, key):
    return {"kind": SERIES_KIND, "request_key": key, "samples": [
        {"sample_key": key, "occurred_at": when, "value": {"nested": [2, "text"]}},
    ]}


def provider_fixture(stack, key):
    def workout(identifier, reps, updated="2026-01-01T02:00:00Z"):
        hour = {"polled": 0, "pushed": 2, "queued": 4, "unseen": 6}[identifier]
        day = datetime(2026, 1, 1, hour, tzinfo=timezone.utc)
        return {"id": identifier, "title": "Workout", "start_time": day.isoformat(),
                "end_time": (day + timedelta(hours=1)).isoformat(), "updated_at": updated,
                "exercises": [{"title": "Squat", "sets": [{"type": "normal", "reps": reps}]}]}

    pages = {1: [], 2: [{"type": "updated", "workout": workout("polled", 5)}]}
    when = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    history = [{"id": 42, "text": f"{when} / duration: 1800s / exercises: {{\n"
                "Squat, Barbell / 3x5 185lb / warmup: 2x5 45lb / target: 3x5 185lb 120s\n"
                "Pull Up / unsupported\n}"}]

    class HevyHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            route = urlsplit(self.path)
            query = parse_qs(route.query)
            is_liftosaur = route.path == "/v1/history"
            provided = self.headers.get("Authorization") if is_liftosaur else self.headers.get("api-key")
            if provided != (f"Bearer {key}" if is_liftosaur else key):
                self.send_error(401)
                return
            if route.path == "/v1/user/info":
                body = {"data": {"id": "fixture-account"}}
            elif route.path in ("/v1/workouts/pushed", "/v1/workouts/queued"):
                body = workout(route.path.rsplit("/", 1)[1], 8)
            elif route.path == "/v1/workouts/events":
                if not query.get("since") or query.get("pageSize") != ["10"]:
                    self.send_error(400)
                    return
                page = int(query["page"][0])
                body = {"page": page, "page_count": 2, "events": pages[page]}
            elif is_liftosaur and query.get("limit") == ["50"] and query.get("startDate") and query.get("endDate"):
                if query.get("cursor") == ["99"]:
                    body = {"data": {"records": history, "hasMore": False}}
                elif not query.get("cursor"):
                    body = {"data": {"records": [], "hasMore": True, "nextCursor": 99}}
                else:
                    self.send_error(400)
                    return
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(body).encode())

    server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), HevyHandler))
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(server.shutdown)
    return server.server_port, pages, workout, history


def post_hevy_webhook(fixture, secret, user="fixture-account", workout_id="pushed", signed=True):
    data = json.dumps({"type": "workout.created", "userId": user, "workoutId": workout_id}).encode()
    signature = hmac.new(secret.encode(), data, "sha256").hexdigest() if signed else "invalid"
    request = Request(fixture.webhook_url, data=data, headers={
        "Content-Type": "application/json", "Hevy-Signature": f"sha256={signature}",
    })
    try:
        with urlopen(request, timeout=4) as response:
            return response.status
    except HTTPError as error:
        return error.code


def check_hevy(fixture, pages, workout, secret):
    def records():
        return fixture.sql("""
            SELECT coalesce(string_agg(payload#>>'{provenance,source_record_id}',',' ORDER BY
                payload#>>'{provenance,source_record_id}'),'')
            FROM watch_tower.record WHERE domain_id='hevy-fixture' AND deleted_at IS NULL
        """)

    retry(lambda: post_hevy_webhook(fixture, secret, signed=False) == 401, "bad webhook signature was not rejected")
    check(post_hevy_webhook(fixture, secret, user="different-account") == 401,
          "signed webhook for another account was accepted")
    retry(lambda: records() == "workout:polled", "scheduled Hevy page 2 did not persist")
    check(post_hevy_webhook(fixture, secret) == 200, "signed Hevy callback was not acknowledged")
    retry(lambda: records() == "workout:polled,workout:pushed", "webhook workout did not persist")
    check(post_hevy_webhook(fixture, secret) == 200, "replayed Hevy callback was not acknowledged")
    pages[2] = [{"type": "updated", "workout": workout("polled", 10, "2026-01-02T02:00:00Z")}]
    retry(lambda: fixture.sql("""
        SELECT revision FROM watch_tower.record WHERE domain_id='hevy-fixture'
          AND payload#>>'{provenance,source_record_id}'='workout:polled'
    """) == "2", "scheduled Hevy correction did not update the existing record")
    check(fixture.sql("""
        SELECT payload->>'reps' FROM watch_tower.timetable_record_item WHERE domain_id='hevy-fixture'
          AND payload->>'reps'='10' AND deleted_at IS NULL
    """) == "10", "Hevy correction did not update the underlying set")
    pages[2] = [
        {"type": "deleted", "id": "polled", "deleted_at": "2026-01-03T02:00:00Z"},
        {"type": "deleted", "id": "unseen", "deleted_at": "2026-01-03T02:00:00Z"},
        {"type": "updated", "workout": workout("unseen", 6)},
    ]
    retry(lambda: records() == "workout:pushed", "scheduled Hevy deletion or webhook replay failed")
    print("Hevy signature, account isolation, webhook replay, scheduled pagination, update and delete passed.", flush=True)


def check_telegraf(fixture):
    domain = "telegraf-fixture"
    kind = "metric"
    schema = {"type": "object", "required": ["value"], "properties": {"value": {"type": "integer"}}}
    event_type = fixture.request("/ingest/v1/types", fixture.control, {
        "domain_id": domain, "kind": kind, "unit": "count", "retention_seconds": 86400, "schema": schema,
    })
    fixture.sql(
        "INSERT INTO watch_tower.series_profile(domain_id,kind,unit,retention,sample_schema,requires_record)"
        f" VALUES ('{domain}','{kind}','count','1 day','{json.dumps(schema)}',false)"
    )
    source = {
        "subject_id": "scope-a", "domain_id": domain, "allowed_kinds": [kind],
        "allowed_series_kinds": [kind],
    }
    token = fixture.request("/ingest/v1/sources", fixture.control, {**source, "source_id": "collector"})["token"]
    series_only = fixture.request("/ingest/v1/sources", fixture.control, {
        **source, "source_id": "series-only", "allowed_kinds": [],
    })["token"]
    timestamp = datetime.now(timezone.utc).replace(microsecond=123000)
    millis = int(timestamp.timestamp()) * 1000 + timestamp.microsecond // 1000
    exact_integer = 9007199254740993

    def metric(key, value):
        return {
            "name": kind, "timestamp": millis,
            "tags": {"event_key": key, "schema_version": str(event_type["schema_version"]), "sample_key": key},
            "fields": {"value": value, "nested": [1, "text"]},
        }

    def submit(payload, credential, series_kind=None):
        request = Request(fixture.bento_url + "/telegraf", data=json.dumps(payload).encode(), headers={
            "Authorization": "Bearer " + credential, "Content-Type": "application/json",
        })
        if series_kind is not None:
            request.add_header("X-Watch-Tower-Series-Kind", series_kind)
        try:
            with urlopen(request, timeout=26) as response:
                return response.status, json.load(response)
        except HTTPError as error:
            return error.code, json.load(error)

    fixture.expect_status("/ingest/v1/telegraf", token, {"metrics": []}, 404)
    check(submit({"metrics": [metric("invalid-batch-item", 1), metric("bad", "string")]}, token)[0] == 422,
          "invalid event batch was not rejected")
    check(submit({"metrics": [metric("forbidden", 1)]}, series_only)[0] == 403,
          "a series-only source was allowed to submit events")
    events = {"metrics": [metric("one", exact_integer), metric("two", 2)]}
    for _ in range(2):
        check(submit(events, token) == (202, {"status": "queued", "accepted": 2}),
              "event conversion or batch replay failed")
    retry(lambda: fixture.sql(f"SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id='{domain}'") == "2",
          "the valid event batch did not persist exactly twice by event key")
    check(fixture.sql(f"""
        SELECT count(*) FROM watch_tower.ingest_event
        WHERE domain_id='{domain}' AND source_id='collector' AND event_key='one'
          AND occurred_at='{timestamp.isoformat()}' AND payload->>'value'='{exact_integer}'
          AND payload->'nested'='[1,"text"]'::jsonb
    """) == "1", "the adapter changed the original timestamp, number, source, or payload")
    check(submit({"metrics": [metric("one", 3)]}, token)[0] == 202,
          "a validated event never reached the JetStream writer")
    retry(lambda: fixture.sql(f"""SELECT count(*) FROM watch_tower.ingest_event_failure
        WHERE domain_id='{domain}' AND reason_code='event_replay_conflict'""") == "1",
          "the writer did not report the changed replay")
    check(fixture.sql(f"""SELECT payload->>'value' FROM watch_tower.ingest_event
        WHERE domain_id='{domain}' AND event_key='one'""") == str(exact_integer),
          "the changed replay overwrote the original event")
    samples = {"metrics": [metric("sample-one", 1)]}
    first_status, first = submit(samples, token, series_kind=kind)
    replay_status, replay = submit(samples, token, series_kind=kind)
    check(first_status == replay_status == 200 and first["status"] == "accepted" and replay["status"] == "replayed",
          "series conversion or batch replay failed")
    retry_batch = {"metrics": [metric("offline-one", 4), metric("offline-two", 5)]}
    stop_api(fixture.api)
    check(submit(retry_batch, token)[0] == 503, "a batch was acknowledged while the API was offline")
    fixture.start_api()
    check(submit(retry_batch, token) == (202, {"status": "queued", "accepted": 2}),
          "the same event batch could not be retried after the API restarted")
    retry(lambda: fixture.sql(f"""SELECT count(*) FROM watch_tower.ingest_event
        WHERE domain_id='{domain}' AND event_key LIKE 'offline-%'""") == "2",
          "the retried batch did not reach storage")
    fixture.request("/ingest/v1/sources/collector/revoke", fixture.control, {
        "subject_id": "scope-a", "domain_id": domain,
    })
    check(submit(events, token)[0] == 401 and submit(samples, token, series_kind=kind)[0] == 401,
          "the adapter accepted a revoked source")
    print("Telegraf batches used both shared endpoints and preserved timestamps, payloads, replay, and source permissions.", flush=True)


def smoke(fixture):
    fixture.start_api()
    for path in ("/ingest/v1/mqtt", "/ingest/v1/mqtt/binding", "/ingest/v1/sources/broker-binding"):
        fixture.expect_status(path, fixture.bridge_token, {}, 404)
    first, second = fixture.seed()
    mqtt_token = fixture.seed_single_mqtt()
    hevy_token, liftosaur_token, key, secret = (secrets.token_hex(32) for _ in range(4))
    fixture.seed_managed("hevy", hevy_token)
    fixture.seed_managed("liftosaur", liftosaur_token)
    provider_port, pages, workout, history = provider_fixture(fixture.stack, key)
    bridge = fixture.start_bridge(provider_port, mqtt_token, hevy_token, liftosaur_token, key, secret)
    try:
        check_hevy(fixture, pages, workout, secret)
        check_telegraf(fixture)
        retry(lambda: fixture.sql("""
            SELECT count(*) FROM watch_tower.timetable_record_item
            WHERE domain_id='liftosaur-fixture' AND payload->>'exercise'='Squat, Barbell'
        """) == "5", "scheduled Liftosaur cursor page did not save five workout sets")
        check(fixture.sql("""
            SELECT payload#>>'{reported_targets,0,rest_seconds}' FROM watch_tower.record
            WHERE domain_id='liftosaur-fixture' AND revision=1
        """) == "120", "the Liftosaur target or replay handling is incorrect")
        history[0] = {**history[0], "text": history[0]["text"].replace("185lb 120s", "185lb 90s")}
        retry(lambda: fixture.sql("""
            SELECT payload#>>'{reported_targets,0,rest_seconds}' FROM watch_tower.record
            WHERE domain_id='liftosaur-fixture' AND revision=2
        """) == "90", "the Liftosaur correction did not update the existing record")
        print("Liftosaur cursor pagination, workout set mapping, replay and correction passed.", flush=True)
    except Exception:
        logs = docker("logs", "--tail", "24", bridge, check_exit=False)
        print(logs.stdout + logs.stderr, file=sys.stderr)
        raise
    when = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    check(not fixture.publish(first, second["series_topic"], series(when, "cross-topic")),
          "broker allowed cross-topic publication")
    for binding in (first, second):
        check(fixture.publish(binding, binding["event_topic"], event(when, "shared")), "own event was rejected")
        check(fixture.publish(binding, binding["series_topic"], series(when, "shared")), "own series was rejected")
    retry(lambda: fixture.stored_in("ingest_event") == fixture.stored_in("series_sample") == "scope-a,scope-b",
          "both input types did not reach both subjects")
    check(fixture.sql("SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id='fixture' "
                      "AND payload = '{\"nested\":[1,\"text\"]}'::jsonb") == "2",
          "event payload did not preserve the nested array and element types")
    check(fixture.sql("SELECT count(*) FROM watch_tower.series_sample WHERE domain_id='fixture' "
                      "AND value = '{\"nested\":[2,\"text\"]}'::jsonb") == "2",
          "series value did not preserve the nested array and element types")
    print("Two subjects received events and series with nested JSON intact.", flush=True)

    stop_api(fixture.api)
    check(post_hevy_webhook(fixture, secret, workout_id="queued") == 200,
          "Hevy webhook was not durably accepted with the API stopped")
    check(fixture.publish(second, second["event_topic"], event(when, "offline")), "offline event rejected by broker")
    check(fixture.publish(second, second["series_topic"], series(when, "offline")), "offline series rejected by broker")
    sleep(2)  # Give Bento time to buffer the broker deliveries while the API is stopped.
    docker("restart", bridge)
    fixture.start_api()
    retry(lambda: fixture.stored_in("ingest_event") == fixture.stored_in("series_sample") == "scope-a,scope-b,scope-b",
          "offline messages did not recover after the bridge and API restarted")
    try:
        retry(lambda: fixture.sql("""
            SELECT count(*) FROM watch_tower.record WHERE domain_id='hevy-fixture' AND deleted_at IS NULL
              AND payload#>>'{provenance,source_record_id}'='workout:queued'
        """) == "1", "queued Hevy webhook did not recover after Bento and the API restarted")
    except Exception:
        logs = docker("logs", "--tail", "80", bridge, check_exit=False)
        print(logs.stdout + logs.stderr, file=sys.stderr)
        raise
    print("Signed Hevy webhook recovered after API downtime and Bento restart.", flush=True)

    check(fixture.publish(second, second["event_topic"], event(when, "offline")), "event replay was rejected by broker")
    check(fixture.publish(second, second["series_topic"], series(when, "offline")), "series replay was rejected by broker")
    fixture.request("/ingest/v1/sources/gateway/revoke", fixture.control,
                    {"subject_id": "scope-a", "domain_id": "fixture"})
    retry(lambda: not fixture.publish(first, first["series_topic"], series(when, "revoked")),
          "revoked publisher could still authenticate")
    check(fixture.publish(second, second["series_topic"], series(when, "after-revoke")), "other source stopped")
    check(fixture.publish(second, second["event_topic"], event(when, "after-revoke")), "other source lost event access")
    expected = "scope-a,scope-b,scope-b,scope-b"
    retry(lambda: fixture.stored_in("series_sample") == fixture.stored_in("ingest_event") == expected,
          "a replay was duplicated, the revoked source wrote data, or the other source lost access")
    print("Offline recovery, replay deduplication, and source-specific broker revocation passed.", flush=True)
    check(fixture.publish_single(event(when, "single-mqtt")), "single-source MQTT broker rejected publication")
    retry(lambda: fixture.sql("""
        SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id='fixture' AND source_id='single-gateway'
          AND payload='{"nested":[1,"text"]}'::jsonb
    """) == "1", "single-source MQTT did not persist the event")
    print("Single-source MQTT event path passed.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    suffix = ".exe" if sys.platform == "win32" else ""
    parser.add_argument("--api-bin", type=Path, default=API_DIR / "target" / "debug" / f"watch-tower-api{suffix}")
    args = parser.parse_args()
    binary = args.api_bin.resolve()
    check(binary.is_file(), "build the Watch Tower API before running the MQTT smoke test")
    docker("build", "-t", BENTO_IMAGE, "-f", str(ROOT / "services/bento/Dockerfile"), str(ROOT))
    with TemporaryDirectory(prefix="wt-scoped-smoke-") as directory, ExitStack() as stack:
        smoke(Fixture(stack, Path(directory), binary))


if __name__ == "__main__":
    main()

