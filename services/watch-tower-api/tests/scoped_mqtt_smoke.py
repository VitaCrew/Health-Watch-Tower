"""Exercise Bento HTTP and MQTT with disposable services and a local API binary."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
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
BENTO_IMAGE = "health-watch-tower-bento:smoke"
GATEWAY_IMAGE = "nginx:1.30.8-alpine@sha256:8eb04fe3b385090e9aa02961f77398ad09b6bf33ab07f6669a5bb7acce22c0d3"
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
        conf = API_DIR / "tests" / "fixtures" / "mosquitto" / "scoped.conf"
        self.broker = self.start(
            "broker", "--network-alias", "watch-tower-mosquitto-scoped", "-p", "127.0.0.1::1883",
            "-e", f"FIXTURE_ADMIN={self.admin}", "-v", f"{conf}:/mosquitto/config/scoped.conf:ro",
            "eclipse-mosquitto:2.0.23", "sh", "-ec",
            'mosquitto_ctrl dynsec init /mosquitto/data/dynamic-security.json watchtower-admin "$FIXTURE_ADMIN"'
            " && chown 1883:1883 /mosquitto/data/dynamic-security.json"
            " && exec mosquitto -c /mosquitto/config/scoped.conf",
        )
        mqtt_conf = API_DIR / "tests" / "fixtures" / "mosquitto" / "mosquitto.conf"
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
            WATCH_TOWER_SCOPED_MQTT_ENDPOINT=f"mqtt://127.0.0.1:{self.broker_port}",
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

    def start_bridge(self, mqtt_token):
        network = None
        api_host = "host.docker.internal"
        broker = "watch-tower-mosquitto-scoped:1883"
        single_broker = "watch-tower-mosquitto:1883"
        if sys.platform.startswith("linux"):
            network = "host"
            api_host = "127.0.0.1"
            broker = f"127.0.0.1:{self.broker_port}"
            single_broker = f"127.0.0.1:{self.single_broker_port}"
        container = self.start(
            "bridge", "--network-alias", "watch-tower-bento",
            "-e", f"WATCH_TOWER_BENTO_API=http://{api_host}:{self.api_port}",
            "-e", f"WATCH_TOWER_BENTO_SCOPED_BROKER=tcp://{broker}",
            "-e", f"WATCH_TOWER_BENTO_MQTT_BROKER=tcp://{single_broker}",
            "-e", f"WATCH_TOWER_MQTT_SOURCE_TOKEN={mqtt_token}",
            "-e", f"WATCH_TOWER_MQTT_PASSWORD={self.mqtt_password}",
            "-e", f"WATCH_TOWER_SCOPED_MQTT_BRIDGE_PASSWORD={self.bridge_password}",
            "-e", f"WATCH_TOWER_MQTT_BRIDGE_TOKEN={self.bridge_token}",
            BENTO_IMAGE,
            network=network,
        )
        return container

    def start_gateway(self):
        network = None
        api_host = "host.docker.internal"
        bento_host = "watch-tower-bento"
        listen = 8080
        expose = ("-p", "127.0.0.1::8080")
        if sys.platform.startswith("linux"):
            network = "host"
            api_host = bento_host = "127.0.0.1"
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                listen = listener.getsockname()[1]
        template = ROOT / "services/bento/gateway.conf.template"
        gateway = self.start(
            "gateway", *expose,
            "-e", "NGINX_ENTRYPOINT_LOCAL_RESOLVERS=1",
            "-e", f"WATCH_TOWER_GATEWAY_PORT={listen}",
            "-e", f"WATCH_TOWER_GATEWAY_API={api_host}:{self.api_port}",
            "-e", f"WATCH_TOWER_GATEWAY_UPLOAD={bento_host}:4197",
            "-v", f"{template}:/etc/nginx/templates/default.conf.template:ro", GATEWAY_IMAGE,
            network=network,
        )
        port = listen if network else self.port(gateway, "8080/tcp")
        return f"http://127.0.0.1:{port}"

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
        expected_endpoint = self.env["WATCH_TOWER_SCOPED_MQTT_ENDPOINT"]
        check(first["mqtt"]["endpoint"] == second["mqtt"]["endpoint"] == expected_endpoint,
              "source registration did not advertise the external broker")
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
        "subject_id": SUBJECTS[0], "domain_id": "fixture", "source_id": "http-gateway",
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
        check(upload(public, f"{path}?header_Authorization=Bearer%20{token}", body)[0] == 401,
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
    for path in ("/ingest/v1/mqtt", "/ingest/v1/mqtt/binding", "/ingest/v1/sources/broker-binding"):
        fixture.expect_status(path, fixture.bridge_token, {}, 404)
    first, second = fixture.seed()
    mqtt_token = fixture.seed_single_mqtt()
    bridge = fixture.start_bridge(mqtt_token)
    when = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    check(not fixture.publish(first, second["series_topic"], series(when, "cross-topic")),
          "broker allowed cross-topic publication")
    def deliver_initial_samples():
        if fixture.stored_in("ingest_event") == fixture.stored_in("series_sample") == "scope-a,scope-b":
            return True
        # A fresh bridge may still be subscribing. Repeat the same keys until it receives them.
        for binding in (first, second):
            check(fixture.publish(binding, binding["event_topic"], event(when, "shared")), "own event was rejected")
            check(fixture.publish(binding, binding["series_topic"], series(when, "shared")), "own series was rejected")
        return False

    retry(deliver_initial_samples, "both input types did not reach both subjects")
    check(fixture.sql("SELECT count(*) FROM watch_tower.ingest_event WHERE domain_id='fixture' "
                      "AND payload = '{\"nested\":[1,\"text\"]}'::jsonb") == "2",
          "event payload did not preserve the nested array and element types")
    check(fixture.sql("SELECT count(*) FROM watch_tower.series_sample WHERE domain_id='fixture' "
                      "AND value = '{\"nested\":[2,\"text\"]}'::jsonb") == "2",
          "series value did not preserve the nested array and element types")
    print("Two subjects received events and series with nested JSON intact.", flush=True)

    stop_api(fixture.api)
    check(fixture.publish(second, second["event_topic"], event(when, "offline")), "offline event rejected by broker")
    check(fixture.publish(second, second["series_topic"], series(when, "offline")), "offline series rejected by broker")
    sleep(2)  # Give Bento time to buffer the broker deliveries while the API is stopped.
    docker("restart", bridge)
    fixture.start_api()
    retry(lambda: fixture.stored_in("ingest_event") == fixture.stored_in("series_sample") == "scope-a,scope-b,scope-b",
          "offline messages did not recover after the bridge and API restarted")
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
    check_http_uploads(fixture, fixture.start_gateway(), when)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    suffix = ".exe" if sys.platform == "win32" else ""
    parser.add_argument("--api-bin", type=Path, default=API_DIR / "target" / "debug" / f"watch-tower-api{suffix}")
    args = parser.parse_args()
    binary = args.api_bin.resolve()
    check(binary.is_file(), "build the Watch Tower API before running the ingestion smoke test")
    docker("build", "-t", BENTO_IMAGE, "-f", str(ROOT / "services/bento/Dockerfile"), str(ROOT))
    with TemporaryDirectory(prefix="wt-scoped-smoke-") as directory, ExitStack() as stack:
        smoke(Fixture(stack, Path(directory), binary))


if __name__ == "__main__":
    main()

