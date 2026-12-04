"""Run a disposable HTTPS, Keycloak, OpenFGA and backup/restore smoke test."""

import argparse
import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import ssl
import subprocess
import sys
import tempfile
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from customer import Customer, OPENSSL_IMAGE, retry, run
import recovery
import monitoring


def free_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(url, context, body=None, bearer=None, form=None, raw=None, method=None):
    headers = {}
    if bearer:
        headers["Authorization"] = f"Bearer {bearer}"
    if raw is not None:
        headers["Content-Type"] = "application/octet-stream"
        data = raw
    elif form is not None:
        headers["Content-Type"] = "application/x-www-form-urlencoded"
        data = urlencode(form).encode()
    elif body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    else:
        data = None
    try:
        reply = urlopen(Request(url, data=data, headers=headers, method=method), context=context, timeout=8)
    except HTTPError as error:
        reply = error
    with reply:
        contents = reply.read()
        return reply.status, json.loads(contents) if contents and "json" in reply.headers.get("Content-Type", "") else contents


def make_tls(work):
    docker_user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name != "nt" else []
    run(["docker", "run", "--rm", *docker_user, "--mount", f"type=bind,source={work},target=/certs",
         "--workdir", "/certs", OPENSSL_IMAGE, "sh", "-ec",
         "openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=Cloud-Fixture-CA "
         "-keyout ca.key -out root.crt -addext 'basicConstraints=critical,CA:TRUE'; "
         "openssl req -new -newkey rsa:2048 -nodes -subj /CN=identity -keyout public.key -out leaf.csr; "
         "printf 'subjectAltName=DNS:identity,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' > leaf.cnf; "
         "openssl x509 -req -in leaf.csr -CA root.crt -CAkey ca.key -CAcreateserial -days 2 "
         "-extfile leaf.cnf -out public.crt; chmod 0444 root.crt public.key public.crt"])
    for name in ("root.crt", "public.crt", "public.key"):
        (work / name).chmod(0o444)


def open_idp(work, project, name, port, password):
    realm = {
        "realm": "cloud-fixture", "enabled": True, "sslRequired": "external",
        "accessTokenLifespan": 1800,
        "clientScopes": [{"name": scope, "protocol": "openid-connect",
                          "attributes": {"include.in.token.scope": "true"}}
                         for scope in ("records.read", "records.write")],
        "clients": [{
            "clientId": "tower-client", "protocol": "openid-connect", "publicClient": True,
            "directAccessGrantsEnabled": True,
            "defaultClientScopes": ["records.read", "records.write"],
            "protocolMappers": [
                {"name": "tower subject", "protocol": "openid-connect", "protocolMapper": "oidc-sub-mapper",
                 "config": {"access.token.claim": "true"}},
                {"name": "tower audience", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
                 "config": {"included.custom.audience": "tower-api", "access.token.claim": "true"}},
            ],
        }],
        "users": [{"username": "alex", "enabled": True, "email": "alex@example.test",
                   "firstName": "Alex", "lastName": "Fixture",
                   "credentials": [{"type": "password", "value": password, "temporary": False}]}],
    }
    path = work / "realm.json"
    path.write_text(json.dumps(realm), encoding="utf-8")
    path.chmod(0o444)
    run(["docker", "run", "-d", "--name", name, "--network", f"{project}_default", "--network-alias",
         "identity", "-p", f"127.0.0.1:{port}:8443",
         "--mount", f"type=bind,source={path},target=/opt/keycloak/data/import/realm.json,readonly",
         "--mount", f"type=bind,source={work / 'public.crt'},target=/tmp/public.crt,readonly",
         "--mount", f"type=bind,source={work / 'public.key'},target=/tmp/public.key,readonly",
         "quay.io/keycloak/keycloak:26.8.1", "start-dev", "--import-realm",
         "--hostname=https://identity:8443", "--https-certificate-file=/tmp/public.crt",
         "--https-certificate-key-file=/tmp/public.key"])


def operator(customer, operation, arguments):
    return json.loads(customer.compose("exec", "-T", "watch-tower-api", "watch-tower-api", operation,
                                       data=json.dumps(arguments)))


def register(customer, path, document):
    return json.loads(customer.compose(
        "exec", "-T", "watch-tower-api", "sh", "-ec",
        'curl -fsS -H "Authorization: Bearer $(cat /run/secrets/service-control)" '
        '-H "Content-Type: application/json" --data-binary @- "http://127.0.0.1:17842$1"',
        "register", path, data=json.dumps(document)))


def provision_through_controller(work, state_root, spec):
    name = spec["customer"]
    client_token = secrets.token_urlsafe(32)
    customer_path = work / "customer.json"
    customer_path.write_text(json.dumps(spec), encoding="utf-8")
    registry_path = work / "registry.json"
    registry_path.write_text(json.dumps({
        name: {"driver": "compose", "spec": str(customer_path),
               "token_sha256": hashlib.sha256(client_token.encode()).hexdigest()}
    }), encoding="utf-8")
    port = free_port()
    base = f"http://127.0.0.1:{port}/v1/customers/{name}/deployment"
    command = [sys.executable, str(Path(__file__).with_name("controller.py")), "--registry",
               str(registry_path), "--state", str(state_root), "--allow-local-image", "--port", str(port)]
    controller = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        def submit():
            try:
                status, job = request(base, None, bearer=client_token, method="POST")
                return job if status == 202 else None
            except URLError:
                return None

        job = retry(submit, "self-service job submission")
        assert submit()["id"] == job["id"]

        def deployed():
            status, result = request(base, None, bearer=client_token)
            if status == 200 and result["phase"] == "failed":
                raise ValueError("self-service deployment failed")
            return status == 200 and result["phase"] == "ready"

        retry(deployed, "self-service customer deployment", seconds=180)
    finally:
        controller.terminate()
        controller.wait(timeout=15)


def exercise(work, image, customer_name, ha=False, via_controller=False, postgres_failover=False):
    make_tls(work)
    context = ssl.create_default_context(cafile=str(work / "root.crt"))
    issuer = "https://identity:8443/realms/cloud-fixture"
    port = free_port()
    public = f"https://127.0.0.1:{port}"
    spec = dict(customer=customer_name, deployment=customer_name, image=image, public_url=public,
                oidc_issuer=issuer, oidc_jwks_url=f"{issuer}/protocol/openid-connect/certs",
                oidc_ca_file=str(work / "root.crt"), oidc_audience="tower-api",
                oidc_client_ids=["tower-client"], tls_cert=str(work / "public.crt"),
                tls_key=str(work / "public.key"), bind_host="127.0.0.1", https_port=port, files=True, ha=ha)
    state_root = work / "active"
    state = state_root / customer_name
    state.mkdir(mode=0o700, parents=True)
    active = Customer(state, spec)
    restored_state = work / "restored"
    restored_state.mkdir(mode=0o700)
    restored = Customer(restored_state, dict(spec, deployment=f"{customer_name}-restore",
                                           https_port=free_port()))
    idp = f"wt-{customer_name}-idp"
    try:
        if via_controller:
            provision_through_controller(work, state_root, spec)
            active = Customer(state, spec)
            print("Self-service API provisioned the approved customer spec.", flush=True)
        else:
            active.apply()
        assert active.psql("watchtower", """
SELECT EXISTS (SELECT 1 FROM pg_stat_activity a JOIN pg_stat_ssl s USING (pid)
               WHERE a.usename='watchtower_runtime' AND s.ssl)
   AND NOT has_table_privilege('watchtower_runtime', 'watch_tower.schema_change_ledger', 'UPDATE');
""") == "t"
        print("Cloud stack ready with distinct runtime and migration DB roles.", flush=True)
        old_settings = active.info.copy()
        active.apply()
        assert old_settings == active.info
        print("Customer provisioning retry kept OpenFGA store and model IDs.", flush=True)
        assert request(f"{public}/healthz", context)[0] == 200
        assert request(f"{public}/readyz", context)[0] == 404
        token = (state / "secrets/service-control").read_text().strip()
        rpc = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}
        assert request(f"{public}/mcp", context, rpc, token)[0] == 401
        assert request(f"{public}/ingest/v1/types", context, {}, token)[0] == 404
        assert request(f"{public}/.well-known/oauth-protected-resource/mcp", context)[1]["resource"] == f"{public}/mcp"

        idp_port, password = free_port(), secrets.token_urlsafe(32)
        open_idp(work, active.project, idp, idp_port, password)

        def idp_token():
            try:
                status, reply = request(
                    f"https://127.0.0.1:{idp_port}/realms/cloud-fixture/protocol/openid-connect/token", context,
                    form={"grant_type": "password", "client_id": "tower-client",
                          "username": "alex", "password": password},
                )
                return reply.get("access_token") if status == 200 else None
            except (URLError, TimeoutError):
                return None

        user = retry(idp_token, "synthetic Keycloak login", seconds=90)
        payload = user.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        assert claims["iss"] == issuer
        identity = dict(issuer=issuer, client_id="tower-client", external_subject=claims["sub"])
        operator(active, "provision-person", dict(identity, operation_id="cloud-smoke",
                 subject_id="cloud-person", timezone="UTC", consent_scopes=["cloud.read", "cloud.write"],
                 granted_by_identity="operator:smoke"))
        operator(active, "grant-role", dict(identity, domain="cloud", role="writer", actor_identity="operator:smoke"))
        register(active, "/ingest/v1/types", dict(domain_id="cloud", kind="reading", unit="count",
                 retention_seconds=86400, schema={"type": "object"}))
        source = register(active, "/ingest/v1/sources", dict(
            subject_id="cloud-person", domain_id="cloud", source_id="device-a", allowed_kinds=["reading"],
        ))["token"]
        now = datetime.now(timezone.utc)
        event = dict(kind="reading", schema_version=1, event_key="first-reading",
                     occurred_at=now.isoformat(), payload={"value": 1})
        assert request(f"{public}/ingest/v1/events", context, event, source)[0] == 202
        read = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "get_data_events", "arguments": {
                "domain_id": "cloud", "kind": "reading",
                "start": (now - timedelta(minutes=1)).isoformat(),
                "end": (now + timedelta(minutes=1)).isoformat(),
            },
        }}

        def read_events():
            code, result = request(f"{public}/mcp", context, read, user)
            if code == 200 and "first-reading" in json.dumps(result):
                return result
            return None

        retry(read_events, "stored event via OIDC MCP")

        def call(tool, arguments):
            code, result = request(f"{public}/mcp", context, {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                    "params": {"name": tool, "arguments": arguments}}, user)
            if code != 200 or result.get("error") or result["result"].get("isError"):
                raise RuntimeError(f"fixture MCP {tool} failed")
            return result["result"]["structuredContent"]

        call("register_record_type", dict(domain_id="cloud", kind="inspection", unit="count",
                                         retention_seconds=86400, schema={"type": "object"}))
        original = b"Synthetic inspection attachment"
        code, reservation = request(f"{public}/files/v1/uploads/Y2xvdWQ", context, {
            "record_type": "inspection", "request_key": "attached-original",
            "filename": "inspection.txt", "media_type": "text/plain", "byte_count": len(original),
            "sha256": hashlib.sha256(original).hexdigest(),
        }, user)
        assert code == 200
        code, ready_file = request(public + reservation["upload_path"], context, bearer=user,
                                   raw=original, method="PUT")
        assert code == 200 and ready_file["status"] == "ready"
        file_id = ready_file["file_id"]
        record = call("write_data_record", dict(
            domain_id="cloud", record_type="inspection", operation="create_record",
            request_key="first-inspection", occurred_at=now.isoformat(),
            payload={"title": "Synthetic inspection"}, attachment_ids=[file_id],
        ))["id"]
        attachments = call("get_record_attachments", dict(domain_id="cloud", record_id=record, revision=1))
        assert request(public + attachments["attachments"][0]["download_path"], context,
                       bearer=user) == (200, original)
        if ha:
            stats = json.loads(active.compose(
                "exec", "-T", "watch-tower-nats", "wget", "-qO-",
                "http://127.0.0.1:8222/jsz?accounts=true&streams=true",
            ))
            stream = next(stream for account in stats["account_details"]
                          for stream in account["stream_detail"] if stream["name"] == "WATCH_TOWER_INGEST")
            leader = stream["cluster"]["leader"]
            assert leader in active.brokers
            assert len(stream["cluster"]["replicas"]) == 2
            apis = active.compose("ps", "--quiet", "watch-tower-api").splitlines()
            assert len(apis) == 2
            try:
                active.compose("stop", leader)
                run(["docker", "stop", apis[0]], timeout=50)
                event["event_key"] = "after-failover"
                retry(lambda: request(f"{public}/ingest/v1/events", context, event, source)[0] == 202,
                      "ingestion after loss of a JetStream leader and an API replica")
                retry(lambda: "after-failover" in json.dumps(request(f"{public}/mcp", context, read, user)[1]),
                      "event committed and read after failover")
            finally:
                active.start()
            print("Replicated JetStream and the second API served intake after service failure.", flush=True)
        operator(active, "revoke-consent", dict(identity, scope="cloud.read", actor_identity="operator:smoke"))
        _, after = request(f"{public}/mcp", context, read, user)
        assert "first-reading" not in json.dumps(after)
        print("HTTPS source ingestion, same-user MCP read and consent withdrawal passed.", flush=True)

        active.psql("watchtower", """
CREATE FUNCTION watch_tower.cloud_fixture_retry() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.event_key='queued-at-backup' THEN
        RAISE EXCEPTION 'fixture storage pause' USING ERRCODE='40001';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER cloud_fixture_retry BEFORE INSERT ON watch_tower.ingest_event
    FOR EACH ROW EXECUTE FUNCTION watch_tower.cloud_fixture_retry();
""")
        event["event_key"] = "queued-at-backup"
        assert request(f"{public}/ingest/v1/events", context, event, source)[0] == 202
        queued = """SELECT count(*) FROM watch_tower.ingest_event_key
                    WHERE event_key='queued-at-backup' AND queued_at IS NOT NULL AND NOT persisted;"""
        retry(lambda: active.psql("watchtower", queued) == "1", "accepted event still pending storage")
        metrics = work / "metrics.prom"
        monitoring.collect(active, metrics)
        assert f'super_tower_queued_events{{customer="{customer_name}"}} 1' in metrics.read_text()
        checkpoint = work / "checkpoint"
        recovery.backup(active, checkpoint)
        operator(active, "erase-record", dict(subject_id="cloud-person", domain_id="cloud",
                 record_id=record, actor_identity="operator:smoke",
                 confirmation=f"ERASE cloud-person/cloud/{record}"))
        latest_erasure = work / "latest-erasure.json"
        latest_erasure.write_text(active.compose("exec", "-T", "watch-tower-api", "watch-tower-api",
                                                  "export-erasure-manifest", data="{}"), encoding="utf-8")
        recovery.restore(restored, checkpoint, latest_erasure)
        count = restored.psql("watchtower", "SELECT count(*) FROM watch_tower.ingest_event WHERE event_key='first-reading';")
        assert count == "1", count
        assert restored.psql("watchtower", queued) == "1"
        restored.psql("watchtower", "DROP TRIGGER cloud_fixture_retry ON watch_tower.ingest_event;")
        retry(lambda: restored.psql("watchtower",
                    "SELECT count(*) FROM watch_tower.ingest_event WHERE event_key='queued-at-backup';") == "1",
              "accepted event reaches PostgreSQL after restore")
        assert restored.info["phase"] == "restored-private"
        assert restored.info["fga_store_id"] == active.info["fga_store_id"]
        assert not restored.compose("ps", "--quiet", "watch-tower-gateway").strip()
        restored.compose("exec", "-T", "watch-tower-api", "sh", "-ec",
                         'test ! -e "/var/lib/watch-tower/files/$1"', "check-file", file_id)
        print("Private restore recovered queued and stored events and reapplied physical attachment erasure.", flush=True)
        if postgres_failover:
            from postgres_failover import postgres_sql, promote

            operator(active, "provision-person", dict(identity, operation_id="cloud-smoke-failover",
                     subject_id="cloud-person", timezone="UTC", consent_scopes=["cloud.read"],
                     granted_by_identity="operator:smoke"))
            with promote(active) as standby:
                event["event_key"] = "after-postgres-promotion"
                retry(lambda: request(f"{public}/ingest/v1/events", context, event, source)[0] == 202,
                      "intake on the promoted PostgreSQL server", seconds=75)
                retry(lambda: postgres_sql(standby, """SELECT count(*) FROM watch_tower.ingest_event
                    WHERE event_key='after-postgres-promotion';""") == "1",
                    "event stored on the promoted server")
                retry(lambda: "after-postgres-promotion" in json.dumps(request(f"{public}/mcp", context, read, user)[1]),
                      "OIDC read after PostgreSQL promotion")
            print("A fenced PostgreSQL primary was replaced by its streaming replica and intake resumed.", flush=True)
    except Exception:
        for project in (active, restored):
            try:
                print(f"{project.project} capabilities: {project.capabilities()}", flush=True)
                logs = project.compose("logs", "--tail", "18", "watch-tower-api")
                secrets_dir = project.state / "secrets"
                for name in ("postgres-admin", "watchtower-runtime", "watchtower-migrator",
                             "openfga-db", "openfga-token", "nats-password", "service-read", "service-control"):
                    path = secrets_dir / name
                    if path.is_file():
                        logs = logs.replace(path.read_text().strip(), "[redacted]")
                print(logs, flush=True)
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", idp], capture_output=True, timeout=25)
        for project in (restored, active):
            if (project.state / "compose.env").exists():
                project.compose("down", "-v", "--remove-orphans")
        if os.name == "nt":
            for path in work.rglob("*"):
                if path.is_file():
                    path.chmod(0o600)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True)
    parser.add_argument("--ha", action="store_true")
    parser.add_argument("--via-controller", action="store_true")
    parser.add_argument("--postgres-failover", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="wt-cloud-smoke-") as directory:
        exercise(Path(directory), args.image, f"smoke-{secrets.token_hex(4)}", args.ha,
                 args.via_controller, args.postgres_failover)
