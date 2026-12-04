"""Exercise the same fixture through the running Super Planet HTTP and MCP boundary."""
from base64 import urlsafe_b64encode
from contextlib import ExitStack
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Thread
from time import time

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from run import request, require, wait_for, docker

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parents[2]
API = REPO / "services" / "watch-tower-api"
ISSUER = "https://oidc.fixture.example"
SUBJECT = "owner-1"
EXTERNAL_ID = "bench-owner"
AUDIENCE = "super-tower-comparison"
PERIOD = "2026-11-23"
TIME = "2026-11-23T09:20:00Z"
STUDY = "bench-study"
WORK = "bench-work"

spec = importlib.util.spec_from_file_location("gateway_smoke", API / "tests" / "http_gateway_smoke.py")
smoke = importlib.util.module_from_spec(spec)
spec.loader.exec_module(smoke)


def b64(value):
    return urlsafe_b64encode(value).decode().rstrip("=")


def key_part(value):
    return b64(value.to_bytes((value.bit_length() + 7) // 8, "big"))


def fixture_identity(stack):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public = key.public_key().public_numbers()
    jwks = {"keys": [{"kid": "bench", "kty": "RSA", "use": "sig", "n": key_part(public.n), "e": key_part(public.e)}]}

    class Jwks(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps(jwks).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Jwks)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(server.server_close)
    stack.callback(server.shutdown)

    def token(client, scope):
        encode = lambda value: b64(json.dumps(value, separators=(",", ":")).encode())
        header = encode({"alg": "RS256", "kid": "bench", "typ": "JWT"})
        claims = encode({
            "iss": ISSUER, "aud": AUDIENCE, "sub": EXTERNAL_ID,
            "azp": client, "scope": scope, "exp": int(time()) + 900,
        })
        signing_input = f"{header}.{claims}"
        signature = key.sign(signing_input.encode(), padding.PKCS1v15(), hashes.SHA256())
        return f"{signing_input}.{b64(signature)}"

    return f"http://127.0.0.1:{server.server_port}/jwks", token


def configure_fga(fixture):
    name = fixture.start("fga", "-p", "127.0.0.1::8080", "openfga/openfga:v1.20.0", "run")
    base = f"http://127.0.0.1:{fixture.port(name, '8080/tcp')}"
    wait_for(lambda: request(base, "/healthz")[0] == 200, "OpenFGA")

    def api(path, payload, expected):
        status, data, _ = request(base, path, "POST", payload)
        require(status == expected, f"OpenFGA {path} returned {status}: {data}")
        return data

    store = api("/stores", {"name": "comparison"}, 201)["id"]
    model = json.loads(docker(
        "run", "--rm", "-v", f"{API / 'openfga'}:/fixture:ro", "openfga/cli:v0.7.17",
        "model", "transform", "--file", "/fixture/model.fga", "--output-format", "json",
    ))
    model_id = api(f"/stores/{store}/authorization-models", model, 201)["authorization_model_id"]
    principal = "user:oidc_" + b64(sha256(f"{ISSUER}\0{EXTERNAL_ID}".encode()).digest())
    tuples = [
        {"user": principal, "relation": "writer", "object": f"domain_resource:{domain}.{b64(SUBJECT.encode())}"}
        for domain in (STUDY, WORK)
    ]
    tuples.append({"user": principal, "relation": "assignee", "object": f"review_role:{STUDY}.reviewer.{b64(SUBJECT.encode())}"})
    api(f"/stores/{store}/write", {"authorization_model_id": model_id, "writes": {"tuple_keys": tuples}}, 200)
    return base, store, model_id


def run():
    facts = {"identity": "local RS256 issuer and real OpenFGA; two clients for one subject"}
    with TemporaryDirectory(prefix="wt-parity-") as directory, ExitStack() as stack:
        binary = API / "target" / "debug" / ("watch-tower-api.exe" if sys.platform == "win32" else "watch-tower-api")
        fixture = smoke.Fixture(stack, Path(directory), binary)
        jwks_url, token = fixture_identity(stack)
        fga, store, model = configure_fga(fixture)
        fixture.env.update(
            WATCH_TOWER_OIDC_ISSUER=ISSUER, WATCH_TOWER_OIDC_AUDIENCE=AUDIENCE,
            WATCH_TOWER_OIDC_JWKS_URL=jwks_url, WATCH_TOWER_OIDC_CLIENT_IDS="study-ai,work-ai",
            WATCH_TOWER_PUBLIC_URL=fixture.base,
            OPENFGA_API_URL=fga, OPENFGA_STORE_ID=store, OPENFGA_AUTHORIZATION_MODEL_ID=model,
        )
        fixture.start_api()
        base = fixture.base
        fixture.sql(f"""
            INSERT INTO watch_tower.subject(id,timezone) VALUES ('{SUBJECT}','UTC');
            INSERT INTO watch_tower.identity_link(issuer,client_id,external_subject,subject_id) VALUES
                ('{ISSUER}','study-ai','{EXTERNAL_ID}','{SUBJECT}'),
                ('{ISSUER}','work-ai','{EXTERNAL_ID}','{SUBJECT}');
            INSERT INTO watch_tower.consent_grant(grant_id,subject_id,client_id,scope,version,granted_by_identity) VALUES
                ('study-read','{SUBJECT}','study-ai','{STUDY}.read',1,'fixture'),
                ('study-write','{SUBJECT}','study-ai','{STUDY}.write',1,'fixture'),
                ('work-read','{SUBJECT}','work-ai','{WORK}.read',1,'fixture'),
                ('work-write','{SUBJECT}','work-ai','{WORK}.write',1,'fixture');
            INSERT INTO watch_tower.followup_role(domain_id,role,recipient_binding_types)
                VALUES ('{STUDY}','reviewer',ARRAY['workflow.recipient']);
            INSERT INTO watch_tower.external_subject_binding(subject_id,binding_type,authority,external_id,confirmed_by)
                VALUES ('{SUBJECT}','workflow.recipient',watch_tower.identity_link_authority(
                    '{ISSUER}','study-ai','{EXTERNAL_ID}'),'fixture-reviewer','fixture');
        """)
        def rpc(bearer, name, args, permitted=True):
            status, packet, _ = request(base, "/mcp", "POST", {
                "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args},
            }, {"Authorization": f"Bearer {bearer}"})
            packet = packet or {}
            value = packet.get("result", {})
            ok = status == 200 and "error" not in packet and not value.get("isError")
            if ok != permitted:
                # Redact protocol content from authorization/setup calls.
                detail = "suppressed" if name == "begin_data_connection" else packet
                raise AssertionError(f"{name} returned {status}; expected permitted={permitted}: {detail}")
            return value.get("structuredContent") if ok else status

        def post(path, bearer, payload, expected=(200,)):
            status, data, _ = request(base, path, "POST", payload, {"Authorization": f"Bearer {bearer}"})
            require(status in expected, f"{path} returned {status} ({data if status >= 400 else 'response suppressed'})")
            return status, data

        clients = {STUDY: token("study-ai", "records.read records.write"), WORK: token("work-ai", "records.read records.write")}
        kind_by_domain = {STUDY: "focus", WORK: "check"}
        habits, plans, sources = {}, {}, {}
        recurrence = []
        consumed_claim_status = None
        for domain, kind in kind_by_domain.items():
            client = clients[domain]
            registration = rpc(client, "register_record_type", {
                "domain_id": domain, "kind": kind, "unit": "entry", "quantity_field": "amount",
                "retention_seconds": 315360000,
                "schema": {"type": "object", "properties": {"amount": {"type": "integer", "minimum": 1}}},
            })
            kind = registration["record_type"]
            kind_by_domain[domain] = kind
            args = {
                "domain_id": domain, "record_type": kind, "title": domain, "aggregation": "sum", "quantity_field": "amount",
                "cadence": "weekly", "target_value": 30 if domain == STUDY else 1, "timezone": "UTC",
                "starts_on": PERIOD, "schedule": {"local_time": "09:00", "weekdays": [1], "payload": {"amount": 1}},
            }
            if domain == STUDY:
                args["followup_role"] = "reviewer"
            habits[domain] = rpc(client, "create_data_habit", args)["recurring_action_id"]
            query = {"domain_id": domain, "start": PERIOD, "end": "2026-11-30"}
            first, second = [rpc(client, "get_data_timetable", query)["plans"] for _ in range(2)]
            require(len(first) == len(second) == 2 and [p["id"] for p in first] == [p["id"] for p in second],
                    "two weekly plans must replay unchanged")
            recurrence.append(len(second))
            plans[domain] = first[0]["id"]
            connection = rpc(client, "begin_data_connection", {
                "domain_id": domain, "source_id": "device-1", "mode": "managed", "allowed_record_types": [kind],
            })
            _, claimed = post("/ingest/v1/connections/claim", connection["claim_code"], {"mode": "managed"})
            sources[domain] = claimed["token"]
            if domain == STUDY:
                consumed_claim_status, _ = post("/ingest/v1/connections/claim", connection["claim_code"], {"mode": "managed"}, expected=(400, 401, 403, 409))

        def actual(domain, amount, request_id):
            return {
                "domain_id": domain, "record_type": kind_by_domain[domain], "operation": "create_record",
                "request_key": request_id, "occurred_at": TIME, "plan_id": plans[domain], "payload": {"amount": amount},
                "source_identity": {"source_id": "device-1", "source_record_id": request_id},
            }

        path = "/ingest/v1/connections/records/write"
        study_input = actual(STUDY, 20, "study-one")
        _, study = post(path, sources[STUDY], study_input)
        _, replay = post(path, sources[STUDY], study_input)
        require(replay["id"] == study["id"] and replay["status"] == "replayed", "same-key record did not replay")
        conflict, _ = post(path, sources[STUDY], actual(STUDY, 21, "study-one"), expected=(400, 409, 422))
        rejection, _ = post(path, sources[STUDY], actual(WORK, 1, "wrong-domain"), expected=(403,))
        _, work = post(path, sources[WORK], actual(WORK, 1, "work-one"))
        linked_plans = 0
        for domain, record in ((STUDY, study), (WORK, work)):
            timeline = rpc(clients[domain], "get_data_timetable", {"domain_id": domain, "start": PERIOD, "end": PERIOD})
            require(any(plan["id"] == plans[domain] and plan["actual_id"] == record["id"] for plan in timeline["plans"]),
                    f"plan link not reflected in {domain}")
            linked_plans += 1

        def evaluate(domain):
            return rpc(clients[domain], "evaluate_data_habit", {
                "domain_id": domain, "recurring_action_id": habits[domain], "period_start": PERIOD,
            })

        original, work_goal = evaluate(STUDY), evaluate(WORK)
        require((original["actual"], original["met"], work_goal["actual"], work_goal["met"]) == (20, False, 1, True),
                "wrong initial goal state")
        pending = fixture.sql("SELECT dispatch_state FROM watch_tower.followup_request WHERE domain_id='bench-study'")
        require(pending == "pending", "missed goal did not queue work")
        claimed = rpc(fixture.control, "claim_followups", {"worker_id": "comparison-job", "limit": 5})["items"]
        require(isinstance(claimed, list) and len(claimed) == 1, f"OpenFGA-routed follow-up claim: {claimed}")
        followup = claimed[0]
        bound = rpc(fixture.control, "bind_followup_workflow", {
            "worker_id": "comparison-job", "idempotency_key": followup["idempotency_key"],
            "run_id": "running-comparison-fixture", "task_key": followup["idempotency_key"],
            "workflow_id": "saved-review-fixture", "assignee_id": followup["assignees"][0],
        })
        require(bound["bound"], "worker could not bind a synthetic running task")
        correction = {
            "domain_id": STUDY, "record_type": kind_by_domain[STUDY], "operation": "update_record",
            "id": study["id"], "expected_revision": 1, "occurred_at": TIME, "payload": {"amount": 45},
        }
        amended = rpc(clients[STUDY], "write_data_record", correction)
        require(amended["revision"] == 2, "correction did not advance revision")
        stale = rpc(clients[STUDY], "write_data_record", correction, permitted=False)
        corrected = evaluate(STUDY)
        require(corrected["actual"] == 45 and corrected["met"], "corrected total did not meet weekly goal")
        canceled = fixture.sql("""
            SELECT dispatch_state || ':' || (cancellation_requested_at IS NOT NULL)::text
            FROM watch_tower.followup_request WHERE domain_id='bench-study'
        """)
        require(canceled == "cancelled:true", f"unexpected cancellation: {canceled}")
        acknowledged = rpc(fixture.control, "ack_followup_cancellation", {
            "idempotency_key": followup["idempotency_key"], "workflow_run_id": "running-comparison-fixture",
            "outcome": "cancelled",
        })
        require(acknowledged["acknowledged"], "synthetic worker cancellation was not acknowledged")
        lookup = lambda domain: {"domain_id": domain, "record_type": kind_by_domain[domain]}
        own = rpc(clients[STUDY], "get_data_records", lookup(STUDY))
        require(study["id"] in json.dumps(own), "study reader cannot see its correct record")
        cross = rpc(clients[STUDY], "get_data_records", lookup(WORK), permitted=False)
        fixture.sql("UPDATE watch_tower.consent_grant SET revoked_at=now() WHERE grant_id='study-read'")
        revoked = rpc(clients[STUDY], "get_data_records", lookup(STUDY), permitted=False)
        preserved = rpc(clients[WORK], "get_data_records", lookup(WORK))
        require(work["id"] in json.dumps(preserved), "revocation affected other MCP client")
        facts.update(
            recurrence=recurrence,
            occurrence_ids_preserved=True,
            plans_linked_to_actuals=linked_plans,
            intake={"replay": replay["status"], "same_record_id": replay["id"] == study["id"],
                    "different_payload_status": conflict, "wrong_scope_status": rejection,
                    "consumed_claim_status": consumed_claim_status},
            goals={"study_before": original["actual"], "study_after": corrected["actual"], "work": work_goal["actual"]},
            correction={"revision": amended["revision"], "stale_mcp_rejected": True, "stale_mcp_call_http_status": stale},
            followup={"initial": pending, "bound": True, "after_correction": canceled, "worker_ack": True},
            permissions={"cross_domain_denied_status": cross, "revoked_status": revoked, "other_client_preserved": True},
        )
    (ROOT / "super-tower-results.json").write_text(json.dumps(facts, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(facts, indent=2))


if __name__ == "__main__":
    run()
