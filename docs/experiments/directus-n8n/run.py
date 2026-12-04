"""Run the disposable Directus + n8n scenario and publish redacted observations."""
from contextlib import ExitStack
from http.cookiejar import CookieJar
import json
from pathlib import Path
from secrets import token_hex
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPCookieProcessor, Request, build_opener

ROOT = Path(__file__).resolve().parent
DIRECTUS = "directus/directus@sha256:f197911d949a37d882f781b0381955b851c86625435014cd67bdaf3eabcff2a7"
N8N = "docker.n8n.io/n8nio/n8n@sha256:bcd52643198539845200949626d721142a4a37732b2db36c57d1fb55c5c9587d"
POSTGRES = "postgres@sha256:b0f9560a2de083e2cc7382e75f808c7381a32852a7ec49117deedb300e552b24"
DIRECTUS_EMAIL = "admin@example.com"
CREDENTIAL_ID = "BenchPostgres001"


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def docker(*args, stdin=None, check=True):
    result = subprocess.run(
        ["docker", *args], input=stdin, capture_output=True,
        encoding="utf-8", errors="replace", timeout=90,
    )
    if check and result.returncode:
        # Do not print command arguments or CLI outputs containing generated credentials.
        raise RuntimeError(f"Docker {args[0]} failed ({result.returncode})")
    return result.stdout.strip()


def request(base, path, method="GET", body=None, headers=None, opener=None):
    req = Request(
        base + path, method=method,
        headers={"Content-Type": "application/json", **(headers or {})},
        data=json.dumps(body).encode() if body is not None else None,
    )
    if opener is None:
        opener = build_opener()
    try:
        response = opener.open(req, timeout=25)
    except HTTPError as error:
        response = error
    with response:
        data = response.read().decode()
        if "text/event-stream" in response.headers.get("Content-Type", ""):
            data = next((line[5:].strip() for line in data.splitlines() if line.startswith("data:")), "")
        if data:
            try:
                data = json.loads(data)
            except ValueError:
                data = {"message": data[:160]}
        return response.status, data, response.headers


def wait_for(predicate, label):
    deadline = monotonic() + 100
    while monotonic() < deadline:
        try:
            if predicate():
                return
        except (URLError, OSError):
            pass
        sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {label}")


def start(stack, name, network, image, env, port=None):
    args = ["run", "-d", "--name", name, "--network", network]
    for key, value in env.items():
        args.extend(["-e", f"{key}={value}"])
    if port:
        args.extend(["-p", f"127.0.0.1::{port}"])
    docker(*args, image)
    stack.callback(docker, "rm", "-f", "-v", name, check=False)
    if port:
        host_port = docker("port", name, f"{port}/tcp").rsplit(":", 1)[1]
        return f"http://127.0.0.1:{host_port}"


def directus_call(base, token, path, method="GET", body=None, expected=(200, 204)):
    status, data, _ = request(base, path, method, body, {"Authorization": f"Bearer {token}"})
    if status not in expected:
        errors = data.get("errors", []) if isinstance(data, dict) else []
        codes = [error.get("extensions", {}).get("code") for error in errors]
        raise RuntimeError(f"Directus {method} {path} returned {status} ({codes})")
    return data.get("data") if isinstance(data, dict) else None


def items(base, token, collection, **params):
    query = "?" + urlencode(params) if params else ""
    return directus_call(base, token, f"/items/{collection}{query}")


def workflow(name, route, channel, header_credential, workflow_id):
    return {
        "id": workflow_id,
        "name": name,
        "active": False,
        "settings": {"executionOrder": "v1"},
        "nodes": [
            {
                "id": route + "-webhook", "name": "Receive webhook",
                "type": "n8n-nodes-base.webhook", "typeVersion": 2.1, "position": [0, 0],
                "webhookId": route,
                "parameters": {
                    "path": route, "httpMethod": "POST", "authentication": "headerAuth",
                    "responseMode": "responseNode",
                },
                "credentials": {"httpHeaderAuth": {"id": header_credential[0], "name": header_credential[1]}},
            },
            {
                "id": route + "-pg", "name": "Run scenario transaction",
                "type": "n8n-nodes-base.postgres", "typeVersion": 2.6, "position": [260, 0],
                "parameters": {
                    "operation": "executeQuery",
                    "query": f"SELECT public.bench_apply('{channel}', $1::jsonb) AS result",
                    "options": {"queryReplacement": "={{ [JSON.stringify($json.body)] }}"},
                },
                "credentials": {"postgres": {"id": CREDENTIAL_ID, "name": "Benchmark database"}},
            },
            {
                "id": route + "-reply", "name": "Return result",
                "type": "n8n-nodes-base.respondToWebhook", "typeVersion": 1.4, "position": [520, 0],
                "parameters": {
                    "respondWith": "json", "responseBody": "={{ $json.result }}",
                    "options": {"responseCode": "={{ $json.result.status }}"},
                },
            },
        ],
        "connections": {
            "Receive webhook": {"main": [[{"node": "Run scenario transaction", "type": "main", "index": 0}]]},
            "Run scenario transaction": {"main": [[{"node": "Return result", "type": "main", "index": 0}]]},
        },
    }


def provision_n8n(base, container, database, worker_password, keys):
    cookie_opener = build_opener(HTTPCookieProcessor(CookieJar()))
    status, _, _ = request(base, "/rest/owner/setup", "POST", {
        "email": "operator@example.com", "firstName": "Local", "lastName": "Experiment",
        "password": "Operator-" + token_hex(18) + "7A",
    }, opener=cookie_opener)
    require(status == 200, f"n8n owner setup returned {status}")
    credentials = [{
        "id": CREDENTIAL_ID, "name": "Benchmark database", "type": "postgres",
        "data": {"host": database, "database": "postgres", "user": "bench_automation",
                 "password": worker_password, "port": 5432, "ssl": "disable"},
    }]
    workflows = []
    for channel, token in keys.items():
        route = "bench-device" if channel == "device-1" else "bench-operator"
        credential = ("BenchDevice00001" if channel == "device-1" else "BenchOperator001", route + " header")
        credentials.append({
            "id": credential[0], "name": credential[1], "type": "httpHeaderAuth",
            "data": {"name": "x-bench-token", "value": token},
        })
        flow_id = "BenchDeviceFlow1" if channel == "device-1" else "BenchOperateFlow"
        workflows.append(workflow(route, route, channel, credential, flow_id))
    with TemporaryDirectory(prefix="bench-n8n-import-") as temp:
        for name, document in (("credentials", credentials), ("workflow", workflows)):
            file = Path(temp) / f"{name}.json"
            file.write_text(json.dumps(document), encoding="utf-8")
            target = f"/tmp/bench-import-{name}.json"
            docker("cp", str(file), f"{container}:{target}")
            try:
                docker("exec", container, "n8n", f"import:{name}", f"--input={target}")
            finally:
                docker("exec", container, "rm", "-f", target, check=False)
        for flow in workflows:
            docker("exec", container, "n8n", "publish:workflow", f"--id={flow['id']}")
    docker("restart", container)
    port = docker("port", container, "5678/tcp").rsplit(":", 1)[1]
    published_base = f"http://127.0.0.1:{port}"
    wait_for(lambda: request(published_base, "/healthz")[0] == 200, "published n8n workflows")
    wait_for(
        lambda: all(
            request(published_base, f"/webhook/{route}", "POST", {})[0] in (401, 403)
            for route in ("bench-device", "bench-operator")
        ),
        "the published webhook route",
    )
    return published_base


def provision_reader(base, admin, domain):
    policy = directus_call(base, admin, "/policies", "POST", {"name": f"AI reader {domain}"})
    role = directus_call(base, admin, "/roles", "POST", {
        "name": f"Benchmark {domain} reader", "policies": [{"policy": policy["id"]}],
    })
    collection = f"bench_{domain}_records"
    record_permission = directus_call(base, admin, "/permissions", "POST", {
        "policy": policy["id"], "collection": collection, "action": "read", "fields": ["*"],
    })
    token = token_hex(32)
    directus_call(base, admin, "/users", "POST", {
        "email": f"ai-{domain}@example.com", "status": "active", "role": role["id"], "token": token,
    })
    return token, record_permission["id"], collection


class Mcp:
    def __init__(self, base, token):
        self.base = base
        self.headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json, text/event-stream",
        }
        self.sequence = 0
        data = self.call("initialize", {
            "protocolVersion": "2025-03-26", "capabilities": {},
            "clientInfo": {"name": "local-comparison", "version": "1"},
        })
        self.headers["MCP-Protocol-Version"] = data["result"]["protocolVersion"]
        self.call("notifications/initialized", notification=True)

    def call(self, method, params=None, notification=False):
        frame = {"jsonrpc": "2.0", "method": method}
        if not notification:
            self.sequence += 1
            frame["id"] = self.sequence
        if params is not None:
            frame["params"] = params
        status, data, received = request(self.base, "/mcp", "POST", frame, self.headers)
        if received.get("Mcp-Session-Id"):
            self.headers["Mcp-Session-Id"] = received["Mcp-Session-Id"]
        if method == "initialize":
            require(status == 200 and isinstance(data, dict) and "result" in data,
                    f"Native Directus MCP initialization returned {status}: {data}")
        return data

    def item_reader(self, collection):
        result = self.call("tools/list")
        tools = result.get("result", {}).get("tools", [])
        item = next((tool for tool in tools if tool["name"] in ("items", "read_items")), None)
        require(item is not None, f"No item tool discovered: {[tool['name'] for tool in tools]}")
        shape = item["inputSchema"].get("properties", {})
        args = {"collection": collection}
        if "action" in shape:
            args["action"] = "read"
        if "query" in shape:
            args["query"] = {"fields": ["id", "domain", "amount", "revision"]}
        return item["name"], args


def run():
    facts = {}
    project = "st-directus-n8n-" + token_hex(4)
    names = {part: f"{project}-{part}" for part in ("pg", "directus", "n8n")}
    password, pg_worker, directus_password, directus_secret = (token_hex(32) for _ in range(4))
    keys = {channel: token_hex(32) for channel in ("device-1", "operator")}
    with ExitStack() as stack:
        docker("network", "create", project)
        stack.callback(docker, "network", "rm", project, check=False)
        start(stack, names["pg"], project, POSTGRES, {"POSTGRES_PASSWORD": password})
        wait_for(
            lambda: "accepting connections" in docker("exec", names["pg"], "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False),
            "the isolated PostgreSQL database",
        )
        ddl = (ROOT / "scenario.sql").read_text(encoding="utf-8")
        ddl += f"\nCREATE ROLE bench_automation LOGIN PASSWORD '{pg_worker}';\n"
        ddl += "GRANT EXECUTE ON FUNCTION public.bench_apply(text,jsonb) TO bench_automation;\n"
        docker("exec", "-i", names["pg"], "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", stdin=ddl)
        directus = start(stack, names["directus"], project, DIRECTUS, {
            "SECRET": directus_secret, "ADMIN_EMAIL": DIRECTUS_EMAIL, "ADMIN_PASSWORD": directus_password,
            "DB_CLIENT": "pg", "DB_HOST": names["pg"], "DB_PORT": "5432", "DB_DATABASE": "postgres",
            "DB_USER": "postgres", "DB_PASSWORD": password, "MCP_ENABLED": "true",
            "TELEMETRY": "false", "LOG_LEVEL": "warn",
        }, 8055)
        n8n = start(stack, names["n8n"], project, N8N, {
            "N8N_SECURE_COOKIE": "false", "N8N_ENCRYPTION_KEY": token_hex(32),
            "N8N_DIAGNOSTICS_ENABLED": "false", "N8N_PERSONALIZATION_ENABLED": "false",
            "N8N_VERSION_NOTIFICATIONS_ENABLED": "false",
        }, 5678)
        wait_for(lambda: request(directus, "/server/ping")[0] == 200, "Directus health")
        wait_for(lambda: request(n8n, "/healthz")[0] == 200, "n8n health")
        status, auth, _ = request(directus, "/auth/login", "POST", {
            "email": DIRECTUS_EMAIL, "password": directus_password,
        })
        require(status == 200, f"Directus admin setup returned {status}")
        admin = auth["data"]["access_token"]
        directus_call(directus, admin, "/settings", "PATCH", {"mcp_enabled": True})
        facts["versions"] = {"directus_image": DIRECTUS, "n8n": docker("exec", names["n8n"], "n8n", "--version")}
        try:
            facts["versions"]["directus"] = docker("exec", names["directus"], "node", "/directus/cli.js", "--version")
        except RuntimeError:
            pass
        print("Services running; importing and publishing n8n workflows.", flush=True)
        n8n = provision_n8n(n8n, names["n8n"], names["pg"], pg_worker, keys)

        def submit(route, channel, body, expected):
            status, data, _ = request(n8n, f"/webhook/{route}", "POST", body, {"X-Bench-Token": keys[channel]})
            if status != expected:
                log = docker("logs", "--tail", "14", names["n8n"], check=False)
                raise AssertionError(f"Webhook {route} returned {status}, expected {expected}: {data}. {log}")
            return data

        print("Published workflows; testing recurrence, persistence and follow-up.", flush=True)
        operator = lambda command, expected=200: submit("bench-operator", "operator", command, expected)
        intake = lambda record, expected: submit("bench-device", "device-1", record, expected)
        facts["recurrence"] = [operator({"operation": "schedule"})["inserted"] for _ in range(2)]
        require(facts["recurrence"] == [4, 0], "recurrence must create four plans and replay with zero")
        require(len(items(directus, admin, "bench_plans")) == 4, "Directus must expose the planned rows")
        when = "2026-11-23T09:20:00Z"
        study = {"request_id": "study-one", "plan_id": "study-0", "domain": "study", "kind": "focus",
                 "occurred_at": when, "amount": 20}
        work = {"request_id": "work-one", "plan_id": "work-0", "domain": "work", "kind": "check",
                "occurred_at": when, "amount": 1}
        auth_status = request(n8n, "/webhook/bench-device", "POST", study)[0]
        require(auth_status in (401, 403), f"Unauthenticated device returned {auth_status}")
        accepted = intake(study, 201)
        replay = intake(study, 200)
        require(replay["record_id"] == accepted["record_id"] and replay["result"] == "replayed", "duplicate was not replayed")
        facts["intake"] = {
            "no_header_status": auth_status, "initial_status": accepted["status"], "replay_status": replay["status"],
            "changed_retry_status": intake({**study, "amount": 21}, 409)["status"],
            "invalid_type_status": intake({**study, "kind": "check"}, 403)["status"],
            "outside_window_status": intake({**study, "occurred_at": "2026-11-23T12:00:00Z"}, 422)["status"],
            "work_status": intake(work, 201)["status"],
            "visible_record_count": len(items(directus, admin, "bench_records")),
        }
        require(facts["intake"]["visible_record_count"] == 2, "expected exactly two accepted records")
        before = {goal["id"]: (goal["actual"], goal["reached"]) for goal in items(directus, admin, "bench_goals")}
        require(before == {"study-week": (20, False), "work-week": (1, True)}, "wrong initial goals")
        state_path = "/items/bench_followups/study-week"
        queued = directus_call(directus, admin, state_path)["state"]
        running = operator({"operation": "claim", "followup_id": "study-week"})["state"]
        correction = {"operation": "correct", "record_id": accepted["record_id"], "amount": 45, "expected_revision": 1}
        revision = operator(correction)["revision"]
        require(revision == 2, "wrong revision after correction")
        stale = operator(correction, 409)
        require(stale["error"] == "revision_conflict", "stale correction was not denied")
        cancel_requested = directus_call(directus, admin, state_path)["state"]
        canceled = operator({"operation": "ack_cancel", "followup_id": "study-week"})["state"]
        facts["followup"] = [queued, running, cancel_requested, canceled]
        require(facts["followup"] == ["queued", "running", "cancel_requested", "canceled"], "wrong follow-up state sequence")
        after = {goal["id"]: (goal["actual"], goal["reached"]) for goal in items(directus, admin, "bench_goals")}
        require(after == {"study-week": (45, True), "work-week": (1, True)}, "goal did not recalculate correctly")
        revisions = items(directus, admin, "bench_revisions", sort="revision,id")
        study_revisions = [item["amount"] for item in revisions if item["record_id"] == accepted["record_id"]]
        require(study_revisions == [20, 45], "revision journal lost values")
        facts["correction"] = {"before": before, "after": after, "record_revisions": study_revisions, "stale_status": stale["status"]}

        print("Intake and correction passed; checking native Directus MCP and access revocation.", flush=True)
        candidate = directus_call(directus, admin, "/policies", "POST", {"name": "Row policy probe"})
        policy_status, policy_error, _ = request(directus, "/permissions", "POST", {
            "policy": candidate["id"], "collection": "bench_records", "action": "read",
            "permissions": {"domain": {"_eq": "study"}}, "fields": ["*"],
        }, {"Authorization": f"Bearer {admin}"})
        restriction = policy_error.get("errors", [{}])[0].get("extensions", {})
        require(policy_status == 403 and restriction.get("code") == "RESOURCE_RESTRICTED", "expected Core custom permission restriction")
        facts["core_permission_probe"] = {"http": policy_status, "extension": restriction}
        study_token, permission_id, study_collection = provision_reader(directus, admin, "study")
        work_token, _, work_collection = provision_reader(directus, admin, "work")
        require([row["domain"] for row in items(directus, study_token, study_collection)] == ["study"],
                "study role REST scope incorrect")
        require([row["domain"] for row in items(directus, work_token, work_collection)] == ["work"],
                "work role REST scope incorrect")
        mcps = [Mcp(directus, study_token), Mcp(directus, work_token)]
        readers = [client.item_reader(collection) for client, collection in zip(mcps, (study_collection, work_collection))]

        def read_mcp(client, reader):
            name, args = reader
            return client.call("tools/call", {"name": name, "arguments": args})

        study_read, work_read = [read_mcp(client, reader) for client, reader in zip(mcps, readers)]
        cross_read = read_mcp(mcps[0], readers[1])
        study_text, work_text = json.dumps(study_read), json.dumps(work_read)
        require("device-1:study-one" in study_text and "device-1:work-one" not in study_text,
                f"study MCP scope incorrect: {study_read}")
        require("device-1:work-one" in work_text and "device-1:study-one" not in work_text,
                f"work MCP scope incorrect: {work_read}")
        require("device-1:work-one" not in json.dumps(cross_read), "study MCP read another collection")
        directus_call(directus, admin, f"/permissions/{permission_id}", "DELETE")
        refused = read_mcp(mcps[0], readers[0])
        still_reads = read_mcp(mcps[1], readers[1])
        refused_text = json.dumps(refused)
        status, _, _ = request(directus, f"/items/{study_collection}", headers={"Authorization": f"Bearer {study_token}"})
        require("device-1:study-one" not in refused_text and status == 403,
                "revocation left the study MCP reader able to see the record")
        require("device-1:work-one" in json.dumps(still_reads), "revocation affected the other reader")
        facts["permissions"] = {
            "transport": "native Directus MCP with separate static service-user tokens",
            "tool": readers[0][0], "initial_study": "study only", "initial_work": "work only",
            "scope": "Core collection-level read grants using two synchronized projections",
            "cross_collection_denied": True,
            "revoked_study_rest_status": status,
            "revoked_mcp_explicit_error": bool(refused.get("error") or refused.get("result", {}).get("isError")) if isinstance(refused, dict) else False,
            "work_preserved": True,
        }
        directus_path = f"/items/bench_records/{accepted['record_id']}"
        native = directus_call(directus, admin, directus_path, "PATCH", {"amount": 50})
        untouched_goal = directus_call(directus, admin, "/items/bench_goals/study-week")
        require(native["amount"] == 50 and native["revision"] == 2 and untouched_goal["actual"] == 45,
                "native Directus patch did not demonstrate the registered command boundary")
        facts["native_admin_patch"] = {"record_amount": 50, "unchanged_revision": 2, "unchanged_goal_actual": 45}
        facts["workflow_count"] = 2
    (ROOT / "directus-n8n-results.json").write_text(json.dumps(facts, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(facts, indent=2))


if __name__ == "__main__":
    run()
