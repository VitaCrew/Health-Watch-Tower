"""Queue customer deployment requests against operator-approved definitions."""

import argparse
import contextlib
from datetime import datetime, timezone
import hashlib
from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import subprocess
import sys
import threading
import time
from urllib.error import URLError
from urllib.request import urlopen

from customer import IDENTIFIER, ROOT, lock, read_spec, run


ROUTE = re.compile(r"/v1/customers/([a-z][a-z0-9-]{0,39})/deployment\Z")
HASH = re.compile(r"[0-9a-f]{64}\Z")


def utc():
    return datetime.now(timezone.utc).isoformat()


def registry(path, allow_local):
    data = json.loads(path.read_text(encoding="utf-8"))
    targets = set()
    for customer, definition in data.items():
        if not IDENTIFIER.fullmatch(customer) or not HASH.fullmatch(definition.get("token_sha256", "")):
            raise ValueError("invalid customer or credential fingerprint in the deployment registry")
        if definition["driver"] == "compose":
            spec = read_spec(Path(definition["spec"]), allow_local)
            if spec["customer"] != customer:
                raise ValueError("Compose spec belongs to a different customer")
            target = ("compose", spec["deployment"])
        elif definition["driver"] == "aws":
            if not Path(definition["infra_dir"]).is_dir() or not Path(definition["settings"]).is_file():
                raise ValueError("AWS deployment needs an approved infrastructure directory and settings document")
            target = ("aws", Path(definition["infra_dir"]).resolve())
        else:
            raise ValueError("unsupported deployment driver")
        if target in targets:
            raise ValueError("customers cannot share a deployment namespace or infrastructure state")
        targets.add(target)
    return data


class Queue:
    def __init__(self, path):
        self.path = path
        with self.connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS deployment (
                customer TEXT PRIMARY KEY, id TEXT NOT NULL, phase TEXT NOT NULL, updated_at TEXT NOT NULL
            )""")
            db.execute("UPDATE deployment SET phase='queued',updated_at=? WHERE phase='deploying'", (utc(),))

    @contextlib.contextmanager
    def connect(self):
        with contextlib.closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.row_factory = sqlite3.Row
            with db:
                yield db

    def get(self, customer):
        with self.connect() as db:
            row = db.execute("SELECT * FROM deployment WHERE customer=?", (customer,)).fetchone()
            return dict(row) if row else None

    def submit(self, customer):
        with self.connect() as db:
            db.execute("""INSERT INTO deployment VALUES (?,?,'queued',?)
                ON CONFLICT(customer) DO UPDATE SET id=excluded.id,phase='queued',updated_at=excluded.updated_at
                WHERE deployment.phase='failed'""", (customer, secrets.token_hex(16), utc()))
        return self.get(customer)

    def claim(self):
        with self.connect() as db:
            row = db.execute("""UPDATE deployment SET phase='deploying',updated_at=?
                WHERE customer=(SELECT customer FROM deployment WHERE phase='queued'
                                ORDER BY updated_at,customer LIMIT 1)
                RETURNING customer,id""", (utc(),)).fetchone()
            return tuple(row) if row else None

    def finish(self, customer, job_id, phase):
        with self.connect() as db:
            db.execute("UPDATE deployment SET phase=?,updated_at=? WHERE customer=? AND id=?",
                       (phase, utc(), customer, job_id))


def apply_aws(definition):
    infra = str(Path(definition["infra_dir"]).resolve())
    tofu = ["tofu", f"-chdir={infra}"]
    run([*tofu, "init", "-input=false"], timeout=240)
    run([*tofu, "apply", "-input=false", "-auto-approve"], timeout=1800)
    outputs = json.loads(run([*tofu, "output", "-json"]))
    aws = ["aws", "--region", definition["region"]]
    secret = outputs["settings_secret_arn"]["value"]
    instance = outputs["instance_id"]["value"]
    run([*aws, "secretsmanager", "put-secret-value", "--secret-id", secret, "--secret-string",
         f'file://{Path(definition["settings"]).resolve()}'], timeout=60)
    public = outputs["public_url"]["value"]
    deadline = time.monotonic() + 900
    # The instance service retries initial provisioning until the
    # approved settings version is present in Secrets Manager.
    while time.monotonic() < deadline:
        details = json.loads(run([*aws, "ssm", "describe-instance-information", "--filters",
                                 f"Key=InstanceIds,Values={instance}", "--output", "json"], timeout=60))
        if any(item["PingStatus"] == "Online" for item in details["InstanceInformationList"]):
            try:
                with urlopen(public + "/healthz", timeout=10) as response:
                    if response.status == 200 and json.load(response)["status"] == "ok":
                        return
            except (URLError, TimeoutError, ValueError, KeyError):
                pass
        time.sleep(8)
    raise RuntimeError("the customer deployment did not become reachable")


def worker(queue, definitions, state, allow_local, stop):
    while not stop.wait(0.5):
        claimed = queue.claim()
        if claimed is None:
            continue
        customer, job_id = claimed
        phase = "failed"
        try:
            definition = definitions[customer]
            if definition["driver"] == "compose":
                command = [sys.executable, str(ROOT / "customer.py"),
                           "--state-root", str(state), "--spec", definition["spec"]]
                if allow_local:
                    command.append("--allow-local-image")
                run([*command, "apply"], timeout=900)
            else:
                apply_aws(definition)
            phase = "ready"
        except (KeyError, OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
            print(f"deployment {job_id} for {customer} failed: {type(error).__name__}", file=sys.stderr)
        finally:
            queue.finish(customer, job_id, phase)


def handler(queue, definitions):
    class Handler(BaseHTTPRequestHandler):
        timeout = 15

        def respond(self, status, body):
            data = json.dumps(body, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def customer(self):
            match = ROUTE.fullmatch(self.path)
            if not match:
                self.respond(404, {"error": "not_found"})
                return None
            customer = match.group(1)
            tokens = self.headers.get_all("Authorization", [])
            token = tokens[0][7:] if len(tokens) == 1 and tokens[0].startswith("Bearer ") else ""
            digest = hashlib.sha256(token.encode()).hexdigest()
            target = definitions.get(customer, {}).get("token_sha256", "0" * 64)
            if not token or not compare_digest(digest, target):
                self.respond(401, {"error": "unauthorized"})
                return None
            return customer

        def do_POST(self):
            if self.headers.get("Content-Length", "0") != "0" or self.headers.get("Transfer-Encoding"):
                self.respond(400, {"error": "request_body_not_allowed"})
                return
            if customer := self.customer():
                self.respond(202, queue.submit(customer))

        def do_GET(self):
            if customer := self.customer():
                self.respond(200, queue.get(customer) or {"customer": customer, "phase": "not_requested"})

        def log_message(self, *_):
            pass

    return Handler


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--port", type=int, default=17880)
    parser.add_argument("--allow-local-image", action="store_true")
    args = parser.parse_args()
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.umask(0o077)
    with lock(args.state / "controller.lock"):
        definitions = registry(args.registry, args.allow_local_image)
        queue = Queue(args.state / "deployments.sqlite3")
        stop = threading.Event()
        thread = threading.Thread(target=worker, args=(queue, definitions, args.state, args.allow_local_image, stop))
        with ThreadingHTTPServer(("127.0.0.1", args.port), handler(queue, definitions)) as server:
            thread.start()
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                stop.set()
                thread.join()


if __name__ == "__main__":
    main()
