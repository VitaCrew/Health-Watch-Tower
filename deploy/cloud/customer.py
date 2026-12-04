"""Provision and operate one isolated Super Planet Compose project."""

import argparse
import contextlib
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import time
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parent
MODEL = ROOT.parents[1] / "services/watch-tower-api/openfga/model.fga"
IDENTIFIER = re.compile(r"[a-z][a-z0-9-]{0,39}\Z")
DIGEST = re.compile(r".+@sha256:[a-f0-9]{64}\Z")
FGA_ID = re.compile(r"[0-9A-HJKMNP-TV-Z]{26}\Z")
OPENSSL_IMAGE = "rust:1.99.1-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c"


def run(args, *, env=None, data=None, timeout=120):
    result = subprocess.run(args, env=env, input=data, text=True, encoding="utf-8",
                            errors="replace", capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args[:2])} returned exit code {result.returncode}")
    return result.stdout


def atomic_text(path, value, mode=0o600):
    if path.is_file() and path.read_text(encoding="utf-8") == value:
        return
    partial = path.with_name(f".{path.name}.{secrets.token_hex(6)}")
    try:
        with os.fdopen(os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode),
                       "w", encoding="utf-8", newline="\n") as handle:
            handle.write(value)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(partial, mode)
        if os.name == "nt" and path.exists():
            os.chmod(path, 0o600)
        os.replace(partial, path)
    finally:
        partial.unlink(missing_ok=True)


def atomic_json(path, value, mode=0o600):
    atomic_text(path, json.dumps(value, sort_keys=True, indent=2) + "\n", mode)


@contextlib.contextmanager
def lock(path):
    with path.open("a+b") as handle:
        if os.name == "nt":
            import msvcrt
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def https(value, name, origin=False):
    url = urlsplit(value)
    if url.scheme != "https" or not url.hostname or url.username or url.password:
        raise ValueError(f"{name} must be an HTTPS URL without credentials")
    if url.query or url.fragment or (origin and url.path not in ("", "/")):
        raise ValueError(f"{name} has an unsupported path, query or fragment")
    return value.rstrip("/")


def read_spec(path, allow_local_image):
    spec = json.loads(path.read_text(encoding="utf-8"))
    required = {"customer", "image", "public_url", "oidc_issuer", "oidc_jwks_url",
                "oidc_audience", "oidc_client_ids", "tls_cert", "tls_key"}
    allowed = required | {"bind_host", "https_port", "files", "deployment", "oidc_ca_file", "ha"}
    if not isinstance(spec, dict) or not required <= spec.keys() <= allowed:
        raise ValueError("customer spec has missing or unknown fields")
    if not IDENTIFIER.fullmatch(spec["customer"]):
        raise ValueError("customer must be a DNS-style name of at most 40 characters")
    spec.setdefault("deployment", spec["customer"])
    if not IDENTIFIER.fullmatch(spec["deployment"]):
        raise ValueError("deployment must be a DNS-style name of at most 40 characters")
    if not DIGEST.fullmatch(spec["image"]) and not allow_local_image:
        raise ValueError("use an image pinned by digest")
    for field in ("public_url", "oidc_issuer", "oidc_jwks_url"):
        spec[field] = https(spec[field], field, origin=field == "public_url")
    clients = spec["oidc_client_ids"]
    if not isinstance(clients, list) or not clients or any(
        not isinstance(client, str) or not client or "," in client or client != client.strip()
        for client in clients
    ) or len(clients) != len(set(clients)):
        raise ValueError("oidc_client_ids must list distinct client IDs")
    if not isinstance(spec["oidc_audience"], str) or not spec["oidc_audience"].strip():
        raise ValueError("oidc_audience must be nonempty")
    for field in ("tls_cert", "tls_key", "oidc_ca_file"):
        if field not in spec:
            continue
        file = Path(spec[field]).expanduser().resolve(strict=True)
        if not file.is_file():
            raise ValueError(f"{field} must refer to a file")
        spec[field] = str(file)
    spec.setdefault("bind_host", "127.0.0.1")
    if ipaddress.ip_address(spec["bind_host"]).version != 4:
        raise ValueError("bind_host must be an IPv4 address")
    spec.setdefault("https_port", 443)
    if type(spec["https_port"]) is not int or not 1 <= spec["https_port"] <= 65535:
        raise ValueError("https_port must be a valid port")
    spec.setdefault("files", False)
    spec.setdefault("ha", False)
    if type(spec["files"]) is not bool or type(spec["ha"]) is not bool:
        raise ValueError("files and ha must be Boolean values")
    return spec


def certificates(directory):
    # The server leaf and its key are reused on retries. The CA private key
    # only exists while issuing the leaf and is never mounted in a service.
    files = ("db-ca.crt", "db-server.crt", "db-server.key")
    if all((directory / file).is_file() for file in files):
        return
    import tempfile
    with tempfile.TemporaryDirectory(prefix="cert-", dir=directory) as temp:
        work = Path(temp)
        openssl = shutil.which("openssl")
        docker_user = ["--user", f"{os.getuid()}:{os.getgid()}"] if os.name != "nt" else []
        prefix = [openssl] if openssl else [
            "docker", "run", "--rm", *docker_user, "--mount", f"type=bind,source={work},target=/certs",
            "--workdir", "/certs", OPENSSL_IMAGE, "openssl",
        ]

        def issue(*args):
            if openssl:
                result = subprocess.run([*prefix, *args], cwd=work, capture_output=True, timeout=40)
                if result.returncode:
                    raise RuntimeError("issuing the internal database certificate failed")
            else:
                run([*prefix, *args], timeout=120)

        issue("req", "-x509", "-newkey", "rsa:3072", "-nodes", "-days", "1825",
              "-subj", "/CN=Super Planet database CA", "-keyout", "ca.key", "-out", "db-ca.crt",
              "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign")
        issue("req", "-new", "-newkey", "rsa:2048", "-nodes",
              "-subj", "/CN=watch-tower-postgres", "-keyout", "db-server.key", "-out", "db.csr")
        (work / "leaf.cnf").write_text(
            "subjectAltName=DNS:watch-tower-postgres\nextendedKeyUsage=serverAuth\n", encoding="utf-8")
        issue("x509", "-req", "-in", "db.csr", "-CA", "db-ca.crt", "-CAkey", "ca.key",
              "-CAcreateserial", "-days", "365", "-extfile", "leaf.cnf", "-out", "db-server.crt")
        for file in files:
            atomic_text(directory / file, (work / file).read_text(encoding="ascii"), 0o444)


def create_secrets(state, ha):
    directory = state / "secrets"
    directory.mkdir(mode=0o700, exist_ok=True)

    def value(name):
        path = directory / name
        if not path.exists():
            atomic_text(path, secrets.token_hex(32) + "\n", 0o444)
        return path.read_text(encoding="ascii").strip()

    def uri(user, password, name):
        return f"postgres://{user}:{password}@watch-tower-postgres:5432/{name}"

    value("postgres-admin")
    migrator = value("watchtower-migrator")
    runtime = value("watchtower-runtime")
    openfga = value("openfga-db")
    fga_token = value("openfga-token")
    nats = value("nats-password")
    value("service-read")
    value("service-control")
    certificates(directory)
    atomic_text(directory / "migrator-url", uri("watchtower_migrator", migrator, "watchtower") + "\n", 0o444)
    atomic_text(directory / "runtime-url", uri("watchtower_runtime", runtime, "watchtower") + "\n", 0o444)
    nats_names = ("watch-tower-nats", "watch-tower-nats-b", "watch-tower-nats-c")
    endpoints = nats_names if ha else nats_names[:1]
    atomic_text(directory / "nats-url",
                ",".join(f"nats://{host}:4222" for host in endpoints) + "\n", 0o444)
    nats_config = (
        'listen: 0.0.0.0:4222\nhttp_port: 8222\njetstream { store_dir: "/data" }\n'
        f'authorization {{ users: [{{user: "watchtower", password: "{nats}"}}] }}\n'
    )
    atomic_text(directory / "nats.conf", nats_config, 0o444)
    if ha:
        route_key = value("nats-cluster-password")
        for tag, host in zip("abc", nats_names):
            routes = ", ".join(f'"nats://cluster:{route_key}@{peer}:6222"'
                               for peer in nats_names if peer != host)
            cluster_config = (
                f'server_name: "{host}"\nclient_advertise: "{host}:4222"\n'
                'cluster {\n  name: "watch-tower"\n  listen: 0.0.0.0:6222\n'
                f'  advertise: "{host}:6222"\n  routes: [{routes}]\n'
                f'  authorization {{ user: "cluster", password: "{route_key}" }}\n}}\n'
            )
            atomic_text(directory / f"nats-{tag}.conf", nats_config + cluster_config, 0o444)
    atomic_json(directory / "openfga.yaml", {
        "datastore": {"engine": "postgres", "uri": uri("openfga", openfga, "openfga")
                      + "?sslmode=verify-full&sslrootcert=/run/secrets/db-ca"},
        "authn": {"method": "preshared", "preshared": {"keys": [fga_token]}},
        "playground": {"enabled": False},
    }, 0o444)
    atomic_text(directory / "openfga-pgpass",
                f"watch-tower-postgres:5432:openfga:openfga:{openfga}\n", 0o444)
    atomic_json(directory / "openfga-cli.yaml",
                {"api-url": "http://openfga:8080", "api-token": fga_token}, 0o444)


class Customer:
    def __init__(self, state, spec):
        self.state = state
        self.spec = spec
        self.metadata_path = state / "deployment.json"
        self.info = json.loads(self.metadata_path.read_text()) if self.metadata_path.exists() else {}
        self.project = "wt-" + spec.get("deployment", spec["customer"])
        self.ha = spec.get("ha", False)
        self.brokers = ["watch-tower-nats", "watch-tower-nats-b", "watch-tower-nats-c"] if self.ha else ["watch-tower-nats"]
        if self.info.get("customer", spec["customer"]) != spec["customer"]:
            raise ValueError("the deployment state belongs to a different customer")

    def save(self, **fields):
        self.info.update(fields)
        atomic_json(self.metadata_path, self.info)

    def compose(self, *args, data=None, timeout=120, stdin=None, stdout=None):
        env = dict(os.environ)
        env.update({
            "WT_CLOUD_STATE_DIR": self.state.as_posix(),
            "WT_CLOUD_IMAGE": self.spec["image"],
            "WT_CLOUD_PUBLIC_URL": self.spec["public_url"],
            "WT_CLOUD_OIDC_ISSUER": self.spec["oidc_issuer"],
            "WT_CLOUD_OIDC_JWKS_URL": self.spec["oidc_jwks_url"],
            "WT_CLOUD_OIDC_AUDIENCE": self.spec["oidc_audience"],
            "WT_CLOUD_OIDC_CLIENT_IDS": ",".join(self.spec["oidc_client_ids"]),
            "WT_CLOUD_TLS_CERT": Path(self.spec["tls_cert"]).as_posix(),
            "WT_CLOUD_TLS_KEY": Path(self.spec["tls_key"]).as_posix(),
            "WT_CLOUD_HTTPS_PORT": str(self.spec["https_port"]),
            "WT_CLOUD_BIND_HOST": self.spec["bind_host"],
            "WT_CLOUD_FILES_DIR": "/var/lib/watch-tower/files" if self.spec["files"] else "",
            "WT_CLOUD_FGA_STORE_ID": self.info.get("fga_store_id", ""),
            "WT_CLOUD_FGA_MODEL_ID": self.info.get("fga_model_id", ""),
            "WT_CLOUD_OIDC_CA": Path(self.spec["oidc_ca_file"]).as_posix()
                if self.spec.get("oidc_ca_file") else (self.state / "secrets/db-ca.crt").as_posix(),
            "WT_CLOUD_OIDC_CA_FILE": "/run/secrets/oidc-ca" if self.spec.get("oidc_ca_file") else "",
        })
        command = ["docker", "compose", "--env-file", str(self.state / "compose.env"),
                   "-f", str(ROOT / "compose.yaml")]
        if self.ha:
            command.extend(("-f", str(ROOT / "compose.ha.yaml")))
        command.extend(("-p", self.project, *args))
        if stdin is None and stdout is None:
            return run(command, env=env, data=data, timeout=timeout)
        result = subprocess.run(command, env=env, stdin=stdin, stdout=stdout or subprocess.DEVNULL,
                                stderr=subprocess.PIPE, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"streamed Compose {args[0]} failed")
        return ""

    def openfga(self, *args):
        return json.loads(self.compose("run", "--rm", "--no-deps", "-T", "openfga-operator",
                                       *args, timeout=18))

    def psql(self, database, sql):
        return self.compose("exec", "-T", "watch-tower-postgres", "psql", "-X", "-At", "-v",
                            "ON_ERROR_STOP=1", "-U", "postgres", "-d", database, data=sql).strip()

    def capabilities(self):
        return json.loads(self.compose("exec", "-T", "watch-tower-api", "curl",
                                       "-fsS", "--max-time", "8", "http://127.0.0.1:17842/readyz"))

    def configure_openfga(self):
        listing = retry(lambda: self.openfga("store", "list"), "OpenFGA store list")
        matches = [store["id"] for store in listing["stores"] if store["name"] == self.spec["customer"]]
        if len(matches) > 1:
            raise RuntimeError("multiple OpenFGA stores have the customer name")
        store = (matches or [None])[0]
        if self.info.get("fga_store_id") and self.info["fga_store_id"] != store:
            raise RuntimeError("the previously configured OpenFGA store is missing")
        if store is None:
            store = self.openfga("store", "create", "--name", self.spec["customer"])["store"]["id"]
        if not FGA_ID.fullmatch(store):
            raise RuntimeError("OpenFGA returned an invalid store ID")
        self.save(fga_store_id=store)
        model_hash = hashlib.sha256(MODEL.read_text(encoding="utf-8").encode()).hexdigest()
        if self.info.get("model_sha256") != model_hash:
            result = self.openfga("model", "write", "--store-id", store, "--file", "/cloud/model.fga")
            model = result["authorization_model_id"]
            if not FGA_ID.fullmatch(model):
                raise RuntimeError("OpenFGA returned an invalid authorization model ID")
            self.save(fga_model_id=model, model_sha256=model_hash)

    def apply(self):
        if self.info.get("phase") in {"restoring", "recovering-erasure", "restored-private"}:
            raise RuntimeError("complete recovery and review restored access before opening the gateway")
        self.prepare()
        desired = hashlib.sha256(json.dumps(self.spec, sort_keys=True).encode()).hexdigest()
        model = hashlib.sha256(MODEL.read_text(encoding="utf-8").encode()).hexdigest()
        if self.info.get("phase") == "ready" and self.info.get("spec_sha256") == desired \
           and self.info.get("model_sha256") == model:
            try:
                if self.capabilities()["status"] == "ready" and self.compose(
                    "ps", "--status", "running", "--quiet", "watch-tower-gateway",
                ).strip():
                    return
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
        self.save(customer=self.spec["customer"], phase="deploying")
        self.compose("config", "--quiet")
        self.compose("stop", "watch-tower-gateway", "watch-tower-api")
        self.compose("up", "-d", "--wait", "--wait-timeout", "60", "watch-tower-postgres", *self.brokers)
        self.compose("run", "--rm", "--no-deps", "-T", "openfga-migrate")
        self.compose("up", "-d", "--no-deps", "openfga")
        self.configure_openfga()
        self.compose("run", "--rm", "--no-deps", "-T", "watch-tower-migrate")
        self.psql("watchtower", """
REVOKE INSERT, UPDATE, DELETE ON watch_tower.schema_migration, watch_tower.schema_change_ledger
    FROM watchtower_runtime;
""")
        self.start()
        self.save(spec_sha256=desired)

    def prepare(self):
        if self.info.get("ha", self.ha) != self.ha:
            raise RuntimeError("changing replication requires a fresh deployment and an explicit migration")
        create_secrets(self.state, self.ha)
        atomic_text(self.state / "compose.env", "")

    def start(self, public=True):
        self.compose("up", "-d", "--wait", "--wait-timeout", "60", "watch-tower-postgres", *self.brokers)
        self.compose("up", "-d", "--no-deps", "openfga")
        self.compose("up", "-d", "--no-deps", "--scale", f"watch-tower-api={2 if self.ha else 1}", "watch-tower-api")
        def ready():
            details = self.capabilities()
            if details["status"] == "ready" and all(details["capabilities"].get(name) is True
               for name in ("read_storage", "read_authorization", "event_ingest", "rule_processing")):
                return details
            return None

        retry(ready, "Super Planet capabilities")
        if public:
            self.compose("up", "-d", "--no-deps", "watch-tower-gateway")
        self.save(phase="ready" if public else self.info.get("phase", "private"), image=self.spec["image"],
                  public_url=self.spec["public_url"], ha=self.ha)


def retry(probe, label, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if result := probe():
                return result
        except (RuntimeError, json.JSONDecodeError, subprocess.TimeoutExpired):
            pass
        time.sleep(1)
    raise RuntimeError(f"{label} did not become ready")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--allow-local-image", action="store_true")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("apply")
    commands.add_parser("status")
    metrics = commands.add_parser("metrics")
    metrics.add_argument("file", type=Path, help="Publish a Prometheus textfile atomically")
    backup = commands.add_parser("backup")
    backup.add_argument("directory", type=Path)
    backup.add_argument("--vault", help="S3 vault URI for an off-host copy")
    backup.add_argument("--kms-key", help="KMS key ARN for the S3 backup vault")
    restore = commands.add_parser("restore")
    restore.add_argument("directory", type=Path)
    restore.add_argument("--erasure-manifest", type=Path, required=True)
    publish = commands.add_parser("publish-restored")
    publish.add_argument("--actor", required=True)
    publish.add_argument("--erasure-manifest", type=Path, required=True)
    provision = commands.add_parser("operator")
    provision.add_argument("operation", choices=("provision-person", "grant-role", "revoke-role",
                           "revoke-consent", "revoke-identity", "erase-record", "erase-subject"))
    args = parser.parse_args()
    spec = read_spec(args.spec, args.allow_local_image)
    args.state_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    state = args.state_root.resolve() / spec["deployment"]
    state.mkdir(mode=0o700, exist_ok=True)
    with lock(state / "deployment.lock"):
        customer = Customer(state, spec)
        if args.command == "apply":
            customer.apply()
        elif args.command == "metrics":
            import monitoring
            monitoring.collect(customer, args.file)
            return
        elif args.command in {"backup", "restore", "publish-restored"}:
            import recovery
            if args.command == "backup":
                if bool(args.vault) != bool(args.kms_key):
                    raise ValueError("--vault and --kms-key must be supplied together")
                if args.vault:
                    customer.save(offsite_backup_expected=True)
                recovery.backup(customer, args.directory)
                if args.vault:
                    recovery.upload(customer, args.directory, args.vault, args.kms_key)
            elif args.command == "restore":
                recovery.restore(customer, args.directory, args.erasure_manifest)
            else:
                recovery.publish(customer, args.erasure_manifest, args.actor)
        elif args.command == "operator":
            result = customer.compose("exec", "-T", "watch-tower-api", "watch-tower-api",
                                      args.operation, data=sys.stdin.read())
            print(result, end="")
            return
        print(json.dumps(customer.info, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        sys.exit(str(error))
