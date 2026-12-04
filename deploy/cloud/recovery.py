"""Cold customer snapshots and private recovery into a fresh deployment."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import PurePosixPath
import subprocess
import tarfile

from customer import atomic_json, run


FORMAT = "super-tower-cloud-backup-v1"
ERASURE_FORMAT = "health-watch-tower-erasure-manifest-v2"


class ErasurePending(RuntimeError):
    """Recovered records still require an operator or workflow acknowledgement."""


def volumes(customer):
    return ("jetstream", "jetstream-b", "jetstream-c", "files") if customer.ha else ("jetstream", "files")


def artifacts(customer):
    return ("watchtower.dump", "openfga.dump", *(f"{volume}.tar" for volume in volumes(customer)), "erasure.json")


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def backup(customer, directory):
    if customer.info.get("phase") != "ready":
        raise RuntimeError("the customer deployment is not ready")
    directory = directory.expanduser().resolve()
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)

    # Capture one recoverable point. The public gateway and API writer are
    # stopped before the database dump and broker snapshot.
    try:
        customer.compose("stop", "watch-tower-gateway", "watch-tower-api", *customer.brokers)
        for db in ("watchtower", "openfga"):
            with (directory / f"{db}.dump").open("xb") as output:
                customer.compose("exec", "-T", "watch-tower-postgres", "pg_dump", "-Fc",
                                 "-U", "postgres", db, stdout=output, timeout=3600)
        for volume in volumes(customer):
            with (directory / f"{volume}.tar").open("xb") as output:
                customer.compose("run", "--rm", "--no-deps", "-T", "backup-operator",
                                 "-c", f"tar -C /snapshot/{volume} -cf - .",
                                 stdout=output, timeout=3600)
        erasure = customer.compose("run", "--rm", "--no-deps", "-T", "watch-tower-api",
                                   "export-erasure-manifest", data="{}")
        atomic_json(directory / "erasure.json", json.loads(erasure))
        atomic_json(directory / "backup.json", {
            "format": FORMAT,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "customer": customer.spec["customer"],
            "image": customer.spec["image"],
            "files": customer.spec["files"],
            "fga_store_id": customer.info["fga_store_id"],
            "fga_model_id": customer.info["fga_model_id"],
            "model_sha256": customer.info["model_sha256"],
            "ha": customer.ha,
            "sha256": {name: sha256(directory / name) for name in artifacts(customer)},
        })
        customer.save(last_backup_at=datetime.now(timezone.utc).isoformat())
    finally:
        customer.start()


def checked_backup(directory, customer):
    manifest = json.loads((directory / "backup.json").read_text(encoding="utf-8"))
    if (manifest.get("format") != FORMAT or manifest.get("customer") != customer.spec["customer"]
            or manifest.get("image") != customer.spec["image"]
            or manifest.get("files") != customer.spec["files"]
            or manifest.get("ha", False) != customer.ha
            or manifest.get("sha256", {}).keys() != set(artifacts(customer))):
        raise ValueError("backup format, customer, image or attachment configuration does not match")
    for name, expected in manifest["sha256"].items():
        path = directory / name
        if path.is_symlink() or not path.is_file() or sha256(path) != expected:
            raise ValueError(f"backup checksum failed for {name}")
    for volume in volumes(customer):
        name = f"{volume}.tar"
        with tarfile.open(directory / name, mode="r|") as archive:
            for entry in archive:
                path = PurePosixPath(entry.name)
                if path.is_absolute() or ".." in path.parts or not (entry.isfile() or entry.isdir()):
                    raise ValueError(f"{name} contains an unsupported archive entry")
    return manifest


def upload(customer, directory, vault, key):
    if not vault.startswith("s3://") or not key.startswith("arn:"):
        raise ValueError("use an S3 URI and a KMS key ARN")
    directory = directory.expanduser().resolve(strict=True)
    checked_backup(directory, customer)
    prefix = f'{vault.rstrip("/")}/checkpoints/{directory.name}'
    # Publish the manifest last to mark the checkpoint as complete.
    for name in (*artifacts(customer), "backup.json"):
        run(["aws", "s3", "cp", str(directory / name), f"{prefix}/{name}", "--sse", "aws:kms",
             "--sse-kms-key-id", key, "--only-show-errors"], timeout=3600)
    customer.save(last_offsite_backup_at=datetime.now(timezone.utc).isoformat())


def merge_erasure(*manifests):
    combined = {"format": ERASURE_FORMAT, "subject_hashes": [], "record_hashes": []}
    for manifest in manifests:
        if manifest.get("format") != ERASURE_FORMAT:
            raise ValueError("an erasure manifest uses an unsupported format")
        for key in ("subject_hashes", "record_hashes"):
            values = manifest.get(key, [])
            if not isinstance(values, list) or any(
                not isinstance(value, str) or len(value) != 64
                or any(char not in "0123456789abcdef" for char in value)
                for value in values
            ):
                raise ValueError(f"invalid {key} in the erasure manifest")
            combined[key] = sorted(set(combined[key]).union(values))
    return combined


def restore(customer, directory, erasure_manifest):
    directory = directory.expanduser().resolve(strict=True)
    manifest = checked_backup(directory, customer)
    erasure = merge_erasure(
        json.loads((directory / "erasure.json").read_text(encoding="utf-8")),
        json.loads(erasure_manifest.read_text(encoding="utf-8")),
    )
    checkpoint = sha256(directory / "backup.json")
    if customer.info.get("phase") == "recovering-erasure":
        if customer.info.get("restore_checkpoint") != checkpoint:
            raise RuntimeError("resume recovery with the same verified checkpoint")
    else:
        restore_storage(customer, directory, manifest)
        customer.save(phase="recovering-erasure", restore_checkpoint=checkpoint)
    customer.compose("run", "--rm", "--no-deps", "-T", "openfga-migrate")
    customer.compose("up", "-d", "--no-deps", "openfga")
    customer.configure_openfga()
    try:
        reapply(customer, erasure, "operator:cloud-recovery")
    except ErasurePending:
        customer.start(public=False)
        customer.save(phase="recovering-erasure")
        raise
    customer.start(public=False)
    customer.save(phase="restored-private", backup_created_at=manifest["created_at"])


def restore_storage(customer, directory, manifest):
    if customer.info:
        raise RuntimeError("restore must target a fresh customer deployment")
    customer.prepare()
    if customer.compose("ps", "--all", "--quiet").strip():
        raise RuntimeError("restore target already has containers")
    for volume in ("database", *volumes(customer)):
        inspect = subprocess.run(["docker", "volume", "inspect", f"{customer.project}_{volume}"],
                                 capture_output=True, timeout=15)
        if inspect.returncode == 0:
            raise RuntimeError("restore target already has a data volume")
        if b"no such volume" not in inspect.stderr.lower():
            raise RuntimeError("could not verify that the restore target is empty")

    customer.save(customer=customer.spec["customer"], phase="restoring",
                  **{key: manifest[key] for key in ("fga_store_id", "fga_model_id", "model_sha256")})
    customer.compose("up", "-d", "--wait", "--wait-timeout", "60", "watch-tower-postgres")
    customer.psql("watchtower", "SELECT timescaledb_pre_restore();")
    for db in ("watchtower", "openfga"):
        with (directory / f"{db}.dump").open("rb") as source:
            customer.compose("exec", "-T", "watch-tower-postgres", "pg_restore", "-U", "postgres",
                             "-d", db, "--exit-on-error", stdin=source, timeout=3600)
    customer.psql("watchtower", "SELECT timescaledb_post_restore();")
    for volume in volumes(customer):
        with (directory / f"{volume}.tar").open("rb") as source:
            customer.compose("run", "--rm", "--no-deps", "-T", "backup-operator",
                             "-c", f"tar -C /snapshot/{volume} -xpf -", stdin=source, timeout=3600)


def reapply(customer, erasure, actor):
    request = json.dumps(dict(erasure, actor_identity=actor,
                              confirmation="REAPPLY ERASURE MANIFEST"))
    command = ("run", "--rm", "--no-deps", "-T", "watch-tower-api")
    customer.compose(*command, "reapply-erasure-manifest", data=request)
    if customer.spec["files"]:
        pending = json.loads(customer.compose(*command, "cleanup-record-files", data="{}"))
        while pending["pending_files"]:
            previous = pending["pending_files"]
            pending = json.loads(customer.compose(*command, "cleanup-record-files", data="{}"))
            if pending["pending_files"] >= previous:
                raise RuntimeError("record file cleanup made no progress")
        customer.compose(*command, "verify-record-files", data="{}")
    report = json.loads(customer.compose(*command, "reapply-erasure-manifest", data=request))
    if any(not item["erased"] for item in report["results"]):
        raise ErasurePending("privacy erasure still requires operator action on the private restored deployment")


def publish(customer, erasure_manifest, actor):
    if customer.info.get("phase") != "restored-private" or not actor.strip():
        raise RuntimeError("publication requires a restored-private deployment and the access reviewer")
    erasure = merge_erasure(json.loads(erasure_manifest.read_text(encoding="utf-8")))
    reapply(customer, erasure, actor)
    customer.start()
    customer.save(restored_access_reviewed_by=actor, restored_access_reviewed_at=datetime.now(timezone.utc).isoformat())
