"""Build the host bootstrap bundle consumed by deploy/cloud/aws."""

import argparse
import gzip
import hashlib
from pathlib import Path
import tarfile


ROOT = Path(__file__).resolve().parents[2]
FILES = (
    "deploy/cloud/compose.yaml",
    "deploy/cloud/compose.ha.yaml",
    "deploy/cloud/compose.external-ha.yaml",
    "deploy/cloud/customer.py",
    "deploy/cloud/recovery.py",
    "deploy/cloud/monitoring.py",
    "deploy/cloud/controller.py",
    "deploy/cloud/alerts.yaml",
    "deploy/cloud/gateway.conf.template",
    "deploy/cloud/start-postgres.sh",
    "deploy/cloud/init-databases.sh",
    "deploy/cloud/pg_hba.conf",
    "services/watch-tower-api/openfga/model.fga",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with args.output.open("xb") as output:
        with gzip.GzipFile(filename="", mode="wb", fileobj=output, mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode="w|") as archive:
                for name in FILES:
                    path = ROOT / name
                    with path.open("rb") as handle:
                        header = tarfile.TarInfo(name)
                        header.size = path.stat().st_size
                        header.mode = 0o755 if path.suffix == ".sh" else 0o644
                        archive.addfile(header, handle)
    with args.output.open("rb") as output:
        print(hashlib.file_digest(output, "sha256").hexdigest())


if __name__ == "__main__":
    main()
