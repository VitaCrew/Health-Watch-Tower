"""Rehearse a previous runtime, current schema migration and runtime rollback."""

import argparse
from contextlib import ExitStack
import json
import secrets
import subprocess
from urllib.error import URLError
from urllib.request import urlopen

from customer import retry, run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-image", required=True)
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    project = "wt-upgrade-" + secrets.token_hex(5)
    db = f"{project}-db"
    password = secrets.token_hex(24)
    environment = [
        "-e", f"WATCH_TOWER_DATABASE_URL=postgres://postgres:{password}@{db}:5432/postgres",
        "-e", "WATCH_TOWER_BIND_ADDRESS=0.0.0.0:17842",
        "-e", "WATCH_TOWER_ALLOW_PRIVATE_SERVICE_BEARERS=1",
        "-e", f"WATCH_TOWER_SERVICE_READ_TOKEN={secrets.token_hex(32)}",
        "-e", f"WATCH_TOWER_SERVICE_CONTROL_TOKEN={secrets.token_hex(32)}",
    ]

    def docker(*args):
        return run(["docker", *args], timeout=90).strip()

    def cleanup(*args):
        subprocess.run(["docker", *args], capture_output=True, timeout=30)

    def sql(query):
        return docker("exec", db, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres",
                      "-d", "postgres", "-c", query)

    def start(stack, image, name, external):
        stack.callback(cleanup, "rm", "-f", "-v", name)
        extra = ["-e", "WATCH_TOWER_DATABASE_MIGRATIONS=external"] if external else []
        docker("run", "-d", "--name", name, "--network", project, "-p", "127.0.0.1::17842",
               *environment, *extra, image)
        port = docker("port", name, "17842/tcp").rsplit(":", 1)[1]

        def healthy():
            try:
                with urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as response:
                    return json.load(response)["status"] == "ok"
            except (OSError, URLError):
                return False

        retry(healthy, f"{name} API")

    with ExitStack() as stack:
        stack.callback(cleanup, "network", "rm", project)
        docker("network", "create", project)
        stack.callback(cleanup, "rm", "-f", "-v", db)
        docker("run", "-d", "--name", db, "--network", project, "-e", f"POSTGRES_PASSWORD={password}",
               "timescale/timescaledb:2.31.2-pg17-oss")
        retry(lambda: "accepting connections" in docker("exec", db, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"),
              "upgrade fixture database")
        previous = f"{project}-previous"
        current = f"{project}-current"
        start(stack, args.previous_image, previous, external=False)
        sql("INSERT INTO watch_tower.subject(id,timezone) VALUES ('upgrade-fixture','UTC');")
        docker("stop", previous)
        docker("run", "--rm", "--network", project, *environment, args.image, "migrate-database")
        start(stack, args.image, current, external=True)
        assert sql("SELECT timezone FROM watch_tower.subject WHERE id='upgrade-fixture';") == "UTC"
        docker("stop", current)
        docker("start", previous)
        retry(lambda: "status" in docker("exec", previous, "curl", "-fsS", "http://127.0.0.1:17842/healthz"),
              "previous runtime on the upgraded schema")
        assert sql("SELECT timezone FROM watch_tower.subject WHERE id='upgrade-fixture';") == "UTC"
        print("Previous installation, explicit migration, runtime upgrade and previous runtime restart passed.")


if __name__ == "__main__":
    main()
