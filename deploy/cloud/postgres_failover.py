"""A disposable PostgreSQL streaming failover rehearsal on Docker."""

import contextlib
import secrets
import subprocess

from customer import ROOT, atomic_text, retry, run


def postgres_sql(standby, query):
    return run(["docker", "exec", "--user", "postgres", standby,
                "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "/tmp", "-U", "postgres",
                "-d", "watchtower", "-c", query], timeout=15).strip()


@contextlib.contextmanager
def promote(customer):
    standby = f"{customer.project}-standby"
    network = f"{customer.project}_default"
    password = secrets.token_hex(32)
    customer.psql("postgres",
                  f"CREATE ROLE watchtower_replica WITH REPLICATION LOGIN PASSWORD '{password}';")
    author = customer.state / "secrets"
    password_file = author / "replication-password"
    atomic_text(password_file, password + "\n", 0o444)
    command = """
set -eu
umask 077
cp /fixture/db-server.key /tmp/server.key
chmod 0600 /tmp/server.key
export PGPASSWORD="$(cat /fixture/replication-password)"
pg_basebackup -w -P -D /tmp/standby -R -X stream --checkpoint=fast \
  -d 'host=watch-tower-postgres user=watchtower_replica sslmode=verify-full sslrootcert=/fixture/db-ca.crt'
unset PGPASSWORD
exec postgres -D /tmp/standby -c ssl=on -c ssl_cert_file=/fixture/db-server.crt \
  -c ssl_key_file=/tmp/server.key -c hba_file=/fixture/pg_hba.conf -c unix_socket_directories=/tmp
"""
    mounts = [f"type=bind,source={author / name},target=/fixture/{name},readonly"
              for name in ("db-server.key", "db-server.crt", "db-ca.crt", "replication-password")]
    mounts.append(f"type=bind,source={ROOT / 'pg_hba.conf'},target=/fixture/pg_hba.conf,readonly")
    docker = ["docker", "run", "-d", "--name", standby, "--network", network, "--user", "postgres"]
    for mount in mounts:
        docker.extend(("--mount", mount))
    try:
        run([*docker, "--entrypoint", "sh", "timescale/timescaledb:2.31.2-pg17-oss", "-ec", command])
        retry(lambda: postgres_sql(standby, """SELECT pg_is_in_recovery()
            AND EXISTS (SELECT 1 FROM watch_tower.ingest_event_key
                        WHERE event_key='first-reading' AND persisted);""") == "t",
              "streaming standby to catch up", seconds=75)
        primary = customer.compose("ps", "--quiet", "watch-tower-postgres").strip()
        if not primary:
            raise RuntimeError("could not identify the rehearsal primary")
        # Fence the primary before advertising the promoted server.
        customer.compose("stop", "watch-tower-postgres")
        run(["docker", "network", "disconnect", "--force", network, primary])
        run(["docker", "exec", "--user", "postgres", standby,
             "pg_ctl", "-D", "/tmp/standby", "-w", "promote"], timeout=30)
        run(["docker", "network", "disconnect", network, standby])
        run(["docker", "network", "connect", "--alias", "watch-tower-postgres", network, standby])
        if postgres_sql(standby, "SELECT pg_is_in_recovery();") != "f":
            raise RuntimeError("PostgreSQL standby was not promoted")
        retry(lambda: customer.capabilities()["status"] == "ready",
              "Super Planet and OpenFGA to reconnect after PostgreSQL promotion", seconds=75)
        yield standby
    except Exception:
        logs = subprocess.run(["docker", "logs", "--tail", "14", standby], capture_output=True,
                              text=True, encoding="utf-8", errors="replace", timeout=10)
        print((logs.stdout + logs.stderr).replace(password, "[redacted]"), flush=True)
        raise
    finally:
        subprocess.run(["docker", "rm", "-f", "-v", standby], capture_output=True, timeout=25)
