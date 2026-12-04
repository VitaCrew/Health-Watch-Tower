"""Run a Directus-only fixture for a native event Flow and its write boundary."""
from contextlib import ExitStack
import json
from pathlib import Path
from secrets import token_hex

from run import DIRECTUS, DIRECTUS_EMAIL, POSTGRES, directus_call, docker, request, require, start, wait_for

ROOT = Path(__file__).resolve().parent


def run():
    name = "st-directus-flow-" + token_hex(4)
    database = name + "-pg"
    password, admin_password = token_hex(24), token_hex(24)
    with ExitStack() as stack:
        docker("network", "create", name)
        stack.callback(docker, "network", "rm", name, check=False)
        start(stack, database, name, POSTGRES, {"POSTGRES_PASSWORD": password})
        wait_for(
            lambda: "accepting connections" in docker("exec", database, "pg_isready", "-h", "127.0.0.1", "-U", "postgres", check=False),
            "Disposable PostgreSQL",
        )
        docker("exec", "-i", database, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", stdin="""
            CREATE TABLE probe_records (id text PRIMARY KEY, amount integer NOT NULL);
            CREATE TABLE probe_goals (id text PRIMARY KEY, actual integer NOT NULL);
            INSERT INTO probe_records VALUES ('first', 20), ('second', 5);
            INSERT INTO probe_goals VALUES ('weekly', 25);
        """)
        base = start(stack, name + "-api", name, DIRECTUS, {
            "ADMIN_EMAIL": DIRECTUS_EMAIL, "ADMIN_PASSWORD": admin_password, "SECRET": token_hex(32),
            "DB_CLIENT": "pg", "DB_HOST": database, "DB_PORT": "5432", "DB_DATABASE": "postgres",
            "DB_USER": "postgres", "DB_PASSWORD": password, "LOG_LEVEL": "warn", "TELEMETRY": "false",
        }, 8055)
        wait_for(lambda: request(base, "/server/ping")[0] == 200, "Directus")
        status, auth, _ = request(base, "/auth/login", "POST", {"email": DIRECTUS_EMAIL, "password": admin_password})
        require(status == 200, f"Directus login returned {status}")
        admin = auth["data"]["access_token"]

        def call(path, method="GET", payload=None):
            return directus_call(base, admin, path, method, payload)

        flow = call("/flows", "POST", {
            "name": "Recalculate sample goal", "status": "active", "trigger": "event", "accountability": "all",
            "options": {"type": "action", "scope": ["items.update"], "collections": ["probe_records"]},
        })
        update = call("/operations", "POST", {
            "name": "Update goal", "key": "update_goal", "type": "item-update", "flow": flow["id"],
            "position_x": 31, "position_y": 1,
            "options": {"collection": "probe_goals", "key": ["weekly"],
                        "payload": {"actual": "{{sum_records[0].sum.amount}}"}, "permissions": "$trigger"},
        })
        aggregate = call("/operations", "POST", {
            "name": "Sum records", "key": "sum_records", "type": "item-read", "flow": flow["id"],
            "position_x": 16, "position_y": 1, "resolve": update["id"],
            "options": {"collection": "probe_records", "query": {"aggregate": {"sum": ["amount"]}},
                        "permissions": "$trigger"},
        })
        call(f"/flows/{flow['id']}", "PATCH", {"operation": aggregate["id"]})
        before = call("/items/probe_goals/weekly")["actual"]
        call("/items/probe_records/first", "PATCH", {"amount": 45})
        wait_for(lambda: call("/items/probe_goals/weekly")["actual"] == 50, "native Flow aggregate update")
        after = call("/items/probe_goals/weekly")["actual"]
        revision_count = len(call("/revisions?filter[collection][_eq]=probe_records"))
        require(revision_count > 0, "No Directus revision for REST edit")
        docker("exec", database, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-c",
               "UPDATE probe_records SET amount=60 WHERE id='first'")
        direct_sql_record = call("/items/probe_records/first")["amount"]
        direct_sql_aggregate = call("/items/probe_goals/weekly")["actual"]
        direct_sql_revision_count = len(call("/revisions?filter[collection][_eq]=probe_records"))
        require(
            (before, after, direct_sql_record, direct_sql_aggregate, direct_sql_revision_count) == (25, 50, 60, 50, revision_count),
            "Observed values differ from the configured Flow boundary",
        )
        facts = {
            "directus_image": DIRECTUS,
            "configuration": "Directus Core, one nonblocking items.update Flow, native aggregate read and item update operations",
            "admin_rest_edit": {"record_amount": 45, "second_record_amount": 5, "total_before": before, "total_after": after,
                                "directus_revision_count": revision_count},
            "direct_sql_edit": {"record_amount": direct_sql_record, "stored_total": direct_sql_aggregate,
                                "directus_revision_count": direct_sql_revision_count},
        }
    (ROOT / "directus-native-flow-results.json").write_text(json.dumps(facts, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(facts, indent=2))


if __name__ == "__main__":
    run()
