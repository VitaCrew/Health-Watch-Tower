
"""Persist normalized provider changes on a device and drain a managed record source."""
import argparse
import hashlib
import json
import os
import sqlite3
import sys
import urllib.parse
import urllib.request


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


class Outbox:
    def __init__(self, path, scope):
        self.db = sqlite3.connect(path, timeout=20)
        self.scope = scope
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS checkpoint(
                scope TEXT PRIMARY KEY, cursor TEXT, pending TEXT, page_hash TEXT);
            CREATE TABLE IF NOT EXISTS change_queue(
                scope TEXT NOT NULL, position INTEGER NOT NULL, change TEXT NOT NULL,
                PRIMARY KEY(scope, position));
            CREATE TABLE IF NOT EXISTS record_binding(
                scope TEXT NOT NULL, upstream_id TEXT NOT NULL, body TEXT NOT NULL,
                PRIMARY KEY(scope, upstream_id));
        """)

    def stage(self, page):
        changes = page["changes"]
        if not isinstance(changes, list) or len(changes) > 500:
            raise ValueError("page must contain at most 500 changes")
        signature = digest(page)
        next_cursor = encode(page["next_cursor"])
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:
            row = self.db.execute(
                "SELECT cursor,pending,page_hash FROM checkpoint WHERE scope=?", (self.scope,)
            ).fetchone()
            current, pending, previous = row or (None, None, None)
            if pending is not None:
                if signature == previous:
                    return
                raise ValueError("previous page is still pending")
            if signature == previous:
                return
            if current is not None and current != encode(page["previous_cursor"]):
                raise ValueError("provider checkpoint changed")
            if row is None and page["previous_cursor"] is not None:
                raise ValueError("first page must start from the empty checkpoint")
            ids = set()
            for position, change in enumerate(changes):
                change_id = change["change_id"]
                if not isinstance(change_id, str) or not change_id or change_id in ids:
                    raise ValueError("change IDs must be nonempty and unique within a page")
                ids.add(change_id)
                if change["operation"] not in {"create_record", "update_record", "delete_record"}:
                    raise ValueError("unknown change operation")
                if not isinstance(change["upstream_id"], str) or not change["upstream_id"]:
                    raise ValueError("a stable upstream record ID is required")
                self.db.execute("INSERT INTO change_queue VALUES(?,?,?)",
                                (self.scope, position, encode(change)))
            self.db.execute("INSERT INTO checkpoint VALUES(?,?,?,?) ON CONFLICT(scope) DO UPDATE "
                            "SET cursor=excluded.cursor,pending=excluded.pending,page_hash=excluded.page_hash",
                            (self.scope, current if changes else next_cursor,
                             next_cursor if changes else None, signature))

    def deliver_one(self, domain, source, send):
        self.db.execute("BEGIN IMMEDIATE")
        with self.db:
            row = self.db.execute("SELECT position,change FROM change_queue WHERE scope=? ORDER BY position LIMIT 1",
                                  (self.scope,)).fetchone()
            if row is None:
                return False
            position, raw = row
            change = json.loads(raw)
            upstream = change["upstream_id"]
            operation = change["operation"]
            args = dict(change["record"])
            args.update(domain_id=domain, operation=operation,
                        source_change_id=digest([self.scope, change["change_id"]]))
            if "upstream_position" in change:
                upstream_position = change["upstream_position"]
                if type(upstream_position) is not int or not 0 <= upstream_position <= (2**63 - 1):
                    raise ValueError("invalid upstream position")
                args["source_order"] = {"upstream_id": upstream, "position": upstream_position}
            if operation == "create_record":
                args["request_key"] = "device-" + digest([self.scope, upstream])
                args["source_identity"] = {"source_id": source, "source_record_id": upstream}
            else:
                bound = self.db.execute("SELECT body FROM record_binding WHERE scope=? AND upstream_id=?",
                                        (self.scope, upstream)).fetchone()
                if bound is None:
                    if operation != "delete_record" or "source_order" not in args:
                        raise ValueError("update or unpositioned tombstone needs a verified upstream binding")
                else:
                    binding = json.loads(bound[0])
                    if args["record_type"] != binding["type"]:
                        raise ValueError("an upstream record cannot change its data type")
                    args.update(id=binding["id"], expected_revision=binding["revision"])
            result = send(args)
            terminal = result.get("status") in {"ignored_stale", "source_deletion_recorded"} or (
                result.get("status") == "replayed_position" and result.get("removed") and result.get("id") is None)
            if not terminal:
                if not isinstance(result.get("id"), str) or not isinstance(result.get("revision"), int):
                    raise ValueError("server did not return a record receipt")
                binding = {"id": result["id"], "revision": result["revision"], "type": args["record_type"]}
                self.db.execute("INSERT INTO record_binding VALUES(?,?,?) ON CONFLICT(scope,upstream_id) "
                                "DO UPDATE SET body=excluded.body", (self.scope, upstream, encode(binding)))
            self.db.execute("DELETE FROM change_queue WHERE scope=? AND position=?", (self.scope, position))
            self.db.execute("UPDATE checkpoint SET cursor=pending,pending=NULL WHERE scope=? "
                            "AND NOT EXISTS(SELECT 1 FROM change_queue WHERE scope=?)", (self.scope, self.scope))
            return True

    def status(self):
        row = self.db.execute("SELECT cursor,pending FROM checkpoint WHERE scope=?", (self.scope,)).fetchone()
        return {"cursor": json.loads(row[0]) if row and row[0] is not None else None,
                "pending_page": bool(row and row[1] is not None),
                "pending_changes": self.db.execute(
                    "SELECT count(*) FROM change_queue WHERE scope=?", (self.scope,)).fetchone()[0]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["stage", "drain", "status"])
    parser.add_argument("--db", required=True)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--domain", required=True)
    parser.add_argument("--source", required=True)
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    parsed = urllib.parse.urlsplit(base)
    loopback = parsed.hostname in {"127.0.0.1", "localhost", "::1"}
    if (not parsed.hostname or parsed.username is not None or parsed.query or parsed.fragment
            or not (parsed.scheme == "https" or parsed.scheme == "http" and loopback)):
        parser.error("use HTTPS except on loopback")
    outbox = Outbox(args.db, digest([base, args.domain, args.source]))
    if args.operation == "stage":
        outbox.stage(json.load(sys.stdin))
    if args.operation == "drain":
        token = os.environ["WATCH_TOWER_SOURCE_TOKEN"]

        class DirectOnly(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        opener = urllib.request.build_opener(DirectOnly)

        def send(body):
            request = urllib.request.Request(base + "/ingest/v1/connections/records/write",
                                             encode(body).encode(), {"Content-Type": "application/json",
                                                                    "Authorization": "Bearer " + token})
            with opener.open(request, timeout=15) as response:
                return json.load(response)

        while outbox.deliver_one(args.domain, args.source, send):
            pass
    print(encode(outbox.status()))


if __name__ == "__main__":
    main()
