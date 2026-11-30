"""Durable retry queue for normalized collector events."""

import json
import sqlite3
import time
from contextlib import closing, contextmanager

from send import DeliveryError, RetryLater


@contextmanager
def exclusive_writer(path):
    with closing(sqlite3.connect(path, timeout=3)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        yield


class Outbox:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS event (
                event_key TEXT PRIMARY KEY, body TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0)""")
            db.execute("CREATE TABLE IF NOT EXISTS binding (name TEXT PRIMARY KEY, value TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS delivered (event_key TEXT PRIMARY KEY)")
            db.execute("""CREATE TABLE IF NOT EXISTS document_state (
                upstream_id TEXT PRIMARY KEY, observed TEXT NOT NULL, retired INTEGER NOT NULL)""")

    def connect(self):
        return sqlite3.connect(self.path, timeout=3)

    def writer_lock(self):
        # Serialize remote writes without blocking webhook admission in the outbox.
        return exclusive_writer(str(self.path) + ".writer")

    def bind(self, name, value):
        encoded = json.dumps(value, separators=(",", ":"))
        with closing(self.connect()) as db, db:
            db.execute("INSERT OR IGNORE INTO binding(name,value) VALUES (?,?)",(name, encoded))
            stored = db.execute("SELECT value FROM binding WHERE name=?", (name,)).fetchone()
            if stored[0] != encoded:
                raise DeliveryError("outbox belongs to a different account or intake source")

    def enqueue(self, event):
        body = json.dumps(event, separators=(",", ":"), sort_keys=True)
        with closing(self.connect()) as db, db:
            key = event["event_key"]
            db.execute("""INSERT OR IGNORE INTO event(event_key,body)
                          SELECT ?,? WHERE NOT EXISTS (SELECT 1 FROM delivered WHERE event_key=?)""",
                       (key, body, key))

    def document_state(self, upstream_id):
        with closing(self.connect()) as db:
            return db.execute("SELECT observed,retired FROM document_state WHERE upstream_id=?",
                              (upstream_id,)).fetchone()

    def save_document_state(self, upstream_id, observed, retired):
        with closing(self.connect()) as db, db:
            db.execute("""INSERT INTO document_state(upstream_id,observed,retired) VALUES (?,?,?)
                          ON CONFLICT(upstream_id) DO UPDATE SET observed=excluded.observed,retired=excluded.retired
                          WHERE NOT document_state.retired AND document_state.observed<=excluded.observed""",
                       (upstream_id, observed, int(retired)))

    def deliver(self, intake, *, documents=None, check_scope=None, publish_event=True,
                remember_delivery=True, now=None):
        clock = time.time if now is None else lambda: now
        with closing(self.connect()) as db:
            row = db.execute("SELECT event_key,body,attempts FROM event WHERE due<=? ORDER BY due,event_key LIMIT 1",
                             (clock(),)).fetchone()
        if row is None:
            return False
        key, body, attempts = row
        try:
            event = json.loads(body)
            if documents is not None:
                if check_scope is not None and intake.source_scope() != check_scope:
                    raise DeliveryError("the record writer's intake source scope changed")
                documents.apply(event, self)
            if publish_event:
                intake.send("event", event)
        except DeliveryError as error:
            delay = min(2 ** min(attempts, 9), 300)
            if isinstance(error, RetryLater):
                delay = max(delay, error.retry_after)
            with closing(self.connect()) as db, db:
                db.execute("UPDATE event SET attempts=attempts+1,due=? WHERE event_key=?",
                           (clock() + delay, key))
        else:
            with closing(self.connect()) as db, db:
                if remember_delivery:
                    db.execute("INSERT OR IGNORE INTO delivered(event_key) VALUES (?)", (key,))
                db.execute("DELETE FROM event WHERE event_key=?", (key,))
        return True


