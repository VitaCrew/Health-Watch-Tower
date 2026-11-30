"""Receive Strava notifications in the external activity collector."""

import datetime
import functools
import hmac
import json
import os
import sqlite3
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from mcp_records import source_records
from outbox import Outbox
from send import DeliveryError, Intake, RetryLater
from strava import (AUTHORIZATION, ActivityRecords, ActivityUnavailable, collector_athlete,
                    digest, provider_for_source, timestamp)
from webhook import QueuedWebhook


def webhook_event(body, headers, *, athlete, subscription, linked_at, kind, version,
                  relay_secret=None, now=time.time):
    if relay_secret is not None:
        values = headers.get_all("X-Strava-Signature", [])
        if len(values) != 1:
            raise DeliveryError("missing Strava relay signature")
        signature = values[0].split(",")
        if len(signature) != 2 or not signature[0].startswith("t=") or not signature[1].startswith("v1="):
            raise DeliveryError("invalid Strava relay signature")
        stamp, supplied = signature[0][2:], signature[1][3:]
        if (not stamp.isascii() or not stamp.isdigit() or not 0 < len(stamp) <= 12
                or abs(now() - int(stamp)) > 300 or len(supplied) != 64 or not supplied.isascii()):
            raise DeliveryError("invalid or expired Strava relay signature")
        expected = hmac.digest(relay_secret, stamp.encode() + b"." + body, "sha256").hex()
        if not hmac.compare_digest(supplied, expected):
            raise DeliveryError("invalid Strava relay signature")
    try:
        event = json.loads(body)
        owner, identifier, stamp = (event[name] for name in ("owner_id", "object_id", "event_time"))
        submitted_subscription = event["subscription_id"]
        if (subscription is None or type(submitted_subscription) is not int
                or submitted_subscription != subscription or type(owner) is not int
                or owner != athlete or type(identifier) is not int or not 0 < identifier < 2**63
                or type(stamp) is not int or stamp <= linked_at or not -300 <= now() - stamp <= 86400):
            raise ValueError()
        category, action = event["object_type"], event["aspect_type"]
        updates = event.get("updates")
        if category == "activity" and action in ("create", "update", "delete"):
            resource = str(identifier)
        elif (category == "athlete" and action == "update" and identifier == owner
              and isinstance(updates, dict)
              and (updates.get("authorized") == "false" or updates.get("authorized") is False)):
            category, action, resource = "authorization", "revoke", "connection"
        else:
            raise ValueError()
        changes = {key: value for key, value in updates.items()
                   if key in ("title", "type", "private") and isinstance(value, (str, bool))
                   } if category == "activity" and isinstance(updates, dict) else {}
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise DeliveryError("invalid Strava notification or account") from None
    observed = datetime.datetime.fromtimestamp(stamp, datetime.timezone.utc).isoformat()
    return {"kind": kind, "schema_version": version, "occurred_at": observed,
            "event_key": "strava:" + digest([subscription, category, action, resource, stamp, changes]),
            "payload": {"provider": "strava", "resource_type": category, "operation": action,
                        "resource_id": resource}}


class Handler(QueuedWebhook):
    queued_status = 200

    def __init__(self, *args, verify_token, **kwargs):
        self.verify_token = verify_token
        super().__init__(*args, **kwargs)

    def do_GET(self):
        try:
            url = urlsplit(self.path)
            if not hmac.compare_digest(url.path.encode(), self.callback_path.encode()):
                self.reply(404)
                return
            query = parse_qs(url.query, max_num_fields=3)
            secret = query.get("hub.verify_token", [""])
            challenge = query.get("hub.challenge", [])
            if (query.get("hub.mode") != ["subscribe"] or len(secret) != 1
                    or not hmac.compare_digest(secret[0].encode(), self.verify_token.encode())
                    or len(challenge) != 1 or not 0 < len(challenge[0]) <= 512):
                raise ValueError()
        except ValueError:
            self.reply(403)
        else:
            self.reply(200, {"hub.challenge": challenge[0]})


class Documents:
    def __init__(self, records, provider, *, clock=time.time):
        self.records, self.provider, self.clock = records, provider, clock

    def apply(self, event, outbox):
        change = event["payload"]
        observed = event["occurred_at"]
        with outbox.writer_lock():
            if change["operation"] == "revoke":
                outbox.save_document_state(AUTHORIZATION, observed, True)
                return
            if outbox.document_state(AUTHORIZATION):
                return
            activity_id = int(change["resource_id"])
            state = outbox.document_state(self.records.identity(activity_id)["source_record_id"])
            if state and state[1]:
                return
            provider = self.provider()
            provider.verify_athlete()
            try:
                activity = provider.fetch(f"/activities/{activity_id}")
            except ActivityUnavailable:
                if change["operation"] != "delete":
                    raise
                self.records.retire(activity_id, observed)
                return
            identity, began, elapsed = provider.activity_fields(activity)
            if identity != activity_id:
                raise DeliveryError("Strava returned a different activity")
            if change["operation"] == "delete" and self.clock() - timestamp(observed).timestamp() < 180:
                raise RetryLater("Strava still returns the deleted activity", 30)
            if elapsed and change["operation"] != "delete":
                self.records.store(identity, began, elapsed, activity)


def main():
    if len(sys.argv) != 5:
        raise DeliveryError("usage: python strava_webhook.py WATCH_TOWER_ORIGIN PORT STATE_DB EVENT_KIND")
    origin, port, path, kind = sys.argv[1:]
    athlete = collector_athlete()
    path_key = os.getenv("STRAVA_WEBHOOK_PATH_KEY", "")
    verify = os.getenv("STRAVA_WEBHOOK_VERIFY_TOKEN", "")
    if (not 43 <= len(path_key) <= 96 or not path_key.isascii()
            or not all(c.isalnum() or c in "-_" for c in path_key) or len(verify) < 16):
        raise DeliveryError("set a random Strava webhook path key and verification token")
    try:
        port = int(port)
        subscription = int(os.getenv("STRAVA_WEBHOOK_SUBSCRIPTION_ID", "0"))
        version = int(os.getenv("STRAVA_WEBHOOK_SCHEMA_VERSION", "1"))
        if not (1 <= port <= 65535 and 0 <= subscription < 2**63 and 1 <= version < 2**31):
            raise ValueError()
    except ValueError:
        raise DeliveryError("invalid Strava subscription, port, or schema version") from None
    linked = timestamp(os.getenv("STRAVA_LINKED_AT")).timestamp() if subscription else 0
    relay = os.getenv("STRAVA_WEBHOOK_RELAY_SECRET")
    if relay and len(relay) < 32:
        raise DeliveryError("use a random webhook relay secret of at least 32 characters")
    callback = functools.partial(webhook_event, athlete=athlete, subscription=subscription or None,
                                 linked_at=linked, kind=kind, version=version,
                                 relay_secret=relay.encode() if relay else None)
    outbox = Outbox(path)
    factory = functools.partial(Handler, callback_path="/strava-webhook/" + path_key,
                                verify_token=verify, normalize=callback, outbox=outbox)
    stopped = threading.Event()

    def worker():
        while not stopped.is_set():
            try:
                if outbox.deliver(intake, documents=documents, check_scope=scope):
                    continue
            except sqlite3.Error:
                stopped.wait(5)
            stopped.wait(1)

    if subscription:
        record_type = os.getenv("STRAVA_RECORD_TYPE")
        if not record_type:
            raise DeliveryError("set STRAVA_RECORD_TYPE for activity notifications")
        intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
        scope = intake.source_scope()
        subject, domain, source = scope
        outbox.bind("strava_account", athlete)
        outbox.bind("watch_tower_source", (intake.origin, *scope))
        outbox.bind("record_type", record_type)
        outbox.bind("strava_subscription", (subscription, linked, kind, version))
        records = source_records(intake, subject, domain, record_type)
        documents = Documents(ActivityRecords(records, source, outbox), lambda: provider_for_source(athlete, path))

    with ThreadingHTTPServer(("127.0.0.1", port), factory) as server:
        if subscription:
            threading.Thread(target=worker, daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            stopped.set()


if __name__ == "__main__":
    try:
        main()
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not start the Strava webhook collector")
