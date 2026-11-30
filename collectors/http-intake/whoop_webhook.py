"""Collect WHOOP v2 webhook data outside the Watch Tower gateway."""

import base64
import datetime
import functools
import hashlib
import hmac
import http.client
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import ThreadingHTTPServer

from mcp_records import ErasedSource, source_records
from oauth_tokens import RotatingTokens, WrongAccount, expiring_token_pair, valid_token
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RetryLater, retry_delay
from webhook import QueuedWebhook

ORIGIN = "https://api.prod.whoop.com/developer/v2"
FIELDS = {
    "sleep": ("nap", "score_state", "timezone_offset"),
    "workout": ("sport_id", "sport_name", "score_state", "timezone_offset"),
    "recovery": ("score_state",),
}
SCORES = {
    "sleep": ("sleep_performance_percentage", "sleep_consistency_percentage",
              "sleep_efficiency_percentage", "respiratory_rate"),
    "workout": ("strain", "average_heart_rate", "max_heart_rate", "kilojoule",
                "distance_meter", "altitude_gain_meter", "zone_durations"),
    "recovery": ("recovery_score", "resting_heart_rate", "hrv_rmssd_milli",
                 "spo2_percentage", "skin_temp_celsius"),
}
COLLECTIONS = {"sleep": "/activity/sleep", "workout": "/activity/workout", "recovery": "/recovery"}
SLEEP_STAGES = ("total_in_bed_time_milli", "total_awake_time_milli", "total_no_data_time_milli",
                "total_light_sleep_time_milli", "total_slow_wave_sleep_time_milli",
                "total_rem_sleep_time_milli", "sleep_cycle_count", "disturbance_count")


def iso_utc(value):
    try:
        parsed = datetime.datetime.fromisoformat(value)
        if parsed.utcoffset() is not None:
            return parsed.astimezone(datetime.timezone.utc).isoformat(timespec="microseconds")
    except (TypeError, ValueError, OverflowError):
        pass
    raise DeliveryError("invalid WHOOP document timestamp")


def webhook_event(body, headers, secret, account, kind, version, *, now=None):
    timestamp = headers.get("X-WHOOP-Signature-Timestamp", "")
    signature = headers.get("X-WHOOP-Signature", "")
    if not (timestamp.isascii() and timestamp.isdigit() and len(timestamp) == 13 and signature.isascii()):
        raise DeliveryError("invalid WHOOP signature headers")
    clock = time.time() if now is None else now
    if abs(clock - int(timestamp) / 1000) > 300:
        raise DeliveryError("expired WHOOP notification")
    expected = base64.b64encode(hmac.digest(secret, timestamp.encode() + body, "sha256")).decode()
    if not hmac.compare_digest(signature, expected):
        raise DeliveryError("invalid WHOOP signature")
    try:
        notice = json.loads(body)
        category, action = notice["type"].split(".")
        resource = str(uuid.UUID(notice["id"]))
        trace = notice["trace_id"]
        if (type(notice["user_id"]) is not int or notice["user_id"] != account or
                category not in FIELDS or action not in ("updated", "deleted") or
                not isinstance(trace, str) or not trace.isascii() or not 0 < len(trace) <= 128):
            raise ValueError()
    except (AttributeError, KeyError, TypeError, ValueError, RecursionError):
        raise DeliveryError("invalid WHOOP v2 change notification or account") from None
    return {
        "kind": kind, "schema_version": version,
        "event_key": "whoop:" + hashlib.sha256(trace.encode()).hexdigest(),
        "occurred_at": datetime.datetime.fromtimestamp(
            int(timestamp) / 1000, datetime.timezone.utc).isoformat(timespec="microseconds"),
        "payload": {"provider": "whoop", "resource_type": category, "resource_id": resource,
                    "operation": "delete" if action == "deleted" else "update"},
    }


class WhoopTokens(RotatingTokens):
    provider = "WHOOP"
    token_url = "https://api.prod.whoop.com/oauth/oauth2/token"
    account_field = "user_id"
    refresh_scope = "offline"

    def refreshed_pair(self, data):
        return expiring_token_pair(data, self.clock())


class WhoopDocuments:
    def __init__(self, token, account, records, source):
        if not callable(token) and not valid_token(token):
            raise DeliveryError("provide an authorized WHOOP_ACCESS_TOKEN")
        self.token, self.account, self.records, self.source = token, account, records, source
        self.http = urllib.request.build_opener(NoRedirect())
        self.retry_at = 0

    def fetch(self, path, *, check_account=True):
        token = self.token
        if callable(token):
            token = token(lambda access: self._fetch("/user/profile/basic", access, True))
        return self._fetch(path, token, check_account)

    def _fetch(self, path, token, check_account):
        remaining = self.retry_at - time.monotonic()
        if remaining > 0:
            raise RetryLater("WHOOP rate limit reached", remaining)
        request = urllib.request.Request(ORIGIN + path, headers={"Authorization": "Bearer " + token})
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(2 * 1024 * 1024 + 1)
            document = json.loads(raw) if len(raw) <= 2 * 1024 * 1024 else None
        except urllib.error.HTTPError as error:
            with error:
                if error.code == 429:
                    delay = max(retry_delay(error.headers.get("Retry-After"), 1),
                                retry_delay(error.headers.get("X-RateLimit-Reset"), 1))
                    if delay == 1:
                        delay = 60
                    delay = min(delay, 86400)
                    self.retry_at = time.monotonic() + delay
                    raise RetryLater("WHOOP rate limit reached", delay) from None
            raise DeliveryError("WHOOP rejected the document request") from None
        except (OSError, ValueError, RecursionError, http.client.HTTPException):
            raise DeliveryError("WHOOP did not return a valid document") from None
        if not isinstance(document, dict):
            raise DeliveryError("WHOOP returned an invalid document")
        if check_account:
            self.check_account(document)
        return document

    def check_account(self, document):
        if (not isinstance(document, dict) or type(document.get("user_id")) is not int
                or document["user_id"] != self.account):
            raise WrongAccount("WHOOP response belongs to a different account")

    def verify_account(self):
        self.fetch("/user/profile/basic")

    def reconcile(self, start, end, outbox, check_scope):
        start, end = (datetime.datetime.fromisoformat(iso_utc(value)) for value in (start, end))
        if not start < end <= start + datetime.timedelta(days=7):
            raise DeliveryError("WHOOP reconciliation window must be at most seven days")
        check_scope()
        self.verify_account()
        for category, path in COLLECTIONS.items():
            query = {"start": start.isoformat(), "end": end.isoformat(), "limit": 25}
            seen = set()
            for _ in range(160):
                check_scope()
                page = self.fetch(path + "?" + urllib.parse.urlencode(query), check_account=False)
                rows = page.get("records")
                if not isinstance(rows, list) or len(rows) > 25:
                    raise DeliveryError("invalid WHOOP collection page")
                for document in rows:
                    self.check_account(document)
                    if category != "recovery" and document.get("end") is None:
                        continue
                    key = "sleep_id" if category == "recovery" else "id"
                    try:
                        resource = str(uuid.UUID(document[key]))
                    except (AttributeError, KeyError, TypeError, ValueError):
                        raise DeliveryError("invalid WHOOP collection resource identifier") from None
                    observed = iso_utc(document.get("updated_at"))
                    self.store_document(category, resource, document, observed, outbox)
                cursor = page.get("next_token")
                if cursor is None:
                    break
                if not isinstance(cursor, str) or not 0 < len(cursor) <= 2048 or cursor in seen:
                    raise DeliveryError("invalid or repeated WHOOP collection cursor")
                seen.add(cursor)
                query["nextToken"] = cursor
            else:
                raise DeliveryError("WHOOP collection page limit exceeded")

    def apply(self, event, outbox):
        change = event["payload"]
        category = change["resource_type"]
        resource = str(uuid.UUID(change["resource_id"]))
        upstream = f"{category}:{resource}"
        identity = {"source_id": self.source, "source_record_id": upstream}
        prior = outbox.document_state(upstream)
        if prior and prior[1]:
            return
        if change["operation"] == "delete":
            current = self.records.find(identity)
            if current:
                self.records.write(operation="delete_record", id=current["id"],
                                   expected_revision=current["revision"])
            outbox.save_document_state(upstream, event["occurred_at"], True)
            return
        activity = "sleep" if category == "recovery" else category
        document = self.fetch(f"/activity/{activity}/{resource}")
        if document.get("id") != resource:
            raise DeliveryError("WHOOP returned a different activity")
        if category == "recovery":
            cycle = document.get("cycle_id")
            if type(cycle) is not int or cycle <= 0:
                raise DeliveryError("WHOOP sleep has no recovery cycle")
            document = self.fetch(f"/cycle/{cycle}/recovery")
            if document.get("sleep_id") != resource or document.get("cycle_id") != cycle:
                raise DeliveryError("WHOOP recovery belongs to a different sleep or cycle")
        self.store_document(category, resource, document, event["occurred_at"], outbox)

    def store_document(self, category, resource, document, observed, outbox):
        upstream = f"{category}:{resource}"
        prior = outbox.document_state(upstream)
        if prior and prior[1]:
            return
        identity = {"source_id": self.source, "source_record_id": upstream}
        try:
            self.upsert(category, document, identity)
        except ErasedSource:
            outbox.save_document_state(upstream, observed, True)

    def upsert(self, category, document, identity):
        observation = {field: document[field] for field in FIELDS[category] if field in document}
        score = document.get("score")
        if isinstance(score, dict):
            observation["score"] = {field: score[field] for field in SCORES[category] if field in score}
            stages = score.get("stage_summary")
            if category == "sleep" and isinstance(stages, dict):
                observation["score"]["stage_summary"] = {
                    field: stages[field] for field in SLEEP_STAGES if field in stages
                }
        updated = iso_utc(document.get("updated_at"))
        if category == "recovery":
            timing = {"occurred_at": iso_utc(document.get("created_at"))}
        else:
            start, end = (iso_utc(document.get(field)) for field in ("start", "end"))
            if start >= end:
                raise DeliveryError("invalid WHOOP activity interval")
            timing = {"started_at": start, "ended_at": end, "occurred_at": end}
        payload = {"resource_type": category, "observation": observation,
                   "provenance": {**identity, "provider": "whoop", "source_version": updated}}
        current = self.records.find(identity)
        if current:
            previous = current["payload"].get("provenance", {}).get("source_version", "")
            if previous >= updated:
                return
            self.records.write(operation="update_record", id=current["id"],
                               expected_revision=current["revision"], payload=payload, **timing)
        else:
            key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
            self.records.write(operation="create_record", source_identity=identity,
                               request_key="whoop:" + key, payload=payload, **timing)


def main():
    if len(sys.argv) != 6:
        raise DeliveryError("usage: python whoop_webhook.py WATCH_TOWER_ORIGIN PORT OUTBOX_DB EVENT_KIND SCHEMA_VERSION")
    origin, port, path, kind, version = sys.argv[1:]
    try:
        account = int(os.getenv("WHOOP_ACCOUNT_ID", "0"))
        port, version = int(port), int(version)
        if not (0 < account < 2**63 and 1 <= port <= 65535 and 1 <= version < 2**31):
            raise ValueError()
    except ValueError:
        raise DeliveryError("invalid WHOOP account ID, callback port, or schema version") from None
    secret = os.getenv("WHOOP_CLIENT_SECRET")
    if not secret:
        raise DeliveryError("set WHOOP_CLIENT_SECRET")
    intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    outbox = Outbox(path)
    outbox.bind("whoop_account", account)
    subject, domain, source = intake.source_scope()
    outbox.bind("watch_tower_source", (intake.origin, subject, domain, source))
    outbox.bind("event_type", (kind, version))
    documents = None
    record_type = os.getenv("WHOOP_RECORD_TYPE")
    if record_type:
        outbox.bind("record_type", record_type)
        records = source_records(intake, subject, domain, record_type)
        token = os.getenv("WHOOP_ACCESS_TOKEN")
        if token_file := os.getenv("WHOOP_TOKEN_FILE"):
            token = WhoopTokens(token_file, os.getenv("WHOOP_CLIENT_ID"), secret, account).get_access
        documents = WhoopDocuments(token, account, records, source)
        documents.verify_account()
    try:
        reconcile_every = int(os.getenv("WHOOP_RECONCILE_SECONDS", "0"))
    except ValueError:
        raise DeliveryError("invalid WHOOP reconciliation interval") from None
    if reconcile_every and (documents is None or not 300 <= reconcile_every <= 86400):
        raise DeliveryError("reconciliation needs record sync and an interval from 300 to 86400 seconds")
    scope = subject, domain, source

    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the WHOOP intake source scope changed")
    normalize = functools.partial(webhook_event, secret=secret.encode(), account=account,
                                  kind=kind, version=version)
    factory = functools.partial(QueuedWebhook, callback_path="/whoop-webhook", normalize=normalize,
                                outbox=outbox)
    stopped = threading.Event()

    def worker():
        next_reconciliation = time.monotonic()
        while not stopped.is_set():
            try:
                delivered = outbox.deliver(intake, documents=documents, check_scope=scope)
                if reconcile_every and time.monotonic() >= next_reconciliation:
                    end = datetime.datetime.now(datetime.timezone.utc)
                    start = end - datetime.timedelta(days=2)
                    delay = reconcile_every
                    try:
                        documents.reconcile(start.isoformat(), end.isoformat(), outbox, check_scope)
                    except RetryLater as error:
                        delay = error.retry_after
                    except DeliveryError:
                        delay = 60
                    next_reconciliation = time.monotonic() + delay
                if delivered:
                    continue
            except sqlite3.Error:
                stopped.wait(5)
            stopped.wait(1)

    with ThreadingHTTPServer(("127.0.0.1", port), factory) as server:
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
        sys.exit("could not start the WHOOP webhook collector")
