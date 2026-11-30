"""Import Hevy workouts and workout changes through Watch Tower's common MCP tools."""

import argparse
import datetime
import hashlib
import http.client
import json
import math
import os
import sqlite3
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid

from mcp_records import ErasedSource, source_records
from oauth_tokens import RotatingTokens, WrongAccount, token_pair
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, RetryLater, retry_delay

API = "https://api.hevyapp.com/v1"
MAX_RESPONSE = 8 * 1024 * 1024
PAGE_SIZE = 10
MAX_PAGES = 50
SET_METRICS = ("weight_kg", "reps", "distance_meters", "duration_seconds", "rpe", "custom_metric")


def identifier(value):
    try:
        return str(uuid.UUID(value))
    except (AttributeError, TypeError, ValueError):
        raise DeliveryError("invalid Hevy identifier") from None


def instant(value):
    try:
        result = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.utcoffset() is not None:
            return result.astimezone(datetime.timezone.utc)
    except (AttributeError, ValueError, OverflowError):
        pass
    raise DeliveryError("invalid Hevy timestamp")


def format_time(value):
    return value.isoformat(timespec="microseconds")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


class HevyTokens(RotatingTokens):
    provider = "Hevy"
    token_url = "https://hevy.com/api/token"
    account_field = "user_id"

    def active_pair(self, data):
        # The initial response has a relative lifetime but no issue time.
        if isinstance(data, dict) and "expires_at" not in data:
            data = {**data, "expires_at": 1}
        return token_pair(data)

    def refreshed_pair(self, data):
        lifetime = data.get("expires_in") if isinstance(data, dict) else None
        if type(lifetime) is not int or not 0 < lifetime <= 86400:
            raise DeliveryError("Hevy OAuth response requires a valid token lifetime")
        return token_pair({**data, "expires_at": int(self.clock()) + lifetime})


class Hevy:
    def __init__(self, credential, account, *, oauth=False):
        if (not credential or not credential.isascii() or not credential.isprintable()
                or any(character.isspace() for character in credential)):
            raise DeliveryError("set an authorized Hevy API key or OAuth token")
        self.headers = {"Authorization": "Bearer " + credential} if oauth else {"api-key": credential}
        self.account = account
        self.http = urllib.request.build_opener(NoRedirect())

    def fetch(self, path):
        request = urllib.request.Request(API + path, headers={**self.headers, "Accept": "application/json"})
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(MAX_RESPONSE + 1)
                result = json.loads(raw) if len(raw) <= MAX_RESPONSE else None
        except urllib.error.HTTPError as error:
            with error:
                if error.code in RETRYABLE:
                    default = 300 if error.code == 429 else 5
                    delay = retry_delay(error.headers.get("Retry-After"), default)
                    raise RetryLater("Hevy temporarily could not serve the request", min(delay, 86400)) from None
            raise DeliveryError(f"Hevy rejected the request with HTTP {error.code}") from None
        except (OSError, ValueError, RecursionError, http.client.HTTPException):
            raise DeliveryError("Hevy did not return valid JSON") from None
        if not isinstance(result, dict):
            raise DeliveryError("Hevy returned an invalid document")
        return result

    def verify_account(self):
        profile = self.fetch("/user/info").get("data")
        if not isinstance(profile, dict):
            raise DeliveryError("Hevy profile has no account identity")
        if identifier(profile.get("id")) != self.account:
            raise WrongAccount("Hevy credential belongs to a different account")

    def pages(self, path, row_key, check_scope, since=None):
        check_scope()
        self.verify_account()
        for page in range(1, MAX_PAGES + 1):
            check_scope()
            query = {"page": page, "pageSize": PAGE_SIZE}
            if since is not None:
                query["since"] = format_time(since)
            reply = self.fetch(path + "?" + urllib.parse.urlencode(query))
            rows, page_count = reply.get(row_key), reply.get("page_count")
            if isinstance(page_count, str) and page_count.isascii() and page_count.isdigit() and len(page_count) <= 9:
                page_count = int(page_count)
            if not isinstance(rows, list) or len(rows) > PAGE_SIZE or type(page_count) is not int or page_count < 0:
                raise DeliveryError("invalid Hevy page")
            yield from rows
            if page >= page_count:
                return
        raise DeliveryError("Hevy page limit exceeded")


def record_items(workout):
    exercises = workout.get("exercises")
    if not isinstance(exercises, list):
        raise DeliveryError("Hevy workout has no exercise list")
    items = []
    for exercise_index, exercise in enumerate(exercises):
        if not isinstance(exercise, dict) or not isinstance(exercise.get("sets"), list):
            raise DeliveryError("invalid Hevy exercise")
        name = exercise.get("title")
        if not isinstance(name, str) or not 0 < len(name) <= 200:
            raise DeliveryError("invalid Hevy exercise title")
        for set_index, entry in enumerate(exercise["sets"]):
            if not isinstance(entry, dict) or entry.get("type") not in ("normal", "warmup", "dropset", "failure"):
                raise DeliveryError("invalid Hevy set")
            detail = {"exercise": name, "exercise_index": exercise_index, "set_index": set_index,
                      "set_type": entry["type"]}
            for field in SET_METRICS:
                value = entry.get(field)
                if value is not None:
                    if type(value) not in (int, float) or not -1e9 <= value <= 1e9:
                        raise DeliveryError("invalid Hevy set measurement")
                    detail[field] = value
            template = exercise.get("exercise_template_id")
            if isinstance(template, str) and 0 < len(template) <= 120:
                detail["exercise_template_id"] = template
            superset = exercise.get("superset_id")
            if type(superset) is int and superset >= 0:
                detail["superset_id"] = superset
            items.append({"payload": detail})
            if len(items) > 300:
                raise DeliveryError("Hevy workout exceeds the common 300-item limit")
    return items


class Workouts:
    def __init__(self, records, source, state):
        self.records, self.source, self.state = records, source, state

    def identity(self, upstream):
        return {"source_id": self.source, "source_record_id": "workout:" + upstream}

    def store(self, workout, start=None, end=None):
        if not isinstance(workout, dict):
            raise DeliveryError("invalid Hevy workout")
        identity = self.identity(identifier(workout.get("id")))
        previous = self.state.document_state(identity["source_record_id"])
        if previous and previous[1]:
            return False
        began, ended = (instant(workout.get(field)) for field in ("start_time", "end_time"))
        if began >= ended or (start is not None and not start <= began < ended <= end):
            return False
        version = format_time(instant(workout.get("updated_at") or workout.get("created_at")))
        current = self.records.find(identity)
        prior = current["payload"].get("provenance", {}) if current else {}
        if prior.get("source_version", "") >= version:
            return False
        items = record_items(workout)
        items_digest = digest(items)
        payload = {"resource_type": "workout", "provenance": {
            **identity, "provider": "hevy", "source_version": version, "items_sha256": items_digest,
        }}
        title = workout.get("title")
        if isinstance(title, str) and 0 < len(title) <= 300:
            payload["title"] = title
        fields = {"payload": payload, "started_at": format_time(began),
                  "ended_at": format_time(ended), "occurred_at": format_time(ended)}
        if prior.get("items_sha256") != items_digest:
            fields["items"] = items
        try:
            if current:
                self.records.write(operation="update_record", id=current["id"],
                                   expected_revision=current["revision"], **fields)
            else:
                self.records.write(operation="create_record", source_identity=identity,
                                   request_key="hevy:" + digest(identity), **fields)
        except ErasedSource:
            self.state.save_document_state(identity["source_record_id"], version, True)
            return False
        return True

    def apply(self, event):
        if not isinstance(event, dict):
            raise DeliveryError("invalid Hevy workout event")
        if event.get("type") == "updated":
            return self.store(event.get("workout"))
        if event.get("type") != "deleted":
            raise DeliveryError("unsupported Hevy workout event")
        identity = self.identity(identifier(event.get("id")))
        observed = format_time(instant(event.get("deleted_at")))
        current = self.records.find(identity)
        if current:
            if current["payload"].get("provenance", {}).get("source_version", "") > observed:
                return False
            self.records.write(operation="delete_record", id=current["id"], expected_revision=current["revision"])
        self.state.save_document_state(identity["source_record_id"], observed, True)
        return bool(current)


def record_sink(origin, state_path, record_type, account):
    intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    subject, domain, source = scope
    state = Outbox(state_path)
    state.bind("hevy_account", account)
    state.bind("watch_tower_source", (intake.origin, *scope))
    state.bind("record_type", record_type)
    records = source_records(intake, subject, domain, record_type)
    return intake, scope, state, Workouts(records, source, state)


def provider_factory(account, state_path, *, oauth_only=False):
    token_file = os.getenv("HEVY_TOKEN_FILE")
    if token_file:
        if os.path.samefile(state_path, token_file):
            raise DeliveryError("use a separate file for Hevy credentials")
        tokens = HevyTokens(token_file, os.getenv("HEVY_CLIENT_ID"),
                            os.getenv("HEVY_CLIENT_SECRET"), account)

        def current_provider():
            access = tokens.get_access(lambda token: Hevy(token, account, oauth=True).verify_account())
            return Hevy(access, account, oauth=True)

        return current_provider
    access = os.getenv("HEVY_ACCESS_TOKEN")
    provider = Hevy(access, account, oauth=True) if access or oauth_only else Hevy(os.getenv("HEVY_API_KEY"), account)
    return lambda: provider


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("origin", "state_db", "record_type"):
        parser.add_argument(name)
    mode = parser.add_subparsers(dest="mode", required=True)
    snapshot = mode.add_parser("snapshot")
    snapshot.add_argument("start")
    snapshot.add_argument("end")
    mode.add_parser("changes").add_argument("since")
    args = parser.parse_args()
    account = identifier(os.getenv("HEVY_ACCOUNT_ID"))
    intake, scope, state, importer = record_sink(args.origin, args.state_db, args.record_type, account)
    provider = provider_factory(account, args.state_db)

    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the Hevy intake source scope changed")

    with state.writer_lock():
        check_scope()
        client = provider()
        if args.mode == "snapshot":
            start, end = instant(args.start), instant(args.end)
            if not start < end <= start + datetime.timedelta(days=7):
                raise DeliveryError("Hevy collection window must be at most seven days")
            changed = sum(importer.store(row, start, end) for row in client.pages("/workouts", "workouts", check_scope))
        else:
            since = instant(args.since)
            changed = sum(importer.apply(row) for row in client.pages("/workouts/events", "events", check_scope, since))
    print(json.dumps({"status": "processed", "changed": changed}))


if __name__ == "__main__":
    try:
        main()
    except RetryLater as error:
        sys.exit(f"{error}. Retry in {math.ceil(error.retry_after)} seconds.")
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not run the Hevy collector")
