"""Import activities for one authorized Strava athlete through the common record tools."""

import datetime
import hashlib
import http.client
import json
import math
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from mcp_records import ErasedSource, source_records
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, RetryLater, retry_delay
from strava_oauth import StravaTokens, WrongAthlete, valid_token

API = "https://www.strava.com/api/v3"
PAGE_SIZE = 100
MAX_PAGE_COUNT = 40
MAX_RESPONSE = 8 * 1024 * 1024
AUTHORIZATION = "strava:authorization"


class ActivityUnavailable(DeliveryError):
    """Strava could not find the requested activity."""


def timestamp(value):
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is not None:
            return parsed.astimezone(datetime.timezone.utc)
    except (AttributeError, ValueError, OverflowError):
        pass
    raise DeliveryError("invalid Strava activity timestamp")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


class Strava:
    def __init__(self, token, athlete, *, sleep=time.sleep):
        if not valid_token(token):
            raise DeliveryError("set an authorized STRAVA_ACCESS_TOKEN")
        self.token, self.athlete, self.sleep = token, athlete, sleep
        self.http = urllib.request.build_opener(NoRedirect())

    def fetch(self, path):
        request = urllib.request.Request(API + path, headers={"Authorization": "Bearer " + self.token})
        for attempt in range(3):
            delay = 2 ** attempt
            try:
                with self.http.open(request, timeout=15) as response:
                    raw = response.read(MAX_RESPONSE + 1)
                if len(raw) > MAX_RESPONSE:
                    raise DeliveryError("Strava response exceeds the collector limit")
                return json.loads(raw)
            except urllib.error.HTTPError as error:
                with error:
                    delay = retry_delay(error.headers.get("Retry-After"), delay)
                    if error.code == 429:
                        delay = retry_delay(error.headers.get("Retry-After"), 300)
                        raise RetryLater("Strava rate limit reached", min(delay, 86400)) from None
                    if error.code == 404 and path.startswith("/activities/"):
                        raise ActivityUnavailable("Strava activity is unavailable") from None
                    if error.code not in RETRYABLE:
                        raise DeliveryError(f"Strava rejected request with HTTP {error.code}") from None
            except (OSError, ValueError, RecursionError, http.client.HTTPException):
                pass
            if attempt == 2 or delay > 30:
                raise DeliveryError("Strava could not acknowledge the request")
            self.sleep(delay)
        raise AssertionError("Strava request retry loop exhausted")

    def verify_athlete(self):
        owner = self.fetch("/athlete")
        if not isinstance(owner, dict) or type(owner.get("id")) is not int:
            raise DeliveryError("Strava did not return an athlete identity")
        if owner["id"] != self.athlete:
            raise WrongAthlete("Strava token belongs to a different athlete")

    def activity_fields(self, activity):
        if not isinstance(activity, dict):
            raise DeliveryError("invalid Strava activity")
        owner = activity.get("athlete")
        if (not isinstance(owner, dict) or type(owner.get("id")) is not int
                or owner["id"] != self.athlete):
            raise DeliveryError("Strava activity belongs to a different athlete")
        identity = activity.get("id")
        if type(identity) is not int or not 0 < identity < 2**63:
            raise DeliveryError("invalid Strava activity identifier")
        began = timestamp(activity.get("start_date"))
        elapsed = activity.get("elapsed_time")
        if type(elapsed) is not int or not 0 <= elapsed <= 7 * 86400:
            raise DeliveryError("invalid Strava activity duration")
        return identity, began, elapsed

    def collect(self, start, end, importer, check_scope):
        if not start < end <= start + datetime.timedelta(days=7):
            raise DeliveryError("Strava collection window must be at most seven days")
        check_scope()
        self.verify_athlete()
        count = 0
        seen = set()
        for index in range(1, MAX_PAGE_COUNT + 1):
            check_scope()
            query = urllib.parse.urlencode({
                "after": math.floor(start.timestamp()) - 1,
                "before": math.ceil(end.timestamp()),
                "per_page": PAGE_SIZE, "page": index,
            })
            rows = self.fetch("/athlete/activities?" + query)
            if not isinstance(rows, list) or len(rows) > PAGE_SIZE:
                raise DeliveryError("invalid Strava activity page")
            if not rows:
                return count
            for activity in rows:
                identity, began, elapsed = self.activity_fields(activity)
                if (identity in seen or not elapsed or not start <= began < end
                        or end - began < datetime.timedelta(seconds=elapsed)):
                    continue
                seen.add(identity)
                importer.store(identity, began, elapsed, activity)
                count += 1
        raise DeliveryError("Strava collection page limit exceeded")


class ActivityRecords:
    def __init__(self, records, source, state=None):
        self.records, self.source, self.state = records, source, state

    def identity(self, activity_id):
        return {"source_id": self.source, "source_record_id": f"activity:{activity_id}"}

    def retire(self, activity_id, observed):
        identity = self.identity(activity_id)
        current = self.records.find(identity)
        if current:
            self.records.write(operation="delete_record", id=current["id"],
                               expected_revision=current["revision"])
        self.state.save_document_state(identity["source_record_id"], observed, True)

    def store(self, activity_id, began, elapsed, activity):
        identity = self.identity(activity_id)
        prior = self.state.document_state(identity["source_record_id"]) if self.state else None
        if prior and prior[1]:
            return
        ended = began + datetime.timedelta(seconds=elapsed)
        timing = {"started_at": began.isoformat(), "ended_at": ended.isoformat(),
                  "occurred_at": ended.isoformat()}
        sport = activity.get("sport_type")
        if not isinstance(sport, str) or not 0 < len(sport) <= 100:
            raise DeliveryError("invalid Strava sport type")
        observation = {"sport_type": sport, "elapsed_seconds": elapsed}
        title, distance = activity.get("name"), activity.get("distance")
        if isinstance(title, str) and 0 < len(title) <= 300:
            observation["title"] = title
        if type(distance) in (int, float) and 0 <= distance <= 100_000_000:
            observation["distance_meters"] = distance
        version = digest([observation, timing])
        payload = {"resource_type": "activity", "observation": observation,
                   "provenance": {**identity, "provider": "strava", "source_version": version}}
        try:
            current = self.records.find(identity)
            if current:
                if current["payload"].get("provenance", {}).get("source_version") != version:
                    self.records.write(operation="update_record", id=current["id"],
                                       expected_revision=current["revision"], payload=payload, **timing)
            else:
                self.records.write(operation="create_record", source_identity=identity,
                                   request_key="strava:" + digest(identity), payload=payload, **timing)
        except ErasedSource:
            return


def collector_athlete():
    try:
        athlete = int(os.getenv("STRAVA_ATHLETE_ID", "0"))
        if not 0 < athlete < 2**63:
            raise ValueError()
        return athlete
    except ValueError:
        raise DeliveryError("set a valid STRAVA_ATHLETE_ID") from None


def provider_for_source(athlete, path):
    token = os.getenv("STRAVA_ACCESS_TOKEN")
    token_file = os.getenv("STRAVA_TOKEN_FILE")
    if token_file:
        if os.path.samefile(path, token_file):
            raise DeliveryError("use a separate file for Strava credentials")
        managed = StravaTokens(token_file, os.getenv("STRAVA_CLIENT_ID"),
                              os.getenv("STRAVA_CLIENT_SECRET"), athlete)
        token = managed.get_access(lambda candidate: Strava(candidate, athlete).verify_athlete())
    return Strava(token, athlete)


def main():
    if len(sys.argv) != 6:
        raise DeliveryError("usage: python strava.py WATCH_TOWER_ORIGIN STATE_DB RECORD_TYPE START_RFC3339 END_RFC3339")
    origin, path, record_type, start, end = sys.argv[1:]
    athlete = collector_athlete()
    start, end = timestamp(start), timestamp(end)
    if not start < end <= start + datetime.timedelta(days=7):
        raise DeliveryError("Strava collection window must be at most seven days")
    intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    subject, domain, source = scope
    state = Outbox(path)
    state.bind("strava_account", athlete)
    state.bind("watch_tower_source", (intake.origin, *scope))
    state.bind("record_type", record_type)
    records = source_records(intake, subject, domain, record_type)

    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the Strava intake source scope changed")

    with state.writer_lock():
        if state.document_state(AUTHORIZATION):
            raise DeliveryError("Strava authorization was revoked for this collector")
        check_scope()
        provider = provider_for_source(athlete, path)
        count = provider.collect(start, end, ActivityRecords(records, source, state), check_scope)
    print(json.dumps({"status": "processed", "activities": count}))


if __name__ == "__main__":
    try:
        main()
    except RetryLater as error:
        sys.exit(f"{error}. Retry in {math.ceil(error.retry_after)} seconds.")
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not run the Strava collector")
