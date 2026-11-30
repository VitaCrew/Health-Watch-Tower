"""Import exercises from one registered Polar AccessLink account."""

import datetime
import hashlib
import http.client
import json
import math
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from decimal import Decimal, ROUND_HALF_UP

from mcp_records import ErasedSource, source_records
from oauth_tokens import valid_token
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, RetryLater, retry_delay

API = "https://www.polaraccesslink.com/v3"
UTC = datetime.timezone.utc
DURATION = re.compile(r"PT(?:(\d{1,4})H)?(?:(\d{1,6})M)?(?:(\d{1,6}(?:\.\d{1,9})?)S)?")
MAX_BODY = 8 * 1024 * 1024


def utc_time(value):
    try:
        value = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if value.utcoffset() is not None:
            return value.astimezone(UTC)
    except (AttributeError, ValueError, OverflowError):
        pass
    raise DeliveryError("expected a timezone-qualified Polar timestamp")


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def rate_delay(headers):
    reset = headers.get("RateLimit-Reset", "").split(",")
    usage = headers.get("RateLimit-Usage", "").split(",")
    limits = headers.get("RateLimit-Limit", "").split(",")
    fallback = 300
    if len(reset) == len(usage) == len(limits) == 2:
        try:
            exhausted = [int(seconds) for seconds, used, limit in zip(reset, usage, limits)
                         if int(used) >= int(limit)]
            if exhausted:
                fallback = max(exhausted)
        except ValueError:
            pass
    return min(max(retry_delay(headers.get("Retry-After"), fallback), 1), 86400)


def seconds_for(duration):
    match = DURATION.fullmatch(duration) if isinstance(duration, str) else None
    if not match or not any(match.groups()):
        return None
    hours, minutes, seconds = (Decimal(value or "0") for value in match.groups())
    return hours * 3600 + minutes * 60 + seconds


def normalize_exercise(item):
    if not isinstance(item, dict):
        raise DeliveryError("invalid Polar exercise")
    identity, offset, sport = (item.get(name) for name in ("id", "start_time_utc_offset", "sport"))
    if (not isinstance(identity, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", identity)
            or type(offset) is not int or not -1440 <= offset <= 1440
            or not isinstance(sport, str) or not sport or len(sport) > 120):
        raise DeliveryError("invalid Polar exercise metadata")
    elapsed = seconds_for(item.get("duration"))
    if elapsed is None or not Decimal("0.001") <= elapsed <= 604800:
        raise DeliveryError("invalid Polar exercise duration")
    try:
        local = datetime.datetime.fromisoformat(item["start_time"])
        if local.utcoffset() is not None:
            raise ValueError("start_time must be local")
        started = local.replace(tzinfo=UTC) - datetime.timedelta(minutes=offset)
        micros = int((elapsed * 1_000_000).to_integral_value(rounding=ROUND_HALF_UP))
        ended = started + datetime.timedelta(microseconds=micros)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise DeliveryError("invalid Polar exercise start time") from None
    uploaded = utc_time(item.get("upload_time"))
    metrics = {"sport": sport, "duration_seconds": float(elapsed), "original_utc_offset_minutes": offset}
    fields = {"distance": "distance_meters", "calories": "calories_kcal",
              "training_load": "training_load", "running-index": "running_index"}
    for name, target in fields.items():
        value = item.get(name)
        if type(value) in (int, float) and 0 <= value <= 10**12:
            metrics[target] = value
    heart_rate = item.get("heart_rate")
    if isinstance(heart_rate, dict):
        for name in ("average", "maximum"):
            value = heart_rate.get(name)
            if type(value) in (int, float) and 0 < value <= 350:
                metrics[f"{name}_heart_rate_bpm"] = value
    for field in ("device", "detailed_sport_info"):
        value = item.get(field)
        if isinstance(value, str) and 0 < len(value) <= 120 and value.isprintable():
            metrics[field] = value
    zones = item.get("heart_rate_zones")
    if isinstance(zones, list) and len(zones) <= 17:
        metrics["heart_rate_zones"] = normalize_zones(zones, elapsed)
    return identity, started, ended, uploaded, metrics


def normalize_zones(zones, elapsed):
    normalized = {}
    for zone in zones:
        if not isinstance(zone, dict):
            continue
        index = zone.get("index")
        duration = seconds_for(zone.get("in-zone"))
        if type(index) is not int or not 0 <= index <= 16 or duration is None or duration > elapsed:
            continue
        low, high = zone.get("lower-limit"), zone.get("upper-limit")
        measurement = {"index": index, "duration_seconds": float(duration)}
        if type(low) is int and type(high) is int and 0 <= low <= high <= 350:
            measurement.update(lower_bpm=low, upper_bpm=high)
        normalized[index] = measurement
    return [normalized[index] for index in sorted(normalized)]


class Polar:
    def __init__(self, token, account, sleep=time.sleep):
        if not valid_token(token):
            raise DeliveryError("set POLAR_ACCESS_TOKEN to an authorized AccessLink token")
        self.token, self.account, self.sleep = token, account, sleep
        self.http = urllib.request.build_opener(NoRedirect())

    def fetch(self, path):
        request = urllib.request.Request(API + path, headers={
            "Authorization": "Bearer " + self.token, "Accept": "application/json",
        })
        for attempt in range(3):
            delay = 2**attempt
            try:
                with self.http.open(request, timeout=15) as response:
                    if response.status == 204:
                        return None
                    body = response.read(MAX_BODY + 1)
                if len(body) > MAX_BODY:
                    raise DeliveryError("Polar response exceeds the collector limit")
                return json.loads(body)
            except urllib.error.HTTPError as error:
                with error:
                    delay = retry_delay(error.headers.get("Retry-After"), delay)
                    if error.code == 429:
                        raise RetryLater("Polar rate limit reached", rate_delay(error.headers)) from None
                    if error.code not in RETRYABLE:
                        raise DeliveryError(f"Polar rejected the request (HTTP {error.code})") from None
            except (OSError, ValueError, RecursionError, http.client.HTTPException):
                pass
            if attempt == 2 or delay > 30:
                raise RetryLater("Polar did not acknowledge the request", min(delay, 86400))
            self.sleep(delay)
        raise AssertionError("Polar retry loop exhausted")

    def verify_account(self):
        profile = self.fetch(f"/users/{self.account}")
        if (not isinstance(profile, dict) or type(profile.get("polar-user-id")) is not int
                or profile["polar-user-id"] != self.account):
            raise DeliveryError("Polar did not confirm the configured account")

    def collect(self, start, end, records, source, check_scope):
        if not start < end <= start + datetime.timedelta(days=7):
            raise DeliveryError("Polar collection windows must be at most seven days")
        check_scope()
        self.verify_account()
        data = self.fetch("/exercises?zones=true")
        if data is None:
            return 0
        if not isinstance(data, list) or len(data) > 10000:
            raise DeliveryError("invalid Polar exercise list")
        written = 0
        seen = set()
        for row in data:
            exercise, started, ended, uploaded, metrics = normalize_exercise(row)
            link = row.get("polar_user")
            if link is not None:
                pattern = rf"(?:https://(?:www\.)?polaraccesslink(?:\.com)?)?/v3/users/{self.account}"
                if not isinstance(link, str) or not re.fullmatch(pattern, link):
                    raise DeliveryError("Polar exercise belongs to a different account")
            if start <= started < end and exercise not in seen:
                seen.add(exercise)
                written += import_exercise(records, source, exercise, started, ended, uploaded, metrics)
        return written


def import_exercise(records, source, exercise, started, ended, uploaded, metrics):
    identity = {"source_id": source, "source_record_id": f"exercise:{exercise}"}
    timing = {"started_at": started.isoformat(), "ended_at": ended.isoformat(), "occurred_at": ended.isoformat()}
    version = digest([timing, uploaded.isoformat(), metrics])
    payload = {"resource_type": "exercise", "metrics": metrics,
               "provenance": {**identity, "provider": "polar", "source_version": version,
                              "provider_uploaded_at": uploaded.isoformat()}}
    try:
        current = records.find(identity)
        if current is None:
            records.write(operation="create_record", source_identity=identity,
                          request_key="polar:" + digest(identity), payload=payload, **timing)
        else:
            prior = current["payload"].get("provenance", {})
            if (prior.get("source_version") == version
                    or uploaded < utc_time(prior.get("provider_uploaded_at"))):
                return 0
            records.write(operation="update_record", id=current["id"], expected_revision=current["revision"],
                          payload=payload, **timing)
    except ErasedSource:
        return 0
    return 1


def main():
    if len(sys.argv) != 6:
        raise DeliveryError("usage: python polar.py WATCH_TOWER_ORIGIN STATE_DB RECORD_TYPE START_RFC3339 END_RFC3339")
    origin, state_path, record_type, start, end = sys.argv[1:]
    try:
        account = int(os.getenv("POLAR_USER_ID", "0"))
        if not 0 < account < 2**63:
            raise ValueError()
    except ValueError:
        raise DeliveryError("set POLAR_USER_ID to the authorized AccessLink account ID") from None
    intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    subject, domain, source = scope
    state = Outbox(state_path)
    state.bind("polar_account", account)
    state.bind("watch_tower_source", (intake.origin, *scope))
    state.bind("record_type", record_type)
    records = source_records(intake, subject, domain, record_type)

    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the Polar intake source scope changed")

    with state.writer_lock():
        count = Polar(os.getenv("POLAR_ACCESS_TOKEN"), account).collect(
            utc_time(start), utc_time(end), records, source, check_scope,
        )
    print(json.dumps({"status": "processed", "exercises_written": count}))


if __name__ == "__main__":
    try:
        main()
    except RetryLater as error:
        sys.exit(f"{error}. Retry in {math.ceil(error.retry_after)} seconds.")
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not run the Polar collector")
