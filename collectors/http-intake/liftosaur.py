"""Import Liftosaur history into the shared Watch Tower record tools."""

import argparse
import datetime
import hashlib
import http.client
import json
import math
import os
import re
import sqlite3
import sys
import urllib.error
import urllib.parse
import urllib.request

from mcp_records import ErasedSource, source_records
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, RetryLater, retry_delay

HISTORY = "https://www.liftosaur.com/api/v1/history"
MAX_RESPONSE = 8 * 1024 * 1024
MAX_ITEMS = 300
SET = re.compile(r"([0-9]{1,3})x([0-9]{1,4}) +([0-9]{1,4}(?:\.[0-9]{1,6})?)(kg|lb)(?: +([0-9]{1,6})s)?")


def instant(value):
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is not None:
            return parsed.astimezone(datetime.timezone.utc)
    except (AttributeError, ValueError, OverflowError):
        pass
    raise DeliveryError("invalid Liftosaur timestamp")


def positive_id(value):
    if isinstance(value, str) and 0 < len(value) <= 20 and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or not 0 < value < 2**64:
        raise DeliveryError("invalid Liftosaur history ID")
    return value


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class Liftosaur:
    def __init__(self, key):
        if (not key or not key.isascii() or not key.isprintable()
                or any(ch.isspace() for ch in key)):
            raise DeliveryError("set LIFTOSAUR_API_KEY to an authorized API key")
        self.key = key
        self.http = urllib.request.build_opener(NoRedirect())

    def fetch(self, suffix):
        request = urllib.request.Request(HISTORY + suffix, headers={"Authorization": "Bearer " + self.key})
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(MAX_RESPONSE + 1)
                reply = json.loads(raw) if len(raw) <= MAX_RESPONSE else None
        except urllib.error.HTTPError as error:
            with error:
                if error.code in RETRYABLE:
                    delay = retry_delay(error.headers.get("Retry-After"), 300 if error.code == 429 else 5)
                    raise RetryLater("Liftosaur temporarily could not serve the request", min(delay, 86400)) from None
            raise DeliveryError(f"Liftosaur rejected the request with HTTP {error.code}") from None
        except (OSError, ValueError, RecursionError, http.client.HTTPException):
            raise DeliveryError("Liftosaur did not return valid JSON") from None
        data = reply.get("data") if isinstance(reply, dict) else None
        if not isinstance(data, dict):
            raise DeliveryError("invalid Liftosaur history response")
        return data

    def pages(self, start, end, check_scope):
        query = {"limit": 50, "startDate": start.isoformat(), "endDate": end.isoformat()}
        seen = set()
        for _ in range(50):
            check_scope()
            data = self.fetch("?" + urllib.parse.urlencode(query))
            records, more = data.get("records"), data.get("hasMore")
            if not isinstance(records, list) or len(records) > 50 or type(more) is not bool:
                raise DeliveryError("invalid Liftosaur history page")
            yield from records
            if not more:
                return
            cursor = positive_id(data.get("nextCursor"))
            if cursor in seen:
                raise DeliveryError("Liftosaur history cursor repeated")
            seen.add(cursor)
            query["cursor"] = cursor
        raise DeliveryError("Liftosaur history page limit exceeded")


def sets(line, exercise, category):
    for group in line.split(","):
        if not group.strip():
            continue
        match = SET.fullmatch(group.strip())
        if match is None:
            yield None
            continue
        count, reps, weight, unit, timer = match.groups()
        if int(count) == 0 or int(reps) == 0 or (timer is not None and category != "target"):
            yield None
            continue
        weight = float(weight)
        detail = {"exercise": exercise, "set_type": category, "reps": int(reps),
                  "weight": weight, "weight_unit": unit, "weight_kg": weight * (0.45359237 if unit == "lb" else 1)}
        if timer is not None:
            detail["rest_seconds"] = int(timer)
        yield int(count), detail


def workout_fields(text):
    if not isinstance(text, str) or not 0 < len(text) <= 100_000:
        raise DeliveryError("invalid Liftosaur workout text")
    header, _, tail = text.partition(" / exercises: {")
    fields = header.partition("\n")[0].split(" / ")
    start = instant(fields[0].strip())
    duration = next((field[10:].strip() for field in fields[1:] if field.startswith("duration: ")), "0")
    seconds = duration.removesuffix("s")
    if not seconds.isascii() or not seconds.isdecimal() or len(seconds) > 6 or int(seconds) > 604800:
        raise DeliveryError("invalid Liftosaur workout duration")
    elapsed = datetime.timedelta(seconds=int(seconds))
    try:
        end = start + elapsed
    except OverflowError:
        raise DeliveryError("invalid Liftosaur workout duration") from None
    items, targets, skipped = [], [], 0
    for line in tail.split("}", 1)[0].splitlines():
        parts = line.strip().split(" / ")
        if len(parts) < 2 or not 0 < len(parts[0]) <= 200:
            continue
        groups = [("work", parts[1])]
        groups.extend((kind, part[len(kind) + 2:]) for part in parts[2:]
                      for kind in ("warmup", "target") if part.startswith(kind + ": "))
        for kind, group in groups:
            for result in sets(group, parts[0], kind):
                if result is None:
                    skipped += 1
                    continue
                count, detail = result
                if kind == "target":
                    targets.append({**detail, "set_count": count})
                else:
                    if len(items) + count > MAX_ITEMS:
                        raise DeliveryError("Liftosaur workout exceeds the common 300-item limit")
                    items.extend({"payload": detail} for _ in range(count))
    payload = {"resource_type": "workout", "reported_targets": targets, "unparsed_groups": skipped}
    return start, end, items, payload


class Workouts:
    def __init__(self, records, source):
        self.records, self.source = records, source

    def store(self, entry, window_start, window_end):
        if not isinstance(entry, dict):
            raise DeliveryError("invalid Liftosaur workout")
        upstream = positive_id(entry.get("id"))
        raw = entry.get("text")
        start, end, items, payload = workout_fields(raw)
        if not window_start <= start < window_end or end > window_end:
            return False
        identity = {"source_id": self.source, "source_record_id": f"history:{upstream}"}
        version, items_version = digest(raw), digest(items)
        current = self.records.find(identity)
        prior = current["payload"].get("provenance", {}) if current else {}
        if prior.get("source_version") == version:
            return False
        payload["provenance"] = {**identity, "provider": "liftosaur", "source_version": version,
                                 "items_sha256": items_version}
        fields = {"payload": payload, "occurred_at": end.isoformat()}
        if end > start:
            fields.update(started_at=start.isoformat(), ended_at=end.isoformat())
        if prior.get("items_sha256") != items_version:
            fields["items"] = items
        try:
            if current:
                self.records.write(operation="update_record", id=current["id"],
                                   expected_revision=current["revision"], **fields)
            else:
                self.records.write(operation="create_record", source_identity=identity,
                                   request_key="liftosaur:" + digest(identity), **fields)
        except ErasedSource:
            return False
        return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("origin", "state_db", "record_type", "start", "end"):
        parser.add_argument(name)
    args = parser.parse_args()
    start, end = instant(args.start), instant(args.end)
    if not start < end <= start + datetime.timedelta(days=7):
        raise DeliveryError("Liftosaur history window must be at most seven days")
    provider = Liftosaur(os.getenv("LIFTOSAUR_API_KEY"))
    intake = Intake(args.origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    subject, domain, source = scope
    state = Outbox(args.state_db)
    state.bind("liftosaur_credential", digest(provider.key))
    state.bind("watch_tower_source", (intake.origin, *scope))
    state.bind("record_type", args.record_type)
    records = source_records(intake, subject, domain, args.record_type)

    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the Liftosaur intake source scope changed")

    workouts = Workouts(records, source)
    with state.writer_lock():
        imported = sum(workouts.store(entry, start, end) for entry in provider.pages(start, end, check_scope))
    print(json.dumps({"status": "processed", "changed": imported}))


if __name__ == "__main__":
    try:
        main()
    except RetryLater as error:
        sys.exit(f"{error}. Retry in {math.ceil(error.retry_after)} seconds.")
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not run the Liftosaur collector")
