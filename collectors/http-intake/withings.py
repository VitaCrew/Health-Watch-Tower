"""Poll Withings measurements and session summaries for one authorized account."""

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
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from mcp_records import ErasedSource, source_records
from oauth_tokens import RotatingTokens, WrongAccount, expiring_token_pair
from outbox import Outbox
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, RetryLater, retry_delay
from withings_sleep_series import samples as sleep_samples
from withings_activity_series import DAY, UTC, samples as activity_samples
from withings_ecg import HEART_ENDPOINT, recording as ecg_recording, waveform as ecg_waveform

MAX_RESPONSE = 4 * 1024 * 1024
API = "https://wbsapi.withings.net"
SLEEP_FIELDS = {
    "total_timeinbed": "time_in_bed_seconds", "total_sleep_time": "total_sleep_seconds",
    "asleepduration": "asleep_seconds", "deepsleepduration": "deep_sleep_seconds",
    "lightsleepduration": "light_sleep_seconds", "remsleepduration": "rem_sleep_seconds",
    "wakeupduration": "awake_seconds", "sleep_latency": "sleep_latency_seconds",
    "wakeup_latency": "wake_latency_seconds", "wakeupcount": "wake_count",
    "out_of_bed_count": "out_of_bed_count", "waso": "wake_after_sleep_onset_seconds",
    "hr_average": "average_heart_rate_bpm", "hr_min": "minimum_heart_rate_bpm",
    "hr_max": "maximum_heart_rate_bpm", "rr_average": "average_respiration_per_minute",
    "rr_min": "minimum_respiration_per_minute", "rr_max": "maximum_respiration_per_minute",
    "sleep_efficiency": "sleep_efficiency", "sleep_score": "sleep_score",
    "snoring": "snoring_seconds", "snoringepisodecount": "snoring_episode_count",
    "rmssd_start_avg": "average_start_rmssd_ms", "rmssd_end_avg": "average_end_rmssd_ms",
}
WORKOUT_FIELDS = {
    "calories": "calories_kcal", "distance": "distance_meters", "steps": "step_count",
    "elevation": "floors_climbed", "hr_average": "average_heart_rate_bpm",
    "hr_min": "minimum_heart_rate_bpm", "hr_max": "maximum_heart_rate_bpm",
    "spo2_average": "average_spo2_percent", "pool_laps": "swimming_lap_count",
    "strokes": "swimming_stroke_count", "manual_distance": "manual_distance_meters",
    "manual_calories": "manual_calories_kcal", "pause_duration": "manual_pause_seconds",
    "algo_pause_duration": "device_pause_seconds",
    **{f"hr_zone_{i}": f"heart_rate_zone_{i}_seconds" for i in range(4)},
}
SUMMARIES = {
    "sleep": ("/v2/sleep", "getsummary", SLEEP_FIELDS),
    "workout": ("/v2/measure", "getworkouts", WORKOUT_FIELDS),
}
DAILY_FIELDS = {
    "steps": "step_count", "distance": "distance_meters", "elevation": "floors_climbed",
    "soft": "light_activity_seconds", "moderate": "moderate_activity_seconds",
    "intense": "intense_activity_seconds", "active": "active_seconds",
    "calories": "active_calories_kcal", "totalcalories": "total_calories_kcal",
    "hr_average": "average_heart_rate_bpm", "hr_min": "minimum_heart_rate_bpm",
    "hr_max": "maximum_heart_rate_bpm",
    **{f"hr_zone_{i}": f"heart_rate_zone_{i}_seconds" for i in range(4)},
}
SERIES_SETTINGS = {"sleep": "WITHINGS_SLEEP_SERIES_KIND", "activity": "WITHINGS_ACTIVITY_SERIES_KIND",
                   "ecg": "WITHINGS_ECG_SERIES_KIND"}
MEASURES = {
    1: ("weight", "kg"), 4: ("height", "m"), 5: ("fat_free_mass", "kg"),
    6: ("body_fat", "%"), 8: ("fat_mass", "kg"),
    9: ("blood_pressure_diastolic", "mmHg"), 10: ("blood_pressure_systolic", "mmHg"),
    11: ("standing_heart_rate", "bpm"), 12: ("temperature", "celsius"),
    54: ("oxygen_saturation", "%"), 71: ("body_temperature", "celsius"),
    73: ("skin_temperature", "celsius"), 76: ("muscle_mass", "kg"),
    77: ("body_water_mass", "kg"), 88: ("bone_mass", "kg"),
    91: ("pulse_wave_velocity", "m/s"), 119: ("blood_glucose", "mg/dL"),
    123: ("vo2_max", "mL/(kg·min)"), 155: ("vascular_age", "years"),
    168: ("extracellular_water_mass", "kg"), 169: ("intracellular_water_mass", "kg"),
    170: ("visceral_fat_index", "index"), 226: ("basal_metabolic_rate", "kcal/day"),
    227: ("metabolic_age", "years"),
}


def body_of(data):
    if not isinstance(data, dict) or type(data.get("status")) is not int:
        raise DeliveryError("invalid Withings acknowledgement")
    if data["status"] == 601:
        raise RetryLater("Withings rate limit reached", 300)
    if data["status"] != 0 or not isinstance(data.get("body"), dict):
        raise DeliveryError("Withings rejected the request")
    return data["body"]


class WithingsTokens(RotatingTokens):
    provider = "Withings"
    account_field = "userid"
    token_url = "https://wbsapi.withings.net/v2/oauth2"
    refresh_action = "requesttoken"

    def refreshed_pair(self, data):
        body = body_of(data)
        account = body.get("userid")
        if type(account) not in (int, str) or str(account) != self.account:
            raise WrongAccount("Withings returned a different account on refresh")
        return expiring_token_pair(body, self.clock())


def digest(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(body.encode()).hexdigest()


def date_time(value):
    try:
        parsed = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.utcoffset() is not None:
            return parsed.astimezone(datetime.timezone.utc)
    except (ValueError, OverflowError):
        pass
    raise DeliveryError("use timezone-qualified timestamps for the Withings collection window")


def normalized_group(group):
    if not isinstance(group, dict):
        raise DeliveryError("invalid Withings measurement group")
    group_id, date, raw = group.get("grpid"), group.get("date"), group.get("measures")
    if (type(group_id) is not int or not 0 < group_id < 2**63
            or type(date) is not int or not 0 <= date <= 253402300799
            or not isinstance(raw, list) or len(raw) > 128):
        raise DeliveryError("invalid Withings measurement group")
    metrics = {}
    for measure in raw:
        if not isinstance(measure, dict) or type(measure.get("type")) is not int:
            raise DeliveryError("invalid Withings metric")
        metric_type = measure["type"]
        if metric_type not in MEASURES:
            continue
        mantissa, exponent = measure.get("value"), measure.get("unit")
        if (type(mantissa) is not int or not -2**63 <= mantissa < 2**63
                or type(exponent) is not int or not -12 <= exponent <= 12):
            raise DeliveryError("invalid Withings metric value")
        name, unit = MEASURES[metric_type]
        if name in metrics:
            raise DeliveryError("Withings returned the same metric twice in a group")
        metrics[name] = {"value": mantissa * 10.0**exponent, "unit": unit}
    return group_id, date, metrics


class Withings:
    def __init__(self, token, *, sleep=time.sleep):
        self.token, self.sleep = token, sleep
        self.http = urllib.request.build_opener(NoRedirect())

    def page(self, start, end, offset):
        return self.request("/measure", {
            "action": "getmeas", "category": 1, "startdate": start, "enddate": end, "offset": offset,
        })

    def request(self, path, fields):
        form = urllib.parse.urlencode(fields).encode()
        request = urllib.request.Request(API + path, form, {
            "Authorization": "Bearer " + self.token, "Content-Type": "application/x-www-form-urlencoded",
        })
        for attempt in range(3):
            delay = 2**attempt
            try:
                with self.http.open(request, timeout=15) as response:
                    raw = response.read(MAX_RESPONSE + 1)
                if len(raw) > MAX_RESPONSE:
                    raise DeliveryError("Withings page exceeds the collector limit")
                return body_of(json.loads(raw))
            except urllib.error.HTTPError as error:
                with error:
                    delay = retry_delay(error.headers.get("Retry-After"), delay)
                    if error.code == 429:
                        raise RetryLater("Withings rate limit reached", min(max(delay, 1), 86400)) from None
                    if error.code not in RETRYABLE:
                        raise DeliveryError(f"Withings rejected the request (HTTP {error.code})") from None
            except (OSError, ValueError, RecursionError, http.client.HTTPException):
                pass
            if attempt == 2 or delay > 30:
                raise RetryLater("Withings did not acknowledge the page", min(delay, 86400))
            self.sleep(delay)
        raise AssertionError("Withings retry loop exhausted")

    def collect(self, start, end, records, source, check_scope, stream="measurement", series=None):
        if not start < end <= start + datetime.timedelta(days=7):
            raise DeliveryError("Withings collection windows must be at most seven days")
        if stream == "activity":
            return self.collect_activity(start, end, records, source, check_scope, series)
        if stream == "daily":
            return self.collect_daily(start, end, records, source, check_scope)
        if stream == "ecg":
            return self.collect_ecg(start, end, records, source, check_scope, series)
        if stream != "measurement":
            return self.collect_summaries(start, end, records, source, check_scope, stream, series)
        first, last = start.timestamp(), end.timestamp()
        pages = self.rows(lambda offset: self.page(math.floor(first), math.ceil(last), offset),
                          "measuregrps", check_scope)
        written = 0
        for row in pages:
            group, date, metrics = normalized_group(row)
            if first <= date < last and metrics:
                at = datetime.datetime.fromtimestamp(date, datetime.timezone.utc).isoformat()
                written += import_record(records, source, f"measurement-group:{group}", {"occurred_at": at},
                                         {"resource_type": "measurement_group", "metrics": metrics})
        return written

    def rows(self, fetch, key, check_scope):
        offset = 0
        for _ in range(32):
            check_scope()
            page = fetch(offset)
            rows, more = page.get(key), page.get("more", 0)
            if (not isinstance(rows, list) or len(rows) > 10000
                    or type(more) not in (bool, int) or more not in (0, 1)):
                raise DeliveryError("invalid Withings page")
            yield from rows
            if not more:
                return
            next_offset = page.get("offset")
            if type(next_offset) is not int or not offset < next_offset < 2**63:
                raise DeliveryError("invalid Withings measurement offset")
            offset = next_offset
        raise DeliveryError("Withings pagination exceeded the limit")

    def collect_summaries(self, start, end, records, source, check_scope, stream, series):
        path, action, fields = SUMMARIES[stream]
        margin = datetime.timedelta(days=1)
        params = {"action": action, "startdateymd": (start - margin).date().isoformat(),
                  "enddateymd": (end + margin).date().isoformat()}
        # The sleep API returns only the summary fields requested here.
        if stream == "sleep":
            params["data_fields"] = ",".join(fields)
        rows = self.rows(lambda offset: self.request(path, {**params, "offset": offset}), "series", check_scope)
        written = 0
        for row in rows:
            identity, began, ended, summary = normalized_summary(row, stream, fields)
            if start <= ended < end:
                timing = {"started_at": began.isoformat(), "ended_at": ended.isoformat(),
                          "occurred_at": ended.isoformat()}
                if series is None:
                    written += import_record(records, source, identity, timing, summary)
                else:
                    samples = sleep_samples(self, began, ended, identity, summary.get("provider_model_id"), check_scope)
                    written += import_snapshot(records, source, identity, timing, summary, series, samples)
        return written

    def collect_activity(self, start, end, records, source, check_scope, series):
        if series is None:
            raise DeliveryError("set WITHINGS_ACTIVITY_SERIES_KIND to a parent-linked series")
        day = start.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        now = datetime.datetime.now(UTC)
        written = 0
        while day < min(end, now):
            next_day = day + DAY
            first, last = int(day.timestamp()), int(min(next_day, now).timestamp())
            if first < last:
                check_scope()
                samples = activity_samples(self, first, last)
                date = day.date().isoformat()
                written += import_snapshot(
                    records, source, f"activity:{date}", {"occurred_at": day.isoformat()},
                    {"resource_type": "intraday_activity", "date": date}, series, samples,
                    create_missing=bool(samples),
                )
            day = next_day
        return written

    def collect_daily(self, start, end, records, source, check_scope):
        params = {"action": "getactivity", "startdateymd": (start.astimezone(UTC) - DAY).date().isoformat(),
                  "enddateymd": (end.astimezone(UTC) + DAY).date().isoformat(),
                  "data_fields": ",".join(DAILY_FIELDS)}
        rows = self.rows(lambda offset: self.request("/v2/measure", {**params, "offset": offset}),
                         "activities", check_scope)
        written = 0
        for row in rows:
            began, ends, data = normalized_daily(row)
            if began < end and start < ends:
                written += import_record(records, source, "daily-activity:" + data["date"],
                                         {"occurred_at": began.isoformat()}, data)
        return written

    def collect_ecg(self, start, end, records, source, check_scope, series):
        if series is None:
            raise DeliveryError("set WITHINGS_ECG_SERIES_KIND to a parent-linked series")
        params = {"action": "list", "startdate": math.floor(start.timestamp()),
                  "enddate": math.ceil(end.timestamp())}
        rows = self.rows(lambda offset: self.request(HEART_ENDPOINT, {**params, "offset": offset}),
                         "series", check_scope)
        seen = set()
        written = 0
        for row in rows:
            entry = ecg_recording(row)
            if entry is None:
                continue
            signal_id, at, metadata = entry
            if not start <= at < end or signal_id in seen:
                continue
            seen.add(signal_id)
            check_scope()
            body = self.request(HEART_ENDPOINT, {"action": "get", "signalid": signal_id})
            samples, signal = ecg_waveform(body, at, signal_id)
            written += import_snapshot(records, source, f"ecg:{signal_id}", {"occurred_at": at.isoformat()},
                                       {**metadata, **signal}, series, samples)
        return written


def normalized_daily(row):
    if not isinstance(row, dict):
        raise DeliveryError("invalid Withings daily activity")
    try:
        local_date = datetime.date.fromisoformat(row["date"])
        if row["date"] != local_date.isoformat():
            raise ValueError()
        zone = ZoneInfo(row["timezone"])
        began = datetime.datetime.combine(local_date, datetime.time.min, zone).astimezone(UTC)
        ends = datetime.datetime.combine(local_date + DAY, datetime.time.min, zone).astimezone(UTC)
    except (KeyError, TypeError, ValueError, ZoneInfoNotFoundError, OverflowError):
        raise DeliveryError("Withings daily activity requires a valid date and IANA timezone") from None
    metrics = {name: row[field] for field, name in DAILY_FIELDS.items()
               if type(row.get(field)) in (int, float) and 0 <= row[field] <= 10**12}
    return began, ends, {"resource_type": "daily_activity", "date": local_date.isoformat(),
                         "timezone": zone.key, "metrics": metrics}


def import_snapshot(records, source, identity, timing, data, series, samples, *, create_missing=True):
    intake, kind = series
    data = {**data, "series_snapshot": digest(samples)}
    prefix = {"sleep": "withings-sleep:", "intraday_activity": "withings-activity:", "ecg": "withings-ecg:"}[
        data["resource_type"]
    ]

    def save_series(revision):
        intake.send("series", {"kind": kind, "parent_source_record_id": identity,
                              "request_key": prefix + digest([identity, revision]),
                              "snapshot_revision": revision, "samples": samples})

    return import_record(records, source, identity, timing, data, save_series, create_missing=create_missing)


def normalized_summary(row, stream, fields):
    if not isinstance(row, dict):
        raise DeliveryError("invalid Withings session")
    record_id, start, end = (row.get(key) for key in ("id", "startdate", "enddate"))
    if type(record_id) is int and 0 < record_id < 2**63:
        record_id = str(record_id)
    if (not isinstance(record_id, str) or not 0 < len(record_id) <= 128
            or not record_id.isascii() or not record_id.isprintable() or record_id.strip() != record_id
            or type(start) is not int or type(end) is not int or not 0 <= start < end <= 253402300799
            or end - start > 7 * 86400):
        raise DeliveryError("invalid Withings session identity or interval")
    data = row.get("data")
    if not isinstance(data, dict):
        raise DeliveryError("invalid Withings session summary")
    metrics = {name: data[field] for field, name in fields.items()
               if type(data.get(field)) in (int, float) and 0 <= data[field] <= 10**12}
    summary = {"resource_type": stream, "duration_seconds": end - start, "metrics": metrics}
    category = row.get("category")
    if stream == "workout" and type(category) is int and 0 <= category < 2**31:
        summary["provider_activity_category"] = category
    model = row.get("model_id")
    if type(model) is int and 0 <= model < 2**31:
        summary["provider_model_id"] = model
    utc = datetime.timezone.utc
    return (
        f"{stream}:{record_id}", datetime.datetime.fromtimestamp(start, utc),
        datetime.datetime.fromtimestamp(end, utc), summary,
    )


def import_record(records, source, record_id, timing, data, save_series=None, *, create_missing=True):
    identity = {"source_id": source, "source_record_id": record_id}
    version = (digest([timing["occurred_at"], data["metrics"]])
               if data["resource_type"] == "measurement_group" else digest([timing, data]))
    payload = {**data, "provenance": {**identity, "provider": "withings", "source_version": version}}
    try:
        current = records.find(identity)
        changed = 1
        if current is None:
            if not create_missing:
                return 0
            saved = records.write(operation="create_record", source_identity=identity,
                                  request_key="withings:" + digest(identity), payload=payload, **timing)
        elif current["payload"].get("provenance", {}).get("source_version") != version:
            saved = records.write(operation="update_record", id=current["id"], expected_revision=current["revision"],
                                  payload=payload, **timing)
        else:
            changed, saved = 0, current
        if save_series is not None:
            save_series(saved["revision"])
        return changed
    except ErasedSource:
        return 0


def main():
    if len(sys.argv) not in (6, 7):
        raise DeliveryError("usage: python withings.py WATCH_TOWER_ORIGIN STATE_DB RECORD_TYPE START_RFC3339 END_RFC3339 [measurement|sleep|workout|activity|daily|ecg]")
    origin, state_path, record_type, start, end = sys.argv[1:6]
    stream = sys.argv[6] if len(sys.argv) == 7 else "measurement"
    if stream not in ("measurement", "activity", "daily", "ecg", *SUMMARIES):
        raise DeliveryError("unknown Withings collection stream")
    start, end = date_time(start), date_time(end)
    account = configured_account()
    intake, scope, state, tokens, records = configure(origin, state_path, record_type, stream, account)
    with state.writer_lock():
        count = sync_window(intake, scope, tokens, records, stream, start, end)
    counter = {"measurement": "measurement_groups_written", "activity": "activity_days_written",
               "daily": "daily_summaries_written", "ecg": "ecg_recordings_written"}.get(
        stream, "summaries_written",
    )
    print(json.dumps({"status": "processed", counter: count}))


def configured_account():
    account = os.getenv("WITHINGS_USER_ID", "")
    if not account.isascii() or not account.isdecimal() or len(account) > 20 or account.startswith("0"):
        raise DeliveryError("set WITHINGS_USER_ID to the authorized account ID")
    return account


def configure(origin, state_path, record_type, stream, account):
    if stream in ("activity", "ecg") and not os.getenv(SERIES_SETTINGS[stream]):
        raise DeliveryError(f"set {SERIES_SETTINGS[stream]} to a parent-linked series")
    token_file = os.getenv("WITHINGS_TOKEN_FILE")
    if not token_file:
        raise DeliveryError("set WITHINGS_TOKEN_FILE to the account-bound OAuth token file")
    intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    subject, domain, source = scope
    state = Outbox(state_path)
    if os.path.samefile(state_path, token_file):
        raise DeliveryError("use a separate file for Withings OAuth credentials")
    state.bind("withings_account", account)
    state.bind("watch_tower_source", (intake.origin, *scope))
    state.bind("record_type", record_type)
    state.bind("withings_stream", stream)
    records = source_records(intake, subject, domain, record_type)
    tokens = WithingsTokens(token_file, os.getenv("WITHINGS_CLIENT_ID"), os.getenv("WITHINGS_CLIENT_SECRET"), account)
    return intake, scope, state, tokens, records


def sync_window(intake, scope, tokens, records, stream, start, end):
    def check_scope():
        if intake.source_scope() != scope:
            raise DeliveryError("the Withings intake source scope changed")

    check_scope()
    # Withings returns the verified user ID in the OAuth response itself.
    token = tokens.get_access(lambda _: None)
    kind = SERIES_SETTINGS.get(stream)
    kind = os.getenv(kind) if kind else None
    series = (intake, kind) if kind else None
    return Withings(token).collect(start, end, records, scope[2], check_scope, stream, series)


if __name__ == "__main__":
    try:
        main()
    except RetryLater as error:
        sys.exit(f"{error}. Retry in {math.ceil(error.retry_after)} seconds.")
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not run the Withings collector")
