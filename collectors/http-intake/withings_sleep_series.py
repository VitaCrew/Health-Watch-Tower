"""Normalize Withings sleep stages and telemetry outside Watch Tower."""

import datetime
import hashlib

from send import DeliveryError

FIELDS = {
    "hr": "heart_rate_bpm",
    "rr": "respiration_per_minute",
    "snoring": "snoring_seconds",
    "sdnn_1": "sdnn_ms",
    "rmssd": "rmssd_ms",
    "hrv_quality": "hrv_quality",
    "mvt_score": "movement_score",
    "chest_movement_rate": "chest_movements_per_minute",
    "withings_index": "breathing_events_per_hour",
    "breathing_sounds": "breathing_sounds_seconds",
}
STAGES = {0: "awake", 15: "awake", 1: "light", 2: "deep", 3: "rem"}
UTC = datetime.timezone.utc


def samples(provider, began, ended, session_id, model, check_scope):
    first, last = int(began.timestamp()), int(ended.timestamp())
    key = "sleep:" + hashlib.sha256(session_id.encode()).hexdigest()
    values = {}
    for start in range(first, last, 86400):
        finish = min(start + 86400, last)
        check_scope()
        data = provider.request("/v2/sleep", {
            "action": "get", "startdate": start, "enddate": finish, "data_fields": ",".join(FIELDS),
        }).get("series")
        if isinstance(data, dict):
            data = [data] if data else []
        if not isinstance(data, list) or len(data) > 10000:
            raise DeliveryError("invalid Withings sleep detail page")
        for segment in data:
            add_segment(values, segment, start, finish, first, last, model)
    return [
        {"occurred_at": datetime.datetime.fromtimestamp(at, UTC).isoformat(),
         "sample_key": key, "value": value}
        for at, value in sorted(values.items())
    ]


def add_segment(values, segment, start, finish, first, last, model):
    if not isinstance(segment, dict):
        raise DeliveryError("invalid Withings sleep segment")
    observed_model = segment.get("model_id")
    if model is not None and observed_model is not None and model != observed_model:
        return
    begin, end = segment.get("startdate"), segment.get("enddate")
    if type(begin) is not int or type(end) is not int or begin >= end:
        raise DeliveryError("invalid Withings sleep segment interval")
    if not (begin < finish and start < end):
        return
    stage = segment.get("state")
    if type(stage) is int and stage in STAGES and start <= max(first, begin) < finish:
        at = max(first, begin)
        put(values, at, "stage", {"name": STAGES[stage], "duration_seconds": min(last, end) - at})
    for upstream, name in FIELDS.items():
        readings = segment.get(upstream)
        if not isinstance(readings, dict):
            continue
        for raw_time, value in readings.items():
            if (not isinstance(raw_time, str) or not raw_time.isascii()
                    or not raw_time.isdecimal() or len(raw_time) > 12):
                continue
            at = int(raw_time)
            if (start <= at < finish and begin <= at < end and type(value) in (int, float)
                    and 0 <= value <= 10**12):
                put(values, at, name, value)


def put(values, at, field, value):
    point = values.setdefault(at, {})
    if field in point and point[field] != value:
        raise DeliveryError("Withings returned conflicting values for a sleep sample")
    point[field] = value
