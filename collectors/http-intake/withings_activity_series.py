"""Normalize timestamped Withings activity samples outside Watch Tower."""

import datetime

from send import DeliveryError

FIELDS = {
    "steps": ("step_count", 0, 10**7),
    "distance": ("distance_meters", 0, 10**7),
    "elevation": ("elevation_meters", -100000, 100000),
    "calories": ("calories_kcal", 0, 10**6),
    "duration": ("duration_seconds", 0, 86400),
    "heart_rate": ("heart_rate_bpm", 1, 350),
    "spo2_auto": ("spo2_percent", 0, 100),
    "rr": ("respiration_per_minute", 0, 350),
    "rmssd": ("rmssd_ms", 0, 10000),
    "sdnn1": ("sdnn_ms", 0, 10000),
    "stroke": ("swimming_stroke_count", 0, 10**6),
    "pool_lap": ("swimming_lap_count", 0, 10**6),
    "core_body_temperature": ("core_body_temperature_celsius", 0, 100),
    "hrv_quality": ("hrv_quality", 0, 100),
}
UTC = datetime.timezone.utc
DAY = datetime.timedelta(days=1)


def timestamp(value):
    return datetime.datetime.fromtimestamp(value, UTC).isoformat()


def samples(provider, start, end):
    response = provider.request("/v2/measure", {
        "action": "getintradayactivity", "startdate": start, "enddate": end,
    }).get("series")
    if response == []:
        return []
    if not isinstance(response, dict) or len(response) > 10_000:
        raise DeliveryError("invalid Withings intraday series")
    points = {}
    for key, sample in response.items():
        if not key.isascii() or not key.isdecimal() or len(key) > 12:
            raise DeliveryError("invalid Withings activity sample timestamp")
        at = int(key)
        if not start <= at < end:
            continue
        if at in points or not isinstance(sample, dict):
            raise DeliveryError("invalid Withings activity sample")
        points[at] = {
            name: sample[field] for field, (name, minimum, maximum) in FIELDS.items()
            if type(sample.get(field)) in (int, float) and minimum <= sample[field] <= maximum
        }
    return [{"occurred_at": timestamp(at), "sample_key": "activity", "value": value}
            for at, value in sorted(points.items()) if value]
