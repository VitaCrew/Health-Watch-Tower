"""Normalize Withings ECG recordings for the common record and series APIs."""

import datetime

from send import DeliveryError

HEART_ENDPOINT = "/v2/heart"
CHUNK_POINTS = 256
UTC = datetime.timezone.utc


def recording(row):
    if not isinstance(row, dict):
        raise DeliveryError("invalid Withings ECG recording")
    ecg = row.get("ecg")
    if ecg is None:
        return None
    if not isinstance(ecg, dict):
        raise DeliveryError("invalid Withings ECG metadata")
    signal_id = ecg.get("signalid")
    if signal_id is None:
        return None
    epoch = row.get("timestamp")
    if (type(signal_id) is not int or not 0 < signal_id < 2**63
            or type(epoch) is not int or not 0 <= epoch <= 253402300799):
        raise DeliveryError("invalid Withings ECG identity or timestamp")
    metadata = {"resource_type": "ecg"}
    for field, name in (("afib", "provider_afib_code"), ("model", "provider_model_code")):
        value = ecg.get(field, row.get(field))
        if type(value) is int and 0 <= value < 2**31:
            metadata[name] = value
    pressure = row.get("bloodpressure")
    if isinstance(pressure, dict):
        for name, target in (("systole", "systolic_mmhg"), ("diastole", "diastolic_mmhg")):
            value = pressure.get(name)
            if type(value) in (int, float) and 0 <= value <= 1000:
                metadata[target] = value
    return signal_id, datetime.datetime.fromtimestamp(epoch, UTC), metadata


def waveform(data, at, signal_id):
    points, frequency = data.get("signal"), data.get("sampling_frequency")
    if (not isinstance(points, list) or not 0 < len(points) <= 24000
            or type(frequency) is not int or not 0 < frequency <= 100000
            or any(type(value) is not int or not -2**63 <= value < 2**63 for value in points)):
        raise DeliveryError("invalid Withings ECG waveform")
    chunks = []
    for offset in range(0, len(points), CHUNK_POINTS):
        timestamp = at + datetime.timedelta(microseconds=offset * 1_000_000 // frequency)
        chunks.append({"occurred_at": timestamp.isoformat(), "sample_key": f"ecg:{signal_id}:{offset}",
                       "value": {"sample_offset": offset, "microvolts": points[offset:offset + CHUNK_POINTS]}})
    return chunks, {"sampling_frequency_hz": frequency, "sample_count": len(points)}
