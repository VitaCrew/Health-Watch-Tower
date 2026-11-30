"""Synchronize allowed Oura documents through Watch Tower's common record tools."""

import datetime
import urllib.parse

from mcp_records import ErasedSource
from oura import COLLECTION, datetime_utc, digest, verify_account
from send import DeliveryError

FIELDS = {
    "sleep": ("day", "type", "total_sleep_duration", "deep_sleep_duration",
              "light_sleep_duration", "rem_sleep_duration", "awake_time", "efficiency",
              "average_heart_rate", "lowest_heart_rate", "average_hrv", "sleep_phase_5_min"),
    "workout": ("day", "activity", "calories", "distance", "intensity", "source"),
    "daily_activity": ("day", "steps", "score", "active_calories", "total_calories",
                       "high_activity_time", "medium_activity_time", "low_activity_time"),
    "daily_sleep": ("day", "score"),
    "daily_readiness": ("day", "score", "temperature_deviation", "temperature_trend_deviation"),
    "daily_stress": ("day", "stress_high", "recovery_high", "day_summary"),
    "daily_spo2": ("day", "spo2_percentage", "breathing_disturbance_index"),
}


class OuraDocuments:
    def __init__(self, provider, access_token, account, records, source):
        self.provider, self.access_token, self.account = provider, access_token, account
        self.records, self.source = records, source

    def verify_account(self):
        verify_account(self.provider, self.token(), self.account)

    def token(self):
        if callable(self.access_token):
            return self.access_token(lambda token: verify_account(self.provider, token, self.account))
        return self.access_token

    @property
    def auth(self):
        return {"Authorization": "Bearer " + self.token()}

    def apply(self, event, outbox):
        change = event["payload"]
        category, identifier = change["resource_type"], change["resource_id"]
        if category not in FIELDS:
            return
        # Outbox events are already authenticated. Exclude path separators and dot segments.
        if not identifier.isascii() or not all(ch.isalnum() or ch in "-_" for ch in identifier):
            raise DeliveryError("invalid Oura document identifier")
        upstream = category + ":" + identifier
        if len(upstream) > 160:
            upstream = category + ":" + digest([category, identifier])
        observed = datetime_utc(event["occurred_at"]).isoformat(timespec="microseconds")
        identity = {"source_id": self.source, "source_record_id": upstream}
        state_key = digest(identity)
        prior = outbox.document_state(state_key)
        retire = change["operation"] == "delete"
        if prior is not None and (prior[1] or prior[0] > observed or (prior[0] == observed and not retire)):
            return
        if retire:
            self.delete(identity)
        else:
            document = self.provider.request_json(
                f"{COLLECTION}/{category}/{urllib.parse.quote(identifier, safe='')}", self.auth)
            if document.get("id") != identifier:
                raise DeliveryError("Oura returned a different document")
            if category == "sleep" and document.get("type") == "deleted":
                self.delete(identity)
                retire = True
            else:
                try:
                    self.upsert(category, document, identifier, identity)
                except ErasedSource:
                    retire = True
        outbox.save_document_state(state_key, observed, retire)

    def delete(self, identity):
        current = self.records.find(identity)
        if current:
            self.records.write(operation="delete_record", id=current["id"],
                               expected_revision=current["revision"])

    def upsert(self, category, document, identifier, identity):
        payload = {"resource_type": category,
                   "observation": {key: document[key] for key in FIELDS[category] if key in document}}
        start_end = {"sleep": ("bedtime_start", "bedtime_end"),
                     "workout": ("start_datetime", "end_datetime")}.get(category)
        if start_end:
            start, end = (datetime_utc(document.get(field)) for field in start_end)
            if end <= start:
                raise DeliveryError("invalid Oura document interval")
            timing = {"occurred_at": end.isoformat(timespec="microseconds"),
                      "started_at": start.isoformat(timespec="microseconds"),
                      "ended_at": end.isoformat(timespec="microseconds")}
        elif document.get("timestamp") is not None:
            timing = {"occurred_at": datetime_utc(document["timestamp"]).isoformat(timespec="microseconds")}
        else:
            try:
                day = datetime.date.fromisoformat(document["day"])
            except (ValueError, KeyError, TypeError):
                raise DeliveryError("Oura daily document has no valid date") from None
            timing = {"occurred_at": day.isoformat() + "T00:00:00.000000+00:00"}
            payload["time_basis"] = "provider_day"
        version = digest([payload, timing])
        payload["provenance"] = {**identity, "provider": "oura", "provider_document_id": identifier,
                                 "source_version": version}
        current = self.records.find(identity)
        if current and current["payload"].get("provenance", {}).get("source_version") == version:
            return
        if current:
            self.records.write(operation="update_record", id=current["id"],
                               expected_revision=current["revision"], payload=payload, **timing)
        else:
            self.records.write(operation="create_record", source_identity=identity,
                               request_key="oura:" + digest(identity), payload=payload, **timing)
