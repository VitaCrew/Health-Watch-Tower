import unittest
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError

import google_calendar_adapter as adapter


class CalendarWorkerTests(unittest.TestCase):
    calendar = "calendar@example.test"
    payload = {"summary": "Review", "start": {"date": "2026-12-04"}, "end": {"date": "2026-12-05"}}

    def absent(self):
        return HTTPError("https://example.test", 404, "Not found", {}, None)

    def test_lost_response_reconciles_existing_event(self):
        event = {
            "id": adapter.fingerprint(self.calendar, "followup"),
            "extendedProperties": {"private": {"watchTowerDigest": adapter.fingerprint(self.payload)}},
        }
        with patch.object(adapter, "request", side_effect=[self.absent(), TimeoutError(), event]) as call:
            result = adapter.ensure_calendar_event(self.calendar, "followup", self.payload, "fixture")
        self.assertEqual(result, {"status": "confirmed", "event_id": event["id"]})
        self.assertEqual(call.call_count, 3)
        self.assertEqual(call.call_args_list[1].args[2]["id"], event["id"])
        self.assertTrue(call.call_args_list[2].args[0].endswith(event["id"]))

    def test_lost_response_with_no_evidence_never_repeats_post(self):
        with patch.object(adapter, "request", side_effect=[self.absent(), TimeoutError(), self.absent()]) as call:
            result = adapter.ensure_calendar_event(self.calendar, "followup", self.payload, "fixture")
        self.assertEqual(result["status"], "unconfirmed")
        self.assertEqual([len(entry.args) for entry in call.call_args_list], [2, 3, 2])

    def test_existing_event_with_new_payload_is_a_conflict(self):
        with patch.object(adapter, "request", return_value={"id": "existing"}) as call:
            result = adapter.ensure_calendar_event(self.calendar, "followup", self.payload, "fixture")
        self.assertEqual(result["status"], "conflict")
        call.assert_called_once()

    def test_reconcile_only_does_not_create_a_missing_event(self):
        with patch.object(adapter, "request", side_effect=self.absent()) as call:
            result = adapter.ensure_calendar_event(
                self.calendar, "followup", self.payload, "fixture", reconcile_only=True,
            )
        self.assertEqual(result["status"], "unconfirmed")
        call.assert_called_once()

    def test_first_record_checks_persisted_identity_with_the_user_token(self):
        args = SimpleNamespace(
            tower="https://tower.test", calendar="primary", domain="personal",
            record_type="calendar.event", source="calendar",
            start="2026-12-04T00:00:00+09:00", end="2026-12-05T00:00:00+09:00",
        )
        event = {"id": "event-1", "etag": "rev1", "start": self.payload["start"],
                 "end": self.payload["end"], "updated": "2026-12-04T00:00:00Z"}
        with (
            patch.dict(adapter.os.environ, {"WATCH_TOWER_USER_TOKEN": "user",
                                            "WATCH_TOWER_SOURCE_TOKEN": "source"}),
            patch.object(adapter, "mcp", side_effect=[
                {"records": []}, {"records": [{"id": "record-1", "revision": 1}]},
            ]) as mcp,
            patch.object(adapter, "request", side_effect=[
                {"id": self.calendar}, {"items": [event]}, {"id": "record-1", "revision": 1},
            ]) as request,
        ):
            result = adapter.import_first(args, "google")
        self.assertEqual(result, {"status": "saved_and_verified", "id": "record-1", "revision": 1})
        self.assertEqual(request.call_args.args[1], "source")
        self.assertEqual(mcp.call_args.args[1:3], ("user", "get_data_records"))
        self.assertEqual(mcp.call_args.args[3]["record_id"], "record-1")
