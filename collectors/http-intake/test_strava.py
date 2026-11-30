import io
import json
import unittest
import urllib.error
import urllib.parse
from unittest.mock import Mock

from mcp_records import ErasedSource, McpRecords
from send import DeliveryError, RetryLater
from strava import ActivityRecords, Strava, timestamp
from test_intake import HttpFixture


def activity(athlete=42):
    return {
        "id": 12345, "athlete": {"id": athlete}, "start_date": "2026-11-30T07:05:00Z",
        "elapsed_time": 1800, "sport_type": "Ride", "name": "Morning Ride", "distance": 12000.0,
        "description": "not needed", "map": {"summary_polyline": "not needed"},
    }


class StravaTests(unittest.TestCase):
    def test_scoped_poll_handles_short_pages_boundary_and_duplicate_activity(self):
        client = Strava("test-credential", 42)
        first = activity()
        first["start_date"] = "2026-11-30T00:00:00Z"
        second = {**activity(), "id": 12346}
        client.fetch = Mock(side_effect=[{"id": 42}, [first], [first, second], []])
        records, scope = Mock(), Mock()
        count = client.collect(timestamp("2026-11-30T00:00:00Z"), timestamp("2026-12-01T00:00:00Z"),
                               records, scope)
        self.assertEqual(count, 2)
        self.assertEqual([call.args[0] for call in records.store.call_args_list], [12345, 12346])
        self.assertEqual(scope.call_count, 4)
        pages = [urllib.parse.parse_qs(urllib.parse.urlsplit(call.args[0]).query)
                 for call in client.fetch.call_args_list[1:]]
        self.assertEqual([page["page"] for page in pages], [["1"], ["2"], ["3"]])
        self.assertEqual(int(pages[0]["after"][0]), int(timestamp(first["start_date"]).timestamp()) - 1)

    def test_refuses_activity_for_wrong_athlete(self):
        client = Strava("test-credential", 42)
        client.fetch = Mock(side_effect=[{"id": 42}, [activity(43)]])
        records = Mock()
        with self.assertRaisesRegex(DeliveryError, "different athlete"):
            client.collect(timestamp("2026-11-30T00:00:00Z"), timestamp("2026-12-01T00:00:00Z"),
                           records, Mock())
        records.store.assert_not_called()

    def test_rate_limit_preserves_provider_retry_delay(self):
        client = Strava("test-credential", 42, sleep=Mock())
        client.http.open = Mock(side_effect=urllib.error.HTTPError(
            "https://www.strava.com/api/v3/athlete", 429, "throttled",
            {"Retry-After": "800"}, io.BytesIO(b""),
        ))
        with self.assertRaises(RetryLater) as raised:
            client.verify_athlete()
        self.assertEqual(raised.exception.retry_after, 800)
        client.sleep.assert_not_called()

    def test_common_mcp_create_uses_scoped_source_identity_and_excludes_raw_payload(self):
        def result(content):
            return (200, {}, {"id": 1, "result": {"structuredContent": content}})

        fixture = HttpFixture([result({"records": []}), result({"id": "record-1", "revision": 1})])
        self.addCleanup(fixture.close)
        records = McpRecords(fixture.url, "token", "fixture-subject", "tracking", "activity")
        item = activity()
        ActivityRecords(records, "bicycle").store(item["id"], timestamp(item["start_date"]), 1800, item)
        queries = [json.loads(body)["params"] for _, _, body in fixture.requests]
        self.assertEqual([call["name"] for call in queries], ["get_data_records", "write_data_record"])
        write = queries[1]["arguments"]
        self.assertEqual(write["source_identity"], {"source_id": "bicycle", "source_record_id": "activity:12345"})
        self.assertEqual(write["occurred_at"], "2026-11-30T07:35:00+00:00")
        self.assertEqual(write["payload"]["observation"], {
            "sport_type": "Ride", "elapsed_seconds": 1800, "title": "Morning Ride", "distance_meters": 12000.0,
        })
        self.assertEqual(len(set(fixture.subject_preconditions)), 1)
        self.assertIsNotNone(fixture.subject_preconditions[0])

    def test_repeat_correction_and_erasure(self):
        item = activity()
        began = timestamp(item["start_date"])
        records = Mock()
        importer = ActivityRecords(records, "bicycle")
        records.find.return_value = None
        importer.store(item["id"], began, 1800, item)
        fields = records.write.call_args.kwargs
        records.find.return_value = {"id": "record-1", "revision": 1, "payload": fields["payload"]}
        importer.store(item["id"], began, 1800, item)
        records.write.assert_called_once()
        importer.store(item["id"], began, 1800, {**item, "name": "New name"})
        self.assertEqual(records.write.call_args.kwargs["operation"], "update_record")
        self.assertEqual(records.write.call_args.kwargs["expected_revision"], 1)
        records.find.return_value = None
        records.write.side_effect = ErasedSource()
        importer.store(item["id"], began, 1800, item)
        self.assertEqual(records.write.call_args.kwargs["request_key"], fields["request_key"])
