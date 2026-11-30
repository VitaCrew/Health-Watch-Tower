import datetime
import unittest
from urllib.error import HTTPError
from unittest.mock import Mock

from mcp_records import ErasedSource
from polar import Polar, normalize_exercise, utc_time
from send import DeliveryError, RetryLater


class PolarTests(unittest.TestCase):
    def setUp(self):
        self.item = {"id": "abc", "start_time": "2026-11-30T01:12:30", "start_time_utc_offset": 120,
                     "upload_time": "2026-11-30T02:00:00Z", "duration": "PT1M1.125S", "sport": "RUNNING",
                     "distance": 0, "heart_rate": {"average": 132, "maximum": 150},
                     "heart_rate_zones": [{"index": 1, "in-zone": "PT55S", "lower-limit": 100,
                                           "upper-limit": 140}]}
        self.start = utc_time("2026-11-29T00:00:00Z")
        self.end = self.start + datetime.timedelta(days=2)

    def test_normalize_fractional_duration_and_timezone(self):
        _, began, ended, _, metrics = normalize_exercise(self.item)
        self.assertEqual(began.isoformat(), "2026-11-29T23:12:30+00:00")
        self.assertEqual((ended - began).total_seconds(), 61.125)
        self.assertEqual(metrics["distance_meters"], 0)
        self.assertEqual(metrics["heart_rate_zones"], [
            {"index": 1, "duration_seconds": 55, "lower_bpm": 100, "upper_bpm": 140},
        ])

    def test_revision_replay_old_upload_and_erase(self):
        provider = Polar("fixture", 42)
        provider.fetch = Mock(side_effect=lambda path: {"polar-user-id": 42}
                              if path == "/users/42" else [self.item])
        records = Mock()
        records.find.return_value = None
        scope = Mock()
        self.assertEqual(provider.collect(self.start, self.end, records, "source", scope), 1)
        created = records.write.call_args.kwargs
        self.assertEqual(created["source_identity"]["source_record_id"], "exercise:abc")
        records.find.return_value = {"id": "record", "revision": 2, "payload": created["payload"]}
        records.write.reset_mock()
        self.assertEqual(provider.collect(self.start, self.end, records, "source", scope), 0)
        self.item.update(distance=10, upload_time="2026-11-29T03:00:00Z")
        self.assertEqual(provider.collect(self.start, self.end, records, "source", scope), 0)
        records.write.assert_not_called()
        self.item["upload_time"] = "2026-11-30T03:00:00Z"
        self.assertEqual(provider.collect(self.start, self.end, records, "source", scope), 1)
        self.assertEqual(records.write.call_args.kwargs["expected_revision"], 2)
        records.find.return_value = None
        records.write.side_effect = ErasedSource("erased")
        self.assertEqual(provider.collect(self.start, self.end, records, "source", scope), 0)
        self.assertEqual(records.write.call_args.kwargs["request_key"], created["request_key"])

    def test_wrong_account_and_revoked_scope_stop_collection(self):
        provider = Polar("fixture", 42)
        provider.fetch = Mock(return_value={"polar-user-id": 99})
        records = Mock()
        with self.assertRaisesRegex(DeliveryError, "confirm the configured account"):
            provider.collect(self.start, self.end, records, "source", Mock())
        provider.fetch.assert_called_once_with("/users/42")
        provider.fetch.reset_mock()
        with self.assertRaisesRegex(DeliveryError, "revoked"):
            provider.collect(self.start, self.end, records, "source", Mock(side_effect=DeliveryError("revoked")))
        provider.fetch.assert_not_called()
        self.item["polar_user"] = "https://www.polaraccesslink.com/v3/users/99"
        provider.fetch.side_effect = [{"polar-user-id": 42}, [self.item]]
        with self.assertRaisesRegex(DeliveryError, "different account"):
            provider.collect(self.start, self.end, records, "source", Mock())
        records.write.assert_not_called()

    def test_rate_limit_honors_the_exhausted_quota(self):
        provider = Polar("fixture", 42, sleep=Mock())
        provider.http = Mock()
        provider.http.open.side_effect = HTTPError(
            "https://example.invalid", 429, "too many requests",
            {"RateLimit-Reset": "18,3600", "RateLimit-Usage": "100,75", "RateLimit-Limit": "100,100"}, None,
        )
        with self.assertRaises(RetryLater) as outcome:
            provider.fetch("/exercises")
        self.assertEqual(outcome.exception.retry_after, 18)
        provider.http.open.assert_called_once()
        provider.sleep.assert_not_called()
