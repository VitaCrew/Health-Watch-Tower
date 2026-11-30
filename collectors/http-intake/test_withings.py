import datetime
import json
import tempfile
import unittest
import urllib.parse
from pathlib import Path
from unittest.mock import Mock

from mcp_records import ErasedSource
from oauth_tokens import WrongAccount
from send import DeliveryError, RetryLater
from withings import Withings, WithingsTokens, body_of, normalized_group
from withings_sleep_series import samples as sleep_samples
from withings_ecg import waveform


class Response:
    def __init__(self, data):
        self.data = data

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, limit):
        return json.dumps(self.data).encode()[:limit]


class WithingsTest(unittest.TestCase):
    def setUp(self):
        self.start = datetime.datetime(2026, 11, 25, tzinfo=datetime.timezone.utc)
        self.end = self.start + datetime.timedelta(days=1)
        self.group = {"grpid": 42, "date": int(self.start.timestamp()), "measures": [
            {"type": 1, "value": 72400, "unit": -3},
            {"type": 6, "value": 0, "unit": -2},
            {"type": 10000, "value": 1, "unit": 0},
        ]}

    def test_normalizes_metrics_and_rejects_invalid_exponents(self):
        _, _, metrics = normalized_group(self.group)
        self.assertEqual(metrics, {"weight": {"value": 72.4, "unit": "kg"},
                                   "body_fat": {"value": 0.0, "unit": "%"}})
        self.group["measures"][0]["unit"] = True
        with self.assertRaisesRegex(DeliveryError, "invalid Withings metric value"):
            normalized_group(self.group)

    def test_pagination_revision_and_erasure(self):
        provider = Withings("provider-fixture")
        records, check_scope = Mock(), Mock()
        records.find.return_value = None
        provider.page = Mock(side_effect=[
            {"measuregrps": [self.group], "more": True, "offset": 24},
            {"measuregrps": [], "more": False},
        ])
        count = provider.collect(self.start, self.end, records, "configured-source", check_scope)
        self.assertEqual(count, 1)
        self.assertEqual(check_scope.call_count, 2)
        self.assertEqual(provider.page.call_args.args[-1], 24)
        created = records.write.call_args.kwargs
        identity = {"source_id": "configured-source", "source_record_id": "measurement-group:42"}
        self.assertEqual(created["source_identity"], identity)
        records.find.return_value = {"payload": created["payload"], "revision": 3, "id": "record"}
        provider.page = Mock(return_value={"measuregrps": [self.group]})
        records.write.reset_mock()
        self.assertEqual(provider.collect(self.start, self.end, records, "configured-source", check_scope), 0)
        records.write.assert_not_called()
        self.group["measures"][0]["value"] = 72800
        self.assertEqual(provider.collect(self.start, self.end, records, "configured-source", check_scope), 1)
        corrected = records.write.call_args.kwargs
        self.assertEqual((corrected["operation"], corrected["expected_revision"]), ("update_record", 3))
        records.find.return_value = None
        records.write.side_effect = ErasedSource("already erased")
        self.assertEqual(provider.collect(self.start, self.end, records, "configured-source", check_scope), 0)
        self.assertEqual(records.write.call_args.kwargs["request_key"], created["request_key"])

    def test_scope_failure_stops_before_fetch_and_cursor_must_advance(self):
        provider = Withings("provider-fixture")
        provider.page = Mock(return_value={"measuregrps": [], "more": True, "offset": 0})
        with self.assertRaises(DeliveryError):
            provider.collect(self.start, self.end, Mock(), "source",
                             Mock(side_effect=DeliveryError("revoked")))
        provider.page.assert_not_called()
        with self.assertRaisesRegex(DeliveryError, "offset"):
            provider.collect(self.start, self.end, Mock(), "source", Mock())
        with self.assertRaises(RetryLater):
            body_of({"status": 601})

    def test_signed_in_account_must_match_the_refresh_response(self):
        with tempfile.TemporaryDirectory() as path:
            tokens = WithingsTokens(Path(path) / "token.json", "client", "secret", "123", clock=lambda: 1000)
            tokens.save({"userid": "123", "access_token": "old-access",
                         "refresh_token": "old-refresh", "expires_at": 1001})
            body = {"userid": 99, "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600}
            tokens.http = Mock()
            tokens.http.open.return_value = Response({"status": 0, "body": body})
            with self.assertRaises(WrongAccount):
                tokens.get_access(Mock())
            self.assertEqual(tokens.load()[0]["refresh_token"], "old-refresh")
            body["userid"] = 123
            self.assertEqual(tokens.get_access(Mock()), "new-access")
            self.assertEqual(tokens.load()[0]["refresh_token"], "new-refresh")
            form = urllib.parse.parse_qs(tokens.http.open.call_args.args[0].data.decode())
            self.assertEqual(form["action"], ["requesttoken"])
            self.assertEqual(form["grant_type"], ["refresh_token"])

    def test_session_summaries_preserve_cross_midnight_intervals(self):
        provider = Withings("provider-fixture")
        records = Mock()
        records.find.return_value = None
        began = self.start - datetime.timedelta(minutes=20)
        ended = self.start + datetime.timedelta(minutes=20)
        row = {"id": "opaque-42", "startdate": int(began.timestamp()), "enddate": int(ended.timestamp()),
               "category": 10, "model_id": 94,
               "data": {"total_sleep_time": 2000, "wakeupcount": 0, "distance": 730,
                        "calories": 80.5, "unknown": {"raw": "discarded"}}}
        expected = {"sleep": ("/v2/sleep", "getsummary", {"total_sleep_seconds": 2000, "wake_count": 0}),
                    "workout": ("/v2/measure", "getworkouts", {"distance_meters": 730, "calories_kcal": 80.5})}
        provider.request = Mock(return_value={"series": [
            dict(row, id=43, enddate=int(self.start.timestamp()) - 1), row,
            dict(row, id=44, enddate=int(self.end.timestamp())),
        ]})
        for stream, (path, action, metrics) in expected.items():
            with self.subTest(stream=stream):
                self.assertEqual(provider.collect(self.start, self.end, records, "source", Mock(), stream), 1)
                actual_path, params = provider.request.call_args.args
                self.assertEqual((actual_path, params["action"]), (path, action))
                self.assertEqual(params["startdateymd"], "2026-11-24")
                written = records.write.call_args.kwargs
                self.assertEqual(written["source_identity"]["source_record_id"], f"{stream}:opaque-42")
                self.assertEqual(written["started_at"], began.isoformat())
                self.assertEqual(written["ended_at"], ended.isoformat())
                self.assertEqual(written["payload"]["metrics"], metrics)

    def test_sleep_detail_uses_daily_windows_and_filters_model_and_timestamp(self):
        provider = Mock()
        end = self.end + datetime.timedelta(seconds=60)
        first_end = int(self.end.timestamp())
        provider.request.side_effect = [
            {"series": [{"startdate": first_end - 30, "enddate": first_end + 30,
                         "state": 3, "model_id": 94,
                         "snoring": {str(first_end - 15): 0, str(first_end): 5}}]},
            {"series": [{"startdate": first_end - 30, "enddate": first_end + 30,
                         "state": 3, "model_id": 94,
                         "snoring": {str(first_end - 15): 0, str(first_end): 5}},
                        {"startdate": first_end, "enddate": first_end + 30, "state": 2, "model_id": 95}]},
        ]
        scope = Mock()
        result = sleep_samples(provider, self.start, end, "sleep:42", 94, scope)
        self.assertEqual(scope.call_count, 2)
        ranges = [call.args[1] for call in provider.request.call_args_list]
        self.assertEqual(ranges[0]["enddate"] - ranges[0]["startdate"], 86400)
        self.assertEqual(ranges[1]["enddate"] - ranges[1]["startdate"], 60)
        self.assertEqual([entry["value"] for entry in result], [
            {"stage": {"name": "rem", "duration_seconds": 60}},
            {"snoring_seconds": 0}, {"snoring_seconds": 5},
        ])

    def test_intraday_collection_replaces_whole_utc_days_and_preserves_zero_values(self):
        provider = Withings("provider-fixture")
        first = int(self.start.timestamp())
        at = first + 15
        boundary = first + 86400
        provider.request = Mock(side_effect=[
            {"series": {str(at): {"steps": 0, "elevation": -2, "heart_rate": 73},
                        str(boundary): {"heart_rate": 99}}},
            {"series": {str(boundary): {"steps": 5, "heart_rate": 500}}},
        ])
        records, intake, check_scope = Mock(), Mock(), Mock()
        records.find.return_value = None
        records.write.return_value = {"revision": 1}
        local = datetime.timezone(datetime.timedelta(hours=9))
        self.assertEqual(provider.collect(
            (self.start + datetime.timedelta(hours=22)).astimezone(local),
            (self.end + datetime.timedelta(hours=1)).astimezone(local),
            records, "source", check_scope, "activity", (intake, "steps"),
        ), 2)
        self.assertEqual(check_scope.call_count, 2)
        self.assertEqual([call.args[1]["startdate"] for call in provider.request.call_args_list],
                         [first, boundary])
        bodies = [call.args[1] for call in intake.send.call_args_list]
        self.assertEqual([body["parent_source_record_id"] for body in bodies],
                         ["activity:2026-11-25", "activity:2026-11-26"])
        self.assertEqual([body["snapshot_revision"] for body in bodies], [1, 1])
        self.assertEqual([[entry["value"] for entry in body["samples"]] for body in bodies],
                         [[{"step_count": 0, "elevation_meters": -2, "heart_rate_bpm": 73}],
                          [{"step_count": 5}]])

    def test_daily_activity_respects_the_provider_date_across_dst(self):
        provider, records = Withings("provider-fixture"), Mock()
        records.find.return_value = None
        day = {"date": "2026-10-25", "timezone": "Europe/Paris", "steps": 0, "distance": 120.5,
               "active": 180, "hr_zone_0": 0, "unmapped": {"raw": True}}
        provider.request = Mock(side_effect=[{"activities": [], "more": True, "offset": 7},
            {"activities": [day, dict(day, date="2026-10-26")]}])
        start = datetime.datetime(2026, 10, 25, 22, 30, tzinfo=datetime.timezone.utc)
        end = start + datetime.timedelta(minutes=30)
        self.assertEqual(provider.collect(start, end, records, "source", Mock(), "daily"), 1)
        path, params = provider.request.call_args.args
        self.assertEqual((path, params["action"], params["offset"]), ("/v2/measure", "getactivity", 7))
        written = records.write.call_args.kwargs
        self.assertEqual(written["source_identity"]["source_record_id"], "daily-activity:2026-10-25")
        self.assertEqual(written["occurred_at"], "2026-10-24T22:00:00+00:00")
        self.assertEqual(written["payload"]["timezone"], "Europe/Paris")
        self.assertEqual(written["payload"]["metrics"], {"step_count": 0, "distance_meters": 120.5,
                         "active_seconds": 180, "heart_rate_zone_0_seconds": 0})

    def test_ecg_preserves_signed_values_and_reconstructs_sample_offsets(self):
        signal = [-24, 0, 19] * 100
        chunks, summary = waveform({"signal": signal, "sampling_frequency": 300}, self.start, 42)
        self.assertEqual(summary, {"sampling_frequency_hz": 300, "sample_count": 300})
        self.assertEqual([value for chunk in chunks for value in chunk["value"]["microvolts"]], signal)
        self.assertEqual(chunks[1]["value"]["sample_offset"], 256)
        self.assertEqual(chunks[1]["occurred_at"],
                         (self.start + datetime.timedelta(microseconds=853333)).isoformat())
        with self.assertRaisesRegex(DeliveryError, "invalid Withings ECG waveform"):
            waveform({"signal": [True], "sampling_frequency": 300}, self.start, 42)
