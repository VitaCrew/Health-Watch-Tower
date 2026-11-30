import io
import pathlib
import tempfile
import unittest
import urllib.error
import urllib.parse
from unittest.mock import Mock

from hevy import Hevy, Workouts, instant
from mcp_records import ErasedSource
from outbox import Outbox
from send import DeliveryError, RetryLater

ACCOUNT = "9c465af3-de7d-42bc-9c7c-f0170396358b"
WORKOUT = "f1085cdb-32b2-4003-967d-53a3af8eaecb"


def workout(updated="2026-11-30T08:30:00Z"):
    return {
        "id": WORKOUT, "title": "Morning workout", "description": "discarded",
        "start_time": "2026-11-30T07:30:00Z", "end_time": "2026-11-30T08:00:00Z",
        "updated_at": updated, "exercises": [
            {"title": "Bench Press", "exercise_template_id": "lift-template", "superset_id": 2,
             "sets": [{"type": "normal", "weight_kg": 80, "reps": 5, "rpe": 7.5}] * 31},
            {"title": "Bike", "sets": [{"type": "warmup", "duration_seconds": 120,
                                       "distance_meters": 200, "custom_metric": 16}]},
        ],
    }


class HevyTests(unittest.TestCase):
    def test_pages_use_verified_account_and_source(self):
        client = Hevy("fixture-key", ACCOUNT)
        client.fetch = Mock(side_effect=[
            {"data": {"id": ACCOUNT}},
            {"page_count": 2, "events": [{"type": "updated", "workout": workout()}]},
            {"page_count": 2, "events": [{"type": "deleted", "id": WORKOUT}]},
        ])
        scope = Mock()
        result = list(client.pages("/workouts/events", "events", scope, instant("2026-11-30T00:00:00Z")))
        self.assertEqual([row["type"] for row in result], ["updated", "deleted"])
        self.assertEqual(scope.call_count, 3)
        request = client.fetch.call_args.args[0]
        self.assertEqual(urllib.parse.parse_qs(urllib.parse.urlsplit(request).query), {
            "page": ["2"], "pageSize": ["10"], "since": ["2026-11-30T00:00:00.000000+00:00"],
        })
        client.fetch.reset_mock(side_effect=True)
        client.fetch.return_value = {"data": {"id": WORKOUT}}
        with self.assertRaisesRegex(DeliveryError, "different account"):
            list(client.pages("/workouts", "workouts", Mock()))
        client.fetch.assert_called_once_with("/user/info")

    def test_common_set_items_corrections_and_deletion(self):
        records = Mock()
        current = {}

        def save(**fields):
            if fields["operation"] == "delete_record":
                current.clear()
            else:
                current.update(id="record-1", revision=current.get("revision", 0) + 1,
                               payload=fields["payload"])

        records.write.side_effect = save
        records.find.side_effect = lambda _identity: dict(current) or None
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "state.db"
            importer = Workouts(records, "gym", Outbox(path))
            old = workout()
            self.assertTrue(importer.store(old))
            created = records.write.call_args.kwargs
            self.assertEqual(created["source_identity"]["source_record_id"], "workout:" + WORKOUT)
            self.assertEqual(len(created["items"]), 32)
            self.assertEqual(created["items"][0]["payload"]["weight_kg"], 80)
            self.assertEqual(created["items"][31]["payload"]["duration_seconds"], 120)
            self.assertNotIn("description", created["payload"])
            self.assertFalse(importer.store(old))
            self.assertTrue(importer.apply({"type": "updated", "workout": workout("2026-11-30T09:30:00Z")}))
            self.assertEqual(records.write.call_args.kwargs["expected_revision"], 1)
            self.assertNotIn("items", records.write.call_args.kwargs)
            self.assertFalse(importer.apply({"type": "deleted", "id": WORKOUT, "deleted_at": old["updated_at"]}))
            self.assertTrue(importer.apply({"type": "deleted", "id": WORKOUT, "deleted_at": "2026-11-30T12:00:00Z"}))
            records.write.assert_called_with(operation="delete_record", id="record-1", expected_revision=2)
            self.assertFalse(Workouts(records, "gym", Outbox(path)).store(old))
            self.assertEqual(records.write.call_count, 3)

    def test_server_erasure_stops_snapshot_and_event_replay(self):
        records = Mock()
        records.find.return_value = None
        records.write.side_effect = ErasedSource()
        with tempfile.TemporaryDirectory() as directory:
            state = Outbox(pathlib.Path(directory) / "state.db")
            importer = Workouts(records, "gym", state)
            self.assertFalse(importer.store(workout()))
            self.assertFalse(importer.apply({"type": "updated", "workout": workout()}))
            records.write.assert_called_once()

    def test_rate_limit_preserves_retry_after(self):
        client = Hevy("fixture-key", ACCOUNT)
        client.http.open = Mock(side_effect=urllib.error.HTTPError(
            "https://api.hevyapp.com/v1/user/info", 429, "rate limit",
            {"Retry-After": "610"}, io.BytesIO(b""),
        ))
        with self.assertRaises(RetryLater) as limited:
            client.verify_account()
        self.assertEqual(limited.exception.retry_after, 610)
        request = client.http.open.call_args.args[0]
        self.assertEqual(request.get_header("Api-key"), "fixture-key")
