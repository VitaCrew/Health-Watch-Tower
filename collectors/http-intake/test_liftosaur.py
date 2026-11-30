import unittest
from unittest.mock import Mock

from liftosaur import Liftosaur, Workouts, instant, workout_fields
from mcp_records import ErasedSource
from send import DeliveryError

EXAMPLE = ("2026-11-30T07:05:00Z / duration: 1800s / exercises: {\n"
           "Squat, Barbell / 3x5 185lb / warmup: 2x5 45lb / target: 3x5 185lb 120s\n"
           "Pull Up / unsupported\n}")
START, END = (instant(stamp) for stamp in ("2026-11-30T00:00:00Z", "2026-12-01T00:00:00Z"))


class LiftosaurTests(unittest.TestCase):
    def test_actual_sets_warmups_and_historical_targets(self):
        start, end, items, payload = workout_fields(EXAMPLE)
        self.assertEqual((end - start).total_seconds(), 1800)
        self.assertEqual(len(items), 5)
        self.assertAlmostEqual(items[0]["payload"]["weight_kg"], 83.91458845)
        self.assertEqual(items[4]["payload"]["set_type"], "warmup")
        self.assertEqual(payload["reported_targets"][0]["rest_seconds"], 120)
        self.assertEqual(payload["reported_targets"][0]["set_count"], 3)
        self.assertEqual(payload["unparsed_groups"], 1)
        with self.assertRaises(DeliveryError):
            workout_fields(" / exercises: {")
        with self.assertRaisesRegex(DeliveryError, "300-item"):
            workout_fields(EXAMPLE.replace("3x5 185lb", "301x5 185lb", 1))

    def test_pages_use_cursor_and_stop_when_repeated(self):
        provider = Liftosaur("fixture-key")
        provider.fetch = Mock(side_effect=[
            {"records": [], "hasMore": True, "nextCursor": 42},
            {"records": [], "hasMore": True, "nextCursor": "42"},
        ])
        scope = Mock()
        with self.assertRaisesRegex(DeliveryError, "cursor repeated"):
            list(provider.pages(START, END, scope))
        self.assertIn("cursor=42", provider.fetch.call_args.args[0])
        self.assertEqual(scope.call_count, 2)

    def test_source_identity_corrections_and_server_erasure(self):
        records = Mock()
        importer = Workouts(records, "lifting")
        records.find.return_value = None
        entry = {"id": 42, "text": EXAMPLE}
        self.assertTrue(importer.store(entry, START, END))
        create = records.write.call_args.kwargs
        self.assertEqual(create["source_identity"], {"source_id": "lifting", "source_record_id": "history:42"})
        self.assertNotIn("text", create["payload"])
        records.find.return_value = {"id": "record", "revision": 1, "payload": create["payload"]}
        self.assertFalse(importer.store(entry, START, END))
        self.assertTrue(importer.store({**entry, "text": EXAMPLE.replace("185lb 120s", "185lb 90s")},
                                       START, END))
        corrected = records.write.call_args.kwargs
        self.assertEqual(corrected["expected_revision"], 1)
        self.assertNotIn("items", corrected)
        records.find.return_value = None
        records.write.side_effect = ErasedSource()
        self.assertFalse(importer.store(entry, START, END))
        self.assertEqual(records.write.call_args.kwargs["request_key"], create["request_key"])
