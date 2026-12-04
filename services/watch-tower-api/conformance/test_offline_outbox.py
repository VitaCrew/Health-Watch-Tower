
import tempfile
import unittest
from pathlib import Path

from offline_outbox import Outbox


class OfflineOutboxTest(unittest.TestCase):
    def test_lost_response_restart_and_ordered_tombstone(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "outbox.sqlite"
            outbox = Outbox(path, "fixture")
            page = {
                "previous_cursor": None, "next_cursor": "next",
                "changes": [
                    {"change_id": "upsert", "upstream_id": "provider-id",
                     "operation": "create_record", "record": {"record_type": "focus"}},
                    {"change_id": "tombstone", "upstream_id": "provider-id",
                     "operation": "delete_record", "record": {"record_type": "focus"}},
                ],
            }
            outbox.stage(page)
            receipts = {}
            calls = []

            def lost_reply(request):
                key = request["source_change_id"]
                receipts[key] = {"id": "canonical", "revision": 1}
                calls.append(request)
                raise ConnectionError("after commit before response")

            with self.assertRaises(ConnectionError):
                outbox.deliver_one("study", "feed", lost_reply)
            outbox.db.close()
            outbox = Outbox(path, "fixture")
            outbox.stage(page)
            self.assertEqual(outbox.status()["pending_changes"], 2)

            def send(request):
                calls.append(request)
                if request["operation"] == "create_record":
                    return receipts[request["source_change_id"]]
                self.assertEqual(request["id"], "canonical")
                self.assertEqual(request["expected_revision"], 1)
                return {"id": "canonical", "revision": 2}

            self.assertTrue(outbox.deliver_one("study", "feed", send))
            self.assertEqual(calls[0], calls[1])
            self.assertIsNone(outbox.status()["cursor"])
            self.assertTrue(outbox.deliver_one("study", "feed", send))
            self.assertEqual(outbox.status(), {"cursor": "next", "pending_page": False, "pending_changes": 0})
            outbox.stage(page)
            self.assertFalse(outbox.deliver_one("study", "feed", send))
            outbox.db.close()
    def test_positioned_tombstone_fences_an_older_snapshot(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        outbox = Outbox(Path(directory.name) / "outbox.sqlite", "fixture")
        self.addCleanup(outbox.db.close)
        outbox.stage({
            "previous_cursor": None, "next_cursor": "watermark-9",
            "changes": [
                {"change_id": "live-delete", "upstream_id": "row", "upstream_position": 9,
                 "operation": "delete_record", "record": {"record_type": "focus"}},
                {"change_id": "old-snapshot", "upstream_id": "row", "upstream_position": 2,
                 "operation": "create_record", "record": {"record_type": "focus"}},
            ],
        })

        def send(request):
            self.assertNotIn("id", request)
            position = request["source_order"]["position"]
            self.assertEqual(request["source_order"]["upstream_id"], "row")
            if position == 9:
                return {"status": "source_deletion_recorded"}
            self.assertEqual(position, 2)
            return {"status": "ignored_stale", "accepted_position": 9}

        self.assertTrue(outbox.deliver_one("study", "feed", send))
        self.assertIsNone(outbox.status()["cursor"])
        self.assertTrue(outbox.deliver_one("study", "feed", send))
        self.assertEqual(outbox.status()["cursor"], "watermark-9")


if __name__ == "__main__":
    unittest.main()
