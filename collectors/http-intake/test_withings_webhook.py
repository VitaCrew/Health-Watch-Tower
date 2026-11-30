import datetime
import functools
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock

from outbox import Outbox
from send import RetryLater
from withings_webhook import Handler, notification


class WithingsWebhookTest(unittest.TestCase):
    def test_durable_receipts_retry_and_accept_a_second_change_in_the_same_window(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "receipts.sqlite"
            outbox = Outbox(database)
            headers = {"Content-Type": "application/x-www-form-urlencoded"}
            form = b"userid=42&appli=44&startdate=1700000000&enddate=1700000300"
            callback = "/withings-webhook/fixture"
            factory = functools.partial(Handler, outbox=outbox, callback_path=callback,
                                        normalize=functools.partial(notification, account="42", stream="sleep"))
            with ThreadingHTTPServer(("127.0.0.1", 0), factory) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                base = f"http://127.0.0.1:{server.server_port}"
                try:
                    def send(path, method, payload=None):
                        request = urllib.request.Request(base + path, payload, headers, method=method)
                        try:
                            with urllib.request.urlopen(request, timeout=3) as response:
                                return response.status
                        except urllib.error.HTTPError as error:
                            with error:
                                return error.code

                    self.assertEqual(send(callback, "HEAD"), 200)
                    self.assertEqual(send("/wrong", "HEAD"), 404)
                    self.assertEqual(send("/wrong", "POST", form), 404)
                    self.assertEqual(send(callback, "POST", form.replace(b"userid=42", b"userid=43")), 401)
                    self.assertEqual(send(callback, "POST", form + b"&userid=42"), 401)
                    self.assertEqual(send(callback, "POST", form.replace(b"appli=44", b"appli=16")), 401)
                    self.assertEqual(send(callback, "POST", form), 200)
                    self.assertEqual(send(callback, "POST", form), 200)
                finally:
                    server.shutdown()
                    thread.join(timeout=3)

            restored = Outbox(database)
            worker, intake = Mock(), Mock()
            worker.apply.side_effect = [RetryLater("rate limited", 30), None, None]
            def deliver(now):
                return restored.deliver(intake, documents=worker, publish_event=False,
                                        remember_delivery=False, now=now)

            self.assertTrue(deliver(1))
            self.assertTrue(deliver(2))
            self.assertFalse(deliver(30))
            self.assertTrue(deliver(31))
            self.assertFalse(deliver(32))
            receipts = [call.args[0] for call in worker.apply.call_args_list]
            self.assertNotEqual(receipts[0]["event_key"], receipts[1]["event_key"])
            self.assertEqual(receipts[0], receipts[2])
            self.assertEqual(receipts[0]["end"],
                             datetime.datetime.fromtimestamp(1700000301, datetime.timezone.utc).isoformat())
            intake.send.assert_not_called()

    def test_calendar_date_leaves_room_for_the_members_timezone(self):
        receipt = notification(b"userid=42&appli=16&date=2026-11-25",
                               {"Content-Type": "application/x-www-form-urlencoded"}, "42", "workout")
        self.assertEqual(receipt["start"], "2026-11-24T00:00:00+00:00")
        self.assertEqual(receipt["end"], "2026-11-27T00:00:00+00:00")
