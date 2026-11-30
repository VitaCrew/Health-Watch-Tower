import functools
import hmac
import json
import pathlib
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import Mock

from hevy_webhook import Documents, Handler, webhook_job
from outbox import Outbox
from send import DeliveryError
from test_hevy import ACCOUNT, WORKOUT, workout


class HevyWebhookTests(unittest.TestCase):
    def test_signed_notification_is_durable_and_writes_through_record_scope(self):
        secret = b"fixture-secret"
        event = {"type": "workout.created", "workoutId": WORKOUT, "userId": ACCOUNT}
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "queue.db"
            outbox = Outbox(path)
            normalize = functools.partial(webhook_job, secret=secret, account=ACCOUNT)
            handler = functools.partial(Handler, callback_path="/hevy-webhook",
                                        normalize=normalize, outbox=outbox)
            with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                url = f"http://127.0.0.1:{server.server_port}/hevy-webhook"

                def post(event, *, signed=True):
                    body = json.dumps(event).encode()
                    signature = hmac.digest(secret, body, "sha256").hex() if signed else "forged"
                    request = urllib.request.Request(url, body, {"Hevy-Signature": "sha256=" + signature})
                    return urllib.request.urlopen(request, timeout=4)

                try:
                    for payload, signed in ((event, False), ({**event, "userId": WORKOUT}, True)):
                        with self.assertRaises(urllib.error.HTTPError) as rejected:
                            post(payload, signed=signed)
                        with rejected.exception as response:
                            self.assertEqual(response.status, 401)
                    for _ in range(2):
                        with post(event) as response:
                            self.assertEqual(response.status, 200)
                    provider, importer, intake = Mock(), Mock(), Mock()
                    provider.fetch.side_effect = [DeliveryError("temporary failure"), workout()]
                    intake.source_scope.return_value = ("subject", "training", "hevy")
                    documents = Documents(lambda: provider, importer)
                    args = {"documents": documents, "check_scope": ("subject", "training", "hevy"),
                            "publish_event": False}
                    self.assertTrue(Outbox(path).deliver(intake, **args, now=0))
                    importer.store.assert_not_called()
                    self.assertTrue(Outbox(path).deliver(intake, **args, now=1))
                    importer.store.assert_called_once_with(workout())
                    with post(event) as response:
                        self.assertEqual(response.status, 200)
                    self.assertFalse(Outbox(path).deliver(intake, **args, now=2))
                    intake.send.assert_not_called()
                finally:
                    server.shutdown()
                    thread.join()

    def test_binding_and_detail_identity_are_checked_before_record_write(self):
        with tempfile.TemporaryDirectory() as directory:
            outbox = Outbox(pathlib.Path(directory) / "queue.db")
            outbox.enqueue({"event_key": "workout", "workout_id": WORKOUT})
            provider, importer, intake = Mock(), Mock(), Mock()
            intake.source_scope.return_value = ("different", "training", "hevy")
            documents = Documents(lambda: provider, importer)
            self.assertTrue(outbox.deliver(intake, documents=documents,
                                          check_scope=("subject", "training", "hevy"),
                                          publish_event=False, now=0))
            provider.verify_account.assert_not_called()
            provider.fetch.return_value = {**workout(), "id": ACCOUNT}
            with self.assertRaisesRegex(DeliveryError, "different workout"):
                documents.apply({"workout_id": WORKOUT}, outbox)
            importer.store.assert_not_called()
