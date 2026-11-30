import functools
import hmac
import json
import pathlib
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import ThreadingHTTPServer
from email.message import Message
from unittest.mock import Mock

from outbox import Outbox
from send import DeliveryError, RetryLater
from strava import AUTHORIZATION, ActivityRecords, ActivityUnavailable, Strava, timestamp
from strava_webhook import Documents, Handler, webhook_event
from test_strava import activity

NOW = 1796041527


def change(action, **fields):
    return {
        "object_type": "activity", "object_id": 12345, "owner_id": 42,
        "aspect_type": action, "subscription_id": 39, "event_time": NOW, **fields,
    }


def normalize(body, headers=None):
    return webhook_event(body, headers, athlete=42, subscription=39, linked_at=NOW - 3600,
                         kind="source.changed", version=1, now=lambda: NOW)


class StravaWebhookTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.outbox = Outbox(pathlib.Path(directory.name) / "queue.db")
        self.records = Mock()
        self.records.find.return_value = None
        self.repository = ActivityRecords(self.records, "bike", self.outbox)
        self.provider = Strava("fixture-token", 42)
        self.provider.verify_athlete = Mock()
        self.provider.fetch = Mock(return_value=activity())
        self.connect = Mock(return_value=self.provider)
        self.documents = Documents(self.repository, self.connect, clock=lambda: NOW)

    def test_challenge_and_200_post_are_scoped_and_persist_before_acknowledgement(self):
        path, secret = "/strava-webhook/" + "e" * 43, "fixture-verify-token"
        factory = functools.partial(Handler, callback_path=path, verify_token=secret,
                                    normalize=normalize, outbox=self.outbox)
        with ThreadingHTTPServer(("127.0.0.1", 0), factory) as server:
            job = threading.Thread(target=server.serve_forever, daemon=True)
            job.start()
            origin = f"http://127.0.0.1:{server.server_port}"
            try:
                query = urllib.parse.urlencode({"hub.challenge": "echo", "hub.mode": "subscribe",
                                                "hub.verify_token": secret})
                with urllib.request.urlopen(origin + path + "?" + query, timeout=3) as response:
                    self.assertEqual(json.load(response), {"hub.challenge": "echo"})
                body = json.dumps(change("update")).encode()
                with self.assertRaises(urllib.error.HTTPError) as bad_path:
                    urllib.request.urlopen(urllib.request.Request(origin + "/strava-webhook/other", body),
                                           timeout=3)
                bad_path.exception.close()
                self.assertEqual(bad_path.exception.code, 404)
                for _ in range(2):
                    with urllib.request.urlopen(urllib.request.Request(origin + path, body), timeout=3) as response:
                        self.assertEqual(response.status, 200)
                intake = Mock()
                self.assertTrue(Outbox(self.outbox.path).deliver(intake, documents=self.documents, now=NOW))
                self.assertFalse(Outbox(self.outbox.path).deliver(intake, documents=self.documents, now=NOW))
                intake.send.assert_called_once_with("event", normalize(body))
                self.records.write.assert_called_once()
            finally:
                server.shutdown()
                job.join()

    def test_notification_checks_subscription_athlete_and_authorization_time(self):
        for event in (change("delete", subscription_id=40), change("delete", owner_id=43),
                      change("delete", event_time=NOW - 3600)):
            with self.assertRaises(DeliveryError):
                normalize(json.dumps(event).encode())
        first = normalize(json.dumps(change("update", updates={"title": "Edited"})).encode())
        second = normalize(json.dumps(change("update", updates={"type": "Ride"})).encode())
        self.assertNotEqual(first["event_key"], second["event_key"])
        self.assertNotIn("title", first["payload"])

    def test_signing_relay_authenticates_the_exact_request_bytes(self):
        body = json.dumps(change("update")).encode()
        secret = b"relay-secret-" * 3
        headers = Message()
        tag = hmac.digest(secret, str(NOW).encode() + b"." + body, "sha256").hex()
        headers["X-Strava-Signature"] = f"t={NOW},v1={tag}"
        event = functools.partial(webhook_event, athlete=42, subscription=39, linked_at=NOW - 3600,
                                  kind="source.changed", version=1, now=lambda: NOW, relay_secret=secret)
        self.assertEqual(event(body, headers), normalize(body))
        with self.assertRaises(DeliveryError):
            event(body + b" ", headers)
        headers["X-Strava-Signature"] = f"t={NOW},v1={tag}"
        with self.assertRaises(DeliveryError):
            event(body, headers)

    def test_delete_requires_upstream_absence_and_prevents_poll_replay(self):
        self.records.find.return_value = {"id": "record", "revision": 2}
        deleted = normalize(json.dumps(change("delete")).encode())
        with self.assertRaises(RetryLater):
            self.documents.apply(deleted, self.outbox)
        self.records.write.assert_not_called()
        self.assertIsNone(self.outbox.document_state("activity:12345"))
        self.provider.fetch.side_effect = ActivityUnavailable()
        self.documents.apply(deleted, self.outbox)
        self.records.write.assert_called_once_with(operation="delete_record", id="record", expected_revision=2)
        replay = ActivityRecords(self.records, "bike", Outbox(self.outbox.path))
        replay.store(12345, timestamp(activity()["start_date"]), 1800, activity())
        self.records.write.assert_called_once()

    def test_revocation_is_persistent_and_ignores_later_activity_updates(self):
        revoke = change("update", object_type="athlete", object_id=42, updates={"authorized": "false"})
        event = normalize(json.dumps(revoke).encode())
        self.assertEqual(event["payload"]["resource_id"], "connection")
        self.documents.apply(event, self.outbox)
        reopened = Outbox(self.outbox.path)
        self.assertTrue(reopened.document_state(AUTHORIZATION)[1])
        self.documents.apply(normalize(json.dumps(change("update")).encode()), reopened)
        self.connect.assert_not_called()
        self.records.write.assert_not_called()
