import base64
import functools
import hmac
import io
import json
import pathlib
import tempfile
import threading
import unittest
import urllib.error
import urllib.parse
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import Mock

from mcp_records import ErasedSource
from outbox import Outbox
from send import DeliveryError, RetryLater
from webhook import QueuedWebhook
from whoop_webhook import WhoopDocuments, WhoopTokens, webhook_event

SLEEP_ID = "ecfc6a15-4661-442f-a9a4-f160dd7afae8"
NOW = 1796034983
SECRET = b"fixture-secret"


def signed_change(action, trace="trace", *, user=42, offset=0):
    body = json.dumps({"user_id": user, "type": "recovery." + action,
                       "id": SLEEP_ID, "trace_id": trace}).encode()
    stamp = str((NOW + offset) * 1000)
    signature = base64.b64encode(hmac.digest(SECRET, stamp.encode() + body, "sha256")).decode()
    return body, {"X-WHOOP-Signature-Timestamp": stamp, "X-WHOOP-Signature": signature}


def normalize(body, headers):
    return webhook_event(body, headers, SECRET, 42, "source.changed", 1, now=NOW)


class WhoopWebhookTests(unittest.TestCase):
    def test_document_fetch_resumes_account_verification_after_token_rotation(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "tokens.json"
            path.write_text(json.dumps({"user_id": 42, "access_token": "old-access",
                                        "refresh_token": "old-refresh", "expires_at": NOW}), encoding="utf-8")
            path.chmod(0o600)
            provider = WhoopTokens(path, "client-id", "client-secret", 42, clock=lambda: NOW)
            provider.http.open = Mock(return_value=io.BytesIO(json.dumps({
                "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600,
            }).encode()))
            docs = WhoopDocuments(provider.get_access, 42, Mock(), "fixture")
            docs.http.open = Mock(side_effect=[
                OSError("upstream verification interrupted"),
                io.BytesIO(b'{"user_id":42}'),
                io.BytesIO(b'{"user_id":42,"id":"fixture-document"}'),
            ])
            with self.assertRaises(DeliveryError):
                docs.fetch("/activity/sleep/fixture")
            staged = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(staged["pending"]["refresh_token"], "new-refresh")
            self.assertEqual(docs.fetch("/activity/sleep/fixture")["id"], "fixture-document")
            provider.http.open.assert_called_once()
            refresh = provider.http.open.call_args.args[0]
            form = urllib.parse.parse_qs(refresh.data.decode())
            self.assertEqual(form["refresh_token"], ["old-refresh"])
            self.assertEqual(form["scope"], ["offline"])
            self.assertEqual(docs.http.open.call_args.args[0].get_header("Authorization"), "Bearer new-access")
            self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {
                "user_id": 42, "access_token": "new-access", "refresh_token": "new-refresh",
                "expires_at": NOW + 3600,
            })

    def test_callback_deduplicates_resigned_retries_after_delivery(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "queue.db"
            outbox = Outbox(path)
            factory = functools.partial(QueuedWebhook, callback_path="/whoop-webhook",
                                        normalize=normalize, outbox=outbox)
            with ThreadingHTTPServer(("127.0.0.1", 0), factory) as server:
                worker = threading.Thread(target=server.serve_forever, daemon=True)
                worker.start()
                url = f"http://127.0.0.1:{server.server_port}/whoop-webhook"
                intake = Mock()

                def post(*args, **kwargs):
                    body, headers = signed_change(*args, **kwargs)
                    return urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=4)

                try:
                    for invalid in ({"user": 43}, {"offset": -301}):
                        with self.assertRaises(urllib.error.HTTPError) as rejected:
                            post("updated", **invalid)
                        with rejected.exception as response:
                            self.assertEqual(response.code, 401)
                    with post("updated") as response:
                        self.assertEqual(response.status, 202)
                    self.assertTrue(Outbox(path).deliver(intake, now=NOW))
                    with post("updated", offset=60) as response:
                        self.assertEqual(response.status, 202)
                    self.assertFalse(Outbox(path).deliver(intake, now=NOW + 60))
                    intake.send.assert_called_once_with("event", normalize(*signed_change("updated")))
                finally:
                    server.shutdown()
                    worker.join()

    def test_recovery_resolves_sleep_cycle_updates_and_does_not_resurrect(self):
        docs, records = self.fixture()
        recovery = {
            "cycle_id": 7, "sleep_id": SLEEP_ID, "user_id": 42,
            "created_at": "2026-11-30T06:30:00Z", "updated_at": "2026-11-30T06:45:00Z",
            "score_state": "SCORED", "email": "out-of-schema", "score": {"recovery_score": 58},
        }
        docs.fetch.side_effect = lambda path: ({
            "/user/profile/basic": {"user_id": 42},
            f"/activity/sleep/{SLEEP_ID}": {"id": SLEEP_ID, "cycle_id": 7},
            "/cycle/7/recovery": recovery,
        }[path])
        docs.verify_account()
        current = {}

        def write(**fields):
            if fields["operation"] == "delete_record":
                current.clear()
            else:
                current.update(id="recovery-record", revision=current.get("revision", 0) + 1,
                               payload=fields["payload"])

        records.find.side_effect = lambda _identity: dict(current) or None
        records.write.side_effect = write
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "queue.db"
            outbox = Outbox(path)
            docs.apply(normalize(*signed_change("updated")), outbox)
            create = records.write.call_args.kwargs
            self.assertEqual(create["source_identity"]["source_record_id"], "recovery:" + SLEEP_ID)
            self.assertNotIn("email", create["payload"]["observation"])
            recovery["updated_at"] = "2026-11-30T07:00:00Z"
            docs.apply(normalize(*signed_change("updated", "next")), outbox)
            self.assertEqual(records.write.call_args.kwargs["expected_revision"], 1)
            recovery["updated_at"] = "2026-11-30T06:45:00Z"
            docs.apply(normalize(*signed_change("updated", "old")), outbox)
            self.assertEqual(records.write.call_count, 2)
            docs.apply(normalize(*signed_change("deleted", "gone")), outbox)
            records.write.assert_called_with(operation="delete_record", id="recovery-record", expected_revision=2)
            docs.fetch.reset_mock()
            docs.apply(normalize(*signed_change("updated", "late")), Outbox(path))
            docs.fetch.assert_not_called()
            self.assertFalse(current)

    def test_wrong_cycle_is_rejected_and_erasure_is_terminal(self):
        docs, records = self.fixture()
        sleep = {"id": SLEEP_ID, "cycle_id": 7}
        recovery = {"cycle_id": 8, "sleep_id": SLEEP_ID}
        docs.fetch.side_effect = [sleep, recovery]
        event = normalize(*signed_change("updated"))
        with tempfile.TemporaryDirectory() as temporary:
            outbox = Outbox(pathlib.Path(temporary) / "queue.db")
            with self.assertRaisesRegex(DeliveryError, "different sleep or cycle"):
                docs.apply(event, outbox)
            records.write.assert_not_called()
            recovery.update(cycle_id=7, created_at="2026-11-30T06:30:00Z",
                            updated_at="2026-11-30T06:45:00Z")
            docs.fetch.side_effect = [sleep, recovery]
            records.find.return_value = None
            records.write.side_effect = ErasedSource()
            docs.apply(event, outbox)
            docs.apply(event, outbox)
            records.write.assert_called_once()

    def test_reconciliation_uses_verified_pages_and_respects_shared_tombstones(self):
        docs, records = self.fixture()
        records.find.return_value = None
        sleep = {"id": SLEEP_ID, "user_id": 42, "start": "2026-11-30T01:00:00Z",
                 "end": "2026-11-30T06:00:00Z", "updated_at": "2026-11-30T06:45:00Z"}
        recovery = {"sleep_id": SLEEP_ID, "user_id": 42, "created_at": "2026-11-30T06:30:00Z",
                    "updated_at": "2026-11-30T06:45:00Z"}
        paths = []

        def fetch(url, **kwargs):
            parsed = urllib.parse.urlsplit(url)
            paths.append((parsed.path, kwargs))
            if parsed.path == "/user/profile/basic":
                return {"user_id": 42}
            if parsed.path == "/activity/sleep":
                token = urllib.parse.parse_qs(parsed.query).get("nextToken")
                return {"records": [sleep]} if token == ["more"] else {"records": [], "next_token": "more"}
            if parsed.path == "/activity/workout":
                return {"records": []}
            return {"records": [recovery]}

        docs.fetch.side_effect = fetch
        scope = Mock()
        start, end = "2026-11-29T00:00:00Z", "2026-11-30T12:00:00Z"
        with tempfile.TemporaryDirectory() as temporary:
            outbox = Outbox(pathlib.Path(temporary) / "queue.db")
            docs.apply(normalize(*signed_change("deleted")), outbox)
            docs.reconcile(start, end, outbox, scope)
            records.write.assert_called_once()
            self.assertEqual(records.write.call_args.kwargs["source_identity"]["source_record_id"],
                             "sleep:" + SLEEP_ID)
            self.assertEqual(scope.call_count, 5)
            self.assertEqual(paths[1:3], [("/activity/sleep", {"check_account": False})] * 2)
            sleep["user_id"] = 99
            with self.assertRaisesRegex(DeliveryError, "different account"):
                docs.reconcile(start, end, outbox, scope)
            records.write.assert_called_once()

    def test_rate_limit_defers_outbox_and_blocks_additional_provider_calls(self):
        docs = WhoopDocuments("authorized", 42, Mock(), "watch")
        http = Mock()
        docs.http = http
        http.open.side_effect = urllib.error.HTTPError(
            "https://api.prod.whoop.com/developer/v2/activity/sleep", 429, "rate limit",
            {"X-RateLimit-Reset": "73"}, io.BytesIO(b""),
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = pathlib.Path(temporary) / "queue.db"
            outbox = Outbox(path)
            outbox.enqueue(normalize(*signed_change("updated")))
            intake = Mock()
            self.assertTrue(outbox.deliver(intake, documents=docs, now=NOW))
            self.assertFalse(Outbox(path).deliver(intake, documents=docs, now=NOW + 72))
            with self.assertRaises(RetryLater):
                docs.verify_account()
            http.open.assert_called_once()
            intake.send.assert_not_called()

    @staticmethod
    def fixture():
        records = Mock()
        docs = WhoopDocuments("authorized", 42, records, "watch")
        docs.fetch = Mock()
        return docs, records
