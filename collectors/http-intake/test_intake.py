import datetime
import functools
import hmac
import io
import json
import pathlib
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import oura
from mcp_records import ErasedSource, McpRecords, source_records
from oura_documents import OuraDocuments
from oura_webhook import Handler
from outbox import Outbox
from send import DeliveryError, Intake, server_origin
from submit import submit, submit_bundle


class HttpFixture:
    def __init__(self, responses):
        self.responses = iter(responses)
        self.requests = []
        self.subject_preconditions = []
        self.source_tokens = []
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                fixture.subject_preconditions.append(self.headers.get("X-Watch-Tower-Expected-Subject"))
                fixture.source_tokens.append(self.headers.get("X-Watch-Tower-Source-Token"))
                fixture.requests.append((self.path, self.headers["Authorization"],
                                         self.rfile.read(int(self.headers["Content-Length"]))))
                status, headers, body = next(fixture.responses)
                if status is None:
                    self.close_connection = True
                    return
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(json.dumps(body).encode())

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class IntakeTests(unittest.TestCase):
    def test_record_bundle_uses_the_same_scoped_write_contract(self):
        fixture = HttpFixture([(200, {}, {"id": "record-1", "status": "created"})])
        self.addCleanup(fixture.close)
        token = "s" * 43
        intake = Intake(fixture.url, token)
        write = {"domain_id": "tracking", "record_type": "workout.session", "operation": "create_record",
                 "request_key": "workout-1", "source_identity": {"source_id": "strong", "source_record_id": "1"}}
        wrong_source = {**write, "source_identity": {"source_id": "other", "source_record_id": "2"}}
        bundle = io.BytesIO(json.dumps({"writes": [write, wrong_source], "skipped_rows": 0}).encode())
        with patch.dict("os.environ", {"WATCH_TOWER_RECORD_MODE": "managed"}), patch("sys.stdout", new=io.StringIO()) as stdout:
            with self.assertRaisesRegex(DeliveryError, "bundle write 2: .*registered source"):
                submit_bundle(intake, ("owner", "tracking", "strong"), bundle)
            self.assertEqual(json.loads(stdout.getvalue()), {"write": 1, "status": "created"})
        self.assertEqual(len(fixture.requests), 1)
        path, bearer, body = fixture.requests[0]
        self.assertEqual((path, bearer), ("/ingest/v1/connections/records/write", "Bearer " + token))
        self.assertEqual(json.loads(body), write)

    def test_export_replays_parent_before_sending_linked_series(self):
        fixture = HttpFixture([(None, {}, None), (200, {}, {"id": "parent", "status": "replayed"}),
                               (200, {}, {"status": "accepted"})])
        self.addCleanup(fixture.close)
        token = "s" * 43
        intake = Intake(fixture.url, token)
        scope = ("owner", "tracking", "device")
        identity = {"source_id": "device", "source_record_id": "external-1"}
        parent = {"name": "write_data_record", "arguments": {
            "domain_id": "tracking", "record_type": "activity", "operation": "create_record",
            "request_key": "activity-1", "source_identity": identity,
        }}
        series = {"name": "write_data_series", "arguments": {
            "domain_id": "tracking", "kind": "trajectory", "source_id": "device",
            "request_key": "route-1", "parent_source_identity": identity, "samples": [],
        }}
        with patch.dict("os.environ", {"WATCH_TOWER_RECORD_MODE": "managed"}):
            with self.assertRaises(DeliveryError):
                submit(intake, scope, parent)
            self.assertEqual(submit(intake, scope, parent), "replayed")
            self.assertEqual(submit(intake, scope, series), "accepted")
        self.assertEqual(fixture.requests[0], fixture.requests[1])
        self.assertEqual(fixture.requests[0][:2], ("/ingest/v1/connections/records/write", "Bearer " + token))
        self.assertEqual(fixture.requests[2][:2], ("/ingest/v1/series", "Bearer " + token))
        self.assertEqual(json.loads(fixture.requests[2][2]), {
            "kind": "trajectory", "request_key": "route-1", "samples": [],
            "parent_source_record_id": "external-1",
        })

    def test_export_rejects_a_series_parent_from_another_source(self):
        intake = Mock()
        series = {"name": "write_data_series", "arguments": {
            "domain_id": "tracking", "kind": "trajectory", "source_id": "device",
            "request_key": "route-1", "samples": [],
            "parent_source_identity": {"source_id": "other-device", "source_record_id": "external-1"},
        }}
        with self.assertRaisesRegex(DeliveryError, "identity must belong to the registered source"):
            submit(intake, ("owner", "tracking", "device"), series)
        intake.send.assert_not_called()

    def test_managed_records_use_only_the_source_token_and_honor_erasure(self):
        fixture = HttpFixture([(200, {}, {"records": []}), (410, {}, {})])
        self.addCleanup(fixture.close)
        token = "m" * 43
        with patch.dict("os.environ", {"WATCH_TOWER_RECORD_MODE": "managed"}, clear=True):
            records = source_records(Intake(fixture.url, token), "person", "library", "reading")
        identity = {"source_record_id": "session-1"}
        self.assertIsNone(records.find(identity))
        with self.assertRaises(ErasedSource):
            records.write(operation="create_record", source_identity=identity)
        for operation, (path, authorization, _) in zip(("query", "write"), fixture.requests):
            self.assertEqual(path, f"/ingest/v1/connections/records/{operation}")
            self.assertEqual(authorization, "Bearer " + token)
        self.assertEqual(json.loads(fixture.requests[0][2])["payload_contains"], {"provenance": identity})
        self.assertEqual(fixture.source_tokens, [None, None])

    def test_loss_and_rate_limit_retry_identical_requests(self):
        fixture = HttpFixture([(None, {}, None), (429, {"Retry-After": "4"}, {}),
                               (200, {}, {"status": "replayed"})])
        self.addCleanup(fixture.close)
        pauses = []
        token = "fixture-token-" + "x" * 32
        client = Intake(fixture.url, token, sleep=pauses.append)
        self.assertEqual(client.send("series", {"kind": "count", "request_key": "retry-1",
                                                "samples": []}), "replayed")
        self.assertEqual(pauses, [1, 4])
        self.assertEqual(len(fixture.requests), 3)
        self.assertEqual(len(set(fixture.requests)), 1)
        self.assertEqual(fixture.requests[0][:2], ("/ingest/v1/series", "Bearer " + token))

    def test_authentication_failure_and_redirect_do_not_send_again(self):
        for status, headers in [(401, {}), (307, {"Location": "/unexpected"})]:
            with self.subTest(status=status):
                fixture = HttpFixture([(status, headers, {})])
                self.addCleanup(fixture.close)
                client = Intake(fixture.url, "x" * 32, sleep=Mock())
                with self.assertRaisesRegex(DeliveryError, f"HTTP {status}"):
                    client.send("event", {"event_key": "unchanged"})
                self.assertEqual(len(fixture.requests), 1)
                client.sleep.assert_not_called()

    def test_untrusted_destination_and_body_identity_are_rejected(self):
        for url in ["http://example.org", "https://u:p@example.org", "https://example.org/mcp"]:
            with self.assertRaises(DeliveryError):
                server_origin(url)
        client = Intake("http://[::1]", "x" * 32)
        with self.assertRaisesRegex(DeliveryError, "source token"):
            client.send("series", {"request_key": "key", "subject_id": "forged"})


class OuraTests(unittest.TestCase):
    def test_webhook_and_series_share_a_refreshed_account_bound_token(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "oura.json"
            now = 1796034983
            path.write_text(json.dumps({"user_id": "owner", "access_token": "old-access",
                                        "refresh_token": "old-refresh", "expires_at": now}), encoding="utf-8")
            path.chmod(0o600)
            tokens = oura.OuraTokens(path, "client", "secret", "owner", clock=lambda: now)
            tokens.http.open = Mock(return_value=io.BytesIO(json.dumps({
                "access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600,
            }).encode()))
            provider = oura.Oura()
            provider.request_json = Mock(side_effect=[
                DeliveryError("profile verification unavailable"), {"id": "owner"},
                {"id": "owner"}, {"data": [], "next_token": None},
            ])
            documents = OuraDocuments(provider, tokens.get_access, "owner", Mock(), "ring")
            with self.assertRaises(DeliveryError):
                documents.auth
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["pending"]["refresh_token"],
                             "new-refresh")
            self.assertEqual(documents.auth, {"Authorization": "Bearer new-access"})
            restarted = oura.OuraTokens(path, "client", "secret", "owner", clock=lambda: now)
            restarted.http.open = Mock()
            self.assertEqual(provider.send_heart_rate(restarted.get_access, "owner",
                                                      "2026-11-29T00:00:00Z", "2026-11-30T00:00:00Z",
                                                      "watch.hr", Mock()), 0)
            tokens.http.open.assert_called_once()
            restarted.http.open.assert_not_called()
            self.assertEqual(provider.request_json.call_args.args[1], {"Authorization": "Bearer new-access"})
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["expires_at"], now + 3600)

    def test_record_lookup_sends_a_subject_precondition_and_common_tool_call(self):
        fixture = HttpFixture([(200, {}, {"jsonrpc":"2.0","id":1,"result":{
            "structuredContent":{"records":[],"truncated":False}
        }})])
        self.addCleanup(fixture.close)
        records = McpRecords(fixture.url,"fixture-bearer","person","tracking","external.observation",
                             source_token="a" * 43)
        identity = {"source_id":"ring","source_record_id":"sleep:sleep-1"}
        self.assertIsNone(records.find(identity))
        self.assertEqual(fixture.subject_preconditions,["cGVyc29u"])
        self.assertEqual(fixture.source_tokens, ["a" * 43])
        path,_,body = fixture.requests[0]
        self.assertEqual(path,"/mcp")
        self.assertEqual(json.loads(body)["params"],{
            "name":"get_data_records","arguments":{
                "domain_id":"tracking","record_type":"external.observation",
                "payload_contains":{"provenance":identity},"limit":2,
            },
        })

    def test_document_sync_replays_changes_and_prevents_resurrection_after_delete(self):
        with tempfile.TemporaryDirectory() as temp:
            path = pathlib.Path(temp) / "outbox.db"
            provider = Mock()
            records = Mock()
            inputs = []
            record = {}

            def write(**fields):
                inputs.append(fields)
                if fields["operation"] == "delete_record":
                    record.clear()
                    return {"status": "deleted"}
                revision = record.get("revision", 0) + 1
                record.update({"id": "activity", "revision": revision, "payload": fields["payload"]})
                return {"status": "saved"}

            records.write.side_effect = write
            records.find.side_effect = lambda _identity: dict(record) or None
            bridge = OuraDocuments(provider,"authorized","owner",records,"ring")
            provider.request_json.return_value = {
                "id":"sleep-1","bedtime_start":"2026-11-29T00:00:00Z",
                "bedtime_end":"2026-11-29T08:00:00Z","total_sleep_duration":28800,
                "unregistered_field":"not persisted",
            }

            def event(key, hour, operation="update"):
                return {"event_key":key,"occurred_at":f"2026-11-29T{hour:02}:00:00Z",
                        "payload":{"resource_type":"sleep","resource_id":"sleep-1","operation":operation}}

            outbox = Outbox(path)
            outbox.enqueue(event("first", 9))
            intake = Mock()
            intake.send.side_effect = [DeliveryError("lost event acknowledgement"),"queued"]
            self.assertTrue(outbox.deliver(intake,documents=bridge,now=0))
            self.assertTrue(Outbox(path).deliver(intake,documents=bridge,now=1))
            self.assertEqual(len(inputs),1)
            self.assertEqual(inputs[0]["source_identity"]["source_record_id"],"sleep:sleep-1")
            self.assertNotIn("unregistered_field", record["payload"]["observation"])
            provider.request_json.return_value["total_sleep_duration"] = 28700
            bridge.apply(event("newer",10),outbox)
            self.assertEqual(inputs[1]["operation"],"update_record")
            self.assertEqual(inputs[1]["expected_revision"],1)
            bridge.apply(event("late-delete",9,"delete"),outbox)
            self.assertEqual(len(inputs),2)
            bridge.apply(event("actual-delete",11,"delete"),outbox)
            self.assertEqual(inputs[2]["expected_revision"],2)
            bridge.apply(event("resurrect",12),Outbox(path))
            self.assertFalse(record)
            self.assertEqual(len(inputs),3)

    def test_document_sync_respects_permanent_server_erasure(self):
        with tempfile.TemporaryDirectory() as temp:
            provider = Mock()
            provider.request_json.return_value = {"id":"daily-1","day":"2026-11-29","score":83}
            records = Mock()
            records.find.return_value = None
            records.write.side_effect = ErasedSource("permanently erased")
            bridge = OuraDocuments(provider,"authorized","owner",records,"ring")
            outbox = Outbox(pathlib.Path(temp)/"fixture.db")
            event = {"occurred_at":"2026-11-29T12:00:00Z","payload":{
                "resource_type":"daily_sleep","resource_id":"daily-1","operation":"update",
            }}
            bridge.apply(event,outbox)
            event["occurred_at"] = "2026-11-29T13:00:00Z"
            bridge.apply(event,outbox)
            records.write.assert_called_once()

    def test_verified_callback_persists_and_replays_after_a_restart(self):
        with tempfile.TemporaryDirectory() as temp:
            path = pathlib.Path(temp) / "outbox.db"
            outbox = Outbox(path)
            outbox.bind("oura_account","owner")
            outbox.bind("watch_tower_source",("https://watch.example.test","person","domain","watch"))
            Outbox(path).bind("watch_tower_source",("https://watch.example.test","person","domain","watch"))
            with self.assertRaisesRegex(DeliveryError,"different account or intake source"):
                Outbox(path).bind("watch_tower_source",("https://watch.example.test","other","domain","watch"))
            factory = functools.partial(Handler, verify_token="verify", secret="fixture",
                                        account="owner", event_kind="source.changed", version=1, outbox=outbox)
            with ThreadingHTTPServer(("127.0.0.1", 0), factory) as server:
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    url = f"http://127.0.0.1:{server.server_port}/oura-webhook"
                    with urllib.request.urlopen(url+"?verification_token=verify&challenge=value",timeout=2) as response:
                        self.assertEqual(json.load(response), {"challenge": "value"})
                    body = json.dumps({"user_id": "owner", "event_type": "update", "data_type": "sleep",
                                       "object_id": "sample", "event_time": "2026-11-29T00:00:00Z"}).encode()
                    epoch = str(int(time.time()))
                    signature = hmac.digest(b"fixture", epoch.encode()+body, "sha256").hex()
                    for _ in range(2):
                        request = urllib.request.Request(url, body, {"x-oura-timestamp": epoch,
                                                                    "x-oura-signature": signature})
                        with urllib.request.urlopen(request, timeout=2) as response:
                            self.assertEqual(response.status, 202)
                finally:
                    server.shutdown()
                    thread.join()
            intake = Mock()
            intake.send.side_effect = [DeliveryError("fixture network interruption"), "queued"]
            self.assertTrue(Outbox(path).deliver(intake, now=10))
            self.assertFalse(Outbox(path).deliver(intake, now=10))
            self.assertTrue(Outbox(path).deliver(intake, now=11))
            self.assertFalse(Outbox(path).deliver(intake, now=12))
            self.assertEqual(intake.send.call_args_list[0], intake.send.call_args_list[1])

    def test_signed_webhook_key_survives_resigned_delivery(self):
        raw = json.dumps({"event_type": "update", "data_type": "sleep", "object_id": "activity-1",
                          "event_time": "2026-11-29T09:00:00+09:00", "user_id": "owner"}).encode()
        now = int(datetime.datetime(2026, 11, 29, tzinfo=datetime.timezone.utc).timestamp())
        secret = "fixture-secret"

        def signed(body, timestamp, account="owner", verify_at=now):
            stamp = str(timestamp)
            sig = hmac.digest(secret.encode(), stamp.encode() + raw, "sha256").hex().upper()
            return oura.webhook_event(body, stamp, sig, secret, account, "source.changed", 1, now=verify_at)

        first = signed(raw, now)
        self.assertEqual(first, signed(raw, (now + 2) * 1000))
        self.assertEqual(first["payload"]["resource_id"], "activity-1")
        self.assertNotIn("user_id", first["payload"])
        for invalid in [lambda: signed(raw + b" ", now),
                        lambda: signed(raw, now, "wrong-owner"),
                        lambda: signed(raw, now, verify_at=now + 301)]:
            with self.assertRaises(DeliveryError):
                invalid()

    def test_heart_rate_checks_account_and_replays_the_same_batches(self):
        row = {"timestamp": "2026-11-29T00:05:00Z", "bpm": 72, "source": "awake"}
        service = oura.Oura()
        start, end = "2026-11-29T00:00:00Z", "2026-11-30T00:00:00Z"
        for attempt in range(2):
            service.request_json = Mock(side_effect=[{"id": "owner"}, {"data": [row, row], "next_token": "a"},
                                                     {"data": [], "next_token": None}])
            intake = Mock()
            self.assertEqual(service.send_heart_rate("fixture", "owner", start, end, "watch.hr", intake), 1)
            self.assertTrue(service.request_json.call_args_list[0].args[0].endswith("/personal_info"))
            self.assertIn("next_token=a", service.request_json.call_args_list[2].args[0])
            write = intake.send.call_args.args
            if attempt == 0:
                first = write
            self.assertEqual(write, first)
        service.request_json = Mock(return_value={"id": "other"})
        intake = Mock()
        with self.assertRaisesRegex(DeliveryError, "different account"):
            service.send_heart_rate("fixture", "owner", start, end, "watch.hr", intake)
        intake.send.assert_not_called()

    def test_refresh_posts_form_secrets_to_the_oauth_endpoint(self):
        service = oura.Oura()
        service.request_json = Mock(return_value={"access_token": "new-access", "refresh_token": "new-refresh"})
        self.assertEqual(service.refresh("client", "secret", "old-refresh")["refresh_token"], "new-refresh")
        url, headers, form = service.request_json.call_args.args
        self.assertEqual(url, oura.TOKEN_URL)
        self.assertTrue(headers["Authorization"].startswith("Basic "))
        self.assertIn(b"grant_type=refresh_token", form)


if __name__ == "__main__":
    unittest.main()
