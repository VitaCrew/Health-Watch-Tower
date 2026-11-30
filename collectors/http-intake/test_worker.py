import datetime as dt
import os
import tempfile
import unittest
from argparse import Namespace
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

from outbox import Outbox
from send import DeliveryError
from test_hevy import ACCOUNT, workout
from test_liftosaur import EXAMPLE
import worker


class WorkerTests(unittest.TestCase):
    def test_external_pass_reloads_a_rotated_mcp_bearer(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source_file = root / "source"
            source_file.write_text("s" * 43, encoding="utf-8")
            bearer_file = root / "bearer"
            job = {
                "origin": "http://127.0.0.1", "domain_id": "fitness", "source_id": "gym",
                "mode": "external", "provider": "hevy", "record_type": "workout.session",
                "source_token_file": str(source_file), "state_db": str(root / "state.sqlite"),
                "mcp_token_file": str(bearer_file),
            }
            with patch("worker.Intake") as intake, patch("worker.McpRecords") as records, \
                    patch("worker.sync_provider") as sync:
                intake.return_value.source_scope.return_value = ("person", "fitness", "gym")
                sync.side_effect = lambda *args: (0, args[-1])
                for current in ("first-fixture-bearer", "rotated-fixture-bearer"):
                    bearer_file.write_text(current + "\n", encoding="utf-8")
                    worker.run_job(job)
                    self.assertEqual(records.call_args.args[1], current)

    def test_browser_claim_keeps_provider_key_out_of_the_watch_tower_request(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            token_file = root / "source"
            key_file = root / "provider.key"
            args = Namespace(origin="http://127.0.0.1", mode="managed",
                             token_file=str(token_file), browser_key_file=str(key_file))
            code = "c" * 43
            with patch("worker.browser_approval.approve", side_effect=lambda submit, **_: submit(code, "fixture-key")), \
                    patch("worker.post_json", return_value={"token": "t" * 43}) as post, patch("builtins.print"):
                worker.claim(args)
            post.assert_called_once_with(args.origin, "/ingest/v1/connections/claim", code, {"mode": "managed"})
            self.assertEqual(token_file.read_text(encoding="utf-8").strip(), "t" * 43)
            self.assertEqual(key_file.read_text(encoding="utf-8").strip(), "fixture-key")

    def test_shared_worker_sends_identical_records_in_both_modes(self):
        end = dt.datetime(2026, 11, 30, 10, tzinfo=dt.timezone.utc)
        for provider, provider_cls, rows in (
            ("hevy", "hevy.Hevy", [workout()]),
            ("liftosaur", "liftosaur.Liftosaur", [{"id": 42, "text": EXAMPLE}]),
        ):
            with self.subTest(provider=provider), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                token = root / "source"
                token.write_text("t" * 43, encoding="utf-8")
                job = {"origin": "http://127.0.0.1", "domain_id": "fitness", "source_id": "gym",
                       "record_type": "workout.session", "source_token_file": str(token),
                       "provider": provider, "account_id": ACCOUNT, "api_key_env": "FIXTURE_KEY",
                       "mcp_token_env": "FIXTURE_MCP"}
                clock = Mock(wraps=dt.datetime)
                clock.now.return_value = end
                with patch.dict(os.environ, {"FIXTURE_KEY": "fixture", "FIXTURE_MCP": "fixture"}), \
                        patch("worker.dt.datetime", clock), \
                        patch("worker.Intake") as intake, \
                        patch("worker." + provider_cls) as upstream, \
                        patch("worker.McpRecords.call", side_effect=[{"records": []}, {"id": "fixture"}]) as rpc, \
                        patch("mcp_records.post_json", side_effect=[{"records": []}, {"id": "fixture"}]) as http:
                    intake.return_value.source_scope.return_value = ("person", "fitness", "gym")
                    upstream.return_value.pages.return_value = rows
                    upstream.return_value.key = "fixture"
                    self.assertEqual(worker.run_job(dict(job, mode="external", state_db=str(root / "agent.db"))), 1)
                    self.assertEqual(worker.run_job(dict(job, mode="managed", state_db=str(root / "managed.db"))), 1)
                    external_write = rpc.call_args.args[1]
                    managed_write = http.call_args.args[3]
                    self.assertEqual(external_write, managed_write)
                    self.assertGreater(len(managed_write["items"]), 1)

    def test_failed_pass_does_not_advance_cursor(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            token = root / "source"
            token.write_text("t" * 43, encoding="utf-8")
            state = str(root / "state.db")
            job = {"origin": "http://127.0.0.1", "mode": "managed", "provider": "hevy",
                   "domain_id": "fitness", "source_id": "gym", "record_type": "workout.session",
                   "source_token_file": str(token), "state_db": state}
            with patch("worker.Intake") as intake, patch("worker.sync_provider") as sync:
                intake.return_value.source_scope.return_value = ("person", "fitness", "gym")
                sync.side_effect = DeliveryError("temporary")
                with self.assertRaises(DeliveryError):
                    worker.run_job(job)
                with closing(Outbox(state).connect()) as db:
                    self.assertIsNone(db.execute("SELECT value FROM sync_cursor").fetchone())

