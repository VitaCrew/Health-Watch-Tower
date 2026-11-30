import io
import json
import os
import pathlib
import tempfile
import unittest
import urllib.parse
from unittest.mock import Mock

from send import DeliveryError
from strava_oauth import StravaTokens, TOKEN_URL, WrongAthlete

NOW = 1796041370
ORIGINAL = {"access_token": "original-access", "refresh_token": "original-refresh",
            "expires_at": NOW + 5}
ROTATED = {"access_token": "new-access", "refresh_token": "new-refresh",
           "expires_at": NOW + 7200}


class StravaOAuthTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = pathlib.Path(directory.name) / "strava.json"
        self.write({**ORIGINAL, "athlete": {"id": 42}})
        self.tokens = StravaTokens(self.file, "123", "collector-secret", 42, clock=lambda: NOW)
        self.tokens.http.open = Mock(return_value=io.BytesIO(json.dumps(ROTATED).encode()))

    def write(self, credentials):
        self.file.write_text(json.dumps(credentials), encoding="utf-8")
        if os.name == "posix":
            self.file.chmod(0o600)

    def read(self):
        return json.loads(self.file.read_text(encoding="utf-8"))

    def test_refresh_posts_form_and_replaces_access_and_refresh_together(self):
        verify = Mock()
        self.assertEqual(self.tokens.get_access(verify), "new-access")
        verify.assert_called_once_with("new-access")
        request = self.tokens.http.open.call_args.args[0]
        self.assertEqual(request.full_url, TOKEN_URL)
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(urllib.parse.parse_qs(request.data.decode()), {
            "grant_type": ["refresh_token"], "refresh_token": ["original-refresh"],
            "client_id": ["123"], "client_secret": ["collector-secret"],
        })
        self.assertEqual(self.read(), {**ROTATED, "athlete_id": 42})
        self.assertEqual(self.tokens.get_access(verify), "new-access")
        self.tokens.http.open.assert_called_once()

    def test_transient_identity_check_resumes_after_restart_without_reusing_old_refresh_token(self):
        with self.assertRaisesRegex(DeliveryError, "offline"):
            self.tokens.get_access(Mock(side_effect=DeliveryError("offline")))
        self.assertEqual(self.read()["pending"], ROTATED)
        self.assertEqual(self.read()["refresh_token"], "original-refresh")
        restarted = StravaTokens(self.file, "123", "collector-secret", 42, clock=lambda: NOW)
        restarted.http.open = Mock(side_effect=AssertionError("must use pending rotation"))
        self.assertEqual(restarted.get_access(Mock()), "new-access")
        self.assertEqual(self.read(), {**ROTATED, "athlete_id": 42})

    def test_wrong_athlete_discards_pending_credentials(self):
        with self.assertRaises(WrongAthlete):
            self.tokens.get_access(Mock(side_effect=WrongAthlete("account mismatch")))
        self.assertEqual(self.read(), {**ORIGINAL, "athlete_id": 42})

    def test_token_file_for_another_athlete_never_calls_strava(self):
        self.write({**ORIGINAL, "athlete": {"id": 43}})
        with self.assertRaises(WrongAthlete):
            self.tokens.get_access(Mock())
        self.tokens.http.open.assert_not_called()

    def test_unacknowledged_refresh_does_not_retry_single_use_token(self):
        self.tokens.http.open.side_effect = OSError("connection interrupted")
        with self.assertRaisesRegex(DeliveryError, "not acknowledged"):
            self.tokens.get_access(Mock())
        self.tokens.http.open.assert_called_once()
        self.assertEqual(self.read(), {**ORIGINAL, "athlete": {"id": 42}})
