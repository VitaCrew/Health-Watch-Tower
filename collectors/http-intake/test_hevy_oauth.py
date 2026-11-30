import io
import json
import os
import pathlib
import tempfile
import unittest
import urllib.parse
from unittest.mock import Mock

from hevy import HevyTokens
from oauth_tokens import WrongAccount
from send import DeliveryError
from test_hevy import ACCOUNT, WORKOUT

NOW = 1796043420
ROTATED = {"access_token": "new-access", "refresh_token": "new-refresh", "expires_in": 3600}


class HevyOAuthTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = pathlib.Path(directory.name) / "token.json"
        self.write({"user_id": ACCOUNT, "access_token": "earlier-access",
                    "refresh_token": "earlier-refresh", "expires_in": 3600})
        self.manager = HevyTokens(self.path, "app-id", "app-secret", ACCOUNT, clock=lambda: NOW)
        self.manager.http.open = Mock(return_value=io.BytesIO(json.dumps(ROTATED).encode()))

    def write(self, value):
        self.path.write_text(json.dumps(value), encoding="utf-8")
        if os.name == "posix":
            self.path.chmod(0o600)

    def read(self):
        return json.loads(self.path.read_text(encoding="utf-8"))

    def test_initial_response_rotates_and_persists_an_absolute_expiration(self):
        verify = Mock()
        self.assertEqual(self.manager.get_access(verify), "new-access")
        verify.assert_called_once_with("new-access")
        request = self.manager.http.open.call_args.args[0]
        self.assertEqual(request.full_url, "https://hevy.com/api/token")
        self.assertEqual(urllib.parse.parse_qs(request.data.decode()), {
            "grant_type": ["refresh_token"], "refresh_token": ["earlier-refresh"],
            "client_id": ["app-id"], "client_secret": ["app-secret"],
        })
        self.assertEqual(self.read(), {"user_id": ACCOUNT, "access_token": "new-access",
                                      "refresh_token": "new-refresh", "expires_at": NOW + 3600})
        self.assertEqual(self.manager.get_access(verify), "new-access")
        self.manager.http.open.assert_called_once()

    def test_restart_reuses_staged_token_when_account_check_was_unavailable(self):
        with self.assertRaisesRegex(DeliveryError, "profile unavailable"):
            self.manager.get_access(Mock(side_effect=DeliveryError("profile unavailable")))
        self.assertEqual(self.read()["pending"]["refresh_token"], "new-refresh")
        restarted = HevyTokens(self.path, "app-id", "app-secret", ACCOUNT, clock=lambda: NOW)
        restarted.http.open = Mock(side_effect=AssertionError("must use staged token"))
        self.assertEqual(restarted.get_access(Mock()), "new-access")
        self.assertNotIn("pending", self.read())
        restarted.http.open.assert_not_called()

    def test_wrong_account_never_promotes_token_pair(self):
        with self.assertRaises(WrongAccount):
            self.manager.get_access(Mock(side_effect=WrongAccount("mismatch")))
        self.assertNotIn("pending", self.read())
        self.assertEqual(self.read()["refresh_token"], "earlier-refresh")
        self.write({**self.read(), "user_id": WORKOUT})
        self.manager.http.open.reset_mock()
        with self.assertRaises(WrongAccount):
            self.manager.get_access(Mock())
        self.manager.http.open.assert_not_called()
