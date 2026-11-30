"""Durable OAuth token rotation for collectors with account-bound credentials."""

import http.client
import json
import os
import sqlite3
import stat
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from outbox import exclusive_writer
from send import DeliveryError, NoRedirect, RetryLater, retry_delay

MAX_TOKEN_FILE = 64 * 1024


class WrongAccount(DeliveryError):
    """An OAuth token belongs to an unexpected upstream account."""


def valid_token(value):
    return (isinstance(value, str) and 0 < len(value) <= 8192
            and value.isascii() and value.isprintable() and not any(c.isspace() for c in value))


def token_pair(data):
    if not isinstance(data, dict) or not all(valid_token(data.get(name)) for name in ("access_token", "refresh_token")):
        raise DeliveryError("OAuth response requires an access and refresh token")
    expires = data.get("expires_at")
    if type(expires) is not int or expires <= 0:
        raise DeliveryError("OAuth response requires an expiration time")
    return {field: data[field] for field in ("access_token", "refresh_token", "expires_at")}


def expiring_token_pair(data, now):
    lifetime = data.get("expires_in") if isinstance(data, dict) else None
    if type(lifetime) is not int or lifetime <= 0:
        raise DeliveryError("OAuth response requires a positive expiry interval")
    return token_pair({**data, "expires_at": int(now) + lifetime})


class RotatingTokens:
    wrong_account = WrongAccount
    refresh_scope = None
    refresh_action = None

    def __init__(self, path, client_id, client_secret, account, *, clock=time.time):
        if not valid_token(client_id) or not valid_token(client_secret):
            raise DeliveryError(f"set the {self.provider} OAuth client ID and secret")
        self.path, self.account, self.clock = Path(path), account, clock
        self.client_id, self.client_secret = client_id, client_secret
        self.http = urllib.request.build_opener(NoRedirect())

    def account_id(self, data):
        return data.get(self.account_field)

    def active_pair(self, data):
        return token_pair(data)

    def refreshed_pair(self, data):
        return token_pair(data)

    def load(self):
        if self.path.is_symlink():
            raise DeliveryError("the OAuth token file must be a regular file")
        try:
            with self.path.open("rb") as file:
                mode = os.fstat(file.fileno()).st_mode
                if not stat.S_ISREG(mode) or (os.name == "posix" and mode & 0o077):
                    raise DeliveryError("restrict the OAuth token file to the collector account")
                raw = file.read(MAX_TOKEN_FILE + 1)
            data = json.loads(raw) if len(raw) <= MAX_TOKEN_FILE else None
        except (OSError, ValueError, RecursionError):
            raise DeliveryError("could not load the OAuth token file") from None
        pair = self.active_pair(data)
        stored_account = self.account_id(data)
        if type(stored_account) is not type(self.account) or stored_account != self.account:
            raise self.wrong_account(f"{self.provider} token file belongs to a different account")
        pending = data.get("pending")
        if pending is not None:
            pending = token_pair(pending)
        return {**pair, self.account_field: self.account}, pending

    def save(self, data):
        temp = None
        try:
            with tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False, mode="wb") as file:
                temp = Path(file.name)
                file.write(json.dumps(data, separators=(",", ":")).encode())
                file.flush()
                os.fsync(file.fileno())
            os.replace(temp, self.path)
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)

    def refresh(self, token):
        fields = {
            "grant_type": "refresh_token", "refresh_token": token,
            "client_id": self.client_id, "client_secret": self.client_secret,
        }
        if self.refresh_scope:
            fields["scope"] = self.refresh_scope
        if self.refresh_action:
            fields["action"] = self.refresh_action
        form = urllib.parse.urlencode(fields).encode()
        request = urllib.request.Request(self.token_url, form, {
            "Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json",
        })
        # A successful request may invalidate the prior refresh token.
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(MAX_TOKEN_FILE + 1)
                data = json.loads(raw) if len(raw) <= MAX_TOKEN_FILE else None
        except urllib.error.HTTPError as error:
            with error:
                if error.code == 429:
                    raise RetryLater(f"{self.provider} OAuth rate limit reached",
                                     min(retry_delay(error.headers.get("Retry-After"), 300), 86400)) from None
            raise DeliveryError(f"{self.provider} rejected OAuth refresh") from None
        except (OSError, ValueError, RecursionError, http.client.HTTPException):
            raise DeliveryError(f"{self.provider} OAuth refresh was not acknowledged") from None
        pair = self.refreshed_pair(data)
        if pair["expires_at"] <= self.clock():
            raise DeliveryError(f"{self.provider} returned an expired access token")
        return pair

    def get_access(self, verify_account):
        try:
            with exclusive_writer(str(self.path) + ".refresh-lock"):
                return self._get_access(verify_account)
        except sqlite3.Error:
            raise DeliveryError("could not lock the OAuth token file for refresh") from None

    def _get_access(self, verify_account):
        active, pending = self.load()
        now = self.clock()
        if pending is None and active["expires_at"] > now + 300:
            return active["access_token"]
        if pending is None or pending["expires_at"] <= now:
            previous = pending or active
            pending = self.refresh(previous["refresh_token"])
            self.save({**active, "pending": pending})
        try:
            verify_account(pending["access_token"])
        except WrongAccount:
            self.save(active)
            raise
        self.save({**pending, self.account_field: self.account})
        return pending["access_token"]
