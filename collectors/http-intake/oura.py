"""External Oura OAuth, webhook normalization, and heart-rate collection."""

import base64
import datetime
import hashlib
import hmac
import http.client
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

from oauth_tokens import RotatingTokens, WrongAccount, expiring_token_pair, valid_token
from send import DeliveryError, Intake, NoRedirect, RETRYABLE, retry_delay

APP_AUTH = "https://cloud.ouraring.com/oauth/authorize"
TOKEN_URL = "https://api.ouraring.com/oauth/token"
COLLECTION = "https://api.ouraring.com/v2/usercollection"
MAX_RESPONSE = 2 * 1024 * 1024


def digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def datetime_utc(text):
    try:
        at = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
        if at.tzinfo is not None:
            return at.astimezone(datetime.timezone.utc)
    except (AttributeError, ValueError, OverflowError):
        pass
    raise DeliveryError("invalid Oura timestamp")


def authorization_url(client_id, redirect_uri, state, verifier, scopes=("personal", "heartrate")):
    if not state or not 43 <= len(verifier) <= 128:
        raise DeliveryError("OAuth state and a PKCE verifier are required")
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    return APP_AUTH + "?" + urllib.parse.urlencode({
        "client_id": client_id, "redirect_uri": redirect_uri, "state": state,
        "response_type": "code", "scope": " ".join(scopes),
        "code_challenge": challenge, "code_challenge_method": "S256",
    })


def webhook_challenge(query, verification_token):
    supplied, challenge = query.get("verification_token"), query.get("challenge")
    if (not verification_token or not isinstance(supplied, str)
            or not hmac.compare_digest(supplied.encode(), verification_token.encode())
            or not isinstance(challenge, str) or not 0 < len(challenge) <= 256):
        raise DeliveryError("invalid Oura webhook challenge")
    return {"challenge": challenge}


def webhook_event(body, timestamp, signature, secret, expected_account, kind, version, *, now=None):
    if not secret or not 0 < len(body) <= 65536:
        raise DeliveryError("invalid Oura webhook")
    try:
        try:
            epoch = int(timestamp)
            sent_at = epoch / 1000 if epoch > 10_000_000_000 else epoch
        except ValueError:
            sent_at = datetime_utc(timestamp).timestamp()
        if len(signature) != 64:
            raise ValueError("invalid length")
        supplied = bytes.fromhex(signature)
    except (TypeError, ValueError, OverflowError):
        raise DeliveryError("invalid Oura webhook signature") from None
    expected = hmac.digest(secret.encode(), timestamp.encode() + body, "sha256")
    if abs((time.time() if now is None else now) - sent_at) > 300 or not hmac.compare_digest(expected, supplied):
        raise DeliveryError("invalid Oura webhook signature")
    try:
        event = json.loads(body)
    except (ValueError, UnicodeError):
        raise DeliveryError("invalid Oura webhook body") from None
    if not isinstance(event, dict) or str(event.get("user_id", "")) != expected_account or not expected_account:
        raise DeliveryError("Oura account does not match the configured source")
    operation, data_type, object_id = (event.get(k) for k in ("event_type", "data_type", "object_id"))
    if (operation not in ("create", "update", "delete") or not isinstance(data_type, str)
            or not 0 < len(data_type) <= 64 or not isinstance(object_id, str) or not 0 < len(object_id) <= 160):
        raise DeliveryError("invalid Oura change notification")
    at = datetime_utc(event.get("event_time")).isoformat(timespec="microseconds")
    payload = {"provider": "oura", "operation": operation, "resource_type": data_type, "resource_id": object_id}
    return {"kind": kind, "schema_version": version, "occurred_at": at,
            "event_key": "oura:" + digest([at, payload]), "payload": payload}


class OuraTokens(RotatingTokens):
    provider = "Oura"
    token_url = TOKEN_URL
    account_field = "user_id"

    def refreshed_pair(self, data):
        return expiring_token_pair(data, self.clock())


def configured_access_token(account):
    if path := os.getenv("OURA_TOKEN_FILE"):
        return OuraTokens(path, os.getenv("OURA_CLIENT_ID"), os.getenv("OURA_CLIENT_SECRET"), account).get_access
    return os.getenv("OURA_ACCESS_TOKEN")


def verify_account(provider, access_token, expected_account):
    owner = provider.request_json(COLLECTION + "/personal_info", {"Authorization": "Bearer " + access_token})
    if owner.get("id") != expected_account:
        raise WrongAccount("Oura token belongs to a different account")


class Oura:
    def __init__(self, *, sleep=time.sleep):
        self.http = urllib.request.build_opener(NoRedirect())
        self.sleep = sleep

    def request_json(self, url, headers, data=None):
        request = urllib.request.Request(url, data, {"User-Agent": "Watch-Tower-Oura-Collector/0.1", **headers})
        # Authorization codes and refresh tokens are single-use.
        attempts = 1 if data is not None else 4
        for attempt in range(attempts):
            delay = 2 ** attempt
            try:
                with self.http.open(request, timeout=15) as response:
                    raw = response.read(MAX_RESPONSE + 1)
                if len(raw) > MAX_RESPONSE:
                    raise DeliveryError("Oura response exceeds the collector limit")
                result = json.loads(raw)
                if not isinstance(result, dict):
                    raise DeliveryError("invalid Oura response")
                return result
            except urllib.error.HTTPError as error:
                status = error.code
                delay = retry_delay(error.headers.get("Retry-After"), delay)
                error.close()
                if status not in RETRYABLE:
                    raise DeliveryError(f"Oura rejected request with HTTP {status}") from None
            except (OSError, ValueError, http.client.HTTPException):
                pass
            if attempt + 1 == attempts or delay > 30:
                raise DeliveryError("Oura could not acknowledge the request")
            self.sleep(delay)

    def exchange(self, client_id, secret, code, verifier, redirect_uri):
        return self.token(client_id, secret, {"grant_type": "authorization_code", "code": code,
                                            "code_verifier": verifier, "redirect_uri": redirect_uri})

    def refresh(self, client_id, secret, token):
        return self.token(client_id, secret, {"grant_type": "refresh_token", "refresh_token": token})

    def token(self, client_id, secret, data):
        basic = base64.b64encode(f"{client_id}:{secret}".encode()).decode()
        tokens = self.request_json(TOKEN_URL, {
            "Authorization": "Basic " + basic,
            "Content-Type": "application/x-www-form-urlencoded",
        }, urllib.parse.urlencode(data).encode())
        if any(not isinstance(tokens.get(name), str) or not tokens[name] for name in ("access_token", "refresh_token")):
            raise DeliveryError("Oura did not return both OAuth tokens")
        return tokens

    def send_heart_rate(self, access_token, expected_account, start, end, kind, intake):
        if not access_token or not expected_account:
            raise DeliveryError("provide an authorized Oura token and account ID")
        start, end = datetime_utc(start), datetime_utc(end)
        if not start < end <= start + datetime.timedelta(days=7):
            raise DeliveryError("Oura collection range must be at most seven days")
        if callable(access_token):
            access_token = access_token(lambda token: verify_account(self, token, expected_account))
        if not valid_token(access_token):
            raise DeliveryError("provide an authorized Oura token")
        verify_account(self, access_token, expected_account)
        auth = {"Authorization": "Bearer " + access_token}
        params = {"start_datetime": start.isoformat(), "end_datetime": end.isoformat(),
                  "fields": "timestamp,bpm,source"}
        seen, count = set(), 0
        for _ in range(100):
            result = self.request_json(COLLECTION + "/heartrate?" + urllib.parse.urlencode(params), auth)
            rows = result.get("data")
            if not isinstance(rows, list):
                raise DeliveryError("invalid Oura heart-rate page")
            points = {}
            for row in rows:
                if not isinstance(row, dict) or type(row.get("bpm")) is not int or not 1 <= row["bpm"] <= 350:
                    raise DeliveryError("invalid Oura heart-rate sample")
                at = datetime_utc(row.get("timestamp"))
                if not start <= at < end:
                    continue
                source = row.get("source")
                if not isinstance(source, str) or not 0 < len(source) <= 64:
                    raise DeliveryError("invalid Oura heart-rate source")
                occurred_at = at.isoformat(timespec="microseconds")
                key = "oura:" + digest([occurred_at, source])
                point = {"occurred_at": occurred_at, "sample_key": key,
                         "value": {"bpm": row["bpm"], "provider": "oura", "context": source}}
                if key in points and points[key] != point:
                    raise DeliveryError("Oura returned conflicting samples")
                points[key] = point
            batch = [points[key] for key in sorted(points)]
            for offset in range(0, len(batch), 500):
                samples = batch[offset:offset + 500]
                intake.send("series", {"kind": kind, "request_key": "oura:" + digest(samples), "samples": samples})
                count += len(samples)
            cursor = result.get("next_token")
            if cursor is None:
                return count
            if not isinstance(cursor, str) or not 0 < len(cursor) <= 2048 or cursor in seen:
                raise DeliveryError("invalid Oura pagination cursor")
            seen.add(cursor)
            params["next_token"] = cursor
        raise DeliveryError("Oura collection exceeded the page limit")


if __name__ == "__main__":
    try:
        if len(sys.argv) != 5:
            raise DeliveryError("usage: python oura.py WATCH_TOWER_ORIGIN SERIES_KIND START END")
        origin, kind, start, end = sys.argv[1:]
        intake = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
        account = os.getenv("OURA_ACCOUNT_ID")
        delivered = Oura().send_heart_rate(configured_access_token(account), account, start, end, kind, intake)
        print(json.dumps({"accepted_samples": delivered}))
    except DeliveryError as error:
        sys.exit(str(error))
