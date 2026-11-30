"""Send normalized event and series requests with a registered source token."""

import datetime
import email.utils
import http.client
import ipaddress
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

MAX_BODY = 256 * 1024
MAX_RECEIPT = 8192
RETRYABLE = {408, 429, 500, 502, 503, 504}
ROUTES = {"event": "events", "series": "series"}


class DeliveryError(Exception):
    """A failure safe to report without including credentials or payloads."""


class RetryLater(DeliveryError):
    def __init__(self, message, retry_after):
        super().__init__(message)
        self.retry_after = retry_after


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def server_origin(url):
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
        host = parsed.hostname
    except ValueError:
        raise DeliveryError("invalid Watch Tower origin") from None
    try:
        loopback = ipaddress.ip_address(host).is_loopback
    except ValueError:
        loopback = host == "localhost"
    if (not host or parsed.username is not None or parsed.password is not None
            or parsed.path not in ("", "/") or parsed.query or parsed.fragment
            or port == 0 or not (parsed.scheme == "https" or parsed.scheme == "http" and loopback)):
        raise DeliveryError("use a Watch Tower HTTPS origin or loopback HTTP origin")
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))


def retry_delay(header, fallback):
    if not header:
        return fallback
    try:
        return max(fallback, int(header))
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(header)
            if when.tzinfo is None:
                return fallback
            return max(fallback, (when - datetime.datetime.now(datetime.timezone.utc)).total_seconds())
        except (TypeError, ValueError, OverflowError):
            return fallback


class Intake:
    def __init__(self, url, token, *, attempts=4, sleep=time.sleep):
        self.origin = server_origin(url)
        if not isinstance(token, str) or len(token) < 32 or not token.isascii() or not token.isprintable() or any(c.isspace() for c in token):
            raise DeliveryError("provide a valid WATCH_TOWER_SOURCE_TOKEN")
        if not isinstance(attempts, int) or attempts < 1:
            raise ValueError("attempts must be a positive integer")
        self.token = token
        self.attempts = attempts
        self.sleep = sleep
        self.http = urllib.request.build_opener(NoRedirect())

    def source_scope(self):
        request = urllib.request.Request(f"{self.origin}/ingest/v1/source", headers={
            "Authorization": "Bearer " + self.token,
        })
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(MAX_RECEIPT + 1)
            result = json.loads(raw) if len(raw) <= MAX_RECEIPT else None
        except (OSError, ValueError, http.client.HTTPException):
            raise DeliveryError("could not verify the Watch Tower source scope") from None
        fields = ("subject_id", "domain_id", "source_id")
        if not isinstance(result, dict) or not all(isinstance(result.get(name), str) and result[name] for name in fields):
            raise DeliveryError("intake did not return a valid source scope")
        return tuple(result[name] for name in fields)

    def send(self, stream, body):
        if not isinstance(stream, str) or stream not in ROUTES or not isinstance(body, dict):
            raise DeliveryError("expected an event or series request with an object body")
        key = body.get("event_key" if stream == "event" else "request_key")
        if not isinstance(key, str) or not key.strip():
            raise DeliveryError("a stable event_key or request_key is required")
        if {"subject_id", "domain_id", "source_id"} & body.keys():
            raise DeliveryError("the source token supplies subject, domain, and source")
        try:
            encoded = json.dumps(body, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
        except (ValueError, TypeError):
            raise DeliveryError("request body is not valid JSON") from None
        if len(encoded) > MAX_BODY:
            raise DeliveryError("request body exceeds the intake limit")
        endpoint = f"{self.origin}/ingest/v1/{ROUTES[stream]}"
        request = urllib.request.Request(endpoint, encoded, {
            "Authorization": "Bearer " + self.token, "Content-Type": "application/json",
        })
        expected = {"queued"} if stream == "event" else {"accepted", "replayed"}
        for attempt in range(self.attempts):
            delay = min(2 ** attempt, 30)
            try:
                with self.http.open(request, timeout=15) as response:
                    status = response.status
                    receipt = response.read(MAX_RECEIPT + 1)
                payload = json.loads(receipt) if len(receipt) <= MAX_RECEIPT else None
                expected_http = 202 if stream == "event" else 200
                if status != expected_http or not isinstance(payload, dict) or payload.get("status") not in expected:
                    raise DeliveryError("intake did not return a valid acknowledgement")
                return payload["status"]
            except urllib.error.HTTPError as error:
                status = error.code
                delay = retry_delay(error.headers.get("Retry-After"), delay)
                error.close()
                if status not in RETRYABLE:
                    raise DeliveryError(f"intake rejected request with HTTP {status}") from None
            except (OSError, ValueError, http.client.HTTPException):
                # The response may have been lost after the server accepted the batch.
                pass
            if attempt + 1 == self.attempts or delay > 30:
                raise DeliveryError("intake could not acknowledge delivery; retain this batch for replay")
            self.sleep(delay)


def main():
    if len(sys.argv) != 2:
        raise DeliveryError("usage: python send.py WATCH_TOWER_ORIGIN < batches.ndjson")
    intake = Intake(sys.argv[1], os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    line_number = 0
    while raw := sys.stdin.buffer.readline(MAX_BODY + 4096):
        line_number += 1
        if not raw.strip():
            continue
        try:
            if len(raw) >= MAX_BODY + 4096:
                raise DeliveryError("batch line exceeds the intake limit")
            item = json.loads(raw)
            if not isinstance(item, dict) or set(item) != {"stream", "body"} or not isinstance(item["stream"], str):
                raise DeliveryError("expected stream and body fields")
            status = intake.send(item["stream"], item["body"])
        except DeliveryError as error:
            raise DeliveryError(f"batch line {line_number}: {error}") from None
        except (ValueError, UnicodeError):
            raise DeliveryError(f"batch line {line_number}: invalid JSON") from None
        print(json.dumps({"line": line_number, "status": status}), flush=True)


if __name__ == "__main__":
    try:
        main()
    except DeliveryError as error:
        sys.exit(str(error))
