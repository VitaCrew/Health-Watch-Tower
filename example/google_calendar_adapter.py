"""External Google Calendar pilot. Run with OAuth credentials from the hosting app."""

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def request(url, token, body=None, *, headers=None, method=None):
    req = Request(
        url,
        data=None if body is None else json.dumps(body).encode("utf-8"),
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json",
                 **(headers or {})},
        method=method,
    )
    with build_opener(NoRedirect()).open(req, timeout=15) as response:
        raw = response.read().decode("utf-8")
        if response.headers.get_content_type() == "text/event-stream":
            for line in raw.splitlines():
                if line.startswith("data:"):
                    return json.loads(line[5:])
            raise ValueError("MCP stream did not contain a response")
        return json.loads(raw) if raw else None


def fingerprint(*parts):
    return hashlib.sha256(json.dumps(parts, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def google_events(calendar):
    return "https://www.googleapis.com/calendar/v3/calendars/" + quote(calendar, safe="") + "/events"


def mcp(base, token, name, arguments):
    response = request(base + "/mcp", token, {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": name, "arguments": arguments},
    }, headers={"Accept": "application/json, text/event-stream"})
    result = response.get("result", {})
    if "error" in response or result.get("isError") or "structuredContent" not in result:
        code = (result.get("structuredContent") or {}).get("code")
        raise ValueError(f"Super Planet rejected {name}: {code or 'authorization or tool error'}")
    return result["structuredContent"]


def import_first(args, google_token):
    start, end = (datetime.fromisoformat(value) for value in (args.start, args.end))
    if start.tzinfo is None or end.tzinfo is None or start >= end:
        raise ValueError("The interval needs two ordered RFC3339 timestamps with offsets")
    tower_token = os.environ["WATCH_TOWER_USER_TOKEN"]
    source_token = os.environ["WATCH_TOWER_SOURCE_TOKEN"]
    scope = {"domain_id": args.domain, "record_type": args.record_type}
    mcp(args.tower, tower_token, "get_data_records", {**scope, "limit": 1})
    query = urlencode({
        "timeMin": args.start, "timeMax": args.end, "singleEvents": "true",
        "orderBy": "startTime", "maxResults": 1, "showDeleted": "false",
        "fields": "nextPageToken,items(id,etag,start,end,updated,status)",
    })
    events_url = google_events(args.calendar)
    calendar = request(events_url.removesuffix("/events") + "?fields=id", google_token)["id"]
    page = request(events_url + "?" + query, google_token)
    items = page.get("items", [])
    if not items:
        return {"status": "first_record_pending" if page.get("nextPageToken") else "source_window_empty"}
    event = items[0]
    upstream = fingerprint(calendar, event["id"])
    provenance = {"provider": "google_calendar", "event_key": upstream,
                  "version": event["etag"]}
    payload = {"start": event["start"], "end": event["end"], "provenance": provenance}
    result = request(args.tower + "/ingest/v1/connections/records/write", source_token, {
        **scope, "operation": "create_record", "request_key": upstream,
        "source_identity": {"source_id": args.source, "source_record_id": upstream},
        "occurred_at": event["updated"], "payload": payload,
    })
    records = mcp(args.tower, tower_token, "get_data_records", {
        **scope, "record_id": result["id"], "payload_contains": {"provenance": provenance},
    })["records"]
    if len(records) != 1 or records[0]["revision"] != result["revision"]:
        raise ValueError("Stored record could not be read back with the user's MCP authorization")
    return {"status": "saved_and_verified", "id": result["id"], "revision": result["revision"]}


def ensure_calendar_event(calendar, operation_id, payload, token, *, reconcile_only=False):
    if calendar == "primary":
        raise ValueError("The worker must pin the destination calendar's actual ID")
    if not operation_id:
        raise ValueError("A stable workflow operation ID is required")
    if set(payload) != {"summary", "start", "end"}:
        raise ValueError("Provide summary, start and end only")
    event_id = fingerprint(calendar, operation_id)
    digest = fingerprint(payload)
    url = google_events(calendar)

    def read_existing():
        try:
            return request(url + "/" + event_id, token)
        except HTTPError as error:
            if error.code != 404:
                raise
            return None

    def verified(event):
        private = (event or {}).get("extendedProperties", {}).get("private", {})
        if (event and event.get("id") == event_id and event.get("status") != "cancelled"
                and private.get("watchTowerDigest") == digest):
            return {"status": "confirmed", "event_id": event_id}
        if event:
            return {"status": "conflict", "event_id": event_id}
        return {"status": "unconfirmed", "event_id": event_id}

    existing = read_existing()
    if existing or reconcile_only:
        return verified(existing)
    try:
        created = request(url + "?sendUpdates=none", token, {
            **payload, "id": event_id, "extendedProperties": {"private": {"watchTowerDigest": digest}},
        })
        return verified(created)
    except (HTTPError, URLError, TimeoutError) as error:
        if isinstance(error, HTTPError) and error.code not in {408, 409, 429} and error.code < 500:
            raise
        try:
            return verified(read_existing())
        except (HTTPError, URLError, TimeoutError):
            return {"status": "unconfirmed", "event_id": event_id}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    read = commands.add_parser("import-first")
    for field in ("tower", "domain", "record-type", "source", "start", "end"):
        read.add_argument("--" + field, required=True)
    read.add_argument("--calendar", default="primary")
    write = commands.add_parser("ensure-event")
    write.add_argument("--calendar", required=True)
    write.add_argument("--operation-id", required=True)
    write.add_argument("--reconcile-only", action="store_true")
    args = parser.parse_args()
    try:
        token = os.environ["GOOGLE_CALENDAR_ACCESS_TOKEN"]
        if args.command == "import-first":
            parsed = urlsplit(args.tower)
            if (parsed.scheme != "https" and
                (parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "::1", "localhost"})):
                raise ValueError("Use HTTPS or a loopback Super Planet endpoint")
            args.tower = args.tower.rstrip("/")
            result = import_first(args, token)
        else:
            result = ensure_calendar_event(
                args.calendar, args.operation_id, json.load(sys.stdin), token,
                reconcile_only=args.reconcile_only,
            )
        print(json.dumps(result))
        return 0 if result["status"] in {"confirmed", "saved_and_verified", "source_window_empty"} else 2
    except HTTPError as error:
        print(f"Request failed (HTTP {error.code}).", file=sys.stderr)
    except (URLError, TimeoutError):
        print("Request failed (connection or timeout).", file=sys.stderr)
    except (KeyError, ValueError) as error:
        print(str(error), file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
