"""Scoped access to the common Watch Tower record tools."""

import base64
import http.client
import json
import os
import urllib.error
import urllib.request

from send import DeliveryError, NoRedirect, server_origin

MAX_MCP_RESPONSE = 4 * 1024 * 1024


class ErasedSource(DeliveryError):
    """The server already has a permanent erasure tombstone for the source."""


def post_json(origin, path, token, body):
    request = urllib.request.Request(origin + path, json.dumps(body, allow_nan=False).encode(), {
        "Authorization": "Bearer " + token, "Content-Type": "application/json",
    })
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=20) as reply:
            raw = reply.read(MAX_MCP_RESPONSE + 1)
        payload = json.loads(raw) if len(raw) <= MAX_MCP_RESPONSE else None
    except urllib.error.HTTPError as error:
        if error.code == 410:
            raise ErasedSource("the normalized source has already been erased") from None
        raise DeliveryError(f"Watch Tower rejected the request (HTTP {error.code})") from None
    except (OSError, ValueError, http.client.HTTPException):
        raise DeliveryError("Watch Tower did not acknowledge the request") from None
    if not isinstance(payload, dict):
        raise DeliveryError("Watch Tower returned an invalid acknowledgement")
    return payload


class McpRecords:
    def __init__(self, origin, token, subject, domain, record_type, *, source_token=None):
        self.origin = server_origin(origin)
        if (not token or not token.isascii() or not token.isprintable()
                or any(ch.isspace() for ch in token)):
            raise DeliveryError("provide an authorized WATCH_TOWER_MCP_TOKEN")
        self.token, self.domain, self.record_type = token, domain, record_type
        self.source_token = source_token
        self.expected_subject = base64.urlsafe_b64encode(subject.encode()).rstrip(b"=").decode()
        self.http = urllib.request.build_opener(NoRedirect())

    def call(self, name, arguments):
        headers = {"Authorization": "Bearer " + self.token, "Content-Type": "application/json",
                   "MCP-Protocol-Version": "2025-11-25", "Accept": "application/json, text/event-stream",
                   "X-Watch-Tower-Expected-Subject": self.expected_subject}
        if self.source_token is not None:
            headers["X-Watch-Tower-Source-Token"] = self.source_token
        request = urllib.request.Request(
            self.origin + "/mcp",
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                        "params": {"name": name, "arguments": arguments}}, allow_nan=False).encode(),
            headers,
        )
        try:
            with self.http.open(request, timeout=15) as response:
                raw = response.read(MAX_MCP_RESPONSE + 1)
            envelope = json.loads(raw) if len(raw) <= MAX_MCP_RESPONSE else None
        except (OSError, ValueError, http.client.HTTPException):
            raise DeliveryError("Watch Tower did not acknowledge the record operation") from None
        if not isinstance(envelope, dict) or envelope.get("id") != 1:
            raise DeliveryError("invalid Watch Tower MCP acknowledgement")
        result = envelope.get("result")
        if not isinstance(result, dict):
            raise DeliveryError("Watch Tower rejected the record operation")
        if result.get("isError"):
            content = result.get("content")
            if isinstance(content, list) and any(
                isinstance(entry, dict) and entry.get("text") == "erased record source identity cannot be reused"
                for entry in content
            ):
                raise ErasedSource("the normalized source has already been erased")
            raise DeliveryError("Watch Tower could not apply the record operation")
        structured = result.get("structuredContent")
        if not isinstance(structured, dict):
            raise DeliveryError("Watch Tower did not return structured record data")
        return structured

    def find(self, identity):
        response = self.call("get_data_records", {
            "domain_id": self.domain, "record_type": self.record_type,
            "payload_contains": {"provenance": identity}, "limit": 2,
        })
        records = response.get("records")
        if not isinstance(records, list) or len(records) > 1 or response.get("truncated"):
            raise DeliveryError("ambiguous normalized source identity")
        return records[0] if records else None

    def write(self, **fields):
        return self.call("write_data_record", {
            "domain_id": self.domain, "record_type": self.record_type, **fields,
        })


class ManagedRecords(McpRecords):
    def __init__(self, origin, token, domain, record_type):
        self.origin, self.token, self.domain, self.record_type = origin, token, domain, record_type

    def call(self, name, arguments):
        operation = {"get_data_records": "query", "write_data_record": "write"}[name]
        return post_json(self.origin, "/ingest/v1/connections/records/" + operation, self.token, arguments)


def source_records(intake, subject, domain, record_type):
    mode = os.getenv("WATCH_TOWER_RECORD_MODE", "external")
    if mode == "managed":
        return ManagedRecords(intake.origin, intake.token, domain, record_type)
    if mode == "external":
        return McpRecords(intake.origin, os.getenv("WATCH_TOWER_MCP_TOKEN"), subject, domain,
                          record_type, source_token=intake.token)
    raise DeliveryError("WATCH_TOWER_RECORD_MODE must be external or managed")


