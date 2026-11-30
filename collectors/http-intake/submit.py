"""Submit externally normalized record and series NDJSON to Watch Tower."""

import json
import os
import sys

from mcp_records import source_records
from send import MAX_BODY, DeliveryError, Intake

MAX_BUNDLE = 64 * 1024 * 1024


def upstream_id(identity, source):
    if (not isinstance(identity, dict) or set(identity) != {"source_id", "source_record_id"}
            or identity["source_id"] != source or not isinstance(identity["source_record_id"], str)
            or not identity["source_record_id"].strip()):
        raise DeliveryError("record identity must belong to the registered source")
    return identity["source_record_id"]


def submit(intake, scope, message):
    if not isinstance(message, dict) or set(message) != {"name", "arguments"}:
        raise DeliveryError("expected an exported tool name and arguments")
    subject, domain, source = scope
    name, args = message["name"], message["arguments"]
    if not isinstance(args, dict) or args.get("domain_id") != domain or "subject_id" in args:
        raise DeliveryError("request domain must match the registered source")
    key = args.get("request_key")
    if not isinstance(key, str) or not key.strip():
        raise DeliveryError("a stable request_key is required")
    if name == "write_data_record":
        if args.get("operation") != "create_record" or "source_id" in args:
            raise DeliveryError("expected an exported record creation")
        upstream_id(args.get("source_identity"), source)
        kind = args.get("record_type")
        if not isinstance(kind, str) or not kind.strip():
            raise DeliveryError("expected a registered record type")
        result = source_records(intake, subject, domain, kind).call(name, args)
        if not isinstance(result.get("id"), str) or result.get("status") not in ("created", "replayed"):
            raise DeliveryError("record write did not return a valid acknowledgement")
        return result["status"]
    if name == "write_data_series":
        allowed = {"domain_id", "kind", "source_id", "request_key", "samples", "parent_source_identity"}
        if args.get("source_id") != source or args.keys() - allowed:
            raise DeliveryError("series must belong to the registered source")
        body = {field: args[field] for field in ("kind", "request_key", "samples") if field in args}
        if "parent_source_identity" in args:
            body["parent_source_record_id"] = upstream_id(args["parent_source_identity"], source)
        return intake.send("series", body)
    raise DeliveryError("expected a normalized record or series export")


def submit_bundle(intake, scope, stream):
    raw = stream.read(MAX_BUNDLE + 1)
    if len(raw) > MAX_BUNDLE:
        raise DeliveryError("record bundle exceeds the import limit")
    try:
        bundle = json.loads(raw)
    except (ValueError, UnicodeError, RecursionError):
        raise DeliveryError("invalid record bundle JSON") from None
    if not isinstance(bundle, dict) or not isinstance(bundle.get("writes"), list):
        raise DeliveryError("expected a record bundle with a writes array")
    for index, args in enumerate(bundle["writes"], 1):
        try:
            status = submit(intake, scope, {"name": "write_data_record", "arguments": args})
        except DeliveryError as error:
            raise DeliveryError(f"bundle write {index}: {error}") from None
        print(json.dumps({"write": index, "status": status}), flush=True)


def main():
    bundle = len(sys.argv) == 3 and sys.argv[2] == "--record-bundle"
    if len(sys.argv) != 2 and not bundle:
        raise DeliveryError("usage: python submit.py WATCH_TOWER_ORIGIN [--record-bundle] < export")
    intake = Intake(sys.argv[1], os.getenv("WATCH_TOWER_SOURCE_TOKEN"))
    scope = intake.source_scope()
    if bundle:
        submit_bundle(intake, scope, sys.stdin.buffer)
        return
    line_number = 0
    while raw := sys.stdin.buffer.readline(MAX_BODY + 4096):
        line_number += 1
        if not raw.strip():
            continue
        try:
            if len(raw) >= MAX_BODY + 4096:
                raise DeliveryError("export line exceeds the intake limit")
            status = submit(intake, scope, json.loads(raw))
        except DeliveryError as error:
            raise DeliveryError(f"export line {line_number}: {error}") from None
        except (ValueError, UnicodeError, RecursionError):
            raise DeliveryError(f"export line {line_number}: invalid JSON") from None
        print(json.dumps({"line": line_number, "status": status}), flush=True)


if __name__ == "__main__":
    try:
        main()
    except DeliveryError as error:
        sys.exit(str(error))
