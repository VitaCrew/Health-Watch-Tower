
"""Run against an isolated Super Planet instance with a provisioned fixture source."""
import argparse
import datetime
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid


def post(url, token, body, extra_headers=None):
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        **(extra_headers or {}),
    }
    request = urllib.request.Request(url, json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, None


def expect(result, status, name):
    if result[0] != status:
        raise RuntimeError(f"{name} returned HTTP {result[0]}, expected {status}")
    return result[1]


def check_collector(args, token):
    root = args.base_url.rstrip("/") + "/ingest/v1"
    now = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=1)
    run = "fixture-" + uuid.uuid4().hex
    source_items = [{"id": f"{run}-{i}", "timestamp": now.isoformat()} for i in range(1, 502)]
    request = {
        "kind": args.kind,
        "schema_version": args.schema_version,
        "items": source_items,
    }
    adapter_env = {
        key: value for key, value in os.environ.items()
        if key not in {"WATCH_TOWER_CONFORMANCE_SOURCE_TOKEN", "WATCH_TOWER_CONFORMANCE_MCP_TOKEN"}
    }
    process = subprocess.run(
        args.adapter, input=json.dumps(request), capture_output=True, text=True, timeout=45,
        env=adapter_env,
    )
    if process.returncode:
        raise RuntimeError("collector did not produce normalized fixture events")
    pages = json.loads(process.stdout)
    if not isinstance(pages, list) or len(pages) < 2:
        raise RuntimeError("collector must produce two or more event pages")
    if any(not isinstance(page, list) or not 1 <= len(page) <= 500 for page in pages):
        raise RuntimeError("each page must contain 1 to 500 events")
    expected_keys = {item["id"] for item in source_items}
    actual_keys = [item["event_key"] for page in pages for item in page]
    if len(actual_keys) != len(expected_keys) or set(actual_keys) != expected_keys:
        raise RuntimeError("all upstream identities must become distinct event keys")
    for page in pages:
        for event in page:
            if (event["kind"] != args.kind
                    or event["schema_version"] != args.schema_version
                    or datetime.datetime.fromisoformat(event["occurred_at"]) != now):
                raise RuntimeError("connector changed the fixture scope or occurrence time")

    def sync(operation, **fields):
        return post(root + "/source/sync-runs", token, {"operation": operation, "run_id": run, **fields})

    expect(sync("start", kind=args.kind,
                start=(now - datetime.timedelta(seconds=1)).isoformat(),
                end=(now + datetime.timedelta(seconds=1)).isoformat()), 200, "start")
    finish = {"page_count": len(pages), "upstream_exhausted": True}
    expect(sync("finalize", **finish), 409, "missing pages")
    for index, page in enumerate(pages, 1):
        events_url = root + "/events"
        expect(post(events_url, token, {"events": page}), 202, "event admission")
        keys = [event["event_key"] for event in page]
        deadline = time.monotonic() + 30
        while True:
            result = sync("page", page=index, event_keys=keys)
            if result[0] != 409 or time.monotonic() >= deadline:
                expect(result, 200, "committed page")
                break
            time.sleep(0.2)
        replay = expect(sync("page", page=index, event_keys=keys), 200, "page replay")
        if replay.get("replayed") is not True:
            raise RuntimeError("page retry did not reuse its committed receipt")
    expect(sync("finalize", **finish), 200, "finalize")
    expect(sync("finalize", **finish), 200, "finalize replay")
    return {"result": "passed", "events": len(actual_keys), "pages": len(pages)}


def check_mcp(base_url):
    token = os.getenv("WATCH_TOWER_CONFORMANCE_MCP_TOKEN")
    if not token:
        return {"result": "not_run"}
    url = base_url.rstrip("/") + "/mcp"
    result = {}
    for version, method, params in (
        ("2025-11-25", "initialize", {
            "protocolVersion": "2025-11-25",
            "capabilities": {}, "clientInfo": {"name": "watch-tower-conformance", "version": "1"},
        }),
        ("2026-07-28", "server/discover", {}),
    ):
        headers = {"MCP-Protocol-Version": version}
        if version == "2026-07-28":
            headers["Mcp-Method"] = method
            params["_meta"] = {
                "io.modelcontextprotocol/protocolVersion": version,
                "io.modelcontextprotocol/clientCapabilities": {},
            }
        response = expect(post(
            url, token, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            headers,
        ), 200, method).get("result", {})
        if method == "initialize" and response.get("protocolVersion") != version:
            raise RuntimeError("legacy MCP version negotiation failed")
        if method == "server/discover" and (response.get("resultType") != "complete"
                or version not in response.get("supportedVersions", [])):
            raise RuntimeError("modern MCP discovery failed")
        result[version] = "passed"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--collector-version", required=True)
    parser.add_argument("--kind", required=True)
    parser.add_argument("--schema-version", type=int, required=True)
    parser.add_argument("--adapter", nargs=argparse.REMAINDER, required=True)
    args = parser.parse_args()
    if not args.adapter:
        parser.error("--adapter requires an executable")
    token = os.getenv("WATCH_TOWER_CONFORMANCE_SOURCE_TOKEN")
    if not token:
        parser.error("set WATCH_TOWER_CONFORMANCE_SOURCE_TOKEN to a disposable source token")
    print(json.dumps({
        "receipt_version": 1,
        "collector_version": args.collector_version,
        "capabilities": {"event_pages": True, "committed_replay": True},
        "environment": {
            "synthetic_connector_and_disposable_server": check_collector(args, token),
            "mcp": check_mcp(args.base_url),
            "real_device_or_provider": {"result": "not_run"},
        },
    }))


if __name__ == "__main__":
    main()
