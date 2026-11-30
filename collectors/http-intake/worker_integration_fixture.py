"""Provider fixtures for the Rust connection integration test.

Rust supplies a disposable Watch Tower URL and fixture identity on stdin.
Provider responses are substituted at the HTTP boundary. All Watch Tower
requests, source claims, and collector checkpoints use the production clients.
"""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mcp_records import McpRecords, post_json
from polar import main as collect_polar
from send import DeliveryError
from test_hevy import ACCOUNT, WORKOUT, workout
from test_liftosaur import EXAMPLE
from withings import WithingsTokens, configure as configure_withings, main as collect_withings
from withings_webhook import Sync as WithingsSync, notification as withings_notification
from worker import run_job


def exercise_connection(root, origin, bearer, subject, domain, provider):
    source = f"worker-{provider}"
    record_type = f"{provider}.fixture-session"
    mcp = McpRecords(origin, bearer, subject, domain, record_type)
    mcp.call("register_record_type", {
        "domain_id": domain, "kind": record_type, "unit": "session",
        "retention_seconds": 86400, "schema": {"type": "object"},
        "item_schema": {"type": "object"},
    })
    scope = {"domain_id": domain, "source_id": source}
    key_file = root / f"{source}.provider-key"
    key_file.write_text("fixture-key\n", encoding="utf-8")
    token_file = root / f"{source}.token"
    earlier = datetime.now(timezone.utc) - timedelta(minutes=2)
    original = workout()
    original.update(
        start_time=earlier.isoformat(timespec="microseconds"),
        end_time=(earlier + timedelta(seconds=30)).isoformat(timespec="microseconds"),
        updated_at=(earlier + timedelta(seconds=31)).isoformat(timespec="microseconds"),
    )
    corrected = dict(original, title="Corrected workout",
                     updated_at=(earlier + timedelta(seconds=45)).isoformat(timespec="microseconds"))
    history = EXAMPLE.replace("2026-11-30T07:05:00Z", earlier.isoformat(timespec="seconds"))
    history = history.replace("duration: 1800s", "duration: 30s")

    def hevy_response(_, endpoint):
        if endpoint == "/user/info":
            return {"data": {"id": ACCOUNT}}
        if endpoint.startswith("/workouts?"):
            return {"page_count": 1, "workouts": [original]}
        if endpoint.startswith("/workouts/events?"):
            return {"page_count": 1, "events": [{"type": "updated", "workout": corrected}]}
        raise AssertionError("unexpected Hevy endpoint")

    def claim(mode):
        pending = mcp.call("begin_data_connection", {
            **scope, "mode": mode, "allowed_record_types": [record_type],
        })
        registration = post_json(origin, pending["claim_path"], pending["claim_code"], {"mode": mode})
        token_file.write_text(registration["token"] + "\n", encoding="utf-8")

    job = {
        **scope, "provider": provider, "account_id": ACCOUNT, "origin": origin,
        "record_type": record_type, "source_token_file": str(token_file),
        "api_key_file": str(key_file), "state_db": str(root / f"{source}.sqlite"),
        "mcp_token_env": "WORKER_FIXTURE_MCP_TOKEN",
    }
    record_key = f"workout:{WORKOUT}" if provider == "hevy" else "history:42"
    identity = {"source_id": source, "source_record_id": record_key}
    with patch("hevy.Hevy.fetch", hevy_response), patch("liftosaur.Liftosaur.fetch") as liftosaur:
        liftosaur.return_value = {"hasMore": False, "records": [{"id": 42, "text": history}]}
        claim("external")
        assert run_job(dict(job, mode="external")) == 1
        created = mcp.find(identity)
        assert created and created["revision"] == 1, "external worker record missing"
        mcp.call("revoke_data_connection", scope)
        claim("managed")
        liftosaur.return_value["records"][0]["text"] = history.replace("185lb 120s", "185lb 90s")
        assert run_job(dict(job, mode="managed")) == 1
        revised = mcp.find(identity)
        assert revised and revised["id"] == created["id"] and revised["revision"] == 2
        assert run_job(dict(job, mode="managed")) == 0
        assert mcp.find(identity)["revision"] == 2
    print(f"{provider}: external creation, managed correction, and restart replay passed", flush=True)


def main():
    config = json.load(sys.stdin)
    with TemporaryDirectory(prefix="wt-provider-worker-") as directory, patch.dict(
        os.environ, {"WORKER_FIXTURE_MCP_TOKEN": config["bearer"]},
    ):
        for provider in ("hevy", "liftosaur"):
            exercise_connection(Path(directory), provider=provider, **config)
        for stream in ("measurement", "sleep", "workout", "daily", "ecg"):
            exercise_withings(Path(directory), stream=stream, **config)
        exercise_withings_activity(Path(directory), **config)
        exercise_polar(Path(directory), **config)


def exercise_withings(root, origin, bearer, subject, domain, stream):
    source, kind = f"fixture-withings-{stream}", f"withings.{stream}"
    mcp = McpRecords(origin, bearer, subject, domain, kind)
    mcp.call("register_record_type", {
        "domain_id": domain, "kind": kind, "unit": "group",
        "retention_seconds": 86400, "schema": {"type": "object"},
    })
    scope = {"domain_id": domain, "source_id": source}
    grants = {**scope, "mode": "managed", "allowed_record_types": [kind]}
    series_kind = f"fixture.{stream}-samples"
    if stream in ("sleep", "ecg"):
        mcp.call("register_data_series", {"domain_id": domain, "kind": series_kind, "unit": "sample",
            "retention_seconds": 86400, "requires_record": True, "schema": {"type": "object"}})
        grants["allowed_series_kinds"] = [series_kind]
    pending = mcp.call("begin_data_connection", grants)
    registration = post_json(origin, pending["claim_path"], pending["claim_code"], {"mode": "managed"})
    now = datetime.now(timezone.utc)
    earlier = now - timedelta(minutes=2)
    token_file = root / "withings.oauth"
    WithingsTokens(token_file, "fixture-client", "fixture-secret", "42").save({
        "userid": "42", "access_token": "fixture-access-token", "refresh_token": "fixture-refresh-token",
        "expires_at": int(now.timestamp()) + 3600,
    })
    record_stream = "measurement-group" if stream == "measurement" else stream
    identity = {"source_id": source, "source_record_id": f"{record_stream}:123"}
    if stream == "measurement":
        measure = {"type": 1, "value": 72000, "unit": -3}
        body = {"measuregrps": [{"grpid": 123, "date": int(earlier.timestamp()), "measures": [measure]}]}
        changed, field, value = measure, "value", 72200
        api_method = "page"
    elif stream == "daily":
        local_day = (earlier + timedelta(hours=9)).date().isoformat()
        identity["source_record_id"] = f"daily-activity:{local_day}"
        changed, field, value = {"date": local_day, "timezone": "Asia/Seoul", "steps": 7}, "steps", 0
        body = {"activities": [changed]}
        api_method = "request"
    elif stream == "ecg":
        body = {"series": [{"timestamp": int(earlier.timestamp()), "ecg": {"signalid": 123, "afib": 2}}]}
        changed, field, value = {"signal": [-24, 0, 19] * 100, "sampling_frequency": 300}, "signal", [3, 0, -3]
        api_method = "request"
    else:
        field = "total_sleep_time" if stream == "sleep" else "distance"
        changed, value = {field: 60}, 55
        body = {"series": [{"id": 123, "startdate": int(earlier.timestamp()) - 60,
                            "enddate": int(earlier.timestamp()), "data": changed}]}
        api_method = "request"
    end = int(earlier.timestamp())
    telemetry = {"hr": {str(end - 30): 54}}
    details = {"series": [{"startdate": end - 60, "enddate": end, "state": 2, **telemetry}]}
    def upstream(*args):
        if stream in ("sleep", "ecg") and args[1].get("action") == "get":
            return details if stream == "sleep" else changed
        return body

    def detail_values():
        result = mcp.call("get_data_series", {
            "domain_id": domain, "kind": series_kind, "source_id": source,
            "start": (earlier - timedelta(minutes=2)).isoformat(), "end": now.isoformat(),
        })
        return [item["value"] for item in result["samples"]]

    with patch.dict(os.environ, {
        "WATCH_TOWER_RECORD_MODE": "managed", "WATCH_TOWER_SOURCE_TOKEN": registration["token"],
        "WITHINGS_USER_ID": "42", "WITHINGS_TOKEN_FILE": str(token_file),
        "WITHINGS_CLIENT_ID": "fixture-client", "WITHINGS_CLIENT_SECRET": "fixture-secret",
        "WITHINGS_SLEEP_SERIES_KIND": series_kind if stream == "sleep" else "",
        "WITHINGS_ECG_SERIES_KIND": series_kind if stream == "ecg" else "",
    }), patch.object(sys, "argv", [
        "withings.py", origin, str(root / f"withings-{stream}.sqlite"), kind,
        (earlier - timedelta(seconds=2)).isoformat(), now.isoformat(), stream,
    ]), patch(f"withings.Withings.{api_method}", side_effect=upstream) as provider_page:
        collect_withings()
        created = mcp.find(identity)
        assert created["revision"] == 1
        if stream == "ecg":
            assert created["payload"]["sample_count"] == 300
            assert created["payload"]["provider_afib_code"] == 2
            assert [point for chunk in detail_values() for point in chunk["microvolts"]] == changed["signal"]
        else:
            assert created["payload"]["metrics"]
        if stream in ("sleep", "workout"):
            assert created["payload"]["duration_seconds"] == 60
        if stream == "daily":
            assert created["payload"]["date"] == local_day
            assert created["payload"]["timezone"] == "Asia/Seoul"
            assert datetime.fromisoformat(created["occurred_at"]) == (
                datetime.fromisoformat(local_day).replace(tzinfo=timezone.utc) - timedelta(hours=9)
            )
        if stream == "sleep":
            assert detail_values() == [{"stage": {"name": "deep", "duration_seconds": 60}},
                                       {"heart_rate_bpm": 54}]
            telemetry["hr"].clear()
            telemetry["hr"][str(end - 20)] = 48
        changed[field] = value
        collect_withings()
        revised = mcp.find(identity)
        assert revised["id"] == created["id"] and revised["revision"] == 2
        if stream == "ecg":
            assert revised["payload"]["sample_count"] == 3
            assert detail_values() == [{"sample_offset": 0, "microvolts": [3, 0, -3]}]
        else:
            assert revised["payload"]["metrics"] != created["payload"]["metrics"]
        collect_withings()
        assert mcp.find(identity)["revision"] == 2
        if stream == "sleep":
            assert detail_values() == [{"stage": {"name": "deep", "duration_seconds": 60}},
                                       {"heart_rate_bpm": 48}]
            intake, source_scope, outbox, tokens, records = configure_withings(
                origin, str(root / f"withings-{stream}.sqlite"), kind, stream, "42",
            )
            end = int(earlier.timestamp())
            notice = withings_notification(
                f"userid=42&appli=44&startdate={end - 60}&enddate={end}".encode(),
                {"Content-Type": "application/x-www-form-urlencoded"}, "42", stream,
            )
            outbox.enqueue(notice)
            details["series"] = []
            with outbox.writer_lock():
                assert outbox.deliver(
                    intake, documents=WithingsSync(intake, source_scope, tokens, records, stream),
                    publish_event=False, remember_delivery=False,
                )
            assert mcp.find(identity)["revision"] == 3
            assert detail_values() == []
        mcp.call("revoke_data_connection", scope)
        provider_page.reset_mock()
        try:
            collect_withings()
        except DeliveryError:
            provider_page.assert_not_called()
        else:
            raise AssertionError("a revoked source may not sync Withings")


def exercise_withings_activity(root, origin, bearer, subject, domain):
    source, kind, series = "fixture-withings-activity", "withings.activity", "fixture.activity-samples"
    mcp = McpRecords(origin, bearer, subject, domain, kind)
    mcp.call("register_record_type", {"domain_id": domain, "kind": kind, "unit": "day",
        "retention_seconds": 604800, "schema": {"type": "object"}})
    mcp.call("register_data_series", {"domain_id": domain, "kind": series, "unit": "sample",
        "retention_seconds": 604800, "schema": {"type": "object"}, "requires_record": True})
    grant = {"domain_id": domain, "source_id": source, "mode": "managed",
             "allowed_record_types": [kind], "allowed_series_kinds": [series]}
    pending = mcp.call("begin_data_connection", grant)
    registration = post_json(origin, pending["claim_path"], pending["claim_code"], {"mode": "managed"})
    day = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=2)
    following = day + timedelta(days=1)
    start, end = day + timedelta(hours=18), following + timedelta(hours=1)
    first, second = int(day.timestamp()), int(following.timestamp())
    pages = {first: {str(first + 10): {"steps": 7}, str(first + 20): {"steps": 6}},
             second: {str(second + 10): {"steps": 12}}}
    first_identity = {"source_id": source, "source_record_id": f"activity:{day.date().isoformat()}"}
    second_identity = {"source_id": source, "source_record_id": f"activity:{following.date().isoformat()}"}
    token_file = root / "withings.oauth"

    def provider_page(path, fields):
        assert path == "/v2/measure" and fields["action"] == "getintradayactivity"
        assert fields["enddate"] - fields["startdate"] == 86400
        return {"series": pages[fields["startdate"]]}

    def points():
        result = mcp.call("get_data_series", {"domain_id": domain, "kind": series, "source_id": source,
            "start": day.isoformat(), "end": end.isoformat()})
        return [item["value"]["step_count"] for item in result["samples"]]

    with patch.dict(os.environ, {
        "WATCH_TOWER_RECORD_MODE": "managed", "WATCH_TOWER_SOURCE_TOKEN": registration["token"],
        "WITHINGS_USER_ID": "42", "WITHINGS_TOKEN_FILE": str(token_file),
        "WITHINGS_CLIENT_ID": "fixture-client", "WITHINGS_CLIENT_SECRET": "fixture-secret",
        "WITHINGS_ACTIVITY_SERIES_KIND": series,
    }), patch.object(sys, "argv", [
        "withings.py", origin, str(root / "withings-activity.sqlite"), kind,
        start.isoformat(), end.isoformat(), "activity",
    ]), patch("withings.Withings.request", side_effect=provider_page):
        collect_withings()
        assert points() == [7, 6, 12]
        pages[first] = {str(first + 10): {"steps": 0}}
        collect_withings()
        assert points() == [0, 12]
        assert mcp.find(first_identity)["revision"] == 2
        assert mcp.find(second_identity)["revision"] == 1
        collect_withings()
        assert mcp.find(first_identity)["revision"] == 2
        pages[first] = {}
        collect_withings()
        assert points() == [12]
        assert mcp.find(first_identity)["revision"] == 3
        assert mcp.find(second_identity)["revision"] == 1


def exercise_polar(root, origin, bearer, subject, domain):
    source, kind = "fixture-polar", "polar.exercise"
    mcp = McpRecords(origin, bearer, subject, domain, kind)
    mcp.call("register_record_type", {"domain_id": domain, "kind": kind, "unit": "session",
        "retention_seconds": 86400, "schema": {"type": "object"}})
    scope = {"domain_id": domain, "source_id": source}
    pending = mcp.call("begin_data_connection", {**scope, "mode": "managed", "allowed_record_types": [kind]})
    registration = post_json(origin, pending["claim_path"], pending["claim_code"], {"mode": "managed"})
    began = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=4)
    item = {"id": "fixture-123", "start_time": (began + timedelta(hours=2)).replace(tzinfo=None).isoformat(),
            "start_time_utc_offset": 120, "upload_time": (began + timedelta(minutes=2)).isoformat(),
            "duration": "PT1M", "sport": "RUNNING", "distance": 1200,
            "polar_user": "https://www.polaraccesslink.com/v3/users/42"}
    identity = {"source_id": source, "source_record_id": "exercise:fixture-123"}

    def provider_page(path):
        if path == "/users/42":
            return {"polar-user-id": 42}
        assert path == "/exercises?zones=true"
        return [item]

    with patch.dict(os.environ, {
        "WATCH_TOWER_RECORD_MODE": "managed", "WATCH_TOWER_SOURCE_TOKEN": registration["token"],
        "POLAR_USER_ID": "42", "POLAR_ACCESS_TOKEN": "fixture-access-token",
    }), patch.object(sys, "argv", [
        "polar.py", origin, str(root / "polar.sqlite"), kind,
        (began - timedelta(seconds=10)).isoformat(), (began + timedelta(minutes=5)).isoformat(),
    ]), patch("polar.Polar.fetch", side_effect=provider_page) as upstream:
        collect_polar()
        created = mcp.find(identity)
        assert created["revision"] == 1 and datetime.fromisoformat(created["started_at"]) == began
        item["distance"] = 1300
        collect_polar()
        revised = mcp.find(identity)
        assert revised["id"] == created["id"] and revised["revision"] == 2
        assert revised["payload"]["metrics"]["distance_meters"] == 1300
        collect_polar()
        assert mcp.find(identity)["revision"] == 2
        mcp.call("revoke_data_connection", scope)
        upstream.reset_mock()
        try:
            collect_polar()
        except DeliveryError:
            upstream.assert_not_called()
        else:
            raise AssertionError("a revoked source may not sync Polar")


if __name__ == "__main__":
    main()

