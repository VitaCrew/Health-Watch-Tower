"""Wake the Withings collector on a signed-in account's change notification."""

import datetime
import functools
import hmac
import os
import re
import sqlite3
import threading
import sys
import uuid
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs

from send import DeliveryError
from webhook import QueuedWebhook
from withings import configure, configured_account, date_time, sync_window

CATEGORIES = {"measurement": {"1", "2", "4"}, "sleep": {"44"}, "workout": {"16"},
              "activity": {"16"}, "daily": {"16"}, "ecg": {"54"}}
DAY = datetime.timedelta(days=1)
UTC = datetime.timezone.utc


def epoch(value):
    if not value.isascii() or not value.isdecimal() or len(value) > 11:
        raise ValueError("bad timestamp")
    return datetime.datetime.fromtimestamp(int(value), UTC)


def notification(body, headers, account, stream):
    if headers.get("Content-Type", "").split(";", 1)[0].strip().lower() != "application/x-www-form-urlencoded":
        raise DeliveryError("expected a Withings notification form")
    try:
        form = parse_qs(body.decode("ascii"), strict_parsing=True, keep_blank_values=True, max_num_fields=24)
        if any(len(values) != 1 for values in form.values()):
            raise ValueError("ambiguous form")
        data = {key: values[0] for key, values in form.items()}
        if data["userid"] != account or data["appli"] not in CATEGORIES[stream]:
            raise ValueError("wrong notification scope")
        if "startdate" in data or "enddate" in data:
            start = epoch(data["startdate"])
            end = epoch(data.get("enddate", data["startdate"])) + datetime.timedelta(seconds=1)
        else:
            date = data["date"]
            if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", date):
                raise ValueError("expected a provider calendar date")
            day = datetime.date.fromisoformat(date)
            midnight = datetime.datetime.combine(day, datetime.time.min, UTC)
            # Provider dates are local to the member and carry no timezone.
            start, end = midnight - DAY, midnight + 2 * DAY
        if not start < end <= start + 7 * DAY:
            raise ValueError("invalid notification window")
    except (KeyError, OSError, OverflowError, ValueError):
        raise DeliveryError("invalid Withings notification") from None
    # Two legitimate changes may carry the exact same date and category.
    return {"event_key": uuid.uuid4().hex, "start": start.isoformat(), "end": end.isoformat()}


class Handler(QueuedWebhook):
    queued_status = 200

    def do_HEAD(self):
        if hmac.compare_digest(self.path.encode(), self.callback_path.encode()):
            self.reply(200)
        else:
            self.reply(404)


class Sync:
    def __init__(self, intake, scope, tokens, records, stream):
        self.settings = (intake, scope, tokens, records, stream)

    def apply(self, receipt, _outbox):
        sync_window(*self.settings, date_time(receipt["start"]), date_time(receipt["end"]))


def main():
    if len(sys.argv) != 6:
        raise DeliveryError(
            "usage: python withings_webhook.py WATCH_TOWER_ORIGIN PORT STATE_DB RECORD_TYPE STREAM"
        )
    origin, port, state_path, record_type, stream = sys.argv[1:]
    try:
        port = int(port)
        if not 1 <= port <= 65535 or stream not in CATEGORIES:
            raise ValueError()
    except ValueError:
        raise DeliveryError("set a valid callback port and Withings stream") from None
    path_token = os.getenv("WITHINGS_WEBHOOK_PATH_TOKEN", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", path_token):
        raise DeliveryError("set WITHINGS_WEBHOOK_PATH_TOKEN to a random URL-safe secret")
    account = configured_account()
    intake, scope, outbox, tokens, records = configure(origin, state_path, record_type, stream, account)
    handler = functools.partial(
        Handler, callback_path="/withings-webhook/" + path_token,
        normalize=functools.partial(notification, account=account, stream=stream), outbox=outbox,
    )
    sync = Sync(intake, scope, tokens, records, stream)
    stopped = threading.Event()

    def worker():
        while not stopped.is_set():
            try:
                with outbox.writer_lock():
                    if outbox.deliver(intake, documents=sync, publish_event=False, remember_delivery=False):
                        continue
            except (sqlite3.Error, DeliveryError):
                stopped.wait(5)
            stopped.wait(1)

    with ThreadingHTTPServer(("127.0.0.1", port), handler) as server:
        threading.Thread(target=worker, daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            stopped.set()


if __name__ == "__main__":
    try:
        main()
    except DeliveryError as error:
        sys.exit(str(error))
    except (OSError, sqlite3.Error):
        sys.exit("could not start the Withings webhook collector")
