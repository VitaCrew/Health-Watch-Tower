"""Receive Hevy workout-created webhooks and save normalized MCP records."""

import argparse
import functools
import hmac
import json
import os
import sqlite3
import sys
import threading
from http.server import ThreadingHTTPServer

from hevy import identifier, provider_factory, record_sink
from send import DeliveryError
from webhook import QueuedWebhook


def webhook_job(body, headers, *, secret, account):
    signatures = headers.get_all("Hevy-Signature", [])
    expected = "sha256=" + hmac.digest(secret, body, "sha256").hex()
    if (len(signatures) != 1 or not signatures[0].isascii()
            or not hmac.compare_digest(signatures[0], expected)):
        raise DeliveryError("invalid Hevy webhook signature")
    try:
        event = json.loads(body)
    except (ValueError, RecursionError):
        raise DeliveryError("invalid Hevy workout notification") from None
    if not isinstance(event, dict) or event.get("type") != "workout.created":
        raise DeliveryError("unsupported Hevy workout notification")
    if identifier(event.get("userId")) != account:
        raise DeliveryError("Hevy notification belongs to a different account")
    workout = identifier(event.get("workoutId"))
    return {"event_key": "hevy:workout.created:" + workout, "workout_id": workout}


class Handler(QueuedWebhook):
    queued_status = 200


class Documents:
    def __init__(self, provider, importer):
        self.provider, self.importer = provider, importer

    def apply(self, job, outbox):
        workout_id = job["workout_id"]
        with outbox.writer_lock():
            provider = self.provider()
            provider.verify_account()
            workout = provider.fetch(f"/workouts/{workout_id}")
            if identifier(workout.get("id")) != workout_id:
                raise DeliveryError("Hevy returned a different workout")
            self.importer.store(workout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("origin")
    parser.add_argument("port", type=int)
    parser.add_argument("state_db")
    parser.add_argument("record_type")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        raise DeliveryError("invalid Hevy callback port")
    account = identifier(os.getenv("HEVY_ACCOUNT_ID"))
    secret = os.getenv("HEVY_CLIENT_SECRET")
    if not secret:
        raise DeliveryError("set HEVY_CLIENT_SECRET for webhook verification")
    intake, scope, outbox, importer = record_sink(args.origin, args.state_db, args.record_type, account)
    provider = provider_factory(account, args.state_db, oauth_only=True)
    normalize = functools.partial(webhook_job, secret=secret.encode(), account=account)
    factory = functools.partial(Handler, callback_path="/hevy-webhook", normalize=normalize, outbox=outbox)
    documents = Documents(provider, importer)
    stopped = threading.Event()

    def worker():
        while not stopped.is_set():
            try:
                if outbox.deliver(intake, documents=documents, check_scope=scope, publish_event=False):
                    continue
            except sqlite3.Error:
                stopped.wait(5)
            stopped.wait(1)

    with ThreadingHTTPServer(("127.0.0.1", args.port), factory) as server:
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
        sys.exit("could not start the Hevy webhook collector")
