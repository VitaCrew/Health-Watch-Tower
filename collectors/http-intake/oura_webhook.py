"""Receive authenticated Oura notifications and send them from a durable queue."""

import functools
import os
import sqlite3
import sys
import threading
from http.server import ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from oura import Oura, configured_access_token, webhook_challenge, webhook_event
from mcp_records import source_records
from oura_documents import OuraDocuments
from outbox import Outbox
from send import DeliveryError, Intake
from webhook import QueuedWebhook


class Handler(QueuedWebhook):
    def __init__(self, *args, verify_token, secret, account, event_kind, version, outbox, **kwargs):
        self.verify_token = verify_token

        def normalize(body, headers):
            return webhook_event(body, headers.get("x-oura-timestamp"), headers.get("x-oura-signature"),
                                 secret, account, event_kind, version)

        super().__init__(*args, callback_path="/oura-webhook", normalize=normalize,
                         outbox=outbox, **kwargs)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path != "/oura-webhook":
            self.reply(404)
            return
        try:
            values = parse_qs(url.query, max_num_fields=4)
            query = {key: value[0] for key, value in values.items() if len(value) == 1}
            response = webhook_challenge(query, self.verify_token)
        except (DeliveryError, ValueError):
            self.reply(403)
        else:
            self.reply(200, response)


def main():
    if len(sys.argv) != 6:
        raise DeliveryError("usage: python oura_webhook.py WATCH_TOWER_ORIGIN PORT OUTBOX_DB EVENT_KIND SCHEMA_VERSION")
    origin, port, path, kind, version = sys.argv[1:]
    try:
        port, version = int(port), int(version)
        if not 1 <= port <= 65535 or not 1 <= version <= 2147483647:
            raise ValueError()
    except ValueError:
        raise DeliveryError("invalid callback port or schema version") from None
    settings = {name: os.getenv(variable) for name, variable in {
        "verify_token": "OURA_WEBHOOK_VERIFY_TOKEN", "secret": "OURA_CLIENT_SECRET", "account": "OURA_ACCOUNT_ID"
    }.items()}
    if not all(settings.values()):
        raise DeliveryError("set OURA_WEBHOOK_VERIFY_TOKEN, OURA_CLIENT_SECRET, and OURA_ACCOUNT_ID")
    intake, outbox = Intake(origin, os.getenv("WATCH_TOWER_SOURCE_TOKEN")), Outbox(path)
    outbox.bind("oura_account",settings["account"])
    record_type = os.getenv("OURA_RECORD_TYPE")
    access_token = configured_access_token(settings["account"]) if record_type else None
    if record_type and not access_token:
        raise DeliveryError("document sync requires OURA_TOKEN_FILE or OURA_ACCESS_TOKEN")
    if (record_type and os.getenv("WATCH_TOWER_RECORD_MODE", "external") == "external"
            and not os.getenv("WATCH_TOWER_MCP_TOKEN")):
        raise DeliveryError("external record sync requires WATCH_TOWER_MCP_TOKEN")
    factory = functools.partial(Handler, **settings, event_kind=kind, version=version, outbox=outbox)
    stopped = threading.Event()

    def worker():
        verified = False
        documents = None
        while not stopped.is_set():
            try:
                if not verified:
                    subject, domain, source = intake.source_scope()
                    outbox.bind("watch_tower_source",(intake.origin,subject,domain,source))
                    if record_type:
                        outbox.bind("record_type", record_type)
                        records = source_records(intake, subject, domain, record_type)
                        documents = OuraDocuments(Oura(),access_token,settings["account"],records,source)
                        documents.verify_account()
                    verified = True
                if outbox.deliver(intake, documents=documents, check_scope=(subject, domain, source)):
                    continue
            except (sqlite3.Error, DeliveryError):
                stopped.wait(5)
            stopped.wait(1)

    with ThreadingHTTPServer(("127.0.0.1", port), factory) as server:
        job = threading.Thread(target=worker, daemon=True)
        job.start()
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
        sys.exit("could not start the Oura webhook collector")
