"""HTTP receipt for an external collector's authenticated notifications."""

import hmac
import json
import sqlite3
from http.server import BaseHTTPRequestHandler


from send import DeliveryError


class QueuedWebhook(BaseHTTPRequestHandler):
    queued_status = 202

    def __init__(self, *args, callback_path, normalize, outbox, **kwargs):
        self.callback_path, self.normalize, self.outbox = callback_path, normalize, outbox
        super().__init__(*args, **kwargs)

    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def log_message(self, *_args):
        pass

    def reply(self, status, value=None):
        payload = json.dumps(value).encode() if value is not None else b""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)

    def do_POST(self):
        if not hmac.compare_digest(self.path.encode(), self.callback_path.encode()):
            self.reply(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 65536:
                raise ValueError()
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError()
        except (ValueError, OSError):
            self.reply(400)
            return
        try:
            event = self.normalize(body, self.headers)
        except DeliveryError:
            self.reply(401)
            return
        try:
            self.outbox.enqueue(event)
        except sqlite3.Error:
            self.reply(503)
            return
        self.reply(self.queued_status, {"status": "queued"})


