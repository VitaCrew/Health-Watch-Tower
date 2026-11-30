"""Approve a worker connection on a private, single-use loopback page."""

from hmac import compare_digest
from http.server import BaseHTTPRequestHandler, HTTPServer
import secrets
import time
from urllib.parse import parse_qs

HOST = "127.0.0.1"
MAX_FORM = 8192


def approve(submit, *, publish=print, timeout=600):
    nonce = secrets.token_urlsafe(32)
    completed = False

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def respond(self, status, fragment):
            page = ("<!doctype html><html lang='en'><meta charset='utf-8'>"
                    "<meta name='viewport' content='width=device-width,initial-scale=1'>"
                    "<title>Watch Tower connection</title><main>"
                    "<h1>Approve Watch Tower connection</h1>" + fragment + "</main></html>").encode()
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(page)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy",
                             "default-src 'none'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'")
            self.end_headers()
            self.wfile.write(page)

        def do_GET(self):
            if self.path != "/" or self.headers.get("Host") != address:
                self.respond(404, "<p>Page unavailable.</p>")
                return
            self.respond(200, "<p>The worker keeps your provider key in its private configuration directory.</p>"
                         "<form method='post' action='/approve' autocomplete='off'>"
                         f"<input type='hidden' name='nonce' value='{nonce}'>"
                         "<p><label>Watch Tower claim code <input type='password' name='code' required></label></p>"
                         "<p><label>Provider API key <input type='password' name='key' required></label></p>"
                         "<button type='submit'>Approve connection</button></form>")

        def do_POST(self):
            nonlocal completed
            if (self.path != "/approve" or self.headers.get("Host") != address
                    or self.headers.get("Origin") != url.rstrip("/")):
                self.respond(403, "<p>Open the local approval page first.</p>")
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= MAX_FORM or self.headers.get_content_type() != "application/x-www-form-urlencoded":
                    raise ValueError
                fields = parse_qs(self.rfile.read(length).decode(), strict_parsing=True, max_num_fields=3)
                if any(len(fields.get(name, [])) != 1 for name in ("nonce", "code", "key")):
                    raise ValueError
                if not compare_digest(fields["nonce"][0].encode(), nonce.encode()):
                    self.respond(403, "<p>Open the local approval page first.</p>")
                    return
                completed = submit(fields["code"][0].strip(), fields["key"][0].strip())
            except (OSError, ValueError):
                completed = False
            if completed:
                self.respond(200, "<p>Connection approved. You can close this page.</p>")
            else:
                self.respond(400, "<p>Connection could not be approved. Return to the approval page to retry.</p>")

        def setup(self):
            self.request.settimeout(10)
            super().setup()

    with HTTPServer((HOST, 0), Handler) as server:
        address = f"{HOST}:{server.server_port}"
        url = f"http://{address}/"
        publish(url)
        deadline = time.monotonic() + timeout
        while not completed and (remaining := deadline - time.monotonic()) > 0:
            server.timeout = min(remaining, 1)
            server.handle_request()
    return completed

