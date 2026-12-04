import hashlib
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from controller import Queue, handler


class DeploymentControllerTest(unittest.TestCase):
    def test_customer_request_boundary_and_job_recovery(self):
        with tempfile.TemporaryDirectory() as work:
            database = Path(work) / "jobs.sqlite3"
            queue = Queue(database)
            alpha, beta = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
            definitions = {name: {"token_sha256": hashlib.sha256(token.encode()).hexdigest()}
                           for name, token in (("alpha", alpha), ("beta", beta))}
            with ThreadingHTTPServer(("127.0.0.1", 0), handler(queue, definitions)) as server:
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    origin = f"http://127.0.0.1:{server.server_port}"

                    def call(customer, token, method="GET", data=None):
                        request = Request(f"{origin}/v1/customers/{customer}/deployment",
                                          data=data, method=method,
                                          headers={"Authorization": f"Bearer {token}"})
                        try:
                            response = urlopen(request, timeout=3)
                        except HTTPError as error:
                            response = error
                        with response:
                            return response.status, json.load(response)

                    self.assertEqual(call("beta", alpha)[0], 401)
                    self.assertEqual(call("alpha", alpha, "POST", b"{}")[0], 400)
                    status, job = call("alpha", alpha, "POST")
                    self.assertEqual(status, 202)
                    self.assertEqual(call("alpha", alpha, "POST")[1]["id"], job["id"])
                    self.assertEqual(call("beta", beta)[1]["phase"], "not_requested")
                    self.assertEqual(queue.claim(), ("alpha", job["id"]))
                    restarted = Queue(database)
                    self.assertEqual(restarted.claim(), ("alpha", job["id"]))
                    restarted.finish("alpha", job["id"], "ready")
                    self.assertEqual(call("alpha", alpha)[1]["phase"], "ready")
                finally:
                    server.shutdown()
                    thread.join()


if __name__ == "__main__":
    unittest.main()
