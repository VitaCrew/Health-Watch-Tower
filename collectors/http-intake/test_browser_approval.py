import queue
import re
import threading
import unittest
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from browser_approval import approve


class BrowserApprovalTests(unittest.TestCase):
    def test_approval_requires_a_same_origin_form_and_submits_only_once(self):
        urls = queue.Queue()
        submissions = []
        result = []

        def submit(code, key):
            submissions.append((code, key))
            return True

        thread = threading.Thread(
            target=lambda: result.append(approve(submit, publish=urls.put, timeout=3)),
            daemon=True,
        )
        thread.start()
        url = urls.get(timeout=2)
        with urlopen(url, timeout=2) as page:
            self.assertEqual(page.headers["Cache-Control"], "no-store")
            html = page.read().decode()
        nonce = re.search(r"name='nonce' value='([^']+)'", html).group(1)
        form = urlencode({"nonce": nonce, "code": "fixture-code", "key": "fixture-key"}).encode()
        with self.assertRaises(HTTPError) as rejected:
            urlopen(Request(url + "approve", form, {"Origin": "https://example.invalid"}), timeout=2)
        self.assertEqual(rejected.exception.code, 403)
        self.assertEqual(submissions, [])
        with urlopen(Request(url + "approve", form, {"Origin": url.rstrip("/")}), timeout=2) as accepted:
            self.assertIn(b"Connection approved", accepted.read())
        thread.join(2)
        self.assertEqual(result, [True])
        self.assertEqual(submissions, [("fixture-code", "fixture-key")])
