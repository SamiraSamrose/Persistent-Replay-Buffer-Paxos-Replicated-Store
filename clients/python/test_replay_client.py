"""Run: python3 -m unittest clients/python/test_replay_client.py   (no network or Ray required)"""
import json
import os
import sys
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer

sys.path.insert(0, os.path.dirname(__file__))
from replay_client import ApiError, ReplayClient  # noqa: E402


def serve(script):
    """script: list of (status, body) returned in order; records request headers."""
    seen = []

    class H(BaseHTTPRequestHandler):
        def _do(self):
            seen.append({"path": self.path, "rid": self.headers.get("X-Request-Id"), "auth": self.headers.get("Authorization")})
            n = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(n)
            status, body = script.pop(0) if script else (200, '{"id":1}')
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body.encode())

        do_GET = do_POST = do_DELETE = _do

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, seen


class ClientTests(unittest.TestCase):
    def test_retries_reuse_request_id_and_succeed(self):
        srv, seen = serve([(503, '{"error":"unavailable"}'), (503, '{"error":"unavailable"}'), (200, '{"id":7}')])
        c = ReplayClient(f"http://127.0.0.1:{srv.server_port}", token="t", backoff_base=0.01)
        self.assertEqual(c.push(b"x"), 7)
        self.assertEqual(c.retries, 2)
        self.assertEqual(len({s["rid"] for s in seen}), 1, "all attempts carry the same X-Request-Id")
        self.assertTrue(all(s["auth"] == "Bearer t" for s in seen))
        srv.shutdown()

    def test_client_errors_are_not_retried(self):
        srv, seen = serve([(400, '{"error":"bad"}')])
        c = ReplayClient(f"http://127.0.0.1:{srv.server_port}", backoff_base=0.01)
        with self.assertRaises(ApiError) as cm:
            c.push(b"x")
        self.assertEqual(cm.exception.status, 400)
        self.assertEqual(len(seen), 1)
        srv.shutdown()

    def test_failover_to_second_endpoint(self):
        srv, seen = serve([(200, '{"deleted":true}')])
        c = ReplayClient(["http://127.0.0.1:1", f"http://127.0.0.1:{srv.server_port}"], backoff_base=0.01)
        c._rr = 0  # first attempt hits the dead endpoint
        self.assertTrue(c.delete(3))
        self.assertGreaterEqual(c.retries, 0)
        srv.shutdown()

    def test_get_404_returns_none(self):
        srv, _ = serve([(404, '{"error":"not found"}')])
        self.assertIsNone(ReplayClient(f"http://127.0.0.1:{srv.server_port}").get(5))
        srv.shutdown()

    def test_retry_budget_caps_retries(self):
        srv, _ = serve([(503, "{}")] * 200)
        c = ReplayClient(f"http://127.0.0.1:{srv.server_port}", backoff_base=0.001, retry_floor=2, retry_budget=0.0, timeout=2)
        for _ in range(6):
            with self.assertRaises(ApiError):
                c.get(1)
        self.assertLessEqual(c.retries, 2, "budget (floor 2, ratio 0) stops further retries")
        srv.shutdown()


if __name__ == "__main__":
    unittest.main()
