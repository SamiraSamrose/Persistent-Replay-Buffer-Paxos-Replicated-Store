"""Stdlib client for the replay-buffer HTTP API (usable from Ray actors, FastAPI, notebooks).

Policy (matches the service's operating targets):
  * 5 s overall deadline per operation, <= 3 attempts, exponential backoff 50 ms * 2^n with jitter;
  * retry budget: retries never exceed ~10 % of requests (plus a floor of 10);
  * retryable: network errors, timeouts, HTTP 429/502/503/504; everything else raises ApiError;
  * push/delete send an X-Request-Id (UUID) reused across attempts, so a retried request is applied exactly once server-side;
  * attempts rotate across the configured endpoints (failover).
"""
import base64
import json
import random
import socket
import time
import urllib.error
import urllib.request
import uuid
from typing import List, Optional, Sequence, Tuple, Union

RETRYABLE_STATUS = {429, 502, 503, 504}


class ApiError(RuntimeError):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status
        self.body = body


class ReplayClient:
    def __init__(self, endpoints: Union[str, Sequence[str]] = "http://localhost:8080", token: Optional[str] = None,
                 timeout: float = 5.0, max_attempts: int = 3, backoff_base: float = 0.05,
                 retry_budget: float = 0.10, retry_floor: int = 10):
        self.endpoints: List[str] = [e.rstrip("/") for e in ([endpoints] if isinstance(endpoints, str) else endpoints)]
        if not self.endpoints:
            raise ValueError("at least one endpoint is required")
        self.token, self.timeout, self.max_attempts = token, timeout, max_attempts
        self.backoff_base, self.retry_budget, self.retry_floor = backoff_base, retry_budget, retry_floor
        self.requests = 0
        self.retries = 0
        self._rr = 0

    # ------------------------------------------------------------------ API
    def push(self, data: bytes, priority: float = 1.0, request_id: Optional[str] = None) -> int:
        body = self._call("POST", f"/v1/push?priority={priority}", data, request_id or str(uuid.uuid4()))
        return json.loads(body)["id"]

    def get(self, item_id: int) -> Optional[bytes]:
        try:
            return self._call("GET", f"/v1/get/{item_id}")
        except ApiError as e:
            if e.status == 404:
                return None
            raise

    def delete(self, item_id: int, request_id: Optional[str] = None) -> bool:
        return json.loads(self._call("DELETE", f"/v1/delete/{item_id}", None, request_id or str(uuid.uuid4())))["deleted"]

    def sample(self, n: int = 32, strategy: str = "uniform") -> List[Tuple[int, float, bytes]]:
        out = json.loads(self._call("POST", f"/v1/sample?n={n}&strategy={strategy}", b""))["items"]
        return [(i["id"], i["priority"], base64.b64decode(i["data"])) for i in out]

    def status(self) -> dict:
        return json.loads(self._call("GET", "/v1/status"))

    # ------------------------------------------------------------------ transport
    def _budget_allows(self) -> bool:
        return self.retries < self.requests * self.retry_budget + self.retry_floor

    def _call(self, method: str, path: str, data: Optional[bytes] = None, request_id: Optional[str] = None) -> bytes:
        self.requests += 1
        start = self._rr = (self._rr + 1) % len(self.endpoints)
        deadline = time.monotonic() + self.timeout
        last: Exception = ApiError(503, "no attempt made")
        for n in range(self.max_attempts):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            per_attempt = max(0.25, remaining / max(1, self.max_attempts - n))
            req = urllib.request.Request(self.endpoints[(start + n) % len(self.endpoints)] + path, data=data, method=method)
            if self.token:
                req.add_header("Authorization", f"Bearer {self.token}")
            if request_id:
                req.add_header("X-Request-Id", request_id)
            try:
                with urllib.request.urlopen(req, timeout=min(per_attempt, remaining)) as resp:
                    return resp.read()
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", "replace")
                last = ApiError(e.code, body)
                if e.code not in RETRYABLE_STATUS:
                    raise last
            except (urllib.error.URLError, socket.timeout, ConnectionError, TimeoutError) as e:
                last = ApiError(503, f"request failed: {e}")
            if n + 1 >= self.max_attempts or not self._budget_allows():
                break
            self.retries += 1
            cap = self.backoff_base * (2 ** n)
            time.sleep(min(max(0.0, deadline - time.monotonic() - 0.01), random.uniform(cap / 2, cap)))
        raise last
