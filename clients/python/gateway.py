"""Optional FastAPI front door (authentication, schema validation, size limits) in front of the Java replicas.

    pip install -r clients/python/requirements.txt
    REPLAY_URLS=http://rb-api,http://rb-0.rb:8080 REPLAY_TOKEN=<AUTH_TOKEN of the replicas> GATEWAY_TOKEN=<token for callers> \
        uvicorn gateway:app --port 9000
"""
import base64
import hmac
import os
from typing import List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from pydantic import BaseModel

from replay_client import ApiError, ReplayClient

MAX_BODY = int(os.environ.get("MAX_PAYLOAD_BYTES", str(16 * 1024 * 1024 - 16)))
GATEWAY_TOKEN = os.environ.get("GATEWAY_TOKEN", "")

app = FastAPI(title="replay-buffer gateway")
rc = ReplayClient([u for u in os.environ.get("REPLAY_URLS", "http://localhost:8080").split(",") if u], token=os.environ.get("REPLAY_TOKEN") or None)


def require_token(authorization: Optional[str] = Header(default=None)):
    if GATEWAY_TOKEN and not (authorization and hmac.compare_digest(authorization, f"Bearer {GATEWAY_TOKEN}")):
        raise HTTPException(status_code=401, detail="missing or invalid bearer token")


class PushResult(BaseModel):
    id: int


class SampleItem(BaseModel):
    id: int
    priority: float
    data: str  # base64


def upstream(fn, *a, **kw):
    try:
        return fn(*a, **kw)
    except ApiError as e:
        raise HTTPException(status_code=e.status if e.status < 500 else 503, detail=e.body)


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.post("/push", response_model=PushResult, dependencies=[Depends(require_token)])
async def push(request: Request, priority: float = Query(1.0, ge=0, le=1e6), x_request_id: Optional[str] = Header(default=None)):
    body = await request.body()
    if not body or len(body) > MAX_BODY:
        raise HTTPException(status_code=413 if body else 400, detail="payload must be 1..%d bytes" % MAX_BODY)
    return {"id": upstream(rc.push, body, priority, x_request_id)}


@app.get("/sample", response_model=List[SampleItem], dependencies=[Depends(require_token)])
def sample(n: int = Query(32, ge=1, le=1024), strategy: str = Query("uniform", pattern="^(uniform|prioritized|recent)$")):
    return [{"id": i, "priority": p, "data": base64.b64encode(d).decode()} for i, p, d in upstream(rc.sample, n, strategy)]


@app.get("/item/{item_id}", dependencies=[Depends(require_token)])
def item(item_id: int):
    d = upstream(rc.get, item_id)
    if d is None:
        raise HTTPException(status_code=404, detail="not found")
    return {"id": item_id, "data": base64.b64encode(d).decode()}


@app.delete("/item/{item_id}", dependencies=[Depends(require_token)])
def delete(item_id: int, x_request_id: Optional[str] = Header(default=None)):
    return {"deleted": upstream(rc.delete, item_id, x_request_id)}
