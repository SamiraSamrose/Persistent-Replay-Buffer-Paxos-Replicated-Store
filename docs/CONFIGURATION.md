# Configuration reference

All runtime configuration is read from environment variables by `rb.server.NodeServer.Settings.fromEnv` (invalid values fail fast with exit status 64 and a JSON `invalid_configuration` log line). A ready-to-copy template is in `.env.example`.

## Replica settings

| Variable | Default | Valid values / meaning |
|---|---|---|
| `NODE_ID` | ordinal of `HOSTNAME` (`rb-2` → 2), else 0 | integer in [0,1024), must be a key of `PEERS` |
| `PEERS` | `0=http://localhost:8080` | comma list `id=baseURL` of **all** replicas including this one; odd sizes (3, 5) recommended; static membership |
| `PORT` | 8080 | HTTP port for the client API and `/paxos` |
| `DATA_DIR` | `./data` | holds `engine/` (or `rocks/`), `paxos/`, `snapshots/` — one volume per replica |
| `MODE` | `hybrid` | `hybrid` write-back LRU + engine · `disk` write-through · `memory` heap only |
| `ENGINE` | `log` | `log` pure-Java engine · `rocksdb` (build with `mvn -Procksdb package` so `rocksdbjni` and `RocksEngine` are on the classpath) |
| `CACHE_MB` | 256 | LRU byte budget (hybrid) |
| `CAPACITY` | 1,000,000 | max live items; overflow evicts the oldest live item deterministically |
| `FSYNC` | `true` | `force()` after every Paxos log record |
| `SNAP_EVERY` | 50,000 | applied commands between snapshots; 0 disables snapshots and log truncation |
| `SNAPSHOT_URL` | empty | WebHDFS base, e.g. `http://namenode:9870/webhdfs/v1/replaybuf`; empty = local `SNAPSHOT_DIR` |
| `SNAPSHOT_DIR` | `DATA_DIR/snapshots` | local snapshot directory when `SNAPSHOT_URL` is empty |
| `HDFS_USER` | `rb` | WebHDFS `user.name` |
| `HTTP_THREADS` | 128 | HTTP worker threads |
| `OP_TIMEOUT_MS` | 5000 | per-command deadline (≥ 100); HTTP handlers wait `OP_TIMEOUT_MS + 1000` |
| `RPC_TIMEOUT_MS` | 1000 | replica→replica RPC timeout (connect timeout fixed at 400 ms) |
| `FORWARD_TIMEOUT_MS` | 6000 | follower→leader forwarded command timeout |
| `QUORUM_TIMEOUT_MS` | 2000 | max wait for a quorum of replies |
| `MAX_PAYLOAD_BYTES` | 16,777,200 | maximum item size (hard limit of the engine: 16 MiB − 16 B) |
| `AUTH_TOKEN` | empty | when set, `/v1/*` requires `Authorization: Bearer <token>` (401 otherwise) |
| `CLUSTER_TOKEN` | empty | when set, `/paxos` requires header `X-RB-Token: <token>` (403 otherwise); set the same value on all replicas |

Built-in constants (see `PaxosNode.Config`): `retain=1000` log slots kept after truncation, `chunk=256` entries per catch-up reply, `catchUpMs=150`, `leaderHintMs=1500`, `snapKeep=3`, `snapRetryMs=30000` (back-off after a failed snapshot; the log is not truncated meanwhile).

## HTTP API contract

| Request | Success | Errors |
|---|---|---|
| `POST /v1/push?priority=<0..1e6>` body = bytes, optional `X-Request-Id: <uuid>` | `200 {"id":N}` | 400 bad priority/id header/empty body · 401 · 405 · 413 · 503 |
| `GET /v1/get/{id}` | `200` octet-stream | 400 · 401 · 404 absent · 503 |
| `DELETE /v1/delete/{id}` (optional `X-Request-Id`) | `200 {"deleted":bool}` | 400 · 401 · 503 |
| `GET\|POST /v1/sample?n=<1..1024>&strategy=uniform\|prioritized\|recent` | `200 {"items":[{"id","priority","data":base64}]}` | 400 · 401 · 503 |
| `GET /healthz` · `/readyz` · `/metrics` · `/v1/status` | 200 (`/readyz` 503 while catching up; `/v1/status` needs the bearer token) | |

Retrying a request with the **same** `X-Request-Id` is applied exactly once (dedup window: the last 200,000 commands).

## Clients

| Variable | Used by | Meaning |
|---|---|---|
| `REPLAY_URLS` | Python client / gateway / Ray example | comma list of replica or service URLs (attempts rotate across them) |
| `REPLAY_TOKEN` | same | bearer token = replicas' `AUTH_TOKEN` |
| `GATEWAY_TOKEN` | `clients/python/gateway.py` | bearer token required from gateway callers |
| `MAX_PAYLOAD_BYTES` | gateway | upper bound for pushed bodies |

Java: `new rb.client.ReplayClient(new ReplayClient.Options(URI.create("http://rb-api")))` implements `rb.buffer.Buffer` with the client policy (5 s deadline, 3 attempts, 50 ms × 2ⁿ jittered backoff, 10 % retry budget, failover across endpoints).

## External services and the keys they need

| Service | Where configured | Keys / settings |
|---|---|---|
| HDFS snapshots (WebHDFS) | `SNAPSHOT_URL`, `HDFS_USER` | NameNode WebHDFS URL (port 9870 on Hadoop 3), a user allowed to write the target directory; verify with `scripts/webhdfs_check.sh`; local stack: `docker-compose.hdfs.yml` |
| RocksDB | `ENGINE=rocksdb` | build with `mvn -Procksdb package` (`org.rocksdb:rocksdbjni` 9.7.3) |
| Google Kubernetes Engine | `.github/workflows/deploy-gke.yml`, `deploy/k8s/*` | secret `GCP_SA_KEY`; vars `GCP_PROJECT`, `GCP_REGION`, `GKE_CLUSTER`, `GKE_LOCATION`; secrets `RB_AUTH_TOKEN`, `RB_CLUSTER_TOKEN` (stored in the `rb-secrets` Kubernetes Secret) |
| Prometheus / Grafana | `deploy/monitoring/prometheus.yml`, `alerts.yml`, `grafana-dashboard.json` | scrape `/metrics`; import the dashboard JSON |
| Datadog | `deploy/monitoring/datadog-openmetrics.yaml` or the pod annotation in `deploy/k8s/replaybuf.yaml` | `DD_API_KEY` on the Datadog Agent |
| Ray / FastAPI | `clients/python/requirements.txt` | `pip install -r clients/python/requirements.txt` |
