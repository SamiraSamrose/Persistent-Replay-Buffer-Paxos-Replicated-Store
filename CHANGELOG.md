# Changelog

## 0.2.0
* `NodeServer` / `NodeMain`: validated environment configuration (fail-fast), request validation (400/405/413), bearer-token auth for `/v1/*`, shared-secret auth for `/paxos`, idempotent retries via `X-Request-Id`, structured events (`snapshot_failed`, `invalid_configuration`, ...).
* `rb.client.ReplayClient` and `clients/python/replay_client.py`: 5 s deadline, 3 attempts, 50 ms × 2ⁿ jittered backoff, 10 % retry budget, endpoint failover.
* Configurable thresholds: `OP_TIMEOUT_MS`, `RPC_TIMEOUT_MS`, `FORWARD_TIMEOUT_MS`, `QUORUM_TIMEOUT_MS`, `PaxosNode.Config` (`leaderHintMs`, `snapKeep`, `snapRetryMs`).
* Snapshot target outage handling: bounded retry back-off, log retained, `rb_snapshot_failures_total` + alert.
* `Engines` factory (`ENGINE=log|rocksdb`), `docker-compose.hdfs.yml`, GKE deploy workflow, nightly chaos workflow, NetworkPolicy, Datadog OpenMetrics config, `Makefile`, `docs/CONFIGURATION.md`.
* Chaos gate now also requires zero cross-replica divergence and zero fatal apply errors; output is strict JSON.

## 0.1.0
Initial release: `LogEngine`, write-back `TieredStore`, Multi-Paxos with pipelining / dedup / forwarding, exact snapshots (local + WebHDFS), snapshot-gated log truncation, three samplers, HTTP API, Prometheus metrics, Docker/K8s manifests, Grafana + alert rules, fault-injection harness with a Wing & Gong linearizability checker, benchmarks.

Design invariants maintained since 0.1.0: snapshots are exact as of their index; apply is store-first / index-last and any apply error is fatal (crash-only); acceptors reject requests below their truncation point; forwarded read barriers wait for local apply; snapshot restore re-checks recency under the apply lock; the test network runs handlers on callee-owned threads; thread pools are bounded; no interrupts on threads doing file IO.
