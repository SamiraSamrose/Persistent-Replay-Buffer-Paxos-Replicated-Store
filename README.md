# Persistent Replay Buffer + Paxos-Replicated Store

A replay buffer for large-scale RL rollouts whose working set is not bounded by heap, replicated with Multi-Paxos so every operation is **linearizable** and the service stays available through replica crashes and network partitions.

* **Storage:** async `push / get / sample / delete` over a **write-back LRU cache** + a persistent engine (pure-Java log engine by default, RocksDB optional) in **memory / disk / hybrid** modes.
* **Replication:** pipelined Multi-Paxos, exactly-once commands (UUID dedup), follower→leader forwarding, linearizable reads through a batched log barrier.
* **Durability & recovery:** the Paxos log is the write-ahead log; exact snapshots to a local directory or **HDFS (WebHDFS)**; log truncation gated on durable snapshots; crash-only recovery.
* **Sampling:** uniform, proportional-priority (Fenwick tree), recent-window.
* **Service:** HTTP API with validation + bearer/cluster tokens, Prometheus metrics, JSON logs, Java and Python clients with a retry/idempotency policy.
* **Verification:** a fault-injection harness (node crash, leader kill, partitions, drop/duplicate/delay) with a Wing & Gong linearizability checker, payload-integrity, state-loss, convergence and cross-replica determinism checks.

The authoritative design is `replaybuf-technical-spec.md`; configuration is in `docs/CONFIGURATION.md`; operations in `docs/RUNBOOK.md`.

## Quick start (JDK 17+, no other dependencies)

```bash
make build test                  # 15 tests (incl. HTTP API, snapshot outage, 8 s chaos run)
make chaos SECONDS_CHAOS=40      # fault injection + linearizability gate
make e2e                         # 3 JVMs over HTTP, kill -9 the leader, restart, compare state hashes
make pytest                      # Python client tests
java -Xmx192m -cp out rb.bench.Bench --mode=inmem  --items=300000    # heap-only baseline: OutOfMemoryError
java -Xmx192m -cp out rb.bench.Bench --mode=hybrid --items=300000    # completes
```

Run a replica: `NODE_ID=0 PEERS="0=http://h0:8080,1=http://h1:8080,2=http://h2:8080" DATA_DIR=./data java -cp out rb.server.NodeMain`
Container / cluster: `docker compose up --build` · `make compose-hdfs-up` · `make k8s-apply IMAGE=<registry>/replaybuf:<tag>` · `.github/workflows/deploy-gke.yml`.

## Layout

```
src/main/java/rb/
  store/    Engine, LongLongMap, MemoryEngine, LogEngine, TieredStore, Engines (factory)
  buffer/   Cmd, ReplayState, Strategy, Item, Buffer, LocalBuffer
  paxos/    Msg, Transport, LocalNet, HttpTransport, DurableLog, PaxosNode, ReplicatedBuffer
  snap/     SnapshotStore, LocalSnapshotStore, WebHdfsSnapshotStore
  server/   NodeServer, NodeMain, Metrics, Log
  client/   ReplayClient (Java HTTP client)
  bench/    Bench          chaos/  Cluster, Lin, Chaos
src/test/java/rb/TestMain.java      src/optional/rocksdb/   RocksEngine
clients/python/   replay_client.py, gateway.py, ray_rollout_example.py, tests
deploy/           k8s/, monitoring/ (Prometheus, alerts, Grafana, Datadog)
scripts/          build.sh bench.sh e2e_local.sh k8s_chaos.sh webhdfs_check.sh run_all_results.sh
```

## Measured results (1 vCPU, JDK 21; `results/`)

| Measurement | Result |
|---|---|
| 300k × 1 KB items, 192 MB heap | heap-only baseline: `OutOfMemoryError` after 141,987 items; hybrid and disk modes complete |
| Single node push / get QPS (200k × 1 KB, 2 GB heap) | memory 121,952 / 302,340 · hybrid 74,818 / 130,705 · disk 93,219 / 269,835 |
| 3 replicas in-process, 64 clients, push / get QPS | memory 4,577 / 25,839 · hybrid 4,223 / 21,548 (92 % / 83 %) |
| 3 replicas hybrid + fsync on every Paxos record | 1,008 push/s · 9,888 get/s (p99 22 ms) |
| Fault injection, 6 runs × 40 s (3- and 5-node) | 197 faults injected; 138,278 per-item histories linearizable; payloads intact; replicas converged |
| 3 JVMs, `kill -9` leader | 100/100 writes acknowledged during failover; restarted replica matched the others' state hash |

Replicated figures include an in-process thread hand-off per RPC; compare modes with each other rather than reading them as absolute network numbers.

## Operational constraints
Membership is static (`PEERS`). A replica's `paxos/` directory holds its Paxos promises and must be preserved or restored from a volume snapshot — never recreated empty. `engine/` is a spill tier and may be deleted on a stopped replica.
