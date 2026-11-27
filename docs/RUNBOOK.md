# On-call runbook

Cluster: 3 replicas (`rb-0..2`), tolerates **1** failure. Any replica serves any request; followers forward to the leader.
Dashboards: Grafana "Replay Buffer (Paxos)". Logs are JSON lines (`event` = `leadership_change`, `snapshot_saved`, `snapshot_restore`, `request_failed`, ...).
Quick look at one replica: `GET /v1/status` → `leader, applied, items, firstRetainedSlot, retainedLogEntries, logBytes, stateHash`.

## Golden rules
1. **Never delete a replica's `/data/paxos` (or the whole PVC) to "fix" it.** It holds that acceptor's promises. A replica that forgets them can break linearizability. A replica with a lost disk must be replaced via reconfiguration, which is **not implemented** (see README, Limitations) -- restore the volume from a snapshot of the PVC instead.
2. `/data/engine` (the cache spill tier) *is* safe to delete on a stopped replica: it is rebuilt from the latest snapshot + log replay at startup.
3. Don't restart more than one replica at a time. The PodDisruptionBudget enforces this for voluntary disruptions.

## No leader / writes timing out
Alerts: `ReplayBufNoLeader`, `ReplayBufErrorRatio`.
1. `kubectl get pods -l app=rb` -- how many are Ready? If fewer than 2 → [Quorum lost](#quorum-lost).
2. Look for repeating `leadership_change` events (election storm): `kubectl logs rb-N | grep leadership_change | tail`. A storm with all pods up usually means a slow network or a node under CPU/GC pressure (check [heap pressure](#heap-pressure)); `rb_paxos_phase1_total` rising quickly confirms it.
3. Check one-way partitions: `kubectl exec rb-0 -- curl -s rb-1.rb:8080/healthz` between every pair.
4. Mitigation: delete the pod that has the highest p99 / GC time (`kubectl delete pod rb-N`); it recovers from its own disk. Expect ~1-3 s of failed writes while a new leader is elected; clients retry with the same command id (exactly-once).

## Quorum lost
Alert: `ReplayBufQuorumLost`. Writes **and** reads are unavailable by design (linearizable reads go through the log). Data is safe.
1. Bring replicas back: `kubectl describe pod` (PVC attach? OOMKilled? node drain?). Prefer restoring the *same* pod+PVC.
2. Once 2 of 3 are Ready the cluster resumes on its own. Verify `stateHash` equal across replicas after `applied` converges.

## Replica lag
Alert: `ReplayBufReplicaLag` (applied index spread > 20k).
1. The lagging replica catches up by fetching chosen entries from peers (~256/RPC every 150 ms), or by restoring the newest snapshot if it fell behind the truncation point (`snapshot_restore` log line). Watch `rb_applied_index` per instance.
2. If it is not converging: check its disk latency and whether `SNAPSHOT_URL` (HDFS/WebHDFS) is reachable -- a replica behind the truncation point **cannot** catch up without a snapshot.

## High latency
Alert: `ReplayBufHighP99`.
1. Cache hit ratio dropping + disk busy → raise `CACHE_MB` (and the pod memory limit) or shrink payloads.
2. `rb_paxos_forwards_total` high relative to writes is normal (followers forward). Rising `rb_paxos_phase1_total` is not (election churn, see above).
3. `FSYNC=true` costs one fsync per Paxos accept/commit record; see README results for the measured cost. On slow PVC classes consider a faster disk class before turning fsync off (turning it off trades durability against power loss for speed).

## Snapshots stale / log growth
Alert: `ReplayBufSnapshotsStale`. The Paxos log is truncated only *after* a snapshot is durably saved, so failing snapshots mean unbounded log growth (`rb_log_bytes`) and heap growth (retained entries).
1. `kubectl logs rb-N | grep -i snapshot` ; test WebHDFS: `curl "$SNAPSHOT_URL?op=LISTSTATUS"`.
2. Fix the target (permissions, namenode safe mode, disk full). The next interval snapshots and truncates automatically; nothing else to do.

## Heap pressure
Alert: `ReplayBufHeapPressure`. Heap holds: the sampling index (~40 B/item), the LRU cache (`CACHE_MB`), and the retained Paxos log (`retain` slots).
1. Lower `CACHE_MB` first (evictions just spill to disk). Items are not lost. 2. If `rb_items` × 40 B is itself near the limit, raise the memory limit or lower `CAPACITY`.
3. The JVM runs with `-XX:+ExitOnOutOfMemoryError`: an OOM kills the pod and it restarts from disk; it does not corrupt state.

## Routine ops
* Rolling restart: `kubectl rollout restart statefulset/rb` (one pod at a time; wait for Ready; leader changes once or twice).
* Fault drill: `scripts/k8s_chaos.sh 5` (kills the leader pod 5x under write load, then compares `stateHash`).

## 401 / 403 from clients or replicas
* `401` on `/v1/*`: the caller's bearer token differs from the replicas' `AUTH_TOKEN` (rotate by updating the `rb-secrets` Secret and rolling the StatefulSet, then the clients).
* `403` on `/paxos` (visible as repeated `request_failed`/election churn): `CLUSTER_TOKEN` differs between replicas — they must all share one value; fix the Secret and do a rolling restart.

## Snapshot failures (`snapshot_failed` log, `rb_snapshot_failures_total`)
The replica backs off 30 s between attempts and keeps the log (no truncation). Run `scripts/webhdfs_check.sh` with the replica's `SNAPSHOT_URL` / `HDFS_USER`; typical causes are NameNode safe mode, permissions on the target directory, or a DataNode hostname not resolvable from the pod.
