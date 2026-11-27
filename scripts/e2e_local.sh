#!/usr/bin/env bash
# Process-level fault injection on a real 3-process cluster over HTTP: kill -9 the leader, keep writing, restart it, verify convergence.
set -uo pipefail
cd "$(dirname "$0")/.."
[ -d out ] || scripts/build.sh
W=${W:-/tmp/rb-e2e}; rm -rf "$W"; mkdir -p "$W"
PEERS="0=http://127.0.0.1:18080,1=http://127.0.0.1:18081,2=http://127.0.0.1:18082"
start() { NODE_ID=$1 PORT=$((18080+$1)) PEERS=$PEERS DATA_DIR=$W/n$1 MODE=hybrid CACHE_MB=8 FSYNC=true SNAP_EVERY=500 CAPACITY=100000 \
          java -Xmx256m -cp out rb.server.NodeMain >> $W/n$1.log 2>&1 & echo $! > $W/n$1.pid; }
status() { curl -fs --max-time 3 http://127.0.0.1:$((18080+$1))/v1/status; }
field() { python3 -c "import sys,json; print(json.load(sys.stdin)['$1'])"; }
fail=0; ok() { echo "PASS $1"; }; bad() { echo "FAIL $1"; fail=1; }

for i in 0 1 2; do start $i; done
for t in $(seq 1 40); do sleep 0.5; curl -fs http://127.0.0.1:18080/healthz >/dev/null && curl -fs http://127.0.0.1:18081/healthz >/dev/null && curl -fs http://127.0.0.1:18082/healthz >/dev/null && break; done

ids=()
for i in $(seq 1 300); do
  r=$(curl -fs --max-time 8 -X POST --data-binary "payload-$i" "http://127.0.0.1:$((18080+i%3))/v1/push?priority=$((i%5+1))") && ids+=($(echo "$r" | field id)) || bad "push $i"
done
[ ${#ids[@]} -eq 300 ] && ok "300 pushes acknowledged via all replicas" || bad "pushes acked=${#ids[@]}"
[ "$(curl -fs http://127.0.0.1:18082/v1/get/${ids[41]})" = "payload-42" ] && ok "read-your-write across replicas" || bad "read"
curl -fs -X POST "http://127.0.0.1:18081/v1/sample?n=5&strategy=prioritized" | python3 -c "import sys,json; assert len(json.load(sys.stdin)['items'])==5" && ok "sample" || bad "sample"

# --- fault: kill -9 the current leader ---
L=-1; for i in 0 1 2; do [ "$(status $i | field leader)" = "True" ] && L=$i; done
echo "leader is node $L; kill -9"; kill -9 $(cat $W/n$L.pid); sleep 0.3
S=$(( (L+1) % 3 )); acked=0
for i in $(seq 301 400); do curl -fs --max-time 10 -X POST --data-binary "payload-$i" "http://127.0.0.1:$((18080+S))/v1/push" >/dev/null && acked=$((acked+1)); done
[ $acked -ge 95 ] && ok "writes continue after leader kill ($acked/100 acked during failover)" || bad "after kill acked=$acked"

# --- restart killed node; it must recover from its own disk and converge ---
start $L; for t in $(seq 1 60); do sleep 0.5; curl -fs http://127.0.0.1:$((18080+L))/healthz >/dev/null && break; done
curl -fs --max-time 10 http://127.0.0.1:$((18080+S))/v1/get/${ids[0]} >/dev/null   # barrier commit so everyone has the tail
for t in $(seq 1 40); do sleep 0.5; a0=$(status 0 | field applied); a1=$(status 1 | field applied); a2=$(status 2 | field applied); [ "$a0" = "$a1" ] && [ "$a1" = "$a2" ] && break; done
h0=$(status 0 | field stateHash); h1=$(status 1 | field stateHash); h2=$(status 2 | field stateHash)
[ "$h0" = "$h1" ] && [ "$h1" = "$h2" ] && ok "all replicas converged after restart (stateHash $h0, items $(status 0 | field items))" || bad "diverged $h0 $h1 $h2"
echo "--- recovery log of restarted node:"; grep -E '"recovered"|snapshot' $W/n$L.log | tail -3
curl -fs http://127.0.0.1:18080/metrics | grep -E '^rb_(items|applied_index|snapshots_total|cache_evictions_total)'
for i in 0 1 2; do kill $(cat $W/n$i.pid) 2>/dev/null; done
exit $fail
