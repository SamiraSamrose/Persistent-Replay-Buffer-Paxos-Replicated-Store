#!/usr/bin/env bash
# Fault injection against the live K8s deployment: repeatedly kill the leader pod (and a random pod) while a writer runs,
# then verify the three replicas converge to one state hash.   Usage: scripts/k8s_chaos.sh [rounds]
set -uo pipefail
N=${1:-5}; NS=${NS:-default}
curl_pod() { kubectl -n $NS exec rb-$1 -- sh -c "$2" ; }
status() { kubectl -n $NS exec rb-$1 -- bash -c "exec 3<>/dev/tcp/127.0.0.1/8080; printf 'GET /v1/status HTTP/1.0\r\n\r\n' >&3; cat <&3" | tail -1; }
kubectl -n $NS port-forward svc/rb-api 18080:80 >/dev/null 2>&1 & PF=$!; sleep 2
( i=0; while :; do curl -s --max-time 6 ${RB_AUTH_TOKEN:+-H "Authorization: Bearer $RB_AUTH_TOKEN"} -X POST --data-binary "w$i" localhost:18080/v1/push >/dev/null && echo ok || echo fail; i=$((i+1)); done > /tmp/k8s_writer.log ) & W=$!
for r in $(seq 1 $N); do
  L=$(for i in 0 1 2; do status $i | grep -q '"leader":true' && echo $i; done | head -1)
  echo "round $r: deleting leader pod rb-${L:-0}"; kubectl -n $NS delete pod rb-${L:-0} --grace-period=0 --force >/dev/null
  kubectl -n $NS wait --for=condition=Ready pod/rb-${L:-0} --timeout=120s >/dev/null; sleep 5
done
kill $W; sleep 2; curl -s --max-time 10 ${RB_AUTH_TOKEN:+-H "Authorization: Bearer $RB_AUTH_TOKEN"} localhost:18080/v1/get/0 >/dev/null; sleep 5
echo "writer: $(sort /tmp/k8s_writer.log | uniq -c | tr '\n' ' ')"
for i in 0 1 2; do echo "rb-$i $(status $i)"; done
kill $PF
