#!/usr/bin/env bash
# Regenerates everything under results/: unit tests, chaos matrix, benchmark matrix.
cd "$(dirname "$0")/.."; mkdir -p results
bash scripts/build.sh >/dev/null 2>&1
java -cp out:out-test rb.TestMain 2>&1 | grep -E '^(PASS|FAIL)|passed' > results/tests.txt
: > results/chaos.jsonl
for cfg in "3 31" "3 32" "3 33" "5 34" "5 35"; do set -- $cfg
  java -cp out rb.chaos.Chaos --nodes=$1 --seconds=40 --seed=$2 | grep '^{' | sed "s/^{/{\"nodes\":$1,\"seed\":$2,/" >> results/chaos.jsonl
done
bash scripts/bench.sh results >/dev/null 2>&1
java -Xmx2g -cp out rb.bench.Bench --mode=hybrid --replicated=true --fsync=true --items=15000 --payload=1024 --cacheMb=16 --reads=10000 | grep '^{' | sed 's/^/D(fsync) /' >> results/bench.txt
echo done > results/DONE
