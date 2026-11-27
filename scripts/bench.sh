#!/usr/bin/env bash
# Reproduces the results table in the README.  Usage: scripts/bench.sh [outdir]
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-results}; mkdir -p "$OUT"
[ -d out ] || scripts/build.sh
J="java -cp out rb.bench.Bench"
{
  echo "# $(date -u +%FT%TZ)  cpus=$(nproc)  $(java -version 2>&1 | grep -v JAVA_TOOL | head -1)"
  echo "## A. OOM comparison: 300k x 1KB items (~300MB payload) into a 192MB heap, single node"
  for m in inmem hybrid disk; do java -Xmx192m -cp out rb.bench.Bench --mode=$m --items=300000 --payload=1024 --cacheMb=32 --reads=100000 | grep '^{'; done
  echo "## B. Throughput, everything fits (2GB heap), 200k x 1KB, single node"
  for m in inmem hybrid disk; do java -Xmx2g -cp out rb.bench.Bench --mode=$m --items=200000 --payload=1024 --cacheMb=64 --reads=100000 | grep '^{'; done
  echo "## C. 3-replica Paxos (in-process, real disks, fsync off), 60k x 1KB, 64 client threads round-robin over replicas"
  for m in inmem hybrid; do java -Xmx2g -cp out rb.bench.Bench --mode=$m --replicated=true --items=60000 --payload=1024 --cacheMb=16 --reads=30000 | grep '^{'; done
} | tee "$OUT/bench.txt"
