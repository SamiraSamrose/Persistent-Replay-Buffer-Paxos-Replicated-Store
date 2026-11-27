#!/usr/bin/env bash
# Verifies the HDFS snapshot target end to end with the same REST calls WebHdfsSnapshotStore uses (two-step CREATE, LISTSTATUS, OPEN, DELETE).
# Usage: SNAPSHOT_URL=http://namenode:9870/webhdfs/v1/replaybuf HDFS_USER=rb scripts/webhdfs_check.sh
set -euo pipefail
: "${SNAPSHOT_URL:?set SNAPSHOT_URL, e.g. http://namenode:9870/webhdfs/v1/replaybuf}"
U="${HDFS_USER:-rb}"; F="snap-$(printf '%020d' 0).bin"; TMP=$(mktemp)
echo "payload-$(date +%s)" > "$TMP"
LOC=$(curl -fsS -i -X PUT "$SNAPSHOT_URL/$F?op=CREATE&overwrite=true&user.name=$U" | awk 'tolower($1)=="location:"{print $2}' | tr -d '\r')
[ -n "$LOC" ] || { echo "FAIL: no 307 Location from namenode"; exit 1; }
curl -fsS -X PUT -T "$TMP" "$LOC" >/dev/null && echo "PASS create (datanode redirect: $LOC)"
curl -fsS "$SNAPSHOT_URL?op=LISTSTATUS&user.name=$U" | grep -q "$F" && echo "PASS liststatus"
curl -fsSL "$SNAPSHOT_URL/$F?op=OPEN&user.name=$U" | diff - "$TMP" >/dev/null && echo "PASS open (content matches)"
curl -fsS -X DELETE "$SNAPSHOT_URL/$F?op=DELETE&user.name=$U" >/dev/null && echo "PASS delete"
rm -f "$TMP"
