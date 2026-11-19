#!/bin/sh
# Sinh 5 bảng SSB ở scale factor $1 vào /data/sf$1
set -eu

SF="${1:-1}"
OUT="/data/sf${SF}"

mkdir -p "$OUT"
cd "$OUT"
DBGEN="$(find /opt/ssb-dbgen/build -maxdepth 2 -type f -name dbgen -perm -u+x | head -n 1)"
"$DBGEN" -b /opt/ssb-dbgen/dists.dss -s "$SF" -f -v

echo "--- $OUT"
ls -lh "$OUT"
wc -l "$OUT"/*.tbl
