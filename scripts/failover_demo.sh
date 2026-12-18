#!/usr/bin/env bash
# Start a 3-node cluster on localhost, put load on it, kill -9 the leader in
# the middle, bring it back, and check every node ends up with the same state.
#
#   scripts/failover_demo.sh [build-dir]
set -euo pipefail

BUILD=${1:-build}
DIR=$(mktemp -d /tmp/kestrel-demo.XXXXXX)
CL=1=127.0.0.1:7201,2=127.0.0.1:7202,3=127.0.0.1:7203
declare -A PID

start() {
  "$BUILD/kestreld" --id "$1" --cluster "$CL" --data "$DIR/n$1" >>"$DIR/n$1.log" 2>&1 &
  PID[$1]=$!
}
cleanup() {
  for p in "${PID[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

for i in 1 2 3; do start "$i"; done
sleep 1
"$BUILD/kestrel-load" --cluster "$CL" --status
echo

"$BUILD/kestrel-load" --cluster "$CL" --clients 16 --duration 14 &
LOAD=$!

sleep 4
LEADER=$("$BUILD/kestrel-load" --cluster "$CL" --leader)
echo ">>> kill -9 leader n$LEADER"
kill -9 "${PID[$LEADER]}"

sleep 5
echo ">>> restarting n$LEADER from its data directory"
start "$LEADER"

wait "$LOAD"
echo
"$BUILD/kestrel-load" --cluster "$CL" --status
echo
echo "node logs in $DIR"
