#!/usr/bin/env bash
# Runs the same scenarios against one service, restarted before each one so memory is measured fresh.
# Usage: RESTART='command' PIDOF='command printing the pid' bench/run.sh NAME SYNC_URL   (DATABASE_URL set)
set -euo pipefail
cd "$(dirname "$0")/.."
NAME=$1 URL=$2
BIN=target/release/shapeline-bench
run() {
  bash -c "$RESTART"
  for _ in $(seq 1 60); do curl -sf "$URL/v1/health" >/dev/null 2>&1 && break; sleep 0.5; done
  sleep 1
  NAME="$NAME" SYNC_URL="$URL" SERVER_PID="$(bash -c "$PIDOF")" SECONDS=5 timeout 300 env "$@" "$BIN" 2>/dev/null | tail -1
}
echo "| Service | Clients | First loads | Commit → all clients of a shape, idle (p50 / p95) | Inserts/s | Commit → all clients under load (p50 / p95) | RSS after loads | RSS peak | Refetches / errors |"
echo "|---|---|---|---|---|---|---|---|---|"
run CLIENTS=100
run CLIENTS=100 RATE=1000
run CLIENTS=1000 RATE=1000
run CLIENTS=1000 RATE=5000
run CLIENTS=5000 RATE=500 SHAPES=50
