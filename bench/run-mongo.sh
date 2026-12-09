#!/usr/bin/env bash
# Rules with subqueries on MongoDB: the service with SUBQUERIES=index, then lookup, restarted for each scenario.
# Usage: bench/run-mongo.sh [MONGO_URL without the database]   (a replica set; the default is a local one)
set -euo pipefail
cd "$(dirname "$0")/.."
BASE=${1:-mongodb://localhost:27017}
URL=http://localhost:3110
BIN=target/release
run() {
  local strategy=$1; shift
  PORT=3110 SUBQUERIES=$strategy RUST_LOG=${RUST_LOG:-warn} DATABASE_URL="$BASE/bench?directConnection=true" $BIN/shapeline >/tmp/shapeline-bench-$strategy.log 2>&1 &
  local pid=$!
  for _ in $(seq 1 60); do curl -sf "$URL/health" >/dev/null 2>&1 && break; sleep 0.5; done
  NAME="$strategy" SYNC_URL="$URL" SERVER_PID=$pid MONGO_URL="$BASE/bench?directConnection=true" SECONDS=5 timeout 600 env "$@" $BIN/mongo-rules || echo "| $strategy | failed: $* |"
  kill $pid; wait $pid 2>/dev/null || true
}
echo "| Subqueries | Clients | Seed read from the stream | First loads | Todos/s | Insert → all members' clients (p50 / p95) | MongoDB ops per todo | Service CPU | Joins | Join → client has the list (p50 / p95) | RSS | Refetches / errors |"
echo "|---|---|---|---|---|---|---|---|---|---|---|---|"
SCENARIOS=${SCENARIOS:-"USERS=100,RATE=200,CHURN=5 USERS=1000,RATE=1000,CHURN=10 USERS=1000,RATE=1000,CHURN=50 USERS=5000,RATE=500,CHURN=20"}
for scenario in $SCENARIOS; do
  for s in ${STRATEGIES:-index lookup}; do run $s ${scenario//,/ }; done
done
