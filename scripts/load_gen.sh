#!/usr/bin/env bash
# Generates a mixed multi-tenant workload so the Grafana dashboard has something to show.
# Usage: scripts/load_gen.sh [base_url] [jobs]
set -euo pipefail

BASE=${1:-http://localhost:8080}
COUNT=${2:-40}
RUN=$(date +%s)
TENANTS=(research prod batch)
TYPES=("" "" a100 h100 t4)

for i in $(seq "$COUNT"); do
  tenant=${TENANTS[RANDOM % ${#TENANTS[@]}]}
  type=${TYPES[RANDOM % ${#TYPES[@]}]}
  gpus=$((1 + RANDOM % 4))
  [ "$type" = t4 ] && gpus=1
  prio=$((RANDOM % 10))
  dur=$((10 + RANDOM % 50))
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/jobs" -H 'Content-Type: application/json' \
    -d "{\"id\":\"load-$RUN-$i\",\"tenant\":\"$tenant\",\"priority\":$prio,\"gpu_req\":$gpus,\"memory_req\":$((gpus * 16)),\"gpu_type\":\"$type\",\"duration_seconds\":$dur}")
  echo "load-$RUN-$i tenant=$tenant gpus=$gpus type=${type:-any} prio=$prio -> HTTP $code"
  sleep 0.5
done
