#!/usr/bin/env bash
# End-to-end check against a running stack (compose or kind).
# Usage: scripts/smoke_test.sh [base_url]
set -euo pipefail

BASE=${1:-http://localhost:8080}
RUN=$(date +%s)

fail() { echo "FAIL: $*" >&2; exit 1; }

wait_for() { # description, timeout_s, command...
  local desc=$1 timeout=$2; shift 2
  for _ in $(seq "$timeout"); do
    if "$@" >/dev/null 2>&1; then echo "ok: $desc"; return 0; fi
    sleep 1
  done
  fail "$desc (timed out after ${timeout}s)"
}

status_of() { curl -s "$BASE/api/v1/jobs/$1" | jq -r .status; }
node_of()   { curl -s "$BASE/api/v1/jobs/$1" | jq -r .node_id; }
post_job()  { curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/jobs" -H 'Content-Type: application/json' -d "$1"; }

nodes_healthy() { [ "$(curl -s "$BASE/api/v1/nodes" | jq '[.[] | select(.healthy)] | length')" -ge 3 ]; }
wait_for "3 healthy worker nodes registered" 60 nodes_healthy

TRAIN="smoke-train-$RUN"; INFER="smoke-infer-$RUN"; TYPED="smoke-a100-$RUN"
[ "$(post_job "{\"id\":\"$TRAIN\",\"tenant\":\"smoke\",\"priority\":5,\"gpu_req\":4,\"memory_req\":80,\"duration_seconds\":4}")" = 201 ] || fail "submit train"
[ "$(post_job "{\"id\":\"$INFER\",\"tenant\":\"smoke\",\"priority\":1,\"gpu_req\":1,\"memory_req\":8,\"gpu_type\":\"t4\",\"duration_seconds\":4}")" = 201 ] || fail "submit infer"
[ "$(post_job "{\"id\":\"$TYPED\",\"tenant\":\"smoke\",\"priority\":1,\"gpu_req\":2,\"gpu_type\":\"a100\",\"duration_seconds\":4}")" = 201 ] || fail "submit typed"

# Admission control: duplicates and jobs larger than the tenant quota are refused.
[ "$(post_job "{\"id\":\"$TRAIN\",\"gpu_req\":1}")" = 409 ] || fail "duplicate not rejected"
[ "$(post_job "{\"id\":\"over-$RUN\",\"tenant\":\"smoke\",\"gpu_req\":99}")" = 403 ] || fail "over-quota job not rejected"

is_running_or_done() { case "$(status_of "$1")" in running|completed) true;; *) false;; esac; }
for j in "$TRAIN" "$INFER" "$TYPED"; do
  wait_for "$j scheduled" 20 is_running_or_done "$j"
done

# GPU awareness: typed jobs must land on a node of that GPU type.
gpu_type_of_node() { curl -s "$BASE/api/v1/nodes" | jq -r --arg id "$1" '.[] | select(.id == $id) | .gpu_type'; }
for pair in "$INFER:t4" "$TYPED:a100"; do
  j=${pair%%:*}; want=${pair##*:}
  node=$(node_of "$j"); got=$(gpu_type_of_node "$node")
  [ "$got" = "$want" ] || fail "$j wanted $want but ran on $node ($got)"
  echo "ok: $want job placed on $node"
done

# Ownership: only the node a job is placed on may report it complete.
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/v1/jobs/$TRAIN/complete" \
  -H 'Content-Type: application/json' -d '{"node_id":"impostor"}')
[ "$code" = 409 ] || fail "completion from a foreign node returned $code, want 409"
echo "ok: foreign node cannot complete $TRAIN"

is_completed() { [ "$(status_of "$1")" = completed ]; }
for j in "$TRAIN" "$INFER" "$TYPED"; do
  wait_for "$j completed by worker" 40 is_completed "$j"
done

curl -s "$BASE/metrics" | grep -q '^gpu_jobs_completed_total' || fail "metrics missing"
echo "SMOKE TEST PASSED"
