#!/usr/bin/env bash
# The 90-second demo (README). Uses ports 7001-7003 and 7101-7103 and ./data.
#
#   scripts/demo.sh          (make demo)
#
# Steps: start 3 nodes; two concurrent debits on one balance; kill -9 the
# leader under a stream of writes and time the gap; 50 simulated fault
# schedules; planted bug B01 caught by the checker.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOTOOLCHAIN=${GOTOOLCHAIN:-local}
ctl=bin/quorumctl
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
now_ms() { date +%s%3N; }

say "1. start three nodes"
scripts/cluster.sh wipe >/dev/null 2>&1 || true
scripts/cluster.sh start

say "2. balance 100, two debits of 80 at the same time"
$ctl put --key acct#1 --item '{"balance": 100}' --if 'attribute_not_exists(balance)'
($ctl update --key acct#1 --add balance=-80 --if 'balance >= 80' 2>&1 | sed 's/^/   debit A: /') &
($ctl update --key acct#1 --add balance=-80 --if 'balance >= 80' 2>&1 | sed 's/^/   debit B: /') &
wait
echo "   balance now: $($ctl get --key acct#1)"

say "3. kill -9 the leader while writes stream in"
leader=$($ctl status | awk '$3 == "Leader" {print $2}')
log=$(mktemp)
(
  while :; do
    if $ctl update --key counter --add n=1 >/dev/null 2>&1; then echo "$(now_ms)" >>"$log"; fi
  done
) &
writer=$!
sleep 2
killed=$(now_ms)
kill -9 "$(cat data/node$leader.pid)"
echo "   killed node $leader (the leader)"
sleep 3
kill "$writer" 2>/dev/null || true
wait "$writer" 2>/dev/null || true
echo "   writes before the kill: $(awk -v k="$killed" '$1 <= k' "$log" | wc -l), after: $(awk -v k="$killed" '$1 > k' "$log" | wc -l)"
# A write in flight at the kill can still land just after it, so report
# the longest gap between successful writes from the kill on.
gap=$(awk -v k="$killed" 'BEGIN{p=k; m=0} $1 > k {if ($1-p > m) m=$1-p; p=$1} END{print m}' "$log")
echo "   longest gap between successful writes after the kill: ${gap} ms"
$ctl status || true # exits 1 while a node is down
rm -f "$log"

say "4. 50 simulated fault schedules on the full stack (crashes, torn writes, partitions)"
go run ./cmd/quorum-sim --system raft-kv --profile headline --engine lsm --seeds 1-50 2>&1 | tail -n 3

say "5. planted bug B01: the leader serves reads without checking it still leads"
QUORUM_ONLY=B01 QUORUM_ENGINE=lsm go test -tags quorum_bugs -count=1 -run TestPlantedBugs -v ./internal/raftsim/ 2>&1 | grep -E 'caught|not caught' || true

scripts/cluster.sh stop
