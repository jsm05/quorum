#!/usr/bin/env bash
# Every M13 benchmark at the EVAL 5 durations, for a dedicated machine
# (EVAL 5.1, open question Q1). About 2 hours. Writes results/m13-reference/.
#
#   scripts/bench-reference.sh        (make bench-reference)
#
# Run it on a quiet machine with at least 8 cores and a local SSD, nothing
# else running. The rig and the fsync probe are recorded first.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOTOOLCHAIN=${GOTOOLCHAIN:-local}
R=${BENCH_OUT:-results/m13-reference}
mkdir -p "$R" bin
go build -o bin/quorumd ./cmd/quorumd
go build -o bin/quorum-bench ./cmd/quorum-bench
go build -o bin/quorum-chaos ./cmd/quorum-chaos
OUT=$R/suites.jsonl
rm -f "$OUT"
bin/quorum-bench rig >"$R/rig.txt"
C="--bin bin/quorumd --warmup 20s --measure 60s --open-measure 120s --reps 3 --preload 100000 --out $OUT"
bin/quorum-bench suite $C --nodes 3 --config D --workload W1 --label W1-3D --profile "$R/leader-3D.pprof"
bin/quorum-bench suite $C --nodes 3 --config L --workload W1 --label W1-3L --loads ""
bin/quorum-bench suite $C --nodes 5 --config D --workload W1 --label W1-5D
bin/quorum-bench suite $C --nodes 5 --config L --workload W1 --label W1-5L --loads ""
bin/quorum-bench suite $C --nodes 3 --config D --workload W2 --label W2-3D --loads 0.5
bin/quorum-bench suite $C --nodes 3 --config D --workload W1 --label A1 --flags "--batch-cap=1" --sessions 128 --loads ""
# W3 grows the state by about 1.7 MB/s; see results/m13/performance.md before
# reading its numbers.
bin/quorum-bench suite $C --nodes 3 --config D --workload W3 --label W3-3D --sessions 32,128 --loads 0.5 || echo "W3 did not complete"
bin/quorum-chaos --failover 200 --bin bin/quorumd --node-flags "--inject-peer-delay=500us" --out "$R/failover.json"
bin/quorum-bench lsm --keys 1000000 --value 100 --out "$R/lsm.json"
bin/quorum-bench recovery --items 100000 --bin bin/quorumd --out "$R/recovery.json"
echo "done: $R"
