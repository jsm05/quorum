#!/usr/bin/env bash
# Start or stop a local 3-node cluster: HTTP on 7001-7003, peers on
# 7101-7103, data and logs in ./data.
#
#   scripts/cluster.sh start     (make cluster)
#   scripts/cluster.sh stop      (make cluster-stop)
#   scripts/cluster.sh wipe      stop and delete ./data
set -euo pipefail
cd "$(dirname "$0")/.."
DATA=${DATA:-data}
PEERS=1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
APIS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003

stop() {
  for i in 1 2 3; do
    if [ -f "$DATA/node$i.pid" ]; then
      kill "$(cat "$DATA/node$i.pid")" 2>/dev/null || true
      rm -f "$DATA/node$i.pid"
    fi
  done
}

case "${1:-start}" in
start)
  mkdir -p "$DATA" bin
  go build -o bin/quorumd ./cmd/quorumd
  go build -o bin/quorumctl ./cmd/quorumctl
  for i in 1 2 3; do
    nohup bin/quorumd --id "$i" --peers "$PEERS" --api "$APIS" --data "$DATA/node$i" \
      >"$DATA/node$i.log" 2>&1 &
    echo $! >"$DATA/node$i.pid"
  done
  for _ in $(seq 1 50); do
    if bin/quorumctl status 2>/dev/null | grep -q Leader; then
      bin/quorumctl status
      exit 0
    fi
    sleep 0.1
  done
  echo "no leader after 5 s; see $DATA/node*.log" >&2
  exit 1
  ;;
stop) stop ;;
wipe) stop; rm -rf "$DATA" ;;
*) echo "usage: $0 start|stop|wipe" >&2; exit 2 ;;
esac
