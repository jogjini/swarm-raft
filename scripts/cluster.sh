#!/usr/bin/env bash
# Start or stop a local SWARM cluster.
#
#   scripts/cluster.sh [-n 3|5] [-p BASE_PORT] [--tick-ms N]   start in the background
#   scripts/cluster.sh stop                                    stop it
#
# State lives in ./data (override with DATA_DIR): node-<id>.wal, logs/node-<id>.log, pids/.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
data_dir="${DATA_DIR:-./data}"
pid_dir="$data_dir/pids"
log_dir="$data_dir/logs"

stop() {
  local stopped=0
  for pidfile in "$pid_dir"/*.pid; do
    [ -e "$pidfile" ] || continue
    pid="$(cat "$pidfile")"
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" && stopped=$((stopped + 1))
    fi
    rm -f "$pidfile"
  done
  echo "stopped $stopped node(s)"
}

if [ "${1:-}" = "stop" ]; then
  stop
  exit 0
fi

nodes=3
base_port=7001
tick_ms=10
while [ $# -gt 0 ]; do
  case "$1" in
    -n) nodes="$2"; shift 2 ;;
    -p) base_port="$2"; shift 2 ;;
    --tick-ms) tick_ms="$2"; shift 2 ;;
    *) echo "usage: $0 [-n 3|5] [-p BASE_PORT] [--tick-ms N] | stop" >&2; exit 2 ;;
  esac
done

if ls "$pid_dir"/*.pid >/dev/null 2>&1; then
  echo "a cluster seems to be running already; run '$0 stop' first" >&2
  exit 1
fi

(cd "$root" && cargo build --release -p swarm-node)
bin="$root/target/release"

members=""
addrs=""
for id in $(seq 1 "$nodes"); do
  addr="127.0.0.1:$((base_port + id - 1))"
  members+="${members:+,}$id=$addr"
  addrs+="${addrs:+,}$addr"
done

mkdir -p "$pid_dir" "$log_dir"
for id in $(seq 1 "$nodes"); do
  # nohup + redirected stdio so the node outlives this shell.
  nohup "$bin/swarm-node" --id "$id" --cluster "$members" --data-dir "$data_dir" --tick-ms "$tick_ms" \
    >"$log_dir/node-$id.log" 2>&1 </dev/null &
  echo $! >"$pid_dir/node-$id.pid"
done

sleep 1
for id in $(seq 1 "$nodes"); do
  if ! kill -0 "$(cat "$pid_dir/node-$id.pid")" 2>/dev/null; then
    echo "node $id exited at startup:" >&2
    tail -n 5 "$log_dir/node-$id.log" >&2
    stop
    exit 1
  fi
done

cat <<MSG
started $nodes nodes (logs: $log_dir/node-<id>.log)

cluster: $addrs

  $bin/swarm-cli --cluster $addrs put x 3
  $bin/swarm-cli --cluster $addrs get x
  $bin/swarm-cli --cluster $addrs cas x 3 4
  $bin/swarm-cli --cluster $addrs bench --ops 20000 --concurrency 64

stop with: $0 stop
MSG
