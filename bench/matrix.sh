#!/usr/bin/env bash
# Run ferrite, Redis 8, Valkey and Dragonfly side by side in containers and
# benchmark each with the same redis-benchmark settings.
#
# Usage:
#   bench/matrix.sh                    # uses Docker
#   ENGINE=container bench/matrix.sh   # uses Apple's `container` CLI (macOS 26, Apple silicon)
#
# Needs redis-benchmark on the host (macOS: `brew install redis`;
# Debian/Ubuntu: `apt-get install redis-tools`).
#
# Settings (environment variables):
#   THREADS   server threads for every engine (default 2)
#   CPUS      CPUs given to each server container (default THREADS)
#   MEMORY    memory given to each server container (default 4G)
#   REQUESTS  requests per test (default 500000)
#   CLIENTS   client connections (default 50)
#   KEYSPACE  random key range (default 100000)
#   ONLY      space-separated subset of: ferrite redis valkey dragonfly
#   DRAGONFLY_ARGS extra Dragonfly flags, e.g. --force_epoll where io_uring is missing
#   OUT       results file (default bench/results-<engine>.md)
#
# Servers run one at a time so they never compete for CPU. For numbers you
# publish, pin the client to other cores or run it on another machine.
set -euo pipefail

ENGINE=${ENGINE:-docker}
THREADS=${THREADS:-2}
CPUS=${CPUS:-$THREADS}
MEMORY=${MEMORY:-4G}
REQUESTS=${REQUESTS:-500000}
CLIENTS=${CLIENTS:-50}
KEYSPACE=${KEYSPACE:-100000}
ONLY=${ONLY:-ferrite redis valkey dragonfly}
OUT=${OUT:-bench/results-$ENGINE.md}
PORT=16379

REDIS_IMAGE=${REDIS_IMAGE:-redis:8}
VALKEY_IMAGE=${VALKEY_IMAGE:-valkey/valkey:9}
DRAGONFLY_IMAGE=${DRAGONFLY_IMAGE:-docker.dragonflydb.io/dragonflydb/dragonfly:latest}

command -v "$ENGINE" >/dev/null || { echo "$ENGINE not found" >&2; exit 1; }
command -v redis-benchmark >/dev/null || { echo "redis-benchmark not found" >&2; exit 1; }
if [ "$ENGINE" = container ]; then
  container system start >/dev/null 2>&1 || true
fi

cd "$(dirname "$0")/.."

echo "Building the ferrite image..."
"$ENGINE" build -t ferrite:bench . >/dev/null

# Engine-specific flags for resources and Linux limits.
run_flags=(-d --name ferrite-bench-server -p "127.0.0.1:$PORT:$PORT" -m "$MEMORY")
if [ "$ENGINE" = container ]; then
  run_flags+=(-c "$CPUS")
else
  run_flags+=(--cpus "$CPUS" --ulimit memlock=-1)
fi

stop_server() {
  "$ENGINE" stop ferrite-bench-server >/dev/null 2>&1 || true
  "$ENGINE" rm ferrite-bench-server >/dev/null 2>&1 || true
}
trap stop_server EXIT

start_server() {
  local name=$1
  stop_server
  case $name in
    ferrite)
      "$ENGINE" run "${run_flags[@]}" ferrite:bench --port "$PORT" --threads "$THREADS" --protected-mode no ;;
    redis)
      "$ENGINE" run "${run_flags[@]}" "$REDIS_IMAGE" redis-server --port "$PORT" \
        --save '' --appendonly no --protected-mode no --io-threads "$THREADS" ;;
    valkey)
      "$ENGINE" run "${run_flags[@]}" "$VALKEY_IMAGE" valkey-server --port "$PORT" \
        --save '' --appendonly no --protected-mode no --io-threads "$THREADS" ;;
    dragonfly)
      "$ENGINE" run "${run_flags[@]}" "$DRAGONFLY_IMAGE" --port "$PORT" \
        --proactor_threads "$THREADS" --dbfilename "" ${DRAGONFLY_ARGS:-} ;;
  esac >/dev/null
  for _ in $(seq 1 100); do
    redis-cli -p "$PORT" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.2
  done
  echo "$name did not start; its log:" >&2
  "$ENGINE" logs ferrite-bench-server >&2 || true
  return 1
}

# One redis-benchmark run; prints requests per second.
rps() {
  redis-benchmark -p "$PORT" -n "$REQUESTS" -c "$CLIENTS" -r "$KEYSPACE" --threads 2 -q "$@" \
    | tr '\r' '\n' | grep -o '[0-9.]* requests per second' | tail -1 | awk '{print int($1)}'
}

declare -a rows
tests=("SET:-t set" "GET:-t get" "INCR:-t incr" "MSET:-t mset" "SET 1KB:-t set -d 1024" "GET 1KB:-t get -d 1024")
header="| server |"
sep="|---|"
for p in 1 16; do
  for t in "${tests[@]}"; do header+=" ${t%%:*} P$p |"; sep+="---:|"; done
done

for name in $ONLY; do
  echo "Benchmarking $name..."
  start_server "$name"
  info=$(redis-cli -p "$PORT" info server | tr -d '\r')
  version=""
  if [ "$name" != ferrite ]; then
    for field in dragonfly_version valkey_version redis_version; do
      version=$(echo "$info" | grep "^$field:" | cut -d: -f2) && [ -n "$version" ] && break
    done
  fi
  row="| $name ${version:-} |"
  for p in 1 16; do
    for t in "${tests[@]}"; do
      redis-cli -p "$PORT" flushall >/dev/null
      # GET tests read keys the matching SET wrote.
      case ${t%%:*} in GET*) rps ${t#*:} -P 16 -t set >/dev/null ;; esac
      # shellcheck disable=SC2086
      row+=" $(rps ${t#*:} -P $p) |"
    done
  done
  rows+=("$row")
  echo "$row"
done

{
  echo "# Benchmark: $(date -u +%Y-%m-%dT%H:%MZ), engine $ENGINE"
  echo
  echo "Threads $THREADS, CPUs $CPUS, $CLIENTS clients, $REQUESTS requests, keyspace $KEYSPACE."
  echo "Host: $(uname -sm), $( (sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo | cut -d: -f2) | xargs)"
  echo
  echo "Requests per second (higher is better). P1 = no pipelining, P16 = 16 commands per round trip."
  echo
  echo "$header"
  echo "$sep"
  printf '%s\n' "${rows[@]}"
} | tee "$OUT"
