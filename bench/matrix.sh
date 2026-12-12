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
#   REQUESTS  requests per test without pipelining (default 500000);
#             pipelined tests use 10x, so each run lasts long enough to time
#   CLIENTS   client connections (default 50)
#   CLIENT_THREADS redis-benchmark threads (default 2); raise it with THREADS,
#             or the client, not the server, sets the ceiling
#   KEYSPACE  random key range (default 100000)
#   SMALL_KEYS keys stored for the memory-per-key test (default 1000000; 0 skips it)
#   ONLY      space-separated subset of: ferrite redis valkey dragonfly
#   FERRITE_IO  ferrite's socket I/O: auto (default), uring or poll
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
CLIENT_THREADS=${CLIENT_THREADS:-2}
KEYSPACE=${KEYSPACE:-100000}
SMALL_KEYS=${SMALL_KEYS:-1000000}
ONLY=${ONLY:-ferrite redis valkey dragonfly}
FERRITE_IO=${FERRITE_IO:-auto}
OUT=${OUT:-bench/results-$ENGINE.md}
PORT=16379
HOST=127.0.0.1

REDIS_IMAGE=${REDIS_IMAGE:-redis:8}
VALKEY_IMAGE=${VALKEY_IMAGE:-valkey/valkey:9}
# ghcr.io, because Apple container refuses docker.dragonflydb.io's cross-domain token exchange.
DRAGONFLY_IMAGE=${DRAGONFLY_IMAGE:-ghcr.io/dragonflydb/dragonfly:latest}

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

# Prints the first IPv4 address found in `container inspect` JSON.
FIND_IP='
import json, re, sys
def walk(v):
    if isinstance(v, dict):
        for x in v.values(): yield from walk(x)
    elif isinstance(v, list):
        for x in v: yield from walk(x)
    elif isinstance(v, str):
        m = re.fullmatch(r"(\d+\.\d+\.\d+\.\d+)(/\d+)?", v)
        if m and not v.startswith(("127.", "0.")) and not v.endswith(".1/24") and m.group(2):
            yield m.group(1)
print(next(walk(json.load(sys.stdin)), ""))
'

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
      "$ENGINE" run "${run_flags[@]}" ferrite:bench --port "$PORT" --threads "$THREADS" --io "$FERRITE_IO" \
        --protected-mode no ;;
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
  HOST=127.0.0.1
  if [ "$ENGINE" = container ]; then
    # Talk to the container's own address: Apple container's port forwarding
    # caps every server at the same rate and hides the differences.
    HOST=$(container inspect ferrite-bench-server | python3 -c "$FIND_IP" 2>/dev/null || true)
    HOST=${HOST:-127.0.0.1}
  fi
  for _ in $(seq 1 100); do
    redis-cli -h "$HOST" -p "$PORT" ping 2>/dev/null | grep -q PONG && return 0
    sleep 0.2
  done
  echo "$name did not start; its log:" >&2
  "$ENGINE" logs ferrite-bench-server >&2 || true
  return 1
}

# Prints "<cpu microseconds> <resident bytes>" for the running server: CPU
# used since it started, and memory now. Docker: read the container's
# cgroup on the Linux host (anonymous memory, so file cache is not counted). Apple container: `container stats`.
FIND_STATS='
import json, sys
def walk(v, path=""):
    if isinstance(v, dict):
        for k, x in v.items(): yield from walk(x, path + "." + k.lower())
    elif isinstance(v, list):
        for x in v: yield from walk(x, path)
    elif isinstance(v, (int, float)):
        yield path, v
vals = list(walk(json.load(sys.stdin)))
def pick(*words):
    for p, v in vals:
        if all(w in p for w in words): return int(v)
    return 0
cpu = pick("cpu", "usec") or pick("cpu", "usage") // 1000
mem = pick("memory", "usage") or pick("mem", "usage")
print(cpu, mem)
'
usage() {
  if [ "$ENGINE" = container ]; then
    container stats --no-stream --format json ferrite-bench-server 2>/dev/null | python3 -c "$FIND_STATS" 2>/dev/null || echo "0 0"
    return
  fi
  # The whole container's cgroup, so servers that run under an entrypoint
  # wrapper or in several processes are counted in full.
  local id dir
  id=$("$ENGINE" inspect -f '{{.Id}}' ferrite-bench-server 2>/dev/null) || { echo "0 0"; return; }
  for dir in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id"; do
    if [ -r "$dir/cpu.stat" ]; then
      echo "$(awk '/^usage_usec/ {print $2}' "$dir/cpu.stat") $(awk '/^anon / {print $2}' "$dir/memory.stat")"
      return
    fi
  done
  echo "0 0"
}

mib() { awk -v b="$1" 'BEGIN { printf "%.1f MiB", b / 1048576 }'; }

# One redis-benchmark run; prints requests per second.
rps() {
  local n=$REQUESTS
  case " $* " in *" -P 16 "*) n=$((REQUESTS * 10)) ;; esac
  redis-benchmark -h "$HOST" -p "$PORT" -n "$n" -c "$CLIENTS" -r "$KEYSPACE" --threads "$CLIENT_THREADS" -q "$@" \
    | tr '\r' '\n' | grep -o '[0-9.]* requests per second' | tail -1 | awk '{print int($1)}'
}

declare -a rows res_rows
tests=("SET:-t set" "GET:-t get" "INCR:-t incr" "MSET:-t mset" "SET 1KB:-t set -d 1024" "GET 1KB:-t get -d 1024")
header="| server |"
sep="|---|"
for p in 1 16; do
  for t in "${tests[@]}"; do header+=" ${t%%:*} P$p |"; sep+="---:|"; done
done

for name in $ONLY; do
  echo "Benchmarking $name..."
  start_server "$name"
  info=$(redis-cli -h "$HOST" -p "$PORT" info server | tr -d '\r')
  version=""
  if [ "$name" != ferrite ]; then
    for field in dragonfly_version valkey_version redis_version; do
      version=$(echo "$info" | grep "^$field:" | cut -d: -f2) && [ -n "$version" ] && break
    done
  fi
  row="| $name ${version:-} |"
  sleep 1
  read -r cpu0 idle_rss < <(usage)
  total=0
  for p in 1 16; do
    for t in "${tests[@]}"; do
      redis-cli -h "$HOST" -p "$PORT" flushall >/dev/null
      # GET tests read keys the matching SET wrote.
      case ${t%%:*} in GET*)
        rps ${t#*:} -P 16 -t set >/dev/null
        total=$((total + REQUESTS * 10)) ;;
      esac
      # shellcheck disable=SC2086
      row+=" $(rps ${t#*:} -P $p) |"
      total=$((total + (p == 16 ? REQUESTS * 10 : REQUESTS)))
    done
  done
  # The last test leaves KEYSPACE keys with 1 KB values in memory.
  read -r cpu1 loaded_rss < <(usage)
  cpu_used=$((cpu1 - cpu0))
  res="| $name ${version:-} | $(mib "$idle_rss") | $(mib "$loaded_rss") | $(awk -v u="$cpu_used" 'BEGIN { printf "%.1f s", u / 1e6 }') | $(awk -v u="$cpu_used" -v n="$total" 'BEGIN { printf "%.2f", n ? u / n : 0 }') |"
  # Memory per small key, on a fresh server so memory freed by the tests
  # above does not count: SMALL_KEYS keys of 16 bytes with 3-byte values.
  if [ "$SMALL_KEYS" -gt 0 ]; then
    start_server "$name"
    sleep 1
    read -r _ empty_rss < <(usage)
    redis-benchmark -h "$HOST" -p "$PORT" -n $((SMALL_KEYS * 12)) -c "$CLIENTS" -r "$SMALL_KEYS" \
      --threads "$CLIENT_THREADS" -q -t set -P 32 >/dev/null
    keys=$(redis-cli -h "$HOST" -p "$PORT" dbsize | tr -d '\r')
    read -r _ full_rss < <(usage)
    res+=" $(mib "$full_rss") | $(awk -v a="$empty_rss" -v b="$full_rss" -v k="$keys" 'BEGIN { printf "%.0f", k ? (b - a) / k : 0 }') |"
  fi
  rows+=("$row")
  res_rows+=("$res")
  echo "$row"
  echo "$res"
done

{
  echo "# Benchmark: $(date -u +%Y-%m-%dT%H:%MZ), engine $ENGINE"
  echo
  echo "Threads $THREADS, CPUs $CPUS, $CLIENTS clients on $CLIENT_THREADS client threads, $REQUESTS requests, keyspace $KEYSPACE, ferrite I/O $FERRITE_IO."
  echo "Host: $(uname -sm), $( (sysctl -n machdep.cpu.brand_string 2>/dev/null || grep -m1 'model name' /proc/cpuinfo | cut -d: -f2) | xargs)"
  echo
  echo "Requests per second (higher is better). P1 = no pipelining, P16 = 16 commands per round trip."
  echo
  echo "$header"
  echo "$sep"
  printf '%s\n' "${rows[@]}"
  echo
  echo "Resources (lower is better). Memory is resident memory at start, and after the last test with $KEYSPACE keys of 1 KB. CPU is the server's total over every test above, and per request."
  if [ "$SMALL_KEYS" -gt 0 ]; then
    echo "The last two columns come from a fresh server filled with $SMALL_KEYS keys of 16 bytes holding 3-byte values: its memory, and bytes per key above its empty size."
    echo
    echo "| server | memory at start | memory with $KEYSPACE x 1 KB | CPU time | CPU µs per request | memory with $SMALL_KEYS small keys | bytes per small key |"
    echo "|---|---:|---:|---:|---:|---:|---:|"
  else
    echo
    echo "| server | memory at start | memory with $KEYSPACE x 1 KB | CPU time | CPU µs per request |"
    echo "|---|---:|---:|---:|---:|"
  fi
  printf '%s\n' "${res_rows[@]}"
} | tee "$OUT"
