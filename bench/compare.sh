#!/usr/bin/env bash
# Quick comparison of ferrite against other Redis-protocol servers with redis-benchmark.
#
# Usage: bench/compare.sh [port ...]        (default: 6380 for ferrite, 6379 for redis)
# Start each server yourself first, with persistence off. For numbers you publish, run the client
# on a separate machine (or pinned cores) and use memtier_benchmark as well; see the PRD, section 9.
set -euo pipefail

ports=("${@:-6380 6379}")
ports=(${ports[@]})
requests=${REQUESTS:-300000}
clients=${CLIENTS:-50}
keyspace=${KEYSPACE:-100000}

for port in "${ports[@]}"; do
  for pipeline in 1 16; do
    for size in 3 1024; do
      echo "port=$port pipeline=$pipeline value_bytes=$size"
      redis-benchmark -p "$port" -t set,get -n "$requests" -c "$clients" -P "$pipeline" \
        -d "$size" -r "$keyspace" -q --threads 2 | tr '\r' '\n' | grep 'per second'
    done
  done
done
