# Ferrite

A fast in-memory key-value store written in pure Rust that speaks the Redis protocol (RESP),
so `redis-cli`, `redis-benchmark` and existing Redis client libraries work with it out of the box.

The name comes from ferrite core memory, the magnetic RAM of early computers.

## Quick start

```sh
cargo build --release
./target/release/ferrite                       # listens on 127.0.0.1:6380

redis-cli -p 6380 SET greeting hello EX 60
redis-cli -p 6380 GET greeting
```

Or with Docker (inside a container ferrite listens on all interfaces, so set a password):

```sh
docker build -t ferrite .
docker run -p 6380:6380 ferrite --requirepass change-me
redis-cli -p 6380 -a change-me PING
```

Tagged releases (`v*`) publish Linux x86-64, Linux ARM64 and macOS ARM64 binaries plus a
container image at `ghcr.io/gsoultan/ferrite`.

## Configuration

Settings come from an optional config file (same `name value` format as `redis.conf`) and from
`--name value` flags, which win. See [`ferrite.conf.example`](ferrite.conf.example).

```sh
ferrite --port 7000 --maxmemory 2gb --maxmemory-policy allkeys-lru --requirepass change-me
ferrite ferrite.conf --threads 4
```

| Setting | Default | Notes |
|---|---|---|
| `bind` | `127.0.0.1` | `--bind 0.0.0.0:6380` also sets the port |
| `port` | `6380` | |
| `threads` | number of CPUs | worker threads, one event loop each |
| `io` | `auto` | `uring` (io_uring, Linux 6.1+), `poll` (epoll or kqueue); `auto` uses io_uring where the kernel allows it (Docker's default seccomp profile does not) |
| `requirepass` | none | clients must `AUTH` first |
| `protected-mode` | `yes` | with no password, only local clients may connect |
| `maxclients` | `10000` | |
| `maxmemory` | `0` (no limit) | units: `kb`, `mb`, `gb` |
| `maxmemory-policy` | `noeviction` | all of Redis' policies: `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, `volatile-ttl` |

`requirepass`, `maxclients`, `maxmemory`, `maxmemory-policy` and `protected-mode` can be changed
at runtime with `CONFIG SET`.

## Supported commands

| Group      | Commands |
|------------|----------|
| Strings    | `GET`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX`, `MGET`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `GETRANGE`, `SUBSTR`, `SETRANGE` |
| Counters   | `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT` |
| Keys       | `DEL`, `UNLINK`, `EXISTS`, `TOUCH`, `TYPE`, `RENAME`, `RENAMENX`, `KEYS`, `SCAN`, `RANDOMKEY`, `DBSIZE`, `FLUSHDB`, `FLUSHALL` |
| TTLs       | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (with `NX`/`XX`/`GT`/`LT`), `PERSIST`, `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME` |
| Connection | `PING`, `ECHO`, `QUIT`, `AUTH`, `HELLO 2`, `SELECT 0`, `CLIENT ID/SETNAME/GETNAME/SETINFO/INFO` |
| Server     | `INFO`, `CONFIG GET/SET/RESETSTAT`, `COMMAND`, `TIME` |

Multi-key writes (`MSET`, `MSETNX`, `DEL`, `RENAME`) are atomic.

Not yet supported (Stage 2 of the plan): lists, hashes, sets, sorted sets, `MULTI`/`EXEC`,
pub/sub, persistence, RESP3, multiple databases.

## Safety and limits

- Client input can never crash the server: no `unwrap`, `expect` or `panic!` outside tests
  (enforced by clippy), checked time arithmetic, fuzz-style tests on the parser.
- Hard limits on argument count, bulk length, inline length and query buffer size.
- Replies are streamed every 64 KB, so pipelining many large reads cannot exhaust memory.
- Error text echoed from clients is sanitized and truncated, so it cannot forge replies.
- Connections that look like HTTP requests are closed (blocks browser cross-protocol attacks).
- Protected mode, `requirepass` with constant-time comparison, `maxclients`.

## How it works

```
Cargo.toml                 workspace: shared lints and release profile
crates/
├── ferrite-server/        the `ferrite` binary
│   ├── src/main.rs        startup: one core thread per CPU, the acceptor and the expiry sweeper
│   ├── src/core.rs        a core's event loop on epoll or kqueue
│   ├── src/uring_core.rs  a core's event loop on io_uring (Linux)
│   ├── src/conn.rs        one connection: parse, run and reply, zero-copy from the read buffer
│   ├── src/config.rs      config file, flags and runtime settings
│   ├── src/server.rs      shared server state and per-connection session
│   ├── src/cmd/           command table and handlers (strings, keys, admin)
│   └── tests/e2e.rs       end-to-end tests against the real binary over TCP
├── ferrite-proto/         RESP2 parser and encoder (array and inline commands, binary-safe)
├── ferrite-store/         the keyspace: 1024 shards, each an own Swiss-table over a size-class arena,
│                          per-shard expiry heaps, memory accounting, LRU/LFU eviction
└── ferrite-io/            the system-call layer: epoll, kqueue and io_uring, signal handling
bench/compare.sh           quick redis-benchmark comparison against other servers
docs/adr/                  architecture decision records
```

Dependencies only point downward: the server uses proto and store; the store never sees sockets.
See `docs/adr/0001-workspace-layout.md` for the rules.

- **Thread per core.** Each core runs its own event loop (io_uring, epoll or kqueue) and owns its
  connections for their whole life. With io_uring, one system call per wake-up submits every
  connection's replies and receives and waits for the next completions.
- **Zero-copy requests.** Commands run straight out of the read buffer; a request allocates
  nothing. Pipelined batches announce their keys first, so the memory they need loads in parallel.
- **Sharded keyspace.** Keys hash (with a random per-process seed) into 1024 shards, each with its
  own lock, so clients working on different keys rarely block each other.
- **Compact entries.** Each shard is an own Swiss table whose slots hold 4-byte handles into a
  size-class arena. Key, value, deadline and use are packed into one chunk: a 16-byte key with a
  3-byte value takes 24 bytes plus 8 for its table slot.
- **Expiry.** Expired keys are removed when accessed, and a sweeper pops due keys from a per-shard
  expiry heap every 100 ms. Nothing ever scans the whole keyspace.
- **Eviction.** Redis' policies, with LRU and LFU approximated as Redis does: sample a few keys
  into a pool of the best candidates and evict the best.

## Development

```sh
cargo test --workspace             # unit + end-to-end tests
cargo clippy --workspace --all-targets -- -D warnings
bench/compare.sh 6380 6379         # ferrite vs a local redis-server
redis-benchmark -p 6380 -t set,get -n 100000 -q
```

## Performance

`bench/matrix.sh` runs ferrite, Redis 8, Valkey and Dragonfly in identical containers with the
same CPU and memory limits and drives them with `redis-benchmark`. On an Apple M5 Pro (Apple
`container`, 100 clients, 1M requests, 100k keys), at 2 cores:

| | ferrite | Redis 8.12 | Valkey 9.2 | Dragonfly 2.2 |
|---|---:|---:|---:|---:|
| SET, 16 per round trip | 2.22M/s | 1.67M/s | 1.25M/s | 1.48M/s |
| GET, 16 per round trip | 2.22M/s | 1.82M/s | 1.54M/s | 1.67M/s |
| MSET, 16 per round trip | 1.21M/s | 0.73M/s | 0.39M/s | 0.33M/s |
| CPU per request | 0.82 µs | 1.37 µs | 2.44 µs | 2.44 µs |
| memory per small key | 42 B | 67 B | 62 B | 70 B |

ferrite was ahead on all 12 throughput tests at 2 cores, and on all 6 pipelined tests at 1 core
(median of 3 runs). Single runs on a laptop vary by up to 30%; compare medians.

## Roadmap

The full plan is in the project's PRD, architecture and implementation plan documents.

**Stage 1: the fastest in-memory key-value store** (Redis string and key commands)

- [x] **M0 Foundation** Safe baseline: the review fixes, AUTH, protected mode, limits, heap-based
      expiry, maxmemory, the Stage 1 command set, config file, Docker image, release builds
- [x] **M1 Fast single-thread core** Zero-copy parsing, no allocations per request, own hash table
- [x] **M2 Thread-per-core** One epoll or kqueue event loop per core, connections stay on their
      core; the keyspace stays lock-sharded (cross-core messaging is not needed so far)
- [x] **M3 io_uring** Own io_uring runtime on Linux: multishot receives into provided buffers,
      batched sends, epoll fallback
- [x] **M4 Memory** Compact entries, size-class arena, real LRU/LFU eviction; gate: beat Dragonfly
      on every single-key benchmark (met at 1 and 2 cores, see Performance)

**Stage 2**: lists, hashes, sets, sorted sets, `MULTI`/`EXEC`, pub/sub, persistence, RESP3.
Replication and cluster mode come after v1.0.
