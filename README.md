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
ferrite --port 7000 --maxmemory 2gb --maxmemory-policy allkeys-random --requirepass change-me
ferrite ferrite.conf --threads 4
```

| Setting | Default | Notes |
|---|---|---|
| `bind` | `127.0.0.1` | `--bind 0.0.0.0:6380` also sets the port |
| `port` | `6380` | |
| `threads` | number of CPUs | worker threads |
| `requirepass` | none | clients must `AUTH` first |
| `protected-mode` | `yes` | with no password, only local clients may connect |
| `maxclients` | `10000` | |
| `maxmemory` | `0` (no limit) | units: `kb`, `mb`, `gb` |
| `maxmemory-policy` | `noeviction` | `allkeys-random`, `volatile-ttl`; LRU/LFU names are accepted and behave like those two for now |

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
│   ├── src/main.rs        TCP server (tokio): one task per client, pipelined reads and batched writes
│   ├── src/config.rs      config file, flags and runtime settings
│   ├── src/server.rs      shared server state and per-connection session
│   ├── src/cmd/           command table and handlers (strings, keys, admin)
│   └── tests/e2e.rs       end-to-end tests against the real binary over TCP
├── ferrite-proto/         RESP2 parser and encoder (array and inline commands, binary-safe)
├── ferrite-store/         the keyspace: 1024 mutex-protected shards, per-shard expiry heaps, memory accounting, eviction
└── ferrite-io/            future home of the own event loop (io_uring, epoll, kqueue); empty for now
bench/compare.sh           quick redis-benchmark comparison against other servers
docs/adr/                  architecture decision records
```

Dependencies only point downward: the server uses proto and store; the store never sees sockets.
See `docs/adr/0001-workspace-layout.md` for the rules.

- **Sharded keyspace.** Keys hash (with a random per-process seed) into 1024 shards, each with
  its own lock, so clients working on different keys rarely block each other.
- **Expiry.** Expired keys are removed when accessed, and a sweeper pops due keys from a per-shard
  expiry heap every 100 ms. Nothing ever scans the whole keyspace.
- **Pipelining.** Every complete command in a read is executed and replies are batched into few
  writes. The parser is resumable, so a large command arriving over many reads is parsed once.

## Development

```sh
cargo test --workspace             # unit + end-to-end tests
cargo clippy --workspace --all-targets -- -D warnings
bench/compare.sh 6380 6379         # ferrite vs a local redis-server
redis-benchmark -p 6380 -t set,get -n 100000 -q
```

## Roadmap

The full plan is in the project's PRD, architecture and implementation plan documents.

**Stage 1: the fastest in-memory key-value store** (Redis string and key commands)

- [x] **M0 Foundation** Safe baseline: the review fixes, AUTH, protected mode, limits, heap-based
      expiry, maxmemory, the Stage 1 command set, config file, Docker image, release builds
- [ ] **M1 Fast single-thread core** Zero-copy parsing, no allocations per request, own hash table
- [ ] **M2 Thread-per-core** Shared-nothing shards, cross-core messaging, epoll and kqueue reactor
- [ ] **M3 io_uring** Own io_uring runtime on Linux
- [ ] **M4 Memory** Compact entries, slab allocator, real LRU/LFU eviction; gate: beat Dragonfly
      on every single-key benchmark

**Stage 2**: lists, hashes, sets, sorted sets, `MULTI`/`EXEC`, pub/sub, persistence, RESP3.
Replication and cluster mode come after v1.0.
