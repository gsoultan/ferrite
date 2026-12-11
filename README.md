# Ferrite

A fast in-memory key-value store written in pure Rust that speaks the Redis protocol (RESP),
so `redis-cli`, `redis-benchmark` and existing Redis client libraries work with it out of the box.

The name comes from ferrite core memory, the magnetic RAM of early computers.

## Quick start

```sh
cargo run --release                     # listens on 127.0.0.1:6380
cargo run --release -- --bind 0.0.0.0:6380

redis-cli -p 6380 SET greeting hello EX 60
redis-cli -p 6380 GET greeting
```

## Supported commands

| Group      | Commands |
|------------|----------|
| Connection | `PING`, `ECHO`, `QUIT` |
| Strings    | `GET`, `SET key value [NX\|XX] [EX s\|PX ms]` |
| Counters   | `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Keys       | `DEL`, `UNLINK`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL` |
| Server     | `DBSIZE`, `FLUSHDB`, `FLUSHALL` |

## How it works

```
Cargo.toml                 workspace: shared lints and release profile
crates/
├── ferrite-server/        the `ferrite` binary
│   ├── src/main.rs        TCP server (tokio): one task per client, pipelined reads and batched writes
│   ├── src/cmd.rs         command dispatch and argument validation
│   └── tests/e2e.rs       end-to-end tests against the real binary over TCP
├── ferrite-proto/         RESP2 parser and encoder (array and inline commands, binary-safe)
├── ferrite-store/         the keyspace: 64 mutex-protected shards, TTLs with lazy + background expiry
└── ferrite-io/            future home of the own event loop (io_uring, epoll, kqueue); empty for now
bench/compare.sh           quick redis-benchmark comparison against other servers
docs/adr/                  architecture decision records
```

Dependencies only point downward: the server uses proto and store; the store never sees sockets.
See `docs/adr/0001-workspace-layout.md` for the rules.

- **Sharded keyspace.** Keys hash into 64 shards, each with its own lock, so clients working on
  different keys rarely block each other.
- **Expiry.** Expired keys are removed when accessed, and a sweeper task purges the rest every 100 ms.
- **Pipelining.** Every complete command in a read is executed, and all replies go out in one write.
- **Protection.** Argument counts and bulk lengths are capped so a client cannot force huge allocations.

## Development

```sh
cargo test --workspace             # unit + end-to-end tests
cargo clippy --workspace --all-targets -- -D warnings
bench/compare.sh 6380 6379         # ferrite vs a local redis-server
redis-benchmark -p 6380 -t set,get -n 100000 -q
```

## Roadmap

- [x] **v0.1** RESP server, strings, counters, TTLs, pipelining
- [ ] **v0.2** More data types: lists, hashes, sets (`LPUSH`, `HSET`, `SADD`, ...)
- [ ] **v0.3** Key scanning and config: `KEYS`, `SCAN`, `TYPE`, `INFO`, `CONFIG GET`, max memory and eviction (LRU/LFU)
- [ ] **v0.4** Persistence: snapshots (RDB-style) and an append-only file
- [ ] **v0.5** Pub/Sub and transactions (`MULTI`/`EXEC`)
- [ ] **v0.6** Memory efficiency: compact value encodings, a custom allocator, per-key overhead benchmarks
- [ ] **Later** Replication, clustering, RESP3
