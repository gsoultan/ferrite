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
| `io` | `auto` | `uring` (io_uring, Linux 5.11+), `poll` (epoll or kqueue); `auto` uses io_uring where the kernel allows it (Docker's default seccomp profile does not) |
| `io-spin` | `50` | microseconds an idle core looks for new work before it sleeps; `0` uses the least CPU, higher answers back-to-back requests sooner |
| `requirepass` | none | clients must `AUTH` first |
| `protected-mode` | `yes` | with no password, only local clients may connect |
| `maxclients` | `10000` | |
| `maxmemory` | `0` (no limit) | units: `kb`, `mb`, `gb` |
| `maxmemory-policy` | `noeviction` | all of Redis' policies: `allkeys-lru`, `allkeys-lfu`, `allkeys-random`, `volatile-lru`, `volatile-lfu`, `volatile-random`, `volatile-ttl` |
| `dir` | `.` | folder for the snapshot and the append-only file |
| `dbfilename` | `dump.ferrite` | snapshot, loaded at start when there is no append-only file |
| `save` | off | `save 300 100`: snapshot after 300 s if 100 writes happened; each line adds a rule |
| `appendonly` | `no` | log every write and replay the log at start |
| `appendfilename` | `appendonly.aof` | |
| `appendfsync` | `everysec` | `always` (before each reply), `everysec`, `no` |
| `auto-aof-rewrite-percentage` | `100` | rewrite the log once it doubles... |
| `auto-aof-rewrite-min-size` | `64mb` | ...and is at least this large |

`requirepass`, `maxclients`, `maxmemory`, `maxmemory-policy` and `protected-mode` can be changed
at runtime with `CONFIG SET`.

## Saving to disk

Nothing is written to disk unless you ask: with the defaults ferrite is a pure cache.

- **Snapshots.** `SAVE` writes one consistent moment (clients wait meanwhile); `BGSAVE` and the
  `save` rules write in the background, one shard at a time. Snapshots go to a temporary file that
  is renamed over the old one, end with a CRC-32 that is checked before loading, and are compact
  (values are stored as they are in memory, collections item by item). With `save` rules set, a
  last snapshot is taken on shutdown.
- **Append-only log.** With `appendonly yes`, every write that succeeded is logged as the command
  it was, so a restart replays it. Relative expiry times are logged as absolute ones and `SPOP` as
  the members it removed, so replaying gives the same data. `BGREWRITEAOF`, and automatic rewrites,
  start the log over from a snapshot. A command cut short by a crash at the end of the log is
  dropped with a warning; damage anywhere else stops the start, so nothing is silently lost.

## Supported commands

| Group      | Commands |
|------------|----------|
| Strings    | `GET`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX`, `MGET`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `GETRANGE`, `SUBSTR`, `SETRANGE` |
| Counters   | `INCR`, `DECR`, `INCRBY`, `DECRBY`, `INCRBYFLOAT` |
| Hashes     | `HSET`, `HMSET`, `HSETNX`, `HGET`, `HMGET`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HEXISTS`, `HSTRLEN`, `HDEL`, `HINCRBY`, `HINCRBYFLOAT`, `HRANDFIELD`, `HSCAN` |
| Lists      | `LPUSH`, `RPUSH`, `LPUSHX`, `RPUSHX`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX`, `LSET`, `LREM`, `LTRIM`, `LINSERT`, `LPOS`, `LMOVE`, `RPOPLPUSH`, `LMPOP`, and blocking `BLPOP`, `BRPOP`, `BLMOVE`, `BRPOPLPUSH`, `BLMPOP` |
| Sets       | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`, `SMOVE`, `SINTER`, `SUNION`, `SDIFF` and their `STORE` forms, `SINTERCARD`, `SSCAN` |
| Sorted sets | `ZADD` (`NX`, `XX`, `GT`, `LT`, `CH`, `INCR`), `ZINCRBY`, `ZSCORE`, `ZMSCORE`, `ZCARD`, `ZREM`, `ZRANK`, `ZREVRANK`, `ZCOUNT`, `ZLEXCOUNT`, `ZRANGE` (`BYSCORE`, `BYLEX`, `REV`, `LIMIT`), `ZREVRANGE`, `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX`, `ZREVRANGEBYLEX`, `ZRANGESTORE`, `ZREMRANGEBYRANK/SCORE/LEX`, `ZPOPMIN`, `ZPOPMAX`, `ZMPOP`, `ZRANDMEMBER`, `ZSCAN`, `ZUNION`, `ZINTER`, `ZDIFF` and their `STORE` forms, `ZINTERCARD`, and blocking `BZPOPMIN`, `BZPOPMAX`, `BZMPOP` |
| Keys       | `DEL`, `UNLINK`, `EXISTS`, `TOUCH`, `TYPE`, `RENAME`, `RENAMENX`, `KEYS`, `SCAN` (with `TYPE`), `RANDOMKEY`, `DBSIZE`, `FLUSHDB`, `FLUSHALL` |
| TTLs       | `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT` (with `NX`/`XX`/`GT`/`LT`), `PERSIST`, `TTL`, `PTTL`, `EXPIRETIME`, `PEXPIRETIME` |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/sub    | `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH`, `PUBSUB CHANNELS/NUMSUB/NUMPAT` |
| Persistence | `SAVE`, `BGSAVE`, `LASTSAVE`, `BGREWRITEAOF` |
| Connection | `PING`, `ECHO`, `QUIT`, `AUTH`, `HELLO` (RESP2 and RESP3), `SELECT 0`, `CLIENT ID/SETNAME/GETNAME/SETINFO/INFO` |
| Server     | `INFO`, `CONFIG GET/SET/RESETSTAT`, `COMMAND`, `TIME` |

Multi-key writes (`MSET`, `MSETNX`, `DEL`, `RENAME`, the `STORE` commands) are atomic, and `EXEC`
runs its commands with no other client's command in between. After `HELLO 3` replies use RESP3
types (maps, sets, doubles, nulls, pushes for pub/sub). Scripts of about 240 commands give the
same replies from ferrite and Redis 7.0, in RESP2 and RESP3, apart from Redis 7.2+ additions and
the shorter float formatting that Redis 7.2+ also uses.

Not yet supported: Lua scripting, streams, multiple databases, replication and cluster mode.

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
│   ├── src/main.rs        startup: the cores, the acceptor, the expiry sweeper, shutdown signals
│   ├── src/core.rs        a core: one task per connection and a mail task, on kinetio
│   ├── src/wake.rs        waking a core's mail task from other threads
│   ├── src/conn.rs        one connection: parse, run and reply, zero-copy from the receive buffer
│   ├── src/config.rs      config file, flags and runtime settings
│   ├── src/server.rs      shared server state and per-connection session
│   ├── src/gate.rs        the gate that runs EXEC with no other command in between
│   ├── src/pubsub.rs      channels, patterns and per-connection mailboxes across cores
│   ├── src/blocking.rs    clients waiting in BLPOP and friends, and their timer
│   ├── src/persist.rs     snapshots, the append-only log, loading at start
│   ├── src/cmd/           command table and handlers, one file per group
│   └── tests/e2e.rs       end-to-end tests against the real binary over TCP
├── ferrite-proto/         RESP parser, and RESP2/RESP3 encoder (array and inline commands, binary-safe)
├── ferrite-store/         the keyspace: 1024 shards, each an own Swiss-table over a size-class arena,
│                          per-shard expiry heaps, memory accounting, LRU/LFU eviction, the
│                          collection types, WATCH versions, the snapshot format
bench/compare.sh           quick redis-benchmark comparison against other servers
docs/adr/                  architecture decision records
```

Dependencies only point downward: the server uses proto and store; the store never sees sockets.
See `docs/adr/0001-workspace-layout.md` for the rules. Socket I/O and signals come from
[kinetio](https://github.com/gsoultan/kinetio), a thread-per-core runtime with no dependencies of
its own (see `docs/adr/0002-kinetio.md`).

- **Thread per core.** Each core is one kinetio thread with its own io_uring ring (epoll or kqueue
  where io_uring is missing) and owns its connections for their whole life. One system call per
  turn of a core's loop submits every connection's replies and receives and waits for the next
  completions. Receives are multishot into a per-core pool of buffers, so a waiting connection
  holds no buffer.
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
- **Collections.** A hash, list, set or sorted set starts packed into one buffer (like Redis'
  listpack) and switches to a hash table, deque or tree past 128 items or 64-byte items. Large
  hashes and sets use an own open-addressing map that picks a random member in O(1). Range reads
  (`LRANGE`, `HGETALL`, `ZRANGE`...) write straight from the collection into the reply.
- **Transactions.** Every core runs commands under a shared hold on a gate (one atomic add on a
  cache line no other core writes). `EXEC` takes it alone. `WATCH` costs a write one branch while
  nothing is watched.
- **Pub/sub and blocking pops across cores.** A message is encoded once, appended to each
  subscriber's mailbox, and the subscriber's core is woken once however many messages arrive.
  A blocked `BLPOP` is woken the same way when another core writes its key.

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

Stage 2 data types, from the development container (one server core each, `redis-benchmark`
on two other cores, 50 clients, pipeline 16, 100k random keys; Redis 7.0):

| | ferrite | Redis 7.0 |
|---|---:|---:|
| SET | 1.54M/s | 0.82M/s |
| LPUSH | 2.07M/s | 1.43M/s |
| RPOP | 1.88M/s | 0.93M/s |
| SADD | 1.45 to 1.81M/s | 0.93 to 1.09M/s |
| HSET | 1.37M/s | 0.99M/s |
| ZADD | 0.66M/s | 0.40M/s |
| LRANGE_100 | 280k/s | 235k/s |
| MSET (10 keys) | 316k/s | 151k/s |
| SET with `appendonly yes` | 2.35M/s | 1.09M/s |

SPOP is level (about 2M/s, the client's ceiling) with lower latency. These numbers are from
another machine than the table above; compare within a table.

## Roadmap

The full plan is in the project's PRD, architecture and implementation plan documents.

**Stage 1: the fastest in-memory key-value store** (Redis string and key commands)

- [x] **M0 Foundation** Safe baseline: the review fixes, AUTH, protected mode, limits, heap-based
      expiry, maxmemory, the Stage 1 command set, config file, Docker image, release builds
- [x] **M1 Fast single-thread core** Zero-copy parsing, no allocations per request, own hash table
- [x] **M2 Thread-per-core** One epoll or kqueue event loop per core, connections stay on their
      core; the keyspace stays lock-sharded (cross-core messaging is not needed so far)
- [x] **M3 io_uring** io_uring on Linux: multishot receives into provided buffers, batched
      sends, epoll fallback (now through kinetio, see ADR 0002)
- [x] **M4 Memory** Compact entries, size-class arena, real LRU/LFU eviction; gate: beat Dragonfly
      on every single-key benchmark (met at 1 and 2 cores, see Performance)

**Stage 2: the Redis data types and durability**

- [x] Hashes, lists, sets and sorted sets, with the compact small forms
- [x] `MULTI`/`EXEC`/`WATCH`, atomic across cores
- [x] Pub/sub across cores
- [x] Snapshots and the append-only log, with crash-safe loading
- [x] RESP3
- [x] Blocking list and sorted-set pops

Next: streams, Lua scripting, then replication and cluster mode after v1.0.
