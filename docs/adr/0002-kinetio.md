# ADR 0002: kinetio instead of an own reactor

Status: accepted, 2026-12-16

## Context

`ferrite-io` was Ferrite's own reactor: an edge-triggered epoll/kqueue poller, an io_uring ring
with provided buffers and multishot receives, and `sigwait`-based signal handling. It needed
`libc`, about 1,500 lines of `unsafe`-heavy code, and two event loops in the server
(`core.rs` for epoll and kqueue, `uring_core.rs` for io_uring) that had to be kept in step.

[kinetio](https://github.com/gsoultan/kinetio) is a thread-per-core runtime with the same design:
one thread per core with its own io_uring ring (epoll or kqueue fallback), multishot
receives into a per-core buffer pool, and no dependencies at all (raw system calls on Linux).
It also turns kernel I/O errors into errors instead of panics, and delivers signals as a stream.

## Decision

- Remove `ferrite-io` and the `libc` dependency. The server depends on kinetio only.
- Each core is a kinetio core. A connection is a task on its core: it receives into the pool,
  runs commands with `Conn::feed`, and sends replies with `write_all`, receiving meanwhile up to
  a limit so TCP pushes back on clients that do not read.
- The acceptor thread still picks the least loaded core. It, and other cores (pub/sub, blocked
  clients), reach a core through a queue and a cross-thread waker (`wake.rs`) instead of a
  socket pair.
- `--io auto|uring|poll` picks the kinetio driver. `--io-spin` sets how long an idle core looks
  for work before it sleeps (kinetio's spin, default 50 µs).
- SIGINT and SIGTERM are blocked before any thread starts and read with `kinetio::signal` on the
  main thread.

## Consequences

- One event loop for every platform, and no `unsafe` left in the server's I/O path.
- At pipeline depth 1 the default spin answers back-to-back requests about a third faster than
  the old loops, for more CPU per request; `--io-spin 0` matches the old CPU cost. Pipelined
  load was client-bound before and after (see the pull request for the numbers).
- io_uring needs Linux 5.11 instead of 6.1 (kinetio falls back to single-shot receives where
  multishot is missing).
- Ferrite follows kinetio's releases. Until kinetio 0.2.0 is on crates.io, the workspace takes it
  from its Git branch; switch to `kinetio = "0.2"` once published.
