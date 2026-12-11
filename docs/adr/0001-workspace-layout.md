# ADR 0001: Cargo workspace with one crate per layer

Status: accepted, 2026-12-11

## Context

Ferrite started as a single crate. The plan (see the PRD and architecture docs) adds an own
event loop, a hash table, an allocator and cross-core messaging, several of which need `unsafe`.
Keeping all of that in one crate makes it hard to test parts alone, to benchmark them alone, and
to keep `unsafe` contained.

## Decision

- A Cargo workspace under `crates/`, one crate per layer.
- Dependencies point downward only: `server -> cmd -> store -> alloc`, and `server -> io, proto, mesh`.
  The store never sees sockets; commands never see I/O.
- Start with four crates: `ferrite-proto` (RESP), `ferrite-store` (keyspace), `ferrite-io`
  (event loop backends, empty for now) and `ferrite-server` (binary, config, command dispatch).
  Split `ferrite-cmd`, `ferrite-mesh` and `ferrite-alloc` out when they grow.
- `#![forbid(unsafe_code)]` in every crate except `ferrite-io`, `ferrite-store`, and later
  `ferrite-mesh` and `ferrite-alloc`. Every `unsafe` block needs a `// SAFETY:` comment
  (enforced by the workspace clippy lint `undocumented_unsafe_blocks`).
- Runtime dependencies: `std` and `libc`/`rustix` only. tokio stays in the server until the
  own reactor in `ferrite-io` beats it on the benchmark harness.

## Consequences

- Each layer can get its own micro-benchmarks and fuzz targets.
- Crossing a crate boundary needs a small, deliberate public API.
- Slightly more boilerplate in `Cargo.toml` files, kept low with workspace inheritance.
