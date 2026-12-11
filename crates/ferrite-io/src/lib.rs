//! Event loop backends for ferrite.
//!
//! This crate will hold the `Reactor` port and its adapters: an io_uring
//! backend for Linux production, plus epoll and kqueue backends for older
//! kernels and macOS development (see section 4.1 of the architecture doc).
//!
//! It is empty for now: the server still runs on tokio. The reactor lands
//! here once it can be benchmarked against the tokio server.
//!
//! This is one of the few crates allowed to use `unsafe` (ring buffers and
//! `mmap`). Every `unsafe` block must carry a `// SAFETY:` comment, which the
//! workspace lints enforce.
