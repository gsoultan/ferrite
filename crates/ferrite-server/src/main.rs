//! Ferrite: a fast in-memory key-value store that speaks the Redis protocol.

// No unsafe code, except the test-only counting allocator.
#![deny(unsafe_code)]

#[cfg(test)]
mod alloc_count;
mod blocking;
mod cmd;
mod config;
mod conn;
mod core;
mod gate;
mod persist;
mod pubsub;
mod server;
#[cfg(target_os = "linux")]
mod uring_core;

use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use ferrite_store::Db;

use crate::config::{Io, Settings, StartupConfig};
use crate::server::Server;

#[cfg(test)]
#[global_allocator]
static ALLOC: alloc_count::Counting = alloc_count::Counting;

/// Expired keys deleted per shard per sweep (every 100 ms).
const EXPIRE_BUDGET_PER_SHARD: usize = 1000;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cfg = match StartupConfig::from_args(&args) {
        Ok(cfg) => cfg,
        Err(msg) => {
            // --help and --version also land here; they are not failures.
            let is_info = msg.starts_with("ferrite ");
            if is_info {
                println!("{msg}");
                std::process::exit(0);
            }
            eprintln!("ferrite: {msg}");
            std::process::exit(2);
        }
    };
    if let Err(e) = serve(cfg) {
        eprintln!("ferrite: {e}");
        std::process::exit(1);
    }
}

/// Start one event loop per core, accept connections, and wait for a
/// shutdown signal.
///
/// Each core thread runs its own epoll or kqueue loop. The acceptor hands
/// each new connection to the core with the fewest open connections, and
/// the connection stays there for its whole life: no work stealing, no
/// task migration, and its buffers stay in that core's cache.
fn serve(cfg: StartupConfig) -> std::io::Result<()> {
    // Before any thread starts, so every thread inherits the mask and only
    // the main thread takes SIGINT and SIGTERM.
    ferrite_io::signals::block_shutdown_signals()?;
    // Commands read a shared timestamp that each core refreshes when it
    // wakes, instead of asking the system clock once per command.
    ferrite_store::clock::enable_coarse();
    let settings = Settings::new(&cfg.settings).map_err(std::io::Error::other)?;
    let listener = TcpListener::bind((cfg.bind.as_str(), cfg.port))?;
    let local = listener.local_addr()?;
    std::fs::create_dir_all(&cfg.persist.dir)?;
    let persist = persist::open(&cfg.persist)?;
    let srv = Server::shared(Db::new(), settings, local.port(), persist);
    // Loaded before any client is served.
    let loaded = persist::load(&srv)?;
    persist::spawn(Arc::clone(&srv))?;
    let threads = cfg.threads.max(1);
    let uring = use_uring(cfg.io)?;
    let mut cores = Vec::with_capacity(threads);
    for id in 0..threads {
        cores.push(core::spawn(id, Arc::clone(&srv), uring)?);
    }
    println!(
        "ferrite {} listening on {local} ({threads} threads, {})",
        env!("CARGO_PKG_VERSION"),
        if uring { "io_uring" } else { POLL_NAME },
    );
    println!("{loaded}");
    if !local.ip().is_loopback() && !srv.settings.has_password() && srv.settings.protected_mode() {
        println!(
            "warning: no password set; protected mode will refuse non-local clients. \
             Set --requirepass, or --protected-mode no on a trusted network."
        );
    }

    let blocking = Arc::clone(&srv.blocking);
    std::thread::Builder::new()
        .name("ferrite-block-timer".into())
        .spawn(move || blocking.run_timer())?;
    let db = srv.db.clone();
    std::thread::Builder::new()
        .name("ferrite-expire".into())
        .spawn(move || expiry_sweeper(&db))?;
    std::thread::Builder::new()
        .name("ferrite-accept".into())
        .spawn(move || accept_loop(&listener, &cores))?;

    ferrite_io::signals::wait_for_shutdown()?;
    println!("shutting down");
    persist::shutdown(&srv);
    Ok(())
}

#[cfg(target_os = "linux")]
const POLL_NAME: &str = "epoll";
#[cfg(not(target_os = "linux"))]
const POLL_NAME: &str = "kqueue";

/// Whether the cores use io_uring.
fn use_uring(io: Io) -> std::io::Result<bool> {
    #[cfg(target_os = "linux")]
    let available = ferrite_io::uring::supported();
    #[cfg(not(target_os = "linux"))]
    let available = false;
    match io {
        Io::Poll => Ok(false),
        Io::Auto => Ok(available),
        Io::Uring if available => Ok(true),
        Io::Uring => Err(std::io::Error::other(
            "io_uring is not available (it needs Linux 6.1, and Docker's default \
             seccomp profile blocks it); use --io auto or --io poll",
        )),
    }
}

/// Accept connections forever, handing each to the least busy core.
fn accept_loop(listener: &TcpListener, cores: &[core::Handle]) {
    let mut turn = 0usize;
    loop {
        match listener.accept() {
            Ok((socket, peer)) => {
                turn = turn.wrapping_add(1);
                core::dispatch(cores, turn, socket, peer);
            }
            Err(e) => {
                // Usually out of file descriptors. Keep serving existing
                // clients and retry shortly instead of exiting.
                eprintln!("accept failed: {e}");
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// Periodically drop keys whose TTL has passed, so memory is reclaimed
/// even for keys nobody reads again. Each sweep pops at most a fixed number
/// of keys per shard from the expiry heaps; it never scans all keys.
fn expiry_sweeper(db: &Db) {
    loop {
        std::thread::sleep(Duration::from_millis(100));
        ferrite_store::clock::tick();
        db.purge_expired(EXPIRE_BUDGET_PER_SHARD);
    }
}
