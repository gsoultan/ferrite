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
mod wake;

use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use ferrite_store::Db;

use kinetio::signal::{Signal, Signals};

use crate::config::{Settings, StartupConfig};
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

/// The signals that stop the server.
const SHUTDOWN: [Signal; 2] = [Signal::Interrupt, Signal::Terminate];

/// Start one kinetio core per thread, accept connections, and wait for a
/// shutdown signal.
///
/// Each core runs on its own thread with its own io_uring ring (or epoll
/// or kqueue instance). The acceptor hands each new connection to the core
/// with the fewest open connections, and the connection stays there for
/// its whole life: no work stealing, no task migration, and its buffers
/// stay in that core's cache.
fn serve(cfg: StartupConfig) -> std::io::Result<()> {
    // Before any thread starts, so every thread inherits the mask and only
    // the main thread takes SIGINT and SIGTERM.
    kinetio::signal::block(&SHUTDOWN)?;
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
    let (cores, driver) = core::start(threads, &srv, cfg.io, Duration::from_micros(cfg.io_spin_us))
        .map_err(|e| {
            if matches!(cfg.io, crate::config::Io::Uring) {
                std::io::Error::other(format!(
                    "io_uring is not available ({e}); it needs Linux 5.11, and Docker's \
                 default seccomp profile blocks it. Use --io auto or --io poll"
                ))
            } else {
                e
            }
        })?;
    println!(
        "ferrite {} listening on {local} ({threads} threads, {driver})",
        env!("CARGO_PKG_VERSION"),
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

    wait_for_shutdown()?;
    println!("shutting down");
    persist::shutdown(&srv);
    Ok(())
}

/// Wait for SIGINT or SIGTERM, on a small runtime of the main thread's
/// own.
fn wait_for_shutdown() -> std::io::Result<()> {
    let rt = kinetio::Builder::new().build()?;
    rt.try_block_on(async {
        let mut signals = Signals::new(&SHUTDOWN)?;
        signals.recv().await.map(|_| ())
    })?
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
