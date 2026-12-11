//! Ferrite: a fast in-memory key-value store that speaks the Redis protocol.

// No unsafe code, except the test-only counting allocator.
#![deny(unsafe_code)]

#[cfg(test)]
mod alloc_count;
mod cmd;
mod config;
mod server;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use ferrite_proto::{Frame, MAX_BULK_LEN, ParseError, Parser, reply};
use ferrite_store::Db;

use crate::config::{Settings, StartupConfig};
use crate::server::Server;

#[cfg(test)]
#[global_allocator]
static ALLOC: alloc_count::Counting = alloc_count::Counting;

/// Flush replies to the socket once this many bytes are queued, so a client
/// that pipelines many large reads cannot make us buffer without limit.
const OUTPUT_FLUSH_BYTES: usize = 64 * 1024;

/// Largest half-received command we keep buffering (Redis' default
/// client-query-buffer-limit is 1 GB; one max-size bulk plus headroom).
const MAX_QUERY_BUFFER: usize = MAX_BULK_LEN + 64 * 1024 * 1024;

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
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.threads)
        .enable_all()
        .build();
    let result = match runtime {
        Ok(rt) => rt.block_on(run(cfg)),
        Err(e) => Err(e),
    };
    if let Err(e) = result {
        eprintln!("ferrite: {e}");
        std::process::exit(1);
    }
}

async fn run(cfg: StartupConfig) -> std::io::Result<()> {
    let settings = Settings::new(&cfg.settings).map_err(std::io::Error::other)?;
    let listener = TcpListener::bind((cfg.bind.as_str(), cfg.port)).await?;
    let local = listener.local_addr()?;
    let srv = Arc::new(Server::new(Db::new(), settings, local.port()));
    println!(
        "ferrite {} listening on {local} ({} threads)",
        env!("CARGO_PKG_VERSION"),
        cfg.threads
    );
    if !local.ip().is_loopback() && !srv.settings.has_password() && srv.settings.protected_mode() {
        println!(
            "warning: no password set; protected mode will refuse non-local clients. \
             Set --requirepass, or --protected-mode no on a trusted network."
        );
    }

    spawn_expiry_sweeper(srv.db.clone());

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((socket, peer)) => accept_client(&srv, socket, peer),
                Err(e) => {
                    // Usually out of file descriptors. Keep serving existing
                    // clients and retry shortly instead of exiting.
                    eprintln!("accept failed: {e}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            () = &mut shutdown => {
                println!("shutting down");
                return Ok(());
            }
        }
    }
}

/// Resolves on Ctrl-C, or SIGTERM on Unix (what `docker stop` sends).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn accept_client(srv: &Arc<Server>, socket: TcpStream, peer: SocketAddr) {
    let stats = &srv.stats;
    stats.total_connections.fetch_add(1, Ordering::Relaxed);
    let srv = Arc::clone(srv);
    tokio::spawn(async move {
        let mut socket = socket;
        if let Some(reason) = refuse_reason(&srv, peer) {
            srv.stats
                .rejected_connections
                .fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::new();
            Frame::err(reason).encode(&mut out);
            let _ = socket.write_all(&out).await;
            return;
        }
        srv.stats.connected_clients.fetch_add(1, Ordering::Relaxed);
        let result = handle_client(&mut socket, peer, &srv).await;
        srv.stats.connected_clients.fetch_sub(1, Ordering::Relaxed);
        if let Err(e) = result {
            // Resets and broken pipes are normal client behavior.
            use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
            if !matches!(e.kind(), ConnectionReset | BrokenPipe | ConnectionAborted) {
                eprintln!("client {peer}: {e}");
            }
        }
    });
}

/// Why a new connection must be turned away, if it must.
fn refuse_reason(srv: &Server, peer: SocketAddr) -> Option<&'static str> {
    if srv.stats.connected_clients.load(Ordering::Relaxed) >= srv.settings.maxclients() {
        return Some("ERR max number of clients reached");
    }
    if srv.settings.protected_mode() && !srv.settings.has_password() && !peer.ip().is_loopback() {
        return Some(
            "DENIED ferrite is running in protected mode because no password is set. \
             Connect from the same machine, set a password with --requirepass, \
             or disable protected mode with --protected-mode no on a trusted network.",
        );
    }
    None
}

/// Periodically drop keys whose TTL has passed, so memory is reclaimed
/// even for keys nobody reads again. Each sweep pops at most a fixed number
/// of keys per shard from the expiry heaps; it never scans all keys.
fn spawn_expiry_sweeper(db: Db) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        loop {
            tick.tick().await;
            db.purge_expired(EXPIRE_BUDGET_PER_SHARD);
        }
    });
}

/// Lines a browser sends when a web page POSTs to this port. Redis closes
/// such connections to stop cross-protocol attacks; so do we.
fn looks_like_http(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|a| a.eq_ignore_ascii_case(b"POST") || a.eq_ignore_ascii_case(b"Host:"))
}

/// What the connection loop does after one command ran.
enum Step {
    Continue,
    Quit,
    Drop,
}

/// Serve one client connection until it disconnects.
///
/// Reads straight into the connection buffer, executes every complete
/// command found in it (which handles pipelining), and writes the replies
/// in as few writes as possible.
async fn handle_client(
    socket: &mut TcpStream,
    peer: SocketAddr,
    srv: &Server,
) -> std::io::Result<()> {
    socket.set_nodelay(true)?;
    let mut sess = srv.new_session(peer);
    let mut parser = Parser::new();
    let mut buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(16 * 1024);

    loop {
        if buf.capacity() - buf.len() < 4096 {
            buf.reserve(16 * 1024);
        }
        let n = socket.read_buf(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }

        let mut consumed = 0;
        let mut quit = false;
        let mut commands = 0u64;
        loop {
            let pending = buf.get(consumed..).unwrap_or_default();
            match parser.parse_next(pending) {
                Ok(used) => {
                    consumed += used;
                    if parser.ranges().is_empty() {
                        continue;
                    }
                    commands += 1;
                    // Arguments are slices of the read buffer: no copies.
                    let step = cmd::with_args(pending, parser.ranges(), |args| {
                        if looks_like_http(args) {
                            return Step::Drop;
                        }
                        if args
                            .first()
                            .is_some_and(|a| a.eq_ignore_ascii_case(b"QUIT"))
                        {
                            reply::ok(&mut out);
                            return Step::Quit;
                        }
                        let mut cx = cmd::Ctx {
                            srv,
                            sess: &mut sess,
                        };
                        cmd::execute(&mut cx, args, &mut out);
                        Step::Continue
                    });
                    match step {
                        Step::Continue => {}
                        Step::Quit => {
                            quit = true;
                            break;
                        }
                        Step::Drop => return Ok(()),
                    }
                    if out.len() >= OUTPUT_FLUSH_BYTES {
                        socket.write_all(&out).await?;
                        out.clear();
                    }
                }
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(msg)) => {
                    // Like Redis: report the protocol error and close the connection.
                    Frame::err(format!("ERR Protocol error: {msg}")).encode(&mut out);
                    quit = true;
                    break;
                }
            }
        }
        buf.drain(..consumed);
        srv.stats
            .total_commands
            .fetch_add(commands, Ordering::Relaxed);

        if buf.len() > MAX_QUERY_BUFFER {
            Frame::err("ERR Protocol error: query buffer limit exceeded").encode(&mut out);
            quit = true;
        }
        if !out.is_empty() {
            socket.write_all(&out).await?;
            out.clear();
        }
        // Give back memory after a burst of large requests or replies.
        if buf.is_empty() && buf.capacity() > 1024 * 1024 {
            buf = Vec::with_capacity(16 * 1024);
        }
        if out.capacity() > 1024 * 1024 {
            out = Vec::with_capacity(16 * 1024);
        }
        if quit {
            return Ok(());
        }
    }
}
