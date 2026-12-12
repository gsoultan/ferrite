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
use std::sync::atomic::{AtomicUsize, Ordering};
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
    if let Err(e) = serve(cfg) {
        eprintln!("ferrite: {e}");
        std::process::exit(1);
    }
}

/// Start one event loop per core, then accept connections and hand each
/// one to the least busy core.
///
/// Each core thread runs its own single-threaded runtime. A connection
/// stays on the core it was given for its whole life: no work stealing,
/// no task migration, and its buffers stay in that core's cache. One
/// acceptor balances by open connections, which the kernel's accept race
/// does not (it left one core with 60% of the work in tests).
fn serve(cfg: StartupConfig) -> std::io::Result<()> {
    let settings = Settings::new(&cfg.settings).map_err(std::io::Error::other)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let listener = TcpListener::bind((cfg.bind.as_str(), cfg.port)).await?;
        let local = listener.local_addr()?;
        let srv = Arc::new(Server::new(Db::new(), settings, local.port()));
        let threads = cfg.threads.max(1);
        let mut cores = Vec::with_capacity(threads);
        for id in 0..threads {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let load = Arc::new(AtomicUsize::new(0));
            let srv = Arc::clone(&srv);
            let core_load = Arc::clone(&load);
            std::thread::Builder::new()
                .name(format!("ferrite-core-{id}"))
                .spawn(move || core_loop(id, rx, srv, core_load))?;
            cores.push(Core { tx, load });
        }
        println!(
            "ferrite {} listening on {local} ({threads} threads)",
            env!("CARGO_PKG_VERSION"),
        );
        if !local.ip().is_loopback()
            && !srv.settings.has_password()
            && srv.settings.protected_mode()
        {
            println!(
                "warning: no password set; protected mode will refuse non-local clients. \
                 Set --requirepass, or --protected-mode no on a trusted network."
            );
        }

        spawn_expiry_sweeper(srv.db.clone());
        let shutdown = shutdown_signal();
        tokio::pin!(shutdown);
        let mut next = 0usize;
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((socket, peer)) => {
                        next = next.wrapping_add(1);
                        dispatch(&cores, next, socket, peer);
                    }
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
    })
}

/// A core's inbox for new connections, and how many it is serving.
struct Core {
    tx: tokio::sync::mpsc::UnboundedSender<(std::net::TcpStream, SocketAddr)>,
    load: Arc<AtomicUsize>,
}

/// Give `socket` to the core with the fewest open connections; `turn`
/// rotates the starting point so ties spread out.
fn dispatch(cores: &[Core], turn: usize, socket: TcpStream, peer: SocketAddr) {
    let n = cores.len().max(1);
    let best = (0..n).map(|i| (turn.wrapping_add(i)) % n).min_by_key(|&i| {
        cores
            .get(i)
            .map_or(usize::MAX, |c| c.load.load(Ordering::Relaxed))
    });
    let (Some(core), Ok(std_socket)) = (best.and_then(|i| cores.get(i)), socket.into_std()) else {
        return;
    };
    core.load.fetch_add(1, Ordering::Relaxed);
    if core.tx.send((std_socket, peer)).is_err() {
        core.load.fetch_sub(1, Ordering::Relaxed);
    }
}

/// One core's event loop: serve the connections it is handed, all on
/// this thread. Returns if the runtime cannot be built or the acceptor
/// goes away.
fn core_loop(
    id: usize,
    mut inbox: tokio::sync::mpsc::UnboundedReceiver<(std::net::TcpStream, SocketAddr)>,
    srv: Arc<Server>,
    load: Arc<AtomicUsize>,
) {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("core {id}: cannot start: {e}");
            return;
        }
    };
    rt.block_on(async move {
        while let Some((socket, peer)) = inbox.recv().await {
            match TcpStream::from_std(socket) {
                Ok(socket) => accept_client(&srv, socket, peer, Arc::clone(&load)),
                Err(e) => {
                    load.fetch_sub(1, Ordering::Relaxed);
                    eprintln!("core {id}: {e}");
                }
            }
        }
    });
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

fn accept_client(srv: &Arc<Server>, socket: TcpStream, peer: SocketAddr, load: Arc<AtomicUsize>) {
    let stats = &srv.stats;
    stats.total_connections.fetch_add(1, Ordering::Relaxed);
    let srv = Arc::clone(srv);
    tokio::spawn(async move {
        // Tell the acceptor this core has one fewer client, however the
        // task ends.
        struct Leave(Arc<AtomicUsize>);
        impl Drop for Leave {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        let _leave = Leave(load);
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
