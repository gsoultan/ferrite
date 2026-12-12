//! One event loop per core.
//!
//! A core owns its connections outright: it reads, runs commands and writes
//! for them on its own thread, woken by its own epoll or kqueue instance.
//! New connections arrive through an inbox and a wake-up socket.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ferrite_io::{Events, Poller};
use ferrite_proto::Frame;

use crate::conn::{Conn, Status};
use crate::server::Server;

/// Token of the wake-up socket; connections use their slot index.
const WAKER: usize = usize::MAX;

type Inbox = Arc<Mutex<Vec<(TcpStream, SocketAddr)>>>;

/// The acceptor's view of a core.
pub struct Handle {
    inbox: Inbox,
    wake: UnixStream,
    load: Arc<AtomicUsize>,
}

/// Start core `id` on its own thread.
pub fn spawn(id: usize, srv: Arc<Server>) -> std::io::Result<Handle> {
    let (wake, wake_rx) = UnixStream::pair()?;
    wake.set_nonblocking(true)?;
    wake_rx.set_nonblocking(true)?;
    let inbox: Inbox = Arc::default();
    let load = Arc::new(AtomicUsize::new(0));
    let poller = Poller::new()?;
    poller.register_readable(wake_rx.as_raw_fd(), WAKER)?;
    let core = Core {
        poller,
        wake_rx,
        inbox: Arc::clone(&inbox),
        load: Arc::clone(&load),
        srv,
        conns: Vec::new(),
        free: Vec::new(),
    };
    std::thread::Builder::new()
        .name(format!("ferrite-core-{id}"))
        .spawn(move || core.run(id))?;
    Ok(Handle { inbox, wake, load })
}

/// Give `socket` to the core with the fewest open connections; `turn`
/// rotates the starting point so ties spread out.
pub fn dispatch(cores: &[Handle], turn: usize, socket: TcpStream, peer: SocketAddr) {
    let n = cores.len().max(1);
    let best = (0..n).map(|i| turn.wrapping_add(i) % n).min_by_key(|&i| {
        cores
            .get(i)
            .map_or(usize::MAX, |c| c.load.load(Ordering::Relaxed))
    });
    let Some(core) = best.and_then(|i| cores.get(i)) else {
        return;
    };
    core.load.fetch_add(1, Ordering::Relaxed);
    core.inbox
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((socket, peer));
    // One byte wakes the core. If its socket buffer is full, a wake-up is
    // already pending, which is just as good.
    let _ = (&core.wake).write(&[1]);
}

/// A wake-up that keeps a core busy this long is reported on stderr.
const SLOW_WAKE: Duration = Duration::from_millis(100);
const SLOW_WAKE_REPORT_GAP: Duration = Duration::from_secs(1);

struct Core {
    poller: Poller,
    wake_rx: UnixStream,
    inbox: Inbox,
    load: Arc<AtomicUsize>,
    srv: Arc<Server>,
    /// Connections by slot; the slot index is the poll token.
    conns: Vec<Option<Conn>>,
    free: Vec<usize>,
}

impl Core {
    fn run(mut self, id: usize) {
        let mut events = Events::with_capacity(1024);
        let mut ready: Vec<ferrite_io::Event> = Vec::with_capacity(1024);
        // Buffers shared by every connection on this core.
        let mut scratch = crate::conn::Scratch::new();
        let mut last_report: Option<Instant> = None;
        loop {
            if let Err(e) = self.poller.wait(&mut events, None) {
                eprintln!("core {id}: poll failed: {e}");
                std::thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            // One clock read per wake-up serves every command in the batch.
            ferrite_store::clock::tick();
            let woke = Instant::now();
            ready.clear();
            ready.extend(events.iter());
            for ev in &ready {
                if ev.token == WAKER {
                    self.take_new_connections();
                    continue;
                }
                let Some(Some(conn)) = self.conns.get_mut(ev.token) else {
                    continue;
                };
                if conn.on_ready(&self.srv, &mut scratch, ev.readable, ev.writable) == Status::Close
                {
                    self.close(ev.token);
                }
            }
            // All commands of this wake-up have run; now send the replies.
            for ev in &ready {
                if ev.token == WAKER {
                    continue;
                }
                let Some(Some(conn)) = self.conns.get_mut(ev.token) else {
                    continue;
                };
                if conn.finish_wake() == Status::Close {
                    self.close(ev.token);
                }
            }
            // Every client on this core waited while this wake-up ran. Say
            // so when that was long, at most once a second.
            let took = woke.elapsed();
            if took >= SLOW_WAKE && last_report.is_none_or(|t| t.elapsed() >= SLOW_WAKE_REPORT_GAP)
            {
                last_report = Some(Instant::now());
                eprintln!(
                    "core {id}: one wake-up took {} ms for {} events",
                    took.as_millis(),
                    ready.len()
                );
            }
        }
    }

    fn take_new_connections(&mut self) {
        // Drain the wake-up bytes first, then the inbox: a connection pushed
        // after this drain sends a new byte, so none is missed.
        let mut sink = [0u8; 64];
        loop {
            match (&self.wake_rx).read(&mut sink) {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        let new = std::mem::take(&mut *self.inbox.lock().unwrap_or_else(|e| e.into_inner()));
        for (socket, peer) in new {
            self.add(socket, peer);
        }
    }

    fn add(&mut self, mut socket: TcpStream, peer: SocketAddr) {
        let stats = &self.srv.stats;
        stats.total_connections.fetch_add(1, Ordering::Relaxed);
        if let Some(reason) = refuse_reason(&self.srv, peer) {
            stats.rejected_connections.fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::new();
            Frame::err(reason).encode(&mut out);
            // Best effort; the socket is still blocking here and the reply
            // is small.
            let _ = socket.write_all(&out);
            self.load.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        if socket.set_nonblocking(true).is_err() {
            self.load.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        let _ = socket.set_nodelay(true);
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None => {
                self.conns.push(None);
                self.conns.len() - 1
            }
        };
        if self.poller.register(socket.as_raw_fd(), slot).is_err() {
            self.free.push(slot);
            self.load.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        stats.connected_clients.fetch_add(1, Ordering::Relaxed);
        if let Some(entry) = self.conns.get_mut(slot) {
            *entry = Some(Conn::new(socket, self.srv.new_session(peer)));
        }
    }

    fn close(&mut self, slot: usize) {
        if let Some(entry) = self.conns.get_mut(slot)
            && let Some(conn) = entry.take()
        {
            let _ = self.poller.deregister(conn.fd());
            drop(conn);
            self.free.push(slot);
            self.load.fetch_sub(1, Ordering::Relaxed);
            self.srv
                .stats
                .connected_clients
                .fetch_sub(1, Ordering::Relaxed);
        }
    }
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
