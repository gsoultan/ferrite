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
use crate::pubsub::{CoreMail, Home};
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

/// Start core `id` on its own thread. With `uring`, the core uses
/// io_uring, and falls back to epoll if its ring cannot be set up.
pub fn spawn(id: usize, srv: Arc<Server>, uring: bool) -> std::io::Result<Handle> {
    let (wake, wake_rx) = UnixStream::pair()?;
    wake.set_nonblocking(true)?;
    wake_rx.set_nonblocking(true)?;
    let inbox: Inbox = Arc::default();
    let load = Arc::new(AtomicUsize::new(0));
    let mail = Arc::new(CoreMail::new(Some(wake.try_clone()?)));
    let core = Core {
        wake_rx,
        inbox: Arc::clone(&inbox),
        load: Arc::clone(&load),
        srv,
        mail,
    };
    // The backend is set up on the core's own thread (io_uring wants the
    // thread that submits to be the one that made the ring); report back
    // whether that worked.
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name(format!("ferrite-core-{id}"))
        .spawn(move || core.run(id, uring, &ready_tx))?;
    ready_rx
        .recv()
        .map_err(|_| std::io::Error::other("core thread failed to start"))??;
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

/// What every backend of a core shares.
pub struct Core {
    wake_rx: UnixStream,
    inbox: Inbox,
    load: Arc<AtomicUsize>,
    srv: Arc<Server>,
    /// Pub/sub messages waiting for this core's connections.
    mail: Arc<CoreMail>,
}

type Ready = std::sync::mpsc::SyncSender<std::io::Result<()>>;

impl Core {
    fn run(self, id: usize, uring: bool, ready: &Ready) {
        #[cfg(target_os = "linux")]
        if uring {
            match ferrite_io::uring::Ring::new(ferrite_io::uring::Config::default()) {
                Ok(ring) => {
                    let _ = ready.send(Ok(()));
                    return crate::uring_core::run(self, id, ring);
                }
                Err(e) => eprintln!("core {id}: io_uring unavailable ({e}); using epoll"),
            }
        }
        let _ = uring;
        let poller = match Poller::new().and_then(|p| {
            p.register_readable(self.wake_rx.as_raw_fd(), WAKER)
                .map(|()| p)
        }) {
            Ok(p) => p,
            Err(e) => {
                let _ = ready.send(Err(e));
                return;
            }
        };
        let _ = ready.send(Ok(()));
        PollCore {
            core: self,
            poller,
            conns: Vec::new(),
            free: Vec::new(),
        }
        .run(id);
    }

    /// Drain the wake-up socket and take the connections waiting in the
    /// inbox. A connection pushed after the drain sends a new byte, so none
    /// is missed.
    pub fn take_inbox(&self) -> Vec<(TcpStream, SocketAddr)> {
        let mut sink = [0u8; 64];
        loop {
            match (&self.wake_rx).read(&mut sink) {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        std::mem::take(&mut *self.inbox.lock().unwrap_or_else(|e| e.into_inner()))
    }

    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn wake_fd(&self) -> std::os::fd::RawFd {
        self.wake_rx.as_raw_fd()
    }

    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn srv(&self) -> &Server {
        &self.srv
    }

    /// Admit a new connection, or turn it away (and say why). `uring`
    /// connections stay blocking: io_uring waits for them itself.
    pub fn admit(&self, mut socket: TcpStream, peer: SocketAddr, uring: bool) -> Option<Conn> {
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
            return None;
        }
        if !uring && socket.set_nonblocking(true).is_err() {
            self.load.fetch_sub(1, Ordering::Relaxed);
            return None;
        }
        let _ = socket.set_nodelay(true);
        stats.connected_clients.fetch_add(1, Ordering::Relaxed);
        Some(Conn::new(socket, self.srv.new_session(peer), uring))
    }

    /// Where a connection in `slot` of this core receives pub/sub mail.
    pub fn home(&self, slot: usize) -> Home {
        Home {
            mail: Arc::clone(&self.mail),
            slot,
        }
    }

    /// Subscribers on this core with messages waiting.
    pub fn take_mail(&self) -> Vec<Arc<crate::pubsub::Mailbox>> {
        self.mail.take()
    }

    /// Blocked connections on this core to run again: (slot, client id).
    pub fn take_ready(&self) -> Vec<(usize, u64)> {
        self.mail.take_ready()
    }

    /// Account for a connection that was admitted and is now gone.
    pub fn closed(&self) {
        self.load.fetch_sub(1, Ordering::Relaxed);
        self.srv
            .stats
            .connected_clients
            .fetch_sub(1, Ordering::Relaxed);
    }

    /// A connection was admitted but could not be set up.
    pub fn not_set_up(&self) {
        self.closed();
    }
}

/// Report a wake-up that kept a core busy long, at most once a second.
pub struct SlowWakes {
    last: Option<Instant>,
}

impl SlowWakes {
    pub fn new() -> Self {
        SlowWakes { last: None }
    }

    pub fn check(&mut self, id: usize, woke: Instant, events: usize) {
        let took = woke.elapsed();
        if took >= SLOW_WAKE
            && self
                .last
                .is_none_or(|t| t.elapsed() >= SLOW_WAKE_REPORT_GAP)
        {
            self.last = Some(Instant::now());
            eprintln!(
                "core {id}: one wake-up took {} ms for {events} events",
                took.as_millis(),
            );
        }
    }
}

/// A core driven by epoll or kqueue readiness.
struct PollCore {
    core: Core,
    poller: Poller,
    /// Connections by slot; the slot index is the poll token.
    conns: Vec<Option<Conn>>,
    free: Vec<usize>,
}

impl PollCore {
    fn run(mut self, id: usize) {
        let mut events = Events::with_capacity(1024);
        let mut ready: Vec<ferrite_io::Event> = Vec::with_capacity(1024);
        // Buffers shared by every connection on this core.
        let mut scratch = crate::conn::Scratch::new(true);
        let mut slow = SlowWakes::new();
        let mut mailed: Vec<usize> = Vec::new();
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
                    for (socket, peer) in self.core.take_inbox() {
                        self.add(socket, peer);
                    }
                    for mb in self.core.take_mail() {
                        let Some(slot) = mb.slot() else { continue };
                        let Some(Some(conn)) = self.conns.get_mut(slot) else {
                            continue;
                        };
                        if conn.take_mail(&mb) == Status::Close {
                            self.close(slot);
                        } else {
                            mailed.push(slot);
                        }
                    }
                    for (slot, client) in self.core.take_ready() {
                        let Some(Some(conn)) = self.conns.get_mut(slot) else {
                            continue;
                        };
                        if conn.retry_blocked(&self.core.srv, &mut scratch, client) == Status::Close
                        {
                            self.close(slot);
                        } else {
                            mailed.push(slot);
                        }
                    }
                    continue;
                }
                let Some(Some(conn)) = self.conns.get_mut(ev.token) else {
                    continue;
                };
                if conn.on_ready(&self.core.srv, &mut scratch, ev.readable, ev.writable)
                    == Status::Close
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
            for slot in mailed.drain(..) {
                if let Some(Some(conn)) = self.conns.get_mut(slot)
                    && conn.finish_wake() == Status::Close
                {
                    self.close(slot);
                }
            }
            // Every client on this core waited while this wake-up ran.
            slow.check(id, woke, ready.len());
        }
    }

    fn add(&mut self, socket: TcpStream, peer: SocketAddr) {
        let Some(mut conn) = self.core.admit(socket, peer, false) else {
            return;
        };
        let slot = match self.free.pop() {
            Some(slot) => slot,
            None => {
                self.conns.push(None);
                self.conns.len() - 1
            }
        };
        conn.set_home(self.core.home(slot));
        if self.poller.register(conn.fd(), slot).is_err() {
            self.free.push(slot);
            self.core.not_set_up();
            return;
        }
        if let Some(entry) = self.conns.get_mut(slot) {
            *entry = Some(conn);
        }
    }

    fn close(&mut self, slot: usize) {
        if let Some(entry) = self.conns.get_mut(slot)
            && let Some(conn) = entry.take()
        {
            let _ = self.poller.deregister(conn.fd());
            drop(conn);
            self.free.push(slot);
            self.core.closed();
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
