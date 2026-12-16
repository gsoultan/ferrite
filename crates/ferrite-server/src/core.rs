//! One kinetio core per thread.
//!
//! A core owns its connections outright: each connection is a task on its
//! core that receives, runs commands and sends replies, through the core's
//! own io_uring ring (or epoll or kqueue instance where io_uring is
//! missing). kinetio batches every core's submissions into one system call
//! per turn of its loop, and receives land in buffers from the core's pool,
//! so a waiting connection holds no receive buffer at all.
//!
//! Each core also runs a mail task. The acceptor thread queues new
//! connections for a core, and other cores queue pub/sub messages and
//! blocked-client wake-ups, then wake that task; it hands each item to the
//! connection's task.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io::Write;
use std::net::{SocketAddr, TcpStream};
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use ferrite_proto::Frame;
use kinetio::net::RecvStream;

use crate::config::Io;
use crate::conn::{Conn, Scratch, Status};
use crate::pubsub::{CoreMail, Home, Mailbox};
use crate::server::Server;
use crate::wake::Wake;

/// While replies back up, keep at most this much unrun input before
/// asking the kernel to stop receiving for the connection. TCP then
/// pushes back on the client.
const PAUSE_INPUT: usize = 256 * 1024;

/// Receive buffers per core, and their size. A connection holds one only
/// while its commands run, so the pool is sized for one turn of the loop,
/// not for the number of connections.
const RECV_BUFFERS: usize = 64;
const RECV_BUFFER_SIZE: usize = 32 * 1024;

type Inbox = Mutex<Vec<(TcpStream, SocketAddr)>>;

/// What the acceptor and the other cores share with one core.
struct Shared {
    inbox: Inbox,
    wake: Arc<Wake>,
    load: AtomicUsize,
    /// Pub/sub messages and blocked-client wake-ups for this core.
    mail: Arc<CoreMail>,
}

/// The acceptor's view of a core.
pub struct Handle {
    shared: Arc<Shared>,
}

/// Start `threads` cores on the I/O interface `io`, each spinning up to
/// `spin` for new work before it sleeps. Returns the cores'
/// handles and the name of the interface they use, once every core runs.
pub fn start(
    threads: usize,
    srv: &Arc<Server>,
    io: Io,
    spin: Duration,
) -> std::io::Result<(Vec<Handle>, &'static str)> {
    let threads = threads.max(1);
    let shared: Vec<Arc<Shared>> = (0..threads)
        .map(|_| {
            let wake = Arc::new(Wake::default());
            Arc::new(Shared {
                inbox: Mutex::default(),
                load: AtomicUsize::new(0),
                mail: Arc::new(CoreMail::new(Some(Arc::clone(&wake)))),
                wake,
            })
        })
        .collect();
    let builder = kinetio::Builder::new()
        .workers(threads)
        .driver(driver(io)?)
        .buffer_ring(RECV_BUFFERS, RECV_BUFFER_SIZE)
        // Like any other process, unless asked: no CPU pinning.
        .pin_cores(false)
        .spin(spin)
        .on_io_error(|core, e| eprintln!("core {core}: I/O wait failed: {e}"));
    // Each core reports the interface it got, or the run its error.
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(threads + 1);
    let cores = shared.clone();
    let srv = Arc::clone(srv);
    std::thread::Builder::new()
        .name("ferrite-cores".into())
        .spawn(move || {
            let tx = ready_tx.clone();
            let run = builder.run(|id| {
                core_main(
                    id,
                    cores.get(id).cloned(),
                    Arc::clone(&srv),
                    ready_tx.clone(),
                )
            });
            if let Err(e) = run {
                let _ = tx.send(Err(e));
            }
        })?;
    let mut name = "";
    for _ in 0..threads {
        match ready_rx.recv() {
            Ok(Ok(driver)) => name = driver,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(std::io::Error::other("the cores failed to start")),
        }
    }
    let handles = shared.into_iter().map(|shared| Handle { shared }).collect();
    Ok((handles, name))
}

/// The kinetio driver for `--io`.
fn driver(io: Io) -> std::io::Result<kinetio::DriverKind> {
    Ok(match io {
        Io::Auto => kinetio::DriverKind::Auto,
        #[cfg(target_os = "linux")]
        Io::Uring => kinetio::DriverKind::IoUring,
        #[cfg(not(target_os = "linux"))]
        Io::Uring => {
            return Err(std::io::Error::other(
                "io_uring is only on Linux; use --io auto or --io poll",
            ));
        }
        #[cfg(target_os = "linux")]
        Io::Poll => kinetio::DriverKind::Epoll,
        #[cfg(not(target_os = "linux"))]
        Io::Poll => kinetio::DriverKind::Kqueue,
    })
}

/// Give `socket` to the core with the fewest open connections; `turn`
/// rotates the starting point so ties spread out.
pub fn dispatch(cores: &[Handle], turn: usize, socket: TcpStream, peer: SocketAddr) {
    let n = cores.len().max(1);
    let best = (0..n).map(|i| turn.wrapping_add(i) % n).min_by_key(|&i| {
        cores
            .get(i)
            .map_or(usize::MAX, |c| c.shared.load.load(Ordering::Relaxed))
    });
    let Some(core) = best.and_then(|i| cores.get(i)) else {
        return;
    };
    let shared = &core.shared;
    shared.load.fetch_add(1, Ordering::Relaxed);
    shared
        .inbox
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push((socket, peer));
    shared.wake.wake();
}

/// A connection's batch of work that keeps its core busy this long is
/// reported on stderr, at most once a second. It is measured on the
/// coarse clock, which the expiry sweeper and the other cores advance, so
/// a batch is seen as slow from about this long plus 100 ms.
const SLOW_WAKE: Duration = Duration::from_millis(100);
const SLOW_WAKE_REPORT_GAP: Duration = Duration::from_secs(1);

/// One core's state, on its own thread.
struct Core {
    id: usize,
    shared: Arc<Shared>,
    srv: Arc<Server>,
    /// Buffers shared by every connection on this core.
    scratch: RefCell<Scratch>,
    /// Connections by slot; the slot is where pub/sub mail finds them.
    conns: RefCell<Vec<Option<Rc<Link>>>>,
    free: RefCell<Vec<usize>>,
    slow_reported: Cell<Option<Instant>>,
}

/// What a connection's task shares with its core's mail task.
struct Link {
    conn: RefCell<Conn>,
    /// The mail task changed the connection (new output, or a blocked
    /// command ran again): the task must look.
    kicked: Cell<bool>,
    /// The connection must end (a subscriber fell too far behind).
    kill: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Link {
    fn kick(&self) {
        self.kicked.set(true);
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }

    /// Whether the connection was kicked since the last call; if not, the
    /// task is woken by the next kick.
    fn poll_kick(&self, cx: &Context<'_>) -> bool {
        if self.kicked.replace(false) {
            return true;
        }
        let w = match self.waker.take() {
            Some(w) if w.will_wake(cx.waker()) => w,
            _ => cx.waker().clone(),
        };
        self.waker.set(Some(w));
        false
    }
}

async fn core_main(
    id: usize,
    shared: Option<Arc<Shared>>,
    srv: Arc<Server>,
    ready: SyncSender<std::io::Result<&'static str>>,
) {
    let Some(shared) = shared else {
        let _ = ready.send(Err(std::io::Error::other("no such core")));
        return;
    };
    let _ = ready.send(Ok(kinetio::stats().driver));
    drop(ready);
    let core = Rc::new(Core {
        id,
        shared,
        srv,
        scratch: RefCell::new(Scratch::new()),
        conns: RefCell::default(),
        free: RefCell::default(),
        slow_reported: Cell::new(None),
    });
    // Reused lists: no allocation per wake-up once they have grown.
    let mut inbox = Vec::new();
    let mut mail = Vec::new();
    let mut retry = Vec::new();
    loop {
        core.shared.wake.wait().await;
        ferrite_store::clock::tick();
        inbox.clear();
        std::mem::swap(
            &mut *core.shared.inbox.lock().unwrap_or_else(|e| e.into_inner()),
            &mut inbox,
        );
        for (socket, peer) in inbox.drain(..) {
            core.add(socket, peer);
        }
        core.shared.mail.take_into(&mut mail);
        for mb in mail.drain(..) {
            core.deliver(&mb);
        }
        core.shared.mail.take_ready_into(&mut retry);
        for (slot, client) in retry.drain(..) {
            core.retry(slot, client);
        }
    }
}

impl Core {
    fn link(&self, slot: usize) -> Option<Rc<Link>> {
        self.conns.try_borrow().ok()?.get(slot)?.clone()
    }

    /// Move pub/sub messages into a connection's output.
    fn deliver(&self, mb: &Mailbox) {
        let Some(link) = mb.slot().and_then(|slot| self.link(slot)) else {
            return;
        };
        let Ok(mut conn) = link.conn.try_borrow_mut() else {
            return;
        };
        if conn.take_mail(mb) == Status::Close {
            link.kill.set(true);
        }
        drop(conn);
        link.kick();
    }

    /// Run a blocked command again.
    fn retry(&self, slot: usize, client: u64) {
        let Some(link) = self.link(slot) else {
            return;
        };
        let (Ok(mut conn), Ok(mut scratch)) =
            (link.conn.try_borrow_mut(), self.scratch.try_borrow_mut())
        else {
            return;
        };
        if conn.retry_blocked(&self.srv, &mut scratch, client) == Status::Close {
            link.kill.set(true);
        }
        drop(conn);
        link.kick();
    }

    /// Admit a new connection and start its task, or turn it away (and
    /// say why).
    fn add(self: &Rc<Self>, mut socket: TcpStream, peer: SocketAddr) {
        let stats = &self.srv.stats;
        stats.total_connections.fetch_add(1, Ordering::Relaxed);
        if let Some(reason) = refuse_reason(&self.srv, peer) {
            stats.rejected_connections.fetch_add(1, Ordering::Relaxed);
            let mut out = Vec::new();
            Frame::err(reason).encode(&mut out);
            // Best effort; the socket is still blocking here and the reply
            // is small.
            let _ = socket.write_all(&out);
            self.shared.load.fetch_sub(1, Ordering::Relaxed);
            return;
        }
        let _ = socket.set_nodelay(true);
        stats.connected_clients.fetch_add(1, Ordering::Relaxed);
        let (Ok(mut conns), Ok(mut free)) =
            (self.conns.try_borrow_mut(), self.free.try_borrow_mut())
        else {
            self.closed();
            return;
        };
        let slot = match free.pop() {
            Some(slot) => slot,
            None => {
                conns.push(None);
                conns.len() - 1
            }
        };
        let mut conn = Conn::new(self.srv.new_session(peer));
        conn.set_home(Home {
            mail: Arc::clone(&self.shared.mail),
            slot,
        });
        let link = Rc::new(Link {
            conn: RefCell::new(conn),
            kicked: Cell::new(false),
            kill: Cell::new(false),
            waker: Cell::new(None),
        });
        if let Some(entry) = conns.get_mut(slot) {
            *entry = Some(Rc::clone(&link));
        }
        drop((conns, free));
        let stream = kinetio::net::TcpStream::from(socket);
        let core = Rc::clone(self);
        // The task's handle is dropped, which detaches it: the task ends
        // with its connection.
        drop(kinetio::spawn(async move {
            serve(&core, &link, &stream).await;
            let _ = stream.shutdown(std::net::Shutdown::Both);
            drop(stream);
            core.remove(slot);
        }));
    }

    fn remove(&self, slot: usize) {
        if let (Ok(mut conns), Ok(mut free)) =
            (self.conns.try_borrow_mut(), self.free.try_borrow_mut())
            && let Some(entry) = conns.get_mut(slot)
            && entry.take().is_some()
        {
            free.push(slot);
        }
        self.closed();
    }

    /// Account for a connection that was admitted and is now gone.
    fn closed(&self) {
        self.shared.load.fetch_sub(1, Ordering::Relaxed);
        self.srv
            .stats
            .connected_clients
            .fetch_sub(1, Ordering::Relaxed);
    }

    /// Report a batch of commands that kept this core busy long: every
    /// client on the core waited meanwhile. `started` is the coarse clock
    /// when it began; no system clock is read here.
    fn check_slow(&self, started: Instant) {
        let took = ferrite_store::clock::now().saturating_duration_since(started);
        if took >= SLOW_WAKE
            && self
                .slow_reported
                .get()
                .is_none_or(|t| t.elapsed() >= SLOW_WAKE_REPORT_GAP)
        {
            self.slow_reported.set(Some(Instant::now()));
            eprintln!(
                "core {}: one batch of commands took {} ms",
                self.id,
                took.as_millis()
            );
        }
    }
}

/// The receive side of a connection.
struct Input<'a> {
    stream: &'a kinetio::net::TcpStream,
    /// Created once input is wanted; paused while enough input waits
    /// unrun. Never dropped early: that would discard received data.
    rx: Option<RecvStream<'a>>,
    /// The peer closed, or receiving failed.
    eof: bool,
}

impl Input<'_> {
    /// Receive what has arrived and run its commands. Ready once something
    /// was received (or the input ended); pending when nothing is there.
    fn pump(&mut self, core: &Core, link: &Link, cx: &mut Context<'_>) -> Poll<()> {
        let mut progress = false;
        while !self.eof {
            let Ok(conn) = link.conn.try_borrow() else {
                break;
            };
            let wants = conn.wants_input();
            let buffered = conn.buffered();
            drop(conn);
            let pause = !wants && buffered >= PAUSE_INPUT;
            match &mut self.rx {
                // Replies back up and enough input waits: stop receiving.
                // Pausing (not dropping) keeps what the kernel already
                // took; it is still read below.
                Some(rx) if pause && !rx.is_paused() => rx.pause(),
                Some(rx) if !pause && rx.is_paused() => rx.resume(),
                None if pause => break,
                _ => {}
            }
            let rx = match &mut self.rx {
                Some(rx) => rx,
                None if wants => match self.stream.recv_stream() {
                    Ok(rx) => self.rx.insert(rx),
                    Err(_) => {
                        self.eof = true;
                        progress = true;
                        break;
                    }
                },
                None => break,
            };
            let data = match rx.poll_next(cx) {
                Poll::Pending => break,
                Poll::Ready(Some(Ok(data))) if !data.is_empty() => data,
                Poll::Ready(_) => {
                    self.eof = true;
                    progress = true;
                    break;
                }
            };
            progress = true;
            ferrite_store::clock::tick();
            let started = ferrite_store::clock::now();
            let (Ok(mut conn), Ok(mut scratch)) =
                (link.conn.try_borrow_mut(), core.scratch.try_borrow_mut())
            else {
                break;
            };
            if conn.feed(&core.srv, &mut scratch, &data) == Status::Close {
                link.kill.set(true);
            }
            drop((conn, scratch, data));
            core.check_slow(started);
            if link.kill.get() {
                break;
            }
        }
        if progress {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// Serve one connection until it ends.
async fn serve(core: &Core, link: &Link, stream: &kinetio::net::TcpStream) {
    let srv = &*core.srv;
    let mut input = Input {
        stream,
        rx: None,
        eof: false,
    };
    loop {
        if link.kill.get() {
            return;
        }
        let out = {
            let (Ok(mut conn), Ok(mut scratch)) =
                (link.conn.try_borrow_mut(), core.scratch.try_borrow_mut())
            else {
                return;
            };
            // Commands held back while replies backed up.
            if conn.resume(srv, &mut scratch) == Status::Close {
                return;
            }
            if conn.finished() {
                return;
            }
            conn.take_output()
        };
        if let Some(out) = out {
            let len = out.len();
            // Keep receiving (up to `PAUSE_INPUT`) while the replies go out.
            let mut write = pin!(stream.write_all(out));
            let (res, buf) = std::future::poll_fn(|cx| {
                let _ = input.pump(core, link, cx);
                let _ = link.poll_kick(cx);
                write.as_mut().poll(cx)
            })
            .await;
            if res.is_err() {
                return;
            }
            if let Ok(mut conn) = link.conn.try_borrow_mut() {
                // `write_all` sent everything; this keeps the buffer.
                let _ = conn.sent(buf, len);
            }
            continue;
        }
        if input.eof {
            return;
        }
        // Wait for input or for the mail task.
        std::future::poll_fn(|cx| {
            if link.poll_kick(cx) {
                return Poll::Ready(());
            }
            input.pump(core, link, cx)
        })
        .await;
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
