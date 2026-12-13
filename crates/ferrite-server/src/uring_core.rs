//! A core driven by io_uring completions (Linux).
//!
//! Each connection has at most one receive and one send with the kernel at
//! a time. A wake-up handles every completion that is ready: received bytes
//! run as commands straight out of the ring's buffer, and finished sends
//! hand their buffer back. Then, for every connection that changed, the
//! core queues its replies and its next receive, and one system call
//! submits all of them and waits for the next completions.
//!
//! A connection that ends (peer gone, error, QUIT) is shut down so that
//! whatever the kernel still holds for it completes; its slot is freed only
//! once nothing is in flight, so a completion never reaches the wrong
//! connection.

use std::time::Instant;

use ferrite_io::uring::{Completion, Queue, Ring};

use crate::conn::{Conn, Scratch, Status};
use crate::core::{Core, SlowWakes};

/// While replies back up, keep at most this much unrun input before
/// asking the kernel to stop receiving for the connection. TCP then
/// pushes back on the client, as with epoll.
const PAUSE_INPUT: usize = 256 * 1024;

/// Token of the wake-up socket's poll.
const WAKER: u64 = (1 << ferrite_io::uring::TOKEN_BITS) - 1;

struct Slot {
    conn: Conn,
    /// A (multishot) receive is armed with the kernel.
    receiving: bool,
    /// We asked the kernel to end that receive.
    cancelling: bool,
    /// A send is with the kernel.
    sending: bool,
    /// The connection is over; free the slot once nothing is in flight.
    dead: bool,
    /// Already listed in `touched` this wake-up.
    touched: bool,
}

struct Slots {
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
    /// Slots whose state changed this wake-up.
    touched: Vec<usize>,
}

impl Slots {
    fn get(&mut self, token: u64) -> Option<(usize, &mut Slot)> {
        let idx = usize::try_from(token).ok()?;
        let slot = self.slots.get_mut(idx)?.as_mut()?;
        if !slot.touched {
            slot.touched = true;
            self.touched.push(idx);
        }
        Some((idx, slot))
    }

    fn insert(&mut self, core: &Core, mut conn: Conn) -> usize {
        let idx = self.free.last().copied().unwrap_or(self.slots.len());
        conn.set_home(core.home(idx));
        let slot = Slot {
            conn,
            receiving: false,
            cancelling: false,
            sending: false,
            dead: false,
            touched: true,
        };
        if self.free.pop().is_none() {
            self.slots.push(None);
        }
        if let Some(entry) = self.slots.get_mut(idx) {
            *entry = Some(slot);
        }
        self.touched.push(idx);
        idx
    }
}

/// End a connection: stop its socket so the kernel finishes what it holds.
fn kill(slot: &mut Slot) {
    if !slot.dead {
        slot.dead = true;
        slot.conn.shutdown();
    }
}

pub fn run(core: Core, id: usize, mut ring: Ring) {
    let mut scratch = Scratch::new(false);
    let mut slots = Slots {
        slots: Vec::new(),
        free: Vec::new(),
        touched: Vec::with_capacity(1024),
    };
    let mut slow = SlowWakes::new();
    let wake_fd = core.wake_fd();
    ring.queue().poll_readable(wake_fd, WAKER);
    loop {
        if let Err(e) = ring.submit_and_wait(1) {
            eprintln!("core {id}: io_uring wait failed: {e}");
            std::thread::sleep(std::time::Duration::from_millis(10));
            continue;
        }
        ferrite_store::clock::tick();
        let woke = Instant::now();
        let srv = core.srv();
        let mut new_connections = false;
        let events = ring.drain(|c, q| match c {
            Completion::Poll { token, .. } => {
                if token == WAKER {
                    new_connections = true;
                }
            }
            Completion::Recv {
                token,
                result,
                more,
            } => {
                let Some((_, slot)) = slots.get(token) else {
                    return;
                };
                slot.receiving = more;
                if !more {
                    slot.cancelling = false;
                }
                match result {
                    Ok(data) if !data.is_empty() => {
                        if !slot.dead && slot.conn.feed(srv, &mut scratch, data) == Status::Close {
                            kill(slot);
                        }
                    }
                    // No buffer was free: ask again once they are back.
                    Err(e) if ferrite_io::uring::is_out_of_buffers(&e) => {}
                    // We stopped it because output backed up.
                    Err(e) if ferrite_io::uring::is_cancelled(&e) => {}
                    // The peer closed, or the socket failed.
                    _ => kill(slot),
                }
            }
            Completion::Send { token, buf, result } => {
                let Some((_, slot)) = slots.get(token) else {
                    return;
                };
                slot.sending = false;
                match result {
                    Ok(end) => {
                        if let Some((buf, end)) = slot.conn.sent(buf, end)
                            && !slot.dead
                        {
                            q.send(slot.conn.fd(), token, buf, end);
                            slot.sending = true;
                        }
                    }
                    Err(_) => kill(slot),
                }
            }
        });
        if new_connections {
            for (socket, peer) in core.take_inbox() {
                if let Some(conn) = core.admit(socket, peer, true) {
                    slots.insert(&core, conn);
                }
            }
            for mb in core.take_mail() {
                let Some(idx) = mb.slot() else { continue };
                if let Some((_, slot)) = slots.get(idx as u64)
                    && !slot.dead
                    && slot.conn.take_mail(&mb) == Status::Close
                {
                    kill(slot);
                }
            }
            for (idx, client) in core.take_ready() {
                if let Some((_, slot)) = slots.get(idx as u64)
                    && !slot.dead
                    && slot.conn.retry_blocked(core.srv(), &mut scratch, client) == Status::Close
                {
                    kill(slot);
                }
            }
            ring.queue().poll_readable(wake_fd, WAKER);
        }
        follow_up(&core, &mut scratch, &mut slots, ring.queue());
        slow.check(id, woke, events);
    }
}

/// For every connection that changed: run commands held back by full
/// output, queue replies and the next receive, and free dead slots.
fn follow_up(core: &Core, scratch: &mut Scratch, slots: &mut Slots, q: &mut Queue) {
    let srv = core.srv();
    let touched = std::mem::take(&mut slots.touched);
    for &idx in &touched {
        let Some(entry) = slots.slots.get_mut(idx) else {
            continue;
        };
        let Some(slot) = entry.as_mut() else {
            continue;
        };
        slot.touched = false;
        let token = idx as u64;
        if !slot.dead {
            if slot.conn.resume(srv, scratch) == Status::Close {
                kill(slot);
            } else {
                if !slot.sending
                    && let Some(out) = slot.conn.take_output()
                {
                    q.send(slot.conn.fd(), token, out, 0);
                    slot.sending = true;
                }
                if slot.conn.finished() {
                    kill(slot);
                } else if slot.conn.wants_input() {
                    if !slot.receiving {
                        q.recv_multishot(slot.conn.fd(), token);
                        slot.receiving = true;
                    }
                } else if slot.receiving && !slot.cancelling && slot.conn.buffered() >= PAUSE_INPUT
                {
                    q.cancel_recv(token);
                    slot.cancelling = true;
                }
            }
        }
        if slot.dead && !slot.receiving && !slot.sending {
            *entry = None;
            slots.free.push(idx);
            core.closed();
        }
    }
    // Reuse the list's memory.
    let mut touched = touched;
    touched.clear();
    if slots.touched.is_empty() {
        slots.touched = touched;
    }
}
