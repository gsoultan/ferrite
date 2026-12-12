//! One client connection as a state machine driven by readiness events.
//!
//! Reads go into a buffer the core shares between all its connections, and
//! commands run straight out of it. A connection only gets a buffer of its
//! own while it holds a half-received command, so an idle connection costs
//! almost no memory and the hot buffer stays in the CPU cache. Replies are
//! written once per wake-up. A short read means the socket is drained (it
//! is edge-triggered), so a request costs one `read` and one `write`, with
//! no extra read that would only return "would block".

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::Ordering;

use ferrite_proto::{Frame, MAX_BULK_LEN, ParseError, Parser, reply};

use crate::cmd;
use crate::server::{Server, Session};

/// The smallest private input buffer, and the size buffers shrink back to.
const CHUNK: usize = 16 * 1024;

/// Size of the read buffer each core shares between its connections. One
/// read takes a whole pipelined batch, even of kilobyte values.
pub const SHARED_READ_BUFFER: usize = 256 * 1024;

/// Stop running commands while this many reply bytes wait to be sent, so a
/// client that pipelines large reads but does not read replies cannot make
/// us buffer without limit.
const MAX_PENDING_OUTPUT: usize = 64 * 1024;

/// Largest half-received command we keep buffering (Redis' default
/// client-query-buffer-limit is 1 GB; one max-size bulk plus headroom).
const MAX_QUERY_BUFFER: usize = MAX_BULK_LEN + 64 * 1024 * 1024;

/// Buffers above this are released once empty.
const SHRINK_ABOVE: usize = 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum Status {
    Open,
    Close,
}

pub struct Conn {
    socket: TcpStream,
    sess: Session,
    parser: Parser,
    /// A half-received command waiting for its rest: `input[..filled]`.
    /// Empty (no allocation) for a connection with nothing pending. The
    /// vector is always fully initialized, so reads need no zeroing.
    input: Vec<u8>,
    filled: usize,
    /// Replies not yet written are `out[sent..]`.
    out: Vec<u8>,
    sent: usize,
    /// Close once the pending output is written.
    closing: bool,
    /// Reading stopped because output backed up; data may be waiting in
    /// the socket with no new edge coming for it.
    paused: bool,
}

/// What the parse loop does after one command ran.
enum Step {
    Continue,
    Quit,
    Drop,
}

impl Conn {
    pub fn new(socket: TcpStream, sess: Session) -> Self {
        Conn {
            socket,
            sess,
            parser: Parser::new(),
            input: Vec::new(),
            filled: 0,
            out: Vec::new(),
            sent: 0,
            closing: false,
            paused: false,
        }
    }

    pub fn fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }

    fn pending_output(&self) -> usize {
        self.out.len().saturating_sub(self.sent)
    }

    /// Handle a readiness event. `scratch` is the core's shared read
    /// buffer; nothing in it outlives this call.
    pub fn on_ready(
        &mut self,
        srv: &Server,
        scratch: &mut [u8],
        readable: bool,
        writable: bool,
    ) -> Status {
        if writable && self.pending_output() > 0 && self.flush() == Status::Close {
            return Status::Close;
        }
        if self.closing {
            return if self.pending_output() == 0 {
                Status::Close
            } else {
                Status::Open
            };
        }
        // Commands may be waiting in the buffer from before output filled
        // up; run them now that there is room.
        if self.pending_output() < MAX_PENDING_OUTPUT && self.filled > 0 {
            if self.serve_buffered(srv) == Status::Close {
                return Status::Close;
            }
            if self.flush() == Status::Close {
                return Status::Close;
            }
        }
        // Read on a new edge, or once output drains after a pause: data
        // left in the socket then gets no new edge of its own.
        if readable || (writable && self.paused) {
            self.paused = false;
            return self.read_and_serve(srv, scratch);
        }
        Status::Open
    }

    /// Write the replies buffered while serving this wake-up. Called by
    /// the core after every ready connection has run its commands, so the
    /// reads of one wake-up are not interleaved with the writes.
    pub fn finish_wake(&mut self) -> Status {
        if self.pending_output() == 0 {
            return Status::Open;
        }
        if self.closing {
            return self.flush_then_close();
        }
        self.flush()
    }

    fn read_and_serve(&mut self, srv: &Server, scratch: &mut [u8]) -> Status {
        loop {
            if self.closing || self.pending_output() >= MAX_PENDING_OUTPUT {
                // The writable event resumes reading.
                self.paused = true;
                return Status::Open;
            }
            let drained = if self.filled == 0 {
                // Nothing half-received: read into the shared buffer and
                // run the commands where they landed.
                let n = match self.socket.read(scratch) {
                    Ok(0) => return Status::Close,
                    Ok(n) => n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return Status::Open,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Status::Close,
                };
                let data = scratch.get(..n).unwrap_or_default();
                let (status, consumed) = self.run_commands(srv, data);
                if status == Status::Close {
                    return Status::Close;
                }
                self.keep_tail(data.get(consumed..).unwrap_or_default());
                n < scratch.len()
            } else {
                // The rest of a half-received command goes after its start.
                if self.filled == self.input.len() {
                    if self.filled >= MAX_QUERY_BUFFER {
                        Frame::err("ERR Protocol error: query buffer limit exceeded")
                            .encode(&mut self.out);
                        self.closing = true;
                        return self.flush_then_close();
                    }
                    let grown = (self.input.len() * 2).clamp(CHUNK, MAX_QUERY_BUFFER + CHUNK);
                    self.input.resize(grown, 0);
                }
                let space = self.input.len() - self.filled;
                let Some(dst) = self.input.get_mut(self.filled..) else {
                    return Status::Close;
                };
                let n = match self.socket.read(dst) {
                    Ok(0) => return Status::Close,
                    Ok(n) => n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return Status::Open,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Status::Close,
                };
                self.filled += n;
                if self.serve_buffered(srv) == Status::Close {
                    return Status::Close;
                }
                n < space
            };
            if self.closing {
                return self.flush_then_close();
            }
            // A short read drained the socket; the next edge brings more.
            // The replies stay buffered: the core writes them once it has
            // served every ready connection (`finish_wake`).
            if drained {
                return Status::Open;
            }
            if self.flush() == Status::Close {
                return Status::Close;
            }
        }
    }

    /// Keep what the shared buffer still holds for this connection (a
    /// half-received command, or commands held back by slow output).
    fn keep_tail(&mut self, tail: &[u8]) {
        if tail.is_empty() {
            return;
        }
        if self.input.len() < tail.len() {
            self.input.resize((tail.len() * 2).max(CHUNK), 0);
        }
        if let Some(dst) = self.input.get_mut(..tail.len()) {
            dst.copy_from_slice(tail);
            self.filled = tail.len();
        }
    }

    /// Run the commands in this connection's own buffer and move what is
    /// left to its front; the parser resumes from there.
    fn serve_buffered(&mut self, srv: &Server) -> Status {
        let input = std::mem::take(&mut self.input);
        let (status, consumed) =
            self.run_commands(srv, input.get(..self.filled).unwrap_or_default());
        self.input = input;
        if consumed > 0 {
            self.input.copy_within(consumed..self.filled, 0);
            self.filled -= consumed;
        }
        if self.filled == 0 && self.input.len() > CHUNK {
            self.input = Vec::new();
        }
        status
    }

    /// Run every complete command in `buf`, stopping early if output piles
    /// up. Returns how many bytes were used.
    fn run_commands(&mut self, srv: &Server, buf: &[u8]) -> (Status, usize) {
        let mut consumed = 0;
        let mut commands = 0u64;
        let mut status = Status::Open;
        loop {
            if self.pending_output() >= MAX_PENDING_OUTPUT {
                // Try to make room before running more.
                if self.flush() == Status::Close {
                    status = Status::Close;
                    break;
                }
                if self.pending_output() >= MAX_PENDING_OUTPUT {
                    break;
                }
            }
            let pending = buf.get(consumed..).unwrap_or_default();
            match self.parser.parse_next(pending) {
                Ok(used) => {
                    consumed += used;
                    if self.parser.ranges().is_empty() {
                        continue;
                    }
                    commands += 1;
                    let out = &mut self.out;
                    let sess = &mut self.sess;
                    // Arguments are slices of the read buffer: no copies.
                    let step = cmd::with_args(pending, self.parser.ranges(), |args| {
                        if looks_like_http(args) {
                            return Step::Drop;
                        }
                        if args
                            .first()
                            .is_some_and(|a| a.eq_ignore_ascii_case(b"QUIT"))
                        {
                            reply::ok(out);
                            return Step::Quit;
                        }
                        cmd::execute(&mut cmd::Ctx { srv, sess }, args, out);
                        Step::Continue
                    });
                    match step {
                        Step::Continue => {}
                        Step::Quit => {
                            self.closing = true;
                            break;
                        }
                        Step::Drop => {
                            status = Status::Close;
                            break;
                        }
                    }
                }
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Invalid(msg)) => {
                    // Like Redis: report the protocol error and close.
                    Frame::err(format!("ERR Protocol error: {msg}")).encode(&mut self.out);
                    self.closing = true;
                    break;
                }
            }
        }
        srv.stats
            .total_commands
            .fetch_add(commands, Ordering::Relaxed);
        (status, consumed)
    }

    /// Write as much pending output as the socket takes.
    fn flush(&mut self) -> Status {
        while self.sent < self.out.len() {
            let Some(src) = self.out.get(self.sent..) else {
                break;
            };
            match self.socket.write(src) {
                Ok(0) => return Status::Close,
                Ok(n) => self.sent += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Status::Open,
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(_) => return Status::Close,
            }
        }
        self.out.clear();
        self.sent = 0;
        if self.out.capacity() > SHRINK_ABOVE {
            self.out = Vec::with_capacity(CHUNK);
        }
        Status::Open
    }

    fn flush_then_close(&mut self) -> Status {
        if self.flush() == Status::Close || self.pending_output() == 0 {
            return Status::Close;
        }
        Status::Open
    }
}

/// Lines a browser sends when a web page POSTs to this port. Redis closes
/// such connections to stop cross-protocol attacks; so do we.
fn looks_like_http(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|a| a.eq_ignore_ascii_case(b"POST") || a.eq_ignore_ascii_case(b"Host:"))
}
