//! One client connection as a state machine driven by readiness events.
//!
//! Reads go straight into the connection buffer; every complete command in
//! it runs before the replies are written with one `write` call. A short
//! read means the socket is drained (it is edge-triggered), so a request
//! costs one `read` and one `write`, with no extra read that would only
//! return "would block".

use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::fd::{AsRawFd, RawFd};
use std::sync::atomic::Ordering;

use ferrite_proto::{Frame, MAX_BULK_LEN, ParseError, Parser, reply};

use crate::cmd;
use crate::server::{Server, Session};

/// Bytes read per call, and the size buffers shrink back to.
const CHUNK: usize = 16 * 1024;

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
    /// Received bytes are `input[..filled]`. The vector is always fully
    /// initialized, so reads need no zeroing.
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
            input: vec![0; CHUNK],
            filled: 0,
            out: Vec::with_capacity(CHUNK),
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

    /// Handle a readiness event.
    pub fn on_ready(&mut self, srv: &Server, readable: bool, writable: bool) -> Status {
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
            if self.run_commands(srv) == Status::Close {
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
            return self.read_and_serve(srv);
        }
        Status::Open
    }

    fn read_and_serve(&mut self, srv: &Server) -> Status {
        loop {
            if self.closing || self.pending_output() >= MAX_PENDING_OUTPUT {
                // The writable event resumes reading.
                self.paused = true;
                return Status::Open;
            }
            if self.filled == self.input.len() {
                if self.filled >= MAX_QUERY_BUFFER {
                    Frame::err("ERR Protocol error: query buffer limit exceeded")
                        .encode(&mut self.out);
                    self.closing = true;
                    return self.flush_then_close();
                }
                let grown = (self.input.len() * 2).min(MAX_QUERY_BUFFER + CHUNK);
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
            if self.run_commands(srv) == Status::Close {
                return Status::Close;
            }
            if self.flush() == Status::Close {
                return Status::Close;
            }
            if self.closing {
                return self.flush_then_close();
            }
            // A short read drained the socket; the next edge brings more.
            if n < space {
                return Status::Open;
            }
        }
    }

    /// Run every complete command in the input buffer, stopping early if
    /// output piles up.
    fn run_commands(&mut self, srv: &Server) -> Status {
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
            let pending = self.input.get(consumed..self.filled).unwrap_or_default();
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
        // Keep the unconsumed tail (a half-received command) at the front;
        // the parser resumes from there.
        if consumed > 0 {
            self.input.copy_within(consumed..self.filled, 0);
            self.filled -= consumed;
        }
        if self.filled == 0 && self.input.len() > SHRINK_ABOVE {
            self.input = vec![0; CHUNK];
        }
        status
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
