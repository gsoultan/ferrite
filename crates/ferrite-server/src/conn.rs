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
    /// io_uring only: reply bytes handed to the kernel and not yet sent,
    /// and an empty buffer to swap in for `out` while they are.
    inflight: usize,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    spare: Vec<u8>,
    /// Output goes through io_uring: never write to the socket directly.
    uring: bool,
    /// Close once the pending output is written.
    closing: bool,
    /// Reading stopped because output backed up; data may be waiting in
    /// the socket with no new edge coming for it.
    paused: bool,
}

/// Commands parsed ahead of running them at most this many at a time, so
/// the keyspace can start loading all their keys before the first runs.
const BATCH: usize = 16;

/// Buffers one core shares between all its connections. Nothing in them
/// outlives the handling of one readiness event.
pub struct Scratch {
    /// Where socket reads land.
    read: Vec<u8>,
    /// Per parsed command: its offset in the buffer and the index of its
    /// first argument range in `ranges`.
    starts: Vec<(usize, usize)>,
    /// Argument ranges of the parsed commands, relative to their command.
    ranges: Vec<(usize, usize)>,
}

impl Scratch {
    /// `read_buffer`: whether this core reads sockets itself (epoll and
    /// kqueue) rather than through io_uring's buffers.
    pub fn new(read_buffer: bool) -> Self {
        Scratch {
            read: if read_buffer {
                vec![0; SHARED_READ_BUFFER]
            } else {
                Vec::new()
            },
            starts: Vec::with_capacity(BATCH),
            ranges: Vec::with_capacity(BATCH * 4),
        }
    }
}

/// How filling a batch ended.
enum Fill {
    /// The batch is full; more commands may follow.
    Full,
    /// The buffer ends inside a command (or is used up).
    Incomplete,
    Invalid(String),
}

/// What the parse loop does after one command ran.
enum Step {
    Continue,
    Quit,
    Drop,
}

impl Conn {
    pub fn new(socket: TcpStream, sess: Session, uring: bool) -> Self {
        Conn {
            socket,
            sess,
            parser: Parser::new(),
            input: Vec::new(),
            filled: 0,
            out: Vec::new(),
            sent: 0,
            inflight: 0,
            spare: Vec::new(),
            uring,
            closing: false,
            paused: false,
        }
    }

    /// Record where this connection lives, for pub/sub delivery.
    pub fn set_home(&mut self, home: crate::pubsub::Home) {
        self.sess.home = Some(home);
    }

    /// Move pub/sub messages from `mb` into the output. Close if the
    /// subscriber fell too far behind. Mail for an earlier connection in
    /// the same slot is dropped.
    pub fn take_mail(&mut self, mb: &crate::pubsub::Mailbox) -> Status {
        if mb.client != self.sess.id {
            return Status::Open;
        }
        if mb.drain_into(&mut self.out) {
            Status::Open
        } else {
            Status::Close
        }
    }

    /// Run the blocked command of `client` again: one of its keys was
    /// written, or its time ran out. Once it has replied, the commands
    /// that arrived meanwhile run.
    pub fn retry_blocked(&mut self, srv: &Server, scratch: &mut Scratch, client: u64) -> Status {
        if self.sess.id != client {
            return Status::Open;
        }
        let Some(mut blocked) = self.sess.blocked.take() else {
            return Status::Open;
        };
        let args = std::mem::take(&mut blocked.args);
        self.sess.retry = Some(blocked.deadline);
        // The old wait ends before the command may start a new one.
        drop(blocked);
        {
            let _gate = srv.gate.shared();
            let args: Vec<&[u8]> = args.iter().map(Vec::as_slice).collect();
            cmd::execute(
                &mut cmd::Ctx {
                    srv,
                    sess: &mut self.sess,
                },
                &args,
                &mut self.out,
            );
        }
        self.sess.retry = None;
        if self.sess.blocked.is_none() && self.filled > 0 && !self.closing {
            return self.serve_buffered(srv, scratch);
        }
        Status::Open
    }

    pub fn fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }

    fn pending_output(&self) -> usize {
        self.out.len().saturating_sub(self.sent) + self.inflight
    }

    /// Run the commands in newly received bytes (io_uring). Bytes that do
    /// not make a whole command yet, or that wait for output to drain, stay
    /// in the connection's own buffer.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn feed(&mut self, srv: &Server, scratch: &mut Scratch, data: &[u8]) -> Status {
        if self.filled == 0 {
            let (status, consumed) =
                self.run_commands(srv, data, &mut scratch.starts, &mut scratch.ranges);
            if status == Status::Close {
                return Status::Close;
            }
            self.keep_tail(data.get(consumed..).unwrap_or_default());
            return Status::Open;
        }
        let need = self.filled + data.len();
        if need > MAX_QUERY_BUFFER {
            Frame::err("ERR Protocol error: query buffer limit exceeded").encode(&mut self.out);
            self.closing = true;
            return Status::Open;
        }
        if self.input.len() < need {
            self.input
                .resize(need.max(self.input.len() * 2).max(CHUNK), 0);
        }
        if let Some(dst) = self.input.get_mut(self.filled..need) {
            dst.copy_from_slice(data);
            self.filled = need;
        }
        self.serve_buffered(srv, scratch)
    }

    /// Run commands held back while output was backed up (io_uring).
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn resume(&mut self, srv: &Server, scratch: &mut Scratch) -> Status {
        if self.filled > 0 && !self.closing && self.pending_output() < MAX_PENDING_OUTPUT {
            return self.serve_buffered(srv, scratch);
        }
        Status::Open
    }

    /// Whether to ask for more input now (io_uring).
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn wants_input(&self) -> bool {
        !self.closing && self.pending_output() < MAX_PENDING_OUTPUT
    }

    /// Bytes received but not run yet.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn buffered(&self) -> usize {
        self.filled
    }

    /// Whether the connection has said goodbye and sent everything.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn finished(&self) -> bool {
        self.closing && self.pending_output() == 0
    }

    /// The replies to send now, if any and none are on their way
    /// (io_uring). They count as pending until [`sent`](Self::sent).
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn take_output(&mut self) -> Option<Vec<u8>> {
        if self.inflight > 0 || self.out.is_empty() {
            return None;
        }
        let out = std::mem::replace(&mut self.out, std::mem::take(&mut self.spare));
        self.inflight = out.len();
        Some(out)
    }

    /// The kernel sent `buf` up to `end`. Returns the rest if some is
    /// left, otherwise keeps the buffer for reuse.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn sent(&mut self, mut buf: Vec<u8>, end: usize) -> Option<(Vec<u8>, usize)> {
        if end < buf.len() {
            self.inflight = buf.len() - end;
            return Some((buf, end));
        }
        self.inflight = 0;
        buf.clear();
        if buf.capacity() <= SHRINK_ABOVE {
            self.spare = buf;
        }
        None
    }

    /// Stop both directions, so operations the kernel holds for this
    /// socket finish.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn shutdown(&self) {
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
    }

    /// Handle a readiness event. `scratch` holds the core's shared
    /// buffers; nothing in them outlives this call.
    pub fn on_ready(
        &mut self,
        srv: &Server,
        scratch: &mut Scratch,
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
            if self.serve_buffered(srv, scratch) == Status::Close {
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

    fn read_and_serve(&mut self, srv: &Server, scratch: &mut Scratch) -> Status {
        loop {
            if self.closing || self.pending_output() >= MAX_PENDING_OUTPUT {
                // The writable event resumes reading.
                self.paused = true;
                return Status::Open;
            }
            let drained = if self.filled == 0 {
                // Nothing half-received: read into the shared buffer and
                // run the commands where they landed.
                let n = match self.socket.read(&mut scratch.read) {
                    Ok(0) => return Status::Close,
                    Ok(n) => n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return Status::Open,
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Status::Close,
                };
                let Scratch {
                    read,
                    starts,
                    ranges,
                } = scratch;
                let data = read.get(..n).unwrap_or_default();
                let (status, consumed) = self.run_commands(srv, data, starts, ranges);
                if status == Status::Close {
                    return Status::Close;
                }
                self.keep_tail(data.get(consumed..).unwrap_or_default());
                n < read.len()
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
                if self.serve_buffered(srv, scratch) == Status::Close {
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
    fn serve_buffered(&mut self, srv: &Server, scratch: &mut Scratch) -> Status {
        let input = std::mem::take(&mut self.input);
        let (status, consumed) = self.run_commands(
            srv,
            input.get(..self.filled).unwrap_or_default(),
            &mut scratch.starts,
            &mut scratch.ranges,
        );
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
    ///
    /// Commands are parsed a batch at a time. When a batch holds more than
    /// one (a pipeline), the keyspace is told every key first, so the
    /// memory the commands need is on its way before the first one runs.
    fn run_commands(
        &mut self,
        srv: &Server,
        buf: &[u8],
        starts: &mut Vec<(usize, usize)>,
        ranges: &mut Vec<(usize, usize)>,
    ) -> (Status, usize) {
        let mut consumed = 0;
        let mut commands = 0u64;
        let mut status = Status::Open;
        'batches: loop {
            // A blocked client's next commands wait for its blocking one.
            if self.sess.blocked.is_some() {
                break;
            }
            if self.make_room() == Status::Close {
                status = Status::Close;
                break;
            }
            if self.pending_output() >= MAX_PENDING_OUTPUT {
                break;
            }
            // Parse up to a batch of commands.
            starts.clear();
            ranges.clear();
            let mut parsed = consumed;
            let fill = loop {
                if starts.len() == BATCH {
                    break Fill::Full;
                }
                let pending = buf.get(parsed..).unwrap_or_default();
                match self.parser.parse_next(pending) {
                    Ok(used) => {
                        if !self.parser.ranges().is_empty() {
                            starts.push((parsed, ranges.len()));
                            ranges.extend_from_slice(self.parser.ranges());
                        }
                        parsed += used;
                    }
                    Err(ParseError::Incomplete) => break Fill::Incomplete,
                    Err(ParseError::Invalid(msg)) => break Fill::Invalid(msg),
                }
            };
            let args_of = |i: usize| {
                let (at, first) = starts.get(i).copied().unwrap_or_default();
                let end = starts.get(i + 1).map_or(ranges.len(), |next| next.1);
                (
                    buf.get(at..).unwrap_or_default(),
                    ranges.get(first..end).unwrap_or_default(),
                )
            };
            if starts.len() > 1 {
                let mut keys: [&[u8]; BATCH] = [&[]; BATCH];
                let mut n = 0;
                for i in 0..starts.len() {
                    let (bytes, args) = args_of(i);
                    if let Some(key) = args.get(1).and_then(|&(s, e)| bytes.get(s..e))
                        && let Some(slot) = keys.get_mut(n)
                    {
                        *slot = key;
                        n += 1;
                    }
                }
                srv.db.prefetch_batch(keys.get(..n).unwrap_or_default());
            }
            // One shared hold on the gate for the batch (see `gate`).
            let _gate = srv.gate.shared();
            for i in 0..starts.len() {
                if i > 0 && self.pending_output() >= MAX_PENDING_OUTPUT {
                    if self.make_room() == Status::Close {
                        status = Status::Close;
                        break 'batches;
                    }
                    if self.pending_output() >= MAX_PENDING_OUTPUT {
                        // Leave the rest of the batch in the buffer; it is
                        // parsed again once the client reads its replies.
                        consumed = starts.get(i).map_or(parsed, |s| s.0);
                        self.parser.reset();
                        break 'batches;
                    }
                }
                commands += 1;
                let (bytes, args) = args_of(i);
                let out = &mut self.out;
                let sess = &mut self.sess;
                // Arguments are slices of the read buffer: no copies.
                let step = cmd::with_args(bytes, args, |args| {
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
                    Step::Continue if self.sess.blocked.is_some() => {
                        // Keep the commands after it for later.
                        consumed = starts.get(i + 1).map_or(parsed, |s| s.0);
                        self.parser.reset();
                        break 'batches;
                    }
                    Step::Continue => {}
                    Step::Quit => {
                        self.closing = true;
                        consumed = parsed;
                        break 'batches;
                    }
                    Step::Drop => {
                        status = Status::Close;
                        break 'batches;
                    }
                }
            }
            consumed = parsed;
            match fill {
                Fill::Full => {}
                Fill::Incomplete => break,
                Fill::Invalid(msg) => {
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

    /// If too many reply bytes are waiting, try to send some.
    fn make_room(&mut self) -> Status {
        // With io_uring the core sends once this wake-up's commands ran.
        if !self.uring && self.pending_output() >= MAX_PENDING_OUTPUT {
            return self.flush();
        }
        Status::Open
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
