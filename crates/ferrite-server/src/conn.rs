//! One client connection as a state machine, fed with received bytes and
//! drained of replies by its task on the core (see `core`).
//!
//! Received bytes arrive in a buffer of the core's shared pool, and
//! commands run straight out of it. A connection only gets a buffer of its
//! own while it holds a half-received command, or commands held back while
//! its replies back up, so an idle connection costs almost no memory and
//! the hot buffers stay in the CPU cache.

use std::sync::atomic::Ordering;

use ferrite_proto::{Frame, MAX_BULK_LEN, ParseError, Parser, reply};

use crate::cmd;
use crate::server::{Server, Session};

/// The smallest private input buffer, and the size buffers shrink back to.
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
    /// Reply bytes handed to the kernel and not yet sent, and an empty
    /// buffer to swap in for `out` while they are.
    inflight: usize,
    spare: Vec<u8>,
    /// Close once the pending output is written.
    closing: bool,
}

/// Commands parsed ahead of running them at most this many at a time, so
/// the keyspace can start loading all their keys before the first runs.
const BATCH: usize = 16;

/// Buffers one core shares between all its connections. Nothing in them
/// outlives the handling of one batch of received bytes.
pub struct Scratch {
    /// Per parsed command: its offset in the buffer and the index of its
    /// first argument range in `ranges`.
    starts: Vec<(usize, usize)>,
    /// Argument ranges of the parsed commands, relative to their command.
    ranges: Vec<(usize, usize)>,
}

impl Scratch {
    pub fn new() -> Self {
        Scratch {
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
    pub fn new(sess: Session) -> Self {
        Conn {
            sess,
            parser: Parser::new(),
            input: Vec::new(),
            filled: 0,
            out: Vec::new(),
            sent: 0,
            inflight: 0,
            spare: Vec::new(),
            closing: false,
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

    fn pending_output(&self) -> usize {
        self.out.len().saturating_sub(self.sent) + self.inflight
    }

    /// Run the commands in newly received bytes. Bytes that do not make a
    /// whole command yet, or that wait for output to drain, stay in the
    /// connection's own buffer.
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

    /// Run commands held back while output was backed up.
    pub fn resume(&mut self, srv: &Server, scratch: &mut Scratch) -> Status {
        if self.filled > 0 && !self.closing && self.pending_output() < MAX_PENDING_OUTPUT {
            return self.serve_buffered(srv, scratch);
        }
        Status::Open
    }

    /// Whether to ask for more input now.
    pub fn wants_input(&self) -> bool {
        !self.closing && self.pending_output() < MAX_PENDING_OUTPUT
    }

    /// Bytes received but not run yet.
    pub fn buffered(&self) -> usize {
        self.filled
    }

    /// Whether the connection has said goodbye and sent everything.
    pub fn finished(&self) -> bool {
        self.closing && self.pending_output() == 0
    }

    /// The replies to send now, if any and none are on their way. They
    /// count as pending until [`sent`](Self::sent).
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
                    // Leave the rest of the batch in the buffer; it is
                    // parsed again once the client reads its replies.
                    consumed = starts.get(i).map_or(parsed, |s| s.0);
                    self.parser.reset();
                    break 'batches;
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
}

/// Lines a browser sends when a web page POSTs to this port. Redis closes
/// such connections to stop cross-protocol attacks; so do we.
fn looks_like_http(args: &[&[u8]]) -> bool {
    args.first()
        .is_some_and(|a| a.eq_ignore_ascii_case(b"POST") || a.eq_ignore_ascii_case(b"Host:"))
}
