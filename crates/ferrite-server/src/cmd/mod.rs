//! Command dispatch: a static table maps each command name to its handler,
//! arity and flags. Handlers receive the full argument list (name first)
//! as slices of the connection's read buffer.
//!
//! Hot commands (GET, SET, MGET, INCR...) write their reply straight into
//! the output buffer; the rest return a [`Frame`] that is then encoded.
//!
//! Adding a command is one handler function plus one row in [`COMMANDS`].

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ferrite_proto::{Frame, reply};
use ferrite_store::KeyHashBuilder;

use crate::server::{Server, Session};

mod admin;
mod hashes;
mod keys;
mod lists;
mod persist;
mod pubsub;
mod sets;
mod strings;
mod tx;
mod zsets;

/// What a handler gets to work with.
pub struct Ctx<'a> {
    pub srv: &'a Server,
    pub sess: &'a mut Session,
}

/// A command implementation.
#[derive(Clone, Copy)]
enum Handler {
    /// Returns a reply value, which is then encoded.
    Frame(fn(&mut Ctx<'_>, &[&[u8]]) -> Frame),
    /// Writes its reply into the output buffer itself (no allocation).
    Direct(fn(&mut Ctx<'_>, &[&[u8]], &mut Vec<u8>)),
}

/// Command flags.
const WRITE: u8 = 1; // changes data
const DENYOOM: u8 = 2; // may grow memory: refused when over maxmemory
const NOAUTH: u8 = 4; // allowed before AUTH
const TX: u8 = 8; // runs at once inside MULTI instead of being queued
const SUB: u8 = 16; // allowed while subscribed (RESP2)

pub struct Spec {
    pub name: &'static str,
    /// Redis convention: `n` means exactly n arguments (name included),
    /// `-n` means at least n.
    pub arity: i32,
    flags: u8,
    handler: Handler,
}

macro_rules! cmd {
    ($name:literal, $arity:expr, $flags:expr, direct $handler:path) => {
        Spec {
            name: $name,
            arity: $arity,
            flags: $flags,
            handler: Handler::Direct($handler),
        }
    };
    ($name:literal, $arity:expr, $flags:expr, $handler:path) => {
        Spec {
            name: $name,
            arity: $arity,
            flags: $flags,
            handler: Handler::Frame($handler),
        }
    };
}

pub static COMMANDS: &[Spec] = &[
    // Strings and counters
    cmd!("get", 2, 0, direct strings::get),
    cmd!("set", -3, WRITE | DENYOOM, direct strings::set),
    cmd!("setnx", 3, WRITE | DENYOOM, strings::setnx),
    cmd!("setex", 4, WRITE | DENYOOM, strings::setex),
    cmd!("psetex", 4, WRITE | DENYOOM, strings::psetex),
    cmd!("getset", 3, WRITE | DENYOOM, strings::getset),
    cmd!("getdel", 2, WRITE, strings::getdel),
    cmd!("getex", -2, WRITE, strings::getex),
    cmd!("mget", -2, 0, direct strings::mget),
    cmd!("mset", -3, WRITE | DENYOOM, direct strings::mset),
    cmd!("msetnx", -3, WRITE | DENYOOM, strings::msetnx),
    cmd!("append", 3, WRITE | DENYOOM, strings::append),
    cmd!("strlen", 2, 0, strings::strlen),
    cmd!("getrange", 4, 0, strings::getrange),
    cmd!("substr", 4, 0, strings::getrange),
    cmd!("setrange", 4, WRITE | DENYOOM, strings::setrange),
    cmd!("incr", 2, WRITE | DENYOOM, direct strings::incr),
    cmd!("decr", 2, WRITE | DENYOOM, direct strings::decr),
    cmd!("incrby", 3, WRITE | DENYOOM, direct strings::incrby),
    cmd!("decrby", 3, WRITE | DENYOOM, direct strings::decrby),
    cmd!("incrbyfloat", 3, WRITE | DENYOOM, strings::incrbyfloat),
    // Hashes
    cmd!("hset", -4, WRITE | DENYOOM, hashes::hset),
    cmd!("hmset", -4, WRITE | DENYOOM, hashes::hmset),
    cmd!("hsetnx", 4, WRITE | DENYOOM, hashes::hsetnx),
    cmd!("hget", 3, 0, direct hashes::hget),
    cmd!("hmget", -3, 0, hashes::hmget),
    cmd!("hgetall", 2, 0, direct hashes::hgetall),
    cmd!("hkeys", 2, 0, direct hashes::hkeys),
    cmd!("hvals", 2, 0, direct hashes::hvals),
    cmd!("hlen", 2, 0, hashes::hlen),
    cmd!("hexists", 3, 0, hashes::hexists),
    cmd!("hstrlen", 3, 0, hashes::hstrlen),
    cmd!("hdel", -3, WRITE, hashes::hdel),
    cmd!("hincrby", 4, WRITE | DENYOOM, hashes::hincrby),
    cmd!("hincrbyfloat", 4, WRITE | DENYOOM, hashes::hincrbyfloat),
    cmd!("hrandfield", -2, 0, hashes::hrandfield),
    cmd!("hscan", -3, 0, hashes::hscan),
    // Lists
    cmd!("lpush", -3, WRITE | DENYOOM, lists::lpush),
    cmd!("rpush", -3, WRITE | DENYOOM, lists::rpush),
    cmd!("lpushx", -3, WRITE | DENYOOM, lists::lpushx),
    cmd!("rpushx", -3, WRITE | DENYOOM, lists::rpushx),
    cmd!("lpop", -2, WRITE, lists::lpop),
    cmd!("rpop", -2, WRITE, lists::rpop),
    cmd!("llen", 2, 0, lists::llen),
    cmd!("lrange", 4, 0, direct lists::lrange),
    cmd!("lindex", 3, 0, lists::lindex),
    cmd!("lset", 4, WRITE | DENYOOM, lists::lset),
    cmd!("lrem", 4, WRITE, lists::lrem),
    cmd!("ltrim", 4, WRITE, lists::ltrim),
    cmd!("linsert", 5, WRITE | DENYOOM, lists::linsert),
    cmd!("lpos", -3, 0, lists::lpos),
    cmd!("lmove", 5, WRITE | DENYOOM, lists::lmove),
    cmd!("rpoplpush", 3, WRITE | DENYOOM, lists::rpoplpush),
    cmd!("lmpop", -4, WRITE, lists::lmpop),
    // Sets
    cmd!("sadd", -3, WRITE | DENYOOM, sets::sadd),
    cmd!("srem", -3, WRITE, sets::srem),
    cmd!("smembers", 2, 0, direct sets::smembers),
    cmd!("sismember", 3, 0, sets::sismember),
    cmd!("smismember", -3, 0, sets::smismember),
    cmd!("scard", 2, 0, sets::scard),
    cmd!("spop", -2, WRITE, sets::spop),
    cmd!("srandmember", -2, 0, sets::srandmember),
    cmd!("smove", 4, WRITE, sets::smove),
    cmd!("sinter", -2, 0, sets::sinter),
    cmd!("sunion", -2, 0, sets::sunion),
    cmd!("sdiff", -2, 0, sets::sdiff),
    cmd!("sinterstore", -3, WRITE | DENYOOM, sets::sinterstore),
    cmd!("sunionstore", -3, WRITE | DENYOOM, sets::sunionstore),
    cmd!("sdiffstore", -3, WRITE | DENYOOM, sets::sdiffstore),
    cmd!("sintercard", -3, 0, sets::sintercard),
    cmd!("sscan", -3, 0, sets::sscan),
    // Sorted sets
    cmd!("zadd", -4, WRITE | DENYOOM, zsets::zadd),
    cmd!("zincrby", 4, WRITE | DENYOOM, zsets::zincrby),
    cmd!("zscore", 3, 0, zsets::zscore),
    cmd!("zmscore", -3, 0, zsets::zmscore),
    cmd!("zcard", 2, 0, zsets::zcard),
    cmd!("zrem", -3, WRITE, zsets::zrem),
    cmd!("zrank", -3, 0, zsets::zrank),
    cmd!("zrevrank", -3, 0, zsets::zrevrank),
    cmd!("zcount", 4, 0, zsets::zcount),
    cmd!("zlexcount", 4, 0, zsets::zlexcount),
    cmd!("zrange", -4, 0, direct zsets::zrange),
    cmd!("zrevrange", -4, 0, direct zsets::zrevrange),
    cmd!("zrangebyscore", -4, 0, direct zsets::zrangebyscore),
    cmd!("zrevrangebyscore", -4, 0, direct zsets::zrevrangebyscore),
    cmd!("zrangebylex", -4, 0, direct zsets::zrangebylex),
    cmd!("zrevrangebylex", -4, 0, direct zsets::zrevrangebylex),
    cmd!("zrangestore", -5, WRITE | DENYOOM, zsets::zrangestore),
    cmd!("zremrangebyrank", 4, WRITE, zsets::zremrangebyrank),
    cmd!("zremrangebyscore", 4, WRITE, zsets::zremrangebyscore),
    cmd!("zremrangebylex", 4, WRITE, zsets::zremrangebylex),
    cmd!("zpopmin", -2, WRITE, zsets::zpopmin),
    cmd!("zpopmax", -2, WRITE, zsets::zpopmax),
    cmd!("zrandmember", -2, 0, zsets::zrandmember),
    cmd!("zscan", -3, 0, zsets::zscan),
    cmd!("zunion", -3, 0, zsets::zunion),
    cmd!("zinter", -3, 0, zsets::zinter),
    cmd!("zdiff", -3, 0, zsets::zdiff),
    cmd!("zunionstore", -4, WRITE | DENYOOM, zsets::zunionstore),
    cmd!("zinterstore", -4, WRITE | DENYOOM, zsets::zinterstore),
    cmd!("zdiffstore", -4, WRITE | DENYOOM, zsets::zdiffstore),
    cmd!("zintercard", -3, 0, zsets::zintercard),
    // Pub/sub
    cmd!("subscribe", -2, SUB, direct pubsub::subscribe),
    cmd!("psubscribe", -2, SUB, direct pubsub::psubscribe),
    cmd!("unsubscribe", -1, SUB, direct pubsub::unsubscribe),
    cmd!("punsubscribe", -1, SUB, direct pubsub::punsubscribe),
    cmd!("publish", 3, 0, pubsub::publish),
    cmd!("pubsub", -2, 0, pubsub::pubsub),
    // Transactions
    cmd!("multi", 1, TX, tx::multi),
    cmd!("exec", 1, TX, direct tx::exec),
    cmd!("discard", 1, TX, tx::discard),
    cmd!("watch", -2, TX, tx::watch),
    cmd!("unwatch", 1, TX, tx::unwatch),
    // Keys and TTLs
    cmd!("del", -2, WRITE, direct keys::del),
    cmd!("unlink", -2, WRITE, direct keys::del),
    cmd!("exists", -2, 0, direct keys::exists),
    cmd!("touch", -2, 0, direct keys::exists),
    cmd!("type", 2, 0, keys::type_),
    cmd!("rename", 3, WRITE, keys::rename),
    cmd!("renamenx", 3, WRITE, keys::renamenx),
    cmd!("expire", -3, WRITE, keys::expire),
    cmd!("pexpire", -3, WRITE, keys::pexpire),
    cmd!("expireat", -3, WRITE, keys::expireat),
    cmd!("pexpireat", -3, WRITE, keys::pexpireat),
    cmd!("persist", 2, WRITE, keys::persist),
    cmd!("ttl", 2, 0, keys::ttl),
    cmd!("pttl", 2, 0, keys::pttl),
    cmd!("expiretime", 2, 0, keys::expiretime),
    cmd!("pexpiretime", 2, 0, keys::pexpiretime),
    cmd!("keys", 2, 0, keys::keys),
    cmd!("scan", -2, 0, keys::scan),
    cmd!("randomkey", 1, 0, keys::randomkey),
    cmd!("dbsize", 1, 0, keys::dbsize),
    cmd!("flushdb", -1, WRITE, keys::flush),
    cmd!("flushall", -1, WRITE, keys::flush),
    // Connection and server
    cmd!("ping", -1, SUB, direct admin::ping),
    cmd!("echo", 2, 0, direct admin::echo),
    cmd!("select", 2, 0, admin::select),
    cmd!("auth", -2, NOAUTH, admin::auth),
    cmd!("hello", -1, NOAUTH, admin::hello),
    cmd!("info", -1, 0, admin::info),
    cmd!("config", -2, 0, admin::config),
    cmd!("client", -2, 0, admin::client),
    cmd!("command", -1, 0, admin::command),
    cmd!("time", 1, 0, admin::time),
    // Persistence
    cmd!("save", 1, 0, persist::save),
    cmd!("bgsave", -1, 0, persist::bgsave),
    cmd!("lastsave", 1, 0, persist::lastsave),
    cmd!("bgrewriteaof", 1, 0, persist::bgrewriteaof),
];

type Table = HashMap<&'static [u8], &'static Spec, KeyHashBuilder>;

/// Commands by lower-case name. Names are fixed at compile time, so the
/// fast key hash with fixed seeds is safe here.
fn table() -> &'static Table {
    static TABLE: OnceLock<Table> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut t = Table::with_hasher(KeyHashBuilder::with_seeds(0x5eed, 0xf00d));
        t.extend(COMMANDS.iter().map(|s| (s.name.as_bytes(), s)));
        t
    })
}

/// Find a command by name, case-insensitively, without allocating.
fn lookup(name: &[u8]) -> Option<&'static Spec> {
    let mut buf = [0u8; 16];
    let lower = buf.get_mut(..name.len())?;
    for (d, s) in lower.iter_mut().zip(name) {
        *d = s.to_ascii_lowercase();
    }
    table().get(&*lower).copied()
}

/// Run one command and append its reply to `out`.
pub fn execute(cx: &mut Ctx<'_>, args: &[&[u8]], out: &mut Vec<u8>) {
    let Some(name) = args.first() else {
        return reply::error(out, "ERR empty command");
    };
    let Some(spec) = lookup(name) else {
        cx.sess.multi_failed |= cx.sess.multi.is_some();
        return unknown_command(args).encode(out);
    };
    if !cx.sess.authenticated && spec.flags & NOAUTH == 0 {
        return reply::error(out, "NOAUTH Authentication required.");
    }
    let n = i32::try_from(args.len()).unwrap_or(i32::MAX);
    if (spec.arity > 0 && n != spec.arity) || (spec.arity < 0 && n < -spec.arity) {
        cx.sess.multi_failed |= cx.sess.multi.is_some();
        return wrong_args(spec.name).encode(out);
    }
    if spec.flags & SUB == 0 && cx.sess.subscriptions() > 0 {
        return reply::error(
            out,
            &format!(
                "ERR Can't execute '{}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                spec.name
            ),
        );
    }
    if spec.flags & TX == 0
        && let Some(queue) = cx.sess.multi.as_mut()
    {
        queue.push(args.iter().map(|a| a.to_vec()).collect());
        return reply::simple(out, "QUEUED");
    }
    if spec.flags & DENYOOM != 0 && !make_room(cx) {
        return reply::error(
            out,
            "OOM command not allowed when used memory > 'maxmemory'.",
        );
    }
    if spec.flags & WRITE != 0 && !cx.sess.replaying {
        return run_write(cx, spec, args, out);
    }
    run(cx, spec, args, out);
}

fn run(cx: &mut Ctx<'_>, spec: &Spec, args: &[&[u8]], out: &mut Vec<u8>) {
    match spec.handler {
        Handler::Frame(f) => f(cx, args).encode(out),
        Handler::Direct(f) => f(cx, args, out),
    }
}

/// Run a write command, counting it for the `save` rules and adding it to
/// the append-only log if it succeeded. The log stays locked while the
/// command runs, so the log has writes in the order they happened.
fn run_write(cx: &mut Ctx<'_>, spec: &Spec, args: &[&[u8]], out: &mut Vec<u8>) {
    let p = &cx.srv.persist;
    let start = out.len();
    let Some(mut log) = p.aof() else {
        run(cx, spec, args, out);
        if p.counts_writes() && out.get(start) != Some(&b'-') {
            p.wrote();
        }
        return;
    };
    run(cx, spec, args, out);
    if out.get(start) == Some(&b'-') {
        return;
    }
    if p.counts_writes() {
        p.wrote();
    }
    persist::log_write(
        cx,
        spec.name,
        args,
        out.get(start..).unwrap_or_default(),
        &mut log,
    );
    p.after_log(&mut log);
}

/// Whether `name` is a command that changes data.
pub fn is_write(name: &[u8]) -> bool {
    lookup(name).is_some_and(|s| s.flags & WRITE != 0)
}

/// Call `f` with the arguments as a slice of byte slices into `buf`, using
/// a stack array for ordinary commands so nothing is allocated.
pub fn with_args<R>(buf: &[u8], ranges: &[(usize, usize)], f: impl FnOnce(&[&[u8]]) -> R) -> R {
    const INLINE: usize = 16;
    let slice = |&(s, e): &(usize, usize)| buf.get(s..e).unwrap_or_default();
    if ranges.len() <= INLINE {
        let mut arr: [&[u8]; INLINE] = [&[]; INLINE];
        for (slot, r) in arr.iter_mut().zip(ranges) {
            *slot = slice(r);
        }
        f(arr.get(..ranges.len()).unwrap_or_default())
    } else {
        let v: Vec<&[u8]> = ranges.iter().map(slice).collect();
        f(&v)
    }
}

/// If over `maxmemory`, evict according to the policy. False if still over.
fn make_room(cx: &mut Ctx<'_>) -> bool {
    let limit = cx.srv.settings.maxmemory();
    if limit == 0 || cx.srv.db.used_memory() <= limit {
        return true;
    }
    let seed = cx.sess.next_random();
    cx.srv.db.evict_to(limit, cx.srv.settings.policy(), seed)
}

fn unknown_command(args: &[&[u8]]) -> Frame {
    let name = args.first().map(|n| shorten(n)).unwrap_or_default();
    let mut msg = format!("ERR unknown command '{name}', with args beginning with: ");
    for a in args.iter().skip(1).take(10) {
        msg.push_str(&format!("'{}' ", shorten(a)));
    }
    Frame::err(msg)
}

/// Client text echoed in an error: at most 128 bytes, lossy UTF-8.
/// (CR and LF are replaced by the encoder.)
pub fn shorten(b: &[u8]) -> String {
    String::from_utf8_lossy(b.get(..b.len().min(128)).unwrap_or(b)).into_owned()
}

pub fn wrong_args(name: &str) -> Frame {
    Frame::err(format!(
        "ERR wrong number of arguments for '{name}' command"
    ))
}

/// The value of a store call that fails with [`ferrite_store::WrongType`],
/// or return the WRONGTYPE error from the handler.
macro_rules! typed {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(_) => return $crate::cmd::wrong_type(),
        }
    };
}
pub(crate) use typed;

pub fn int(n: usize) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

/// An array of bulk strings.
pub fn bulks<B: AsRef<[u8]>>(items: impl IntoIterator<Item = B>) -> Frame {
    Frame::Array(
        items
            .into_iter()
            .map(|b| Frame::Bulk(b.as_ref().to_vec()))
            .collect(),
    )
}

/// A score or other double as Redis writes it: the shortest text that
/// reads back as the same number, `inf` / `-inf`, and C's `%g` exponent
/// form (`1e+20`) for very large or small magnitudes.
pub fn write_double(w: &mut impl std::fmt::Write, f: f64) -> std::fmt::Result {
    if f.is_infinite() {
        return w.write_str(if f > 0.0 { "inf" } else { "-inf" });
    }
    let exp = if f == 0.0 {
        0.0
    } else {
        f.abs().log10().floor()
    };
    if (-5.0..17.0).contains(&exp) {
        return write!(w, "{f}");
    }
    let mut sci = Stack::default();
    write!(sci, "{f:e}")?;
    let text = sci.as_str();
    match text.split_once('e') {
        Some((m, e)) => {
            let (sign, digits) = e.strip_prefix('-').map_or(("+", e), |d| ("-", d));
            write!(w, "{m}e{sign}{digits:0>2}")
        }
        None => w.write_str(text),
    }
}

pub fn fmt_double(f: f64) -> String {
    let mut s = String::new();
    let _ = write_double(&mut s, f);
    s
}

/// Write a double as a bulk string, formatted on the stack.
pub fn push_double(out: &mut Vec<u8>, f: f64) {
    let mut buf = Stack::default();
    let _ = write_double(&mut buf, f);
    reply::bulk(out, buf.as_str().as_bytes());
}

/// A small text buffer on the stack (doubles need at most 25 bytes).
pub struct Stack {
    buf: [u8; 48],
    len: usize,
}

impl Default for Stack {
    fn default() -> Self {
        Stack {
            buf: [0; 48],
            len: 0,
        }
    }
}

impl Stack {
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(self.buf.get(..self.len).unwrap_or_default()).unwrap_or_default()
    }
}

impl std::fmt::Write for Stack {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        let end = self.len + s.len();
        let dst = self.buf.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        dst.copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

pub fn double(f: f64) -> Frame {
    Frame::Bulk(fmt_double(f).into_bytes())
}

/// Parse a score: a float, `inf`, `+inf` or `-inf`; never NaN.
pub fn parse_score(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.trim() != s {
        return None;
    }
    let f = match s.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => f64::INFINITY,
        "-inf" | "-infinity" => f64::NEG_INFINITY,
        _ => s.parse::<f64>().ok()?,
    };
    (!f.is_nan()).then_some(f)
}

/// The items `start..=end` of a sequence of `len`, with negative indexes
/// counted from the end, as a half-open range. `None` if empty.
pub fn index_range(start: i64, end: i64, len: usize) -> Option<(usize, usize)> {
    let n = i64::try_from(len).unwrap_or(i64::MAX);
    let start = if start < 0 { (start + n).max(0) } else { start };
    let end = if end < 0 { end + n } else { end.min(n - 1) };
    if start > end || start >= n {
        return None;
    }
    let s = usize::try_from(start).ok()?;
    let e = usize::try_from(end).ok()?;
    Some((s, e + 1))
}

/// Random picks for HRANDFIELD, SRANDMEMBER and ZRANDMEMBER from a
/// collection of `len` items: `count` distinct ones if positive (at most
/// `len`), or `-count` that may repeat if negative. `random` picks one
/// item from a seed in O(1); `all` lists every item; `id` tells items
/// apart. Small counts sample, so a large collection is not walked.
pub fn pick<T>(
    len: usize,
    count: i64,
    seed: u64,
    random: impl Fn(u64) -> Option<T>,
    all: impl FnOnce() -> Vec<T>,
    id: impl Fn(&T) -> &[u8],
) -> Vec<T> {
    let mut rng = seed | 1;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    if len == 0 || count == 0 {
        return Vec::new();
    }
    let wanted = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
    if count < 0 {
        return (0..wanted.min(MAX_PICKS))
            .filter_map(|_| random(next()))
            .collect();
    }
    if wanted.saturating_mul(3) >= len {
        // A large share: shuffle the whole list (partial Fisher-Yates).
        let mut items = all();
        let wanted = wanted.min(items.len());
        for i in 0..wanted {
            let j = i + usize::try_from(next() % (items.len() - i) as u64).unwrap_or(0);
            items.swap(i, j);
        }
        items.truncate(wanted);
        return items;
    }
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(wanted);
    // At most a third of the items are wanted, so each try finds a new
    // one with probability over 2/3; the bound only guards against a
    // broken random source.
    for _ in 0..wanted.saturating_mul(64) {
        if out.len() == wanted {
            break;
        }
        if let Some(x) = random(next())
            && seen.insert(id(&x).to_vec())
        {
            out.push(x);
        }
    }
    out
}

/// Most repeats a negative count may ask for, so one command cannot ask
/// for an arbitrarily large reply.
const MAX_PICKS: usize = 1 << 20;

/// The options of HSCAN, SSCAN and ZSCAN.
pub struct ScanOpts<'a> {
    pattern: Option<&'a [u8]>,
    pub no_values: bool,
}

impl<'a> ScanOpts<'a> {
    /// Parse the cursor and options; `None` on a syntax error.
    /// `novalues` allows HSCAN's NOVALUES.
    pub fn parse(cursor: &[u8], opts: &[&'a [u8]], novalues: bool) -> Option<Self> {
        std::str::from_utf8(cursor).ok()?.parse::<u64>().ok()?;
        let mut out = ScanOpts {
            pattern: None,
            no_values: false,
        };
        let mut it = opts.iter();
        while let Some(o) = it.next() {
            if novalues && is(o, "NOVALUES") {
                out.no_values = true;
                continue;
            }
            let v = it.next()?;
            if is(o, "MATCH") {
                out.pattern = Some(*v);
            } else if is(o, "COUNT") {
                parse_i64(v).filter(|&n| n > 0)?;
            } else {
                return None;
            }
        }
        Some(out)
    }

    pub fn matches(&self, item: &[u8]) -> bool {
        self.pattern
            .is_none_or(|p| ferrite_store::glob::matches(p, item))
    }
}

/// A one-step scan reply: cursor 0 and every item.
pub fn scan_reply(items: Vec<Vec<u8>>) -> Frame {
    Frame::Array(vec![
        Frame::Bulk(b"0".to_vec()),
        Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
    ])
}

pub fn not_float() -> Frame {
    Frame::err("ERR value is not a valid float")
}

pub const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";

pub fn wrong_type() -> Frame {
    Frame::err(WRONGTYPE)
}

pub fn syntax_error() -> Frame {
    Frame::err("ERR syntax error")
}

pub fn not_integer() -> Frame {
    Frame::err("ERR value is not an integer or out of range")
}

/// Parse an integer exactly like Redis (`string2ll`): optional `-`, digits,
/// no `+`, no spaces, no leading zeros, must fit in i64.
pub fn parse_i64(b: &[u8]) -> Option<i64> {
    let digits = b.strip_prefix(b"-").unwrap_or(b);
    let ok = match digits {
        [] => false,
        [b'0'] => b.len() == 1, // "0" yes, "-0" no
        [first, rest @ ..] => (b'1'..=b'9').contains(first) && rest.iter().all(u8::is_ascii_digit),
    };
    if !ok {
        return None;
    }
    std::str::from_utf8(b).ok()?.parse().ok()
}

/// Parse a float the way INCRBYFLOAT accepts it: finite, no spaces.
pub fn parse_f64(b: &[u8]) -> Option<f64> {
    let s = std::str::from_utf8(b).ok()?;
    if s.is_empty() || s.trim() != s {
        return None;
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite())
}

/// Case-insensitive ASCII comparison against an option name.
pub fn is(arg: &[u8], name: &str) -> bool {
    arg.eq_ignore_ascii_case(name.as_bytes())
}

/// When a key should expire, worked out from a command argument.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Deadline {
    At(Instant),
    /// The time is already past: the key should be deleted now.
    Past,
}

/// How an expiry argument is expressed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TimeUnit {
    RelSeconds,
    RelMillis,
    UnixSeconds,
    UnixMillis,
}

/// Turn `n` in `unit` into a deadline. `None` means the value is out of
/// range (overflow), which callers report as "invalid expire time".
pub fn deadline(now: Instant, unit: TimeUnit, n: i64) -> Option<Deadline> {
    let ms = match unit {
        TimeUnit::RelSeconds | TimeUnit::UnixSeconds => n.checked_mul(1000)?,
        TimeUnit::RelMillis | TimeUnit::UnixMillis => n,
    };
    let rel_ms = match unit {
        TimeUnit::RelSeconds | TimeUnit::RelMillis => ms,
        TimeUnit::UnixSeconds | TimeUnit::UnixMillis => ms.checked_sub(unix_ms())?,
    };
    if rel_ms <= 0 {
        return Some(Deadline::Past);
    }
    let rel = Duration::from_millis(u64::try_from(rel_ms).ok()?);
    now.checked_add(rel).map(Deadline::At)
}

pub fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Milliseconds from `now` until `t` (0 if already past).
pub fn ms_until(now: Instant, t: Instant) -> i64 {
    i64::try_from(t.saturating_duration_since(now).as_millis()).unwrap_or(i64::MAX)
}

pub fn invalid_expire(cmd: &str) -> Frame {
    Frame::err(format!("ERR invalid expire time in '{cmd}' command"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Settings, StartupConfig};
    use ferrite_store::Db;
    use std::net::SocketAddr;

    pub(crate) fn server() -> Server {
        let cfg = StartupConfig::default();
        Server::new(Db::new(), Settings::new(&cfg.settings).unwrap(), cfg.port)
    }

    /// Run `line` many times through the parser and `execute`, the way a
    /// connection does, and return the allocations of the measured rounds.
    fn allocations_for(srv: &Server, sess: &mut Session, line: &str) -> u64 {
        let args: Vec<&str> = line.split(' ').collect();
        let mut wire = format!("*{}\r\n", args.len());
        for a in &args {
            wire.push_str(&format!("${}\r\n{a}\r\n", a.len()));
        }
        let wire = wire.into_bytes();
        let mut parser = ferrite_proto::Parser::new();
        let mut out = Vec::with_capacity(64 * 1024);
        let mut round = |out: &mut Vec<u8>| {
            out.clear();
            let used = parser.parse_next(&wire).unwrap();
            assert_eq!(used, wire.len());
            with_args(&wire, parser.ranges(), |a| {
                execute(
                    &mut Ctx {
                        srv,
                        sess: &mut *sess,
                    },
                    a,
                    out,
                )
            });
        };
        // Warm up: create the key, size the buffers, build the lookup table.
        for _ in 0..10 {
            round(&mut out);
        }
        let before = crate::alloc_count::allocations();
        for _ in 0..1000 {
            round(&mut out);
        }
        crate::alloc_count::allocations() - before
    }

    /// Not a test of behaviour: prints nanoseconds per command for the
    /// in-process path (parse + execute + encode), with no sockets. Run with
    /// `cargo test --release -p ferrite-server hot_path_cost -- --ignored --nocapture`.
    #[test]
    #[ignore = "micro-benchmark"]
    fn hot_path_cost() {
        let srv = server();
        let mut sess = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        let keys: usize = std::env::var("KEYS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(100_000);
        for (name, make) in [
            (
                "SET",
                (|k| format!("*3\r\n$3\r\nSET\r\n$16\r\nkey:{k:012}\r\n$3\r\nxxx\r\n"))
                    as fn(usize) -> String,
            ),
            ("GET", |k| {
                format!("*2\r\n$3\r\nGET\r\n$16\r\nkey:{k:012}\r\n")
            }),
            ("INCR", |k| {
                format!("*2\r\n$4\r\nINCR\r\n$16\r\nctr:{k:012}\r\n")
            }),
        ] {
            let mut wire = Vec::new();
            for k in 0..keys {
                wire.extend_from_slice(make(k.wrapping_mul(7919) % keys).as_bytes());
            }
            let mut parser = ferrite_proto::Parser::new();
            let mut out = Vec::with_capacity(1 << 20);
            let mut best = f64::MAX;
            for _ in 0..20 {
                let start = std::time::Instant::now();
                let mut pos = 0;
                while pos < wire.len() {
                    let pending = &wire[pos..];
                    let used = parser.parse_next(pending).unwrap();
                    with_args(pending, parser.ranges(), |a| {
                        execute(
                            &mut Ctx {
                                srv: &srv,
                                sess: &mut sess,
                            },
                            a,
                            &mut out,
                        )
                    });
                    pos += used;
                    if out.len() > 60_000 {
                        out.clear();
                    }
                }
                best = best.min(start.elapsed().as_nanos() as f64 / keys as f64);
            }
            let mut parse_only = f64::MAX;
            for _ in 0..20 {
                let start = std::time::Instant::now();
                let mut pos = 0;
                while pos < wire.len() {
                    pos += parser.parse_next(&wire[pos..]).unwrap();
                }
                parse_only = parse_only.min(start.elapsed().as_nanos() as f64 / keys as f64);
            }
            // The same work in batches of 16 with the keys announced
            // first, as the connection does for pipelined commands.
            let mut batched = f64::MAX;
            let mut starts: Vec<(usize, usize)> = Vec::new();
            let mut ranges: Vec<(usize, usize)> = Vec::new();
            for _ in 0..20 {
                let start = std::time::Instant::now();
                let mut pos = 0;
                while pos < wire.len() {
                    starts.clear();
                    ranges.clear();
                    while starts.len() < 16 && pos < wire.len() {
                        let pending = &wire[pos..];
                        let used = parser.parse_next(pending).unwrap();
                        starts.push((pos, ranges.len()));
                        ranges.extend_from_slice(parser.ranges());
                        pos += used;
                    }
                    let keys: Vec<&[u8]> = starts
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &(at, first))| {
                            let end = starts.get(i + 1).map_or(ranges.len(), |n| n.1);
                            ranges[first..end].get(1).map(|&(a, b)| &wire[at..][a..b])
                        })
                        .collect();
                    srv.db.prefetch_batch(&keys);
                    for (i, &(at, first)) in starts.iter().enumerate() {
                        let end = starts.get(i + 1).map_or(ranges.len(), |n| n.1);
                        with_args(&wire[at..], &ranges[first..end], |a| {
                            execute(
                                &mut Ctx {
                                    srv: &srv,
                                    sess: &mut sess,
                                },
                                a,
                                &mut out,
                            )
                        });
                    }
                    if out.len() > 60_000 {
                        out.clear();
                    }
                }
                batched = batched.min(start.elapsed().as_nanos() as f64 / keys as f64);
            }
            println!(
                "{name}: {best:.0} ns per command ({batched:.0} batched), of which parsing {parse_only:.0}"
            );
        }
    }

    #[test]
    fn hot_commands_do_not_allocate() {
        let srv = server();
        let mut sess = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        for line in [
            "SET user:1 hello-world",
            "GET user:1",
            "GET missing",
            "INCR counter",
            "INCRBY counter 5",
            "DECR counter",
            "EXISTS user:1 counter",
            "MGET user:1 counter missing",
            "MSET user:1 a counter 7 user:2 bb",
            "PING",
        ] {
            assert_eq!(allocations_for(&srv, &mut sess, line), 0, "{line}");
        }
    }

    pub(crate) fn run(srv: &Server, sess: &mut Session, line: &str) -> Frame {
        let args: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
        let mut out = Vec::new();
        execute(&mut Ctx { srv, sess }, &args, &mut out);
        let (frame, used) = decode(&out);
        assert_eq!(used, out.len(), "exactly one reply expected");
        frame
    }

    /// Decode one RESP2 reply (test helper).
    pub(crate) fn decode(b: &[u8]) -> (Frame, usize) {
        let line_end = b.windows(2).position(|w| w == b"\r\n").unwrap();
        let line = std::str::from_utf8(&b[1..line_end]).unwrap();
        let next = line_end + 2;
        match b[0] {
            b'+' => (Frame::Simple(line.into()), next),
            b'-' => (Frame::Error(line.into()), next),
            b':' => (Frame::Integer(line.parse().unwrap()), next),
            b'$' if line == "-1" => (Frame::Null, next),
            b'$' => {
                let n: usize = line.parse().unwrap();
                (Frame::Bulk(b[next..next + n].to_vec()), next + n + 2)
            }
            b'*' if line == "-1" => (Frame::NullArray, next),
            b'*' => {
                let n: usize = line.parse().unwrap();
                let mut pos = next;
                let mut items = Vec::new();
                for _ in 0..n {
                    let (f, used) = decode(&b[pos..]);
                    items.push(f);
                    pos += used;
                }
                (Frame::Array(items), pos)
            }
            other => panic!("bad reply byte {other}"),
        }
    }

    fn session(srv: &Server) -> Session {
        srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)))
    }

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn strict_integers() {
        assert_eq!(parse_i64(b"42"), Some(42));
        assert_eq!(parse_i64(b"-42"), Some(-42));
        assert_eq!(parse_i64(b"0"), Some(0));
        for bad in [
            &b"+1"[..],
            b"-0",
            b"01",
            b" 1",
            b"1 ",
            b"",
            b"-",
            b"1e3",
            b"9223372036854775808",
        ] {
            assert_eq!(parse_i64(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn lookup_is_case_insensitive_and_bounded() {
        assert!(lookup(b"GeT").is_some());
        assert!(lookup(b"nope").is_none());
        assert!(lookup(&[b'a'; 100]).is_none());
    }

    #[test]
    fn huge_expire_is_an_error_not_a_panic() {
        let srv = server();
        let mut s = session(&srv);
        assert_eq!(run(&srv, &mut s, "SET k v"), Frame::ok());
        assert_eq!(
            run(&srv, &mut s, "EXPIRE k 9223372036854775807"),
            invalid_expire("expire")
        );
        assert_eq!(
            run(&srv, &mut s, "SET k v EX 9223372036854775807"),
            invalid_expire("set")
        );
        assert_eq!(run(&srv, &mut s, "GET k"), bulk("v"));
    }

    #[test]
    fn unknown_command_text_is_bounded() {
        let srv = server();
        let mut s = session(&srv);
        let long = "x".repeat(10_000);
        let Frame::Error(msg) = run(&srv, &mut s, &long) else {
            panic!("expected error");
        };
        assert!(msg.len() < 300);
    }

    #[test]
    fn auth_gate() {
        let srv = server();
        srv.settings
            .store(&crate::config::InitialSettings {
                requirepass: Some(b"pw".to_vec()),
                ..srv.settings.snapshot()
            })
            .unwrap();
        let mut s = session(&srv);
        assert_eq!(
            run(&srv, &mut s, "GET k"),
            Frame::err("NOAUTH Authentication required.")
        );
        assert!(
            matches!(run(&srv, &mut s, "AUTH nope"), Frame::Error(e) if e.starts_with("WRONGPASS"))
        );
        assert_eq!(run(&srv, &mut s, "AUTH pw"), Frame::ok());
        assert_eq!(run(&srv, &mut s, "GET k"), Frame::Null);
    }

    #[test]
    fn maxmemory_noeviction_refuses_writes() {
        let srv = server();
        let mut s = session(&srv);
        srv.settings
            .store(&crate::config::InitialSettings {
                maxmemory: 1000,
                ..srv.settings.snapshot()
            })
            .unwrap();
        let big = "v".repeat(2000);
        assert_eq!(run(&srv, &mut s, &format!("SET a {big}")), Frame::ok());
        assert!(matches!(run(&srv, &mut s, "SET b 1"), Frame::Error(e) if e.starts_with("OOM")));
        // Reads and deletes still work.
        assert_eq!(run(&srv, &mut s, "DEL a"), Frame::Integer(1));
        assert_eq!(run(&srv, &mut s, "SET b 1"), Frame::ok());
    }

    #[test]
    fn allkeys_lfu_keeps_the_keys_clients_read() {
        let srv = server();
        let mut s = session(&srv);
        assert_eq!(
            run(&srv, &mut s, "CONFIG SET maxmemory-policy allkeys-lfu"),
            Frame::ok()
        );
        for i in 0..200 {
            run(&srv, &mut s, &format!("SET hot:{i} {}", "v".repeat(100)));
        }
        for _ in 0..50 {
            for i in 0..200 {
                run(&srv, &mut s, &format!("GET hot:{i}"));
            }
        }
        // Cap memory at what is used now, then write as much again.
        let used = srv.db.used_memory_exact();
        assert_eq!(
            run(&srv, &mut s, &format!("CONFIG SET maxmemory {used}")),
            Frame::ok()
        );
        for i in 0..200 {
            let r = run(&srv, &mut s, &format!("SET cold:{i} {}", "v".repeat(100)));
            assert_eq!(r, Frame::ok());
        }
        let hot = (0..200)
            .filter(|i| run(&srv, &mut s, &format!("EXISTS hot:{i}")) == Frame::Integer(1))
            .count();
        // New keys start with a low count, so they go first: most of the
        // keys that were read survive a whole keyspace's worth of writes.
        assert!(hot >= 150, "only {hot} of 200 read keys survived");
    }
}
