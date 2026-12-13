//! Blocking pops: BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BLMPOP, BZPOPMIN,
//! BZPOPMAX and BZMPOP.
//!
//! Each tries its non-blocking twin. If that finds nothing, the
//! connection waits (see [`crate::blocking`]) and the command runs again
//! when one of its keys is written or its timeout runs out. Inside
//! MULTI, and while the log is replayed, nothing waits: an empty result
//! is the null reply at once, as in Redis.

use std::time::{Duration, Instant};

use ferrite_proto::Frame;

use super::{Ctx, lists, parse_i64, zsets};

/// When the wait ends: `None` waits forever (timeout 0).
fn deadline(cx: &mut Ctx<'_>, timeout: &[u8]) -> Result<Option<Instant>, Frame> {
    if let Some(d) = cx.sess.retry.take() {
        return Ok(d);
    }
    let secs = std::str::from_utf8(timeout)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|f| f.is_finite())
        .ok_or_else(|| Frame::err("ERR timeout is not a float or out of range"))?;
    if secs < 0.0 {
        return Err(Frame::err("ERR timeout is negative"));
    }
    if secs == 0.0 {
        return Ok(None);
    }
    Duration::try_from_secs_f64(secs)
        .ok()
        .and_then(|d| Instant::now().checked_add(d))
        .map(Some)
        .ok_or_else(|| Frame::err("ERR timeout is out of range"))
}

/// Reply with what `attempt` finds, or make the connection wait for a
/// write to `keys`. `attempt` gives `None` when there is nothing to pop.
fn pop_or_wait(
    cx: &mut Ctx<'_>,
    a: &[&[u8]],
    keys: &[&[u8]],
    timeout: &[u8],
    timed_out: Frame,
    out: &mut Vec<u8>,
    mut attempt: impl FnMut(&mut Ctx<'_>) -> Option<Frame>,
) {
    let resp3 = cx.sess.resp3;
    let deadline = match deadline(cx, timeout) {
        Ok(d) => d,
        Err(e) => return e.encode_as(out, resp3),
    };
    if let Some(f) = attempt(cx) {
        return f.encode_as(out, resp3);
    }
    let expired = deadline.is_some_and(|d| Instant::now() >= d);
    let may_wait = !expired && !cx.sess.in_exec && !cx.sess.replaying && cx.sess.multi.is_none();
    let Some(home) = cx.sess.home.clone().filter(|_| may_wait) else {
        return timed_out.encode_as(out, resp3);
    };
    let blocked = cx.srv.blocking.wait(home, cx.sess.id, keys, a, deadline);
    // A write that landed before the wait began woke no one: look again.
    if let Some(f) = attempt(cx) {
        drop(blocked);
        return f.encode_as(out, resp3);
    }
    cx.sess.blocked = Some(blocked);
}

/// Pop from the first non-empty list: `[key, value]`.
fn list_pop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>, name: &'static [u8]) {
    let (Some((timeout, keys)), true) = (a.get(1..).and_then(<[_]>::split_last), a.len() >= 3)
    else {
        return super::syntax_error().encode(out);
    };
    pop_or_wait(cx, a, keys, timeout, Frame::NullArray, out, |cx| {
        for key in keys {
            match if name == b"lpop" {
                lists::lpop(cx, &[name, key])
            } else {
                lists::rpop(cx, &[name, key])
            } {
                Frame::Null => {}
                Frame::Bulk(v) => {
                    return Some(Frame::Array(vec![
                        Frame::Bulk(key.to_vec()),
                        Frame::Bulk(v),
                    ]));
                }
                other => return Some(other),
            }
        }
        None
    });
}

pub fn blpop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    list_pop(cx, a, out, b"lpop");
}

pub fn brpop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    list_pop(cx, a, out, b"rpop");
}

/// BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
pub fn blmove(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, src, dst, from, to, timeout] = a else {
        return super::syntax_error().encode(out);
    };
    let args = [b"lmove".as_slice(), src, dst, from, to];
    pop_or_wait(
        cx,
        a,
        &[src],
        timeout,
        Frame::NullArray,
        out,
        |cx| match lists::lmove(cx, &args) {
            Frame::Null => None,
            f => Some(f),
        },
    );
}

/// BRPOPLPUSH source destination timeout
pub fn brpoplpush(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, src, dst, timeout] = a else {
        return super::syntax_error().encode(out);
    };
    let args = [b"lmove".as_slice(), src, dst, b"RIGHT", b"LEFT"];
    pop_or_wait(
        cx,
        a,
        &[src],
        timeout,
        Frame::NullArray,
        out,
        |cx| match lists::lmove(cx, &args) {
            Frame::Null => None,
            f => Some(f),
        },
    );
}

/// The keys of `timeout numkeys key... rest`, if numkeys is valid.
fn numbered_keys<'a>(a: &'a [&'a [u8]]) -> &'a [&'a [u8]] {
    a.get(2)
        .and_then(|n| parse_i64(n))
        .and_then(|n| usize::try_from(n).ok())
        .and_then(|n| a.get(3..3 + n))
        .unwrap_or_default()
}

/// BLMPOP timeout numkeys key... LEFT|RIGHT [COUNT n]
pub fn blmpop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, timeout, rest @ ..] = a else {
        return super::syntax_error().encode(out);
    };
    let mut args: Vec<&[u8]> = Vec::with_capacity(a.len());
    args.push(b"lmpop");
    args.extend_from_slice(rest);
    pop_or_wait(
        cx,
        a,
        numbered_keys(a),
        timeout,
        Frame::NullArray,
        out,
        |cx| match lists::lmpop(cx, &args) {
            Frame::NullArray => None,
            f => Some(f),
        },
    );
}

/// Pop the lowest or highest member of the first non-empty sorted set:
/// `[key, member, score]`.
fn zset_pop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>, name: &'static [u8]) {
    let (Some((timeout, keys)), true) = (a.get(1..).and_then(<[_]>::split_last), a.len() >= 3)
    else {
        return super::syntax_error().encode(out);
    };
    pop_or_wait(cx, a, keys, timeout, Frame::NullArray, out, |cx| {
        for key in keys {
            let popped = if name == b"zpopmin" {
                zsets::zpopmin(cx, &[name, key])
            } else {
                zsets::zpopmax(cx, &[name, key])
            };
            match popped {
                Frame::Array(items) if items.is_empty() => {}
                Frame::Array(items) => {
                    let mut reply = vec![Frame::Bulk(key.to_vec())];
                    reply.extend(items);
                    return Some(Frame::Array(reply));
                }
                other => return Some(other),
            }
        }
        None
    });
}

pub fn bzpopmin(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    zset_pop(cx, a, out, b"zpopmin");
}

pub fn bzpopmax(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    zset_pop(cx, a, out, b"zpopmax");
}

/// BZMPOP timeout numkeys key... MIN|MAX [COUNT n]
pub fn bzmpop(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, timeout, rest @ ..] = a else {
        return super::syntax_error().encode(out);
    };
    let mut args: Vec<&[u8]> = Vec::with_capacity(a.len());
    args.push(b"zmpop");
    args.extend_from_slice(rest);
    pop_or_wait(
        cx,
        a,
        numbered_keys(a),
        timeout,
        Frame::NullArray,
        out,
        |cx| match zsets::zmpop(cx, &args) {
            Frame::NullArray => None,
            f => Some(f),
        },
    );
}
