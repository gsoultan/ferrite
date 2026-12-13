//! String and counter commands.

use ferrite_proto::{Frame, MAX_BULK_LEN, reply};
use ferrite_store::ShardGuard;

use super::{
    Ctx, Deadline, TimeUnit, WRONGTYPE, deadline, invalid_expire, is, not_integer, parse_f64,
    parse_i64, syntax_error, wrong_type,
};

fn too_large() -> Frame {
    Frame::err("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
}

/// Store `value` under `key` with an optional deadline; a past deadline
/// deletes the key instead.
fn store(g: &mut ShardGuard<'_>, key: &[u8], value: Vec<u8>, when: Option<Deadline>) {
    match when {
        Some(Deadline::Past) => {
            g.remove(key);
        }
        Some(Deadline::At(t)) => {
            g.insert(key.to_vec(), value, Some(t));
        }
        None => {
            g.insert(key.to_vec(), value, None);
        }
    }
}

pub fn get(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key] = a else {
        return syntax_error().encode(out);
    };
    // Copy the value straight from the store into the output buffer.
    match cx.srv.db.lock(key).get_string(key) {
        Ok(Some(e)) => reply::bulk(out, e.value()),
        Ok(None) => super::null(cx, out),
        Err(_) => reply::error(out, WRONGTYPE),
    }
}

#[derive(PartialEq)]
enum Cond {
    Always,
    Nx,
    Xx,
}

enum Ttl {
    None,
    Keep,
    In(TimeUnit, i64),
}

/// SET key value [NX | XX] [GET] [EX s | PX ms | EXAT ts | PXAT ms | KEEPTTL]
pub fn set(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    // Plain `SET key value` is the hot path: no options, no allocation when
    // overwriting an existing key.
    if let [_, key, value] = a {
        cx.srv.db.lock(key).put(key, value, None);
        return reply::ok(out);
    }
    set_with_options(cx, a).encode(out);
}

fn set_with_options(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, value, opts @ ..] = a else {
        return syntax_error();
    };
    let mut cond = Cond::Always;
    let mut want_old = false;
    let mut ttl = Ttl::None;
    let mut i = 0;
    while let Some(opt) = opts.get(i) {
        if is(opt, "NX") && cond == Cond::Always {
            cond = Cond::Nx;
        } else if is(opt, "XX") && cond == Cond::Always {
            cond = Cond::Xx;
        } else if is(opt, "GET") && !want_old {
            want_old = true;
        } else if is(opt, "KEEPTTL") && matches!(ttl, Ttl::None) {
            ttl = Ttl::Keep;
        } else if let (Some(unit), Ttl::None) = (ttl_unit(opt), &ttl) {
            let Some(n) = opts.get(i + 1) else {
                return syntax_error();
            };
            let Some(n) = parse_i64(n) else {
                return not_integer();
            };
            if n <= 0 {
                return invalid_expire("set");
            }
            ttl = Ttl::In(unit, n);
            i += 1;
        } else {
            return syntax_error();
        }
        i += 1;
    }

    let mut g = cx.srv.db.lock(key);
    let now = g.now();
    let when = match ttl {
        Ttl::In(unit, n) => match deadline(now, unit, n) {
            Some(d) => Some(d),
            None => return invalid_expire("set"),
        },
        _ => None,
    };
    if want_old && g.get_string(key).is_err() {
        return wrong_type();
    }
    let old = g.get(key).map(|e| e.to_owned());
    let allowed = match cond {
        Cond::Always => true,
        Cond::Nx => old.is_none(),
        Cond::Xx => old.is_some(),
    };
    if allowed {
        let when = match ttl {
            Ttl::Keep => old.as_ref().and_then(|e| e.expires_at()).map(Deadline::At),
            _ => when,
        };
        store(&mut g, key, value.to_vec(), when);
    }
    match (want_old, allowed) {
        (true, _) => old.map_or(Frame::Null, |e| Frame::Bulk(e.value().to_vec())),
        (false, true) => Frame::ok(),
        (false, false) => Frame::Null,
    }
}

fn ttl_unit(opt: &[u8]) -> Option<TimeUnit> {
    if is(opt, "EX") {
        Some(TimeUnit::RelSeconds)
    } else if is(opt, "PX") {
        Some(TimeUnit::RelMillis)
    } else if is(opt, "EXAT") {
        Some(TimeUnit::UnixSeconds)
    } else if is(opt, "PXAT") {
        Some(TimeUnit::UnixMillis)
    } else {
        None
    }
}

pub fn setnx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, value] = a else {
        return syntax_error();
    };
    let mut g = cx.srv.db.lock(key);
    if g.contains(key) {
        return Frame::Integer(0);
    }
    g.insert(key.to_vec(), value.to_vec(), None);
    Frame::Integer(1)
}

fn setex_with(cx: &mut Ctx<'_>, a: &[&[u8]], unit: TimeUnit, name: &str) -> Frame {
    let [_, key, amount, value] = a else {
        return syntax_error();
    };
    let Some(n) = parse_i64(amount) else {
        return not_integer();
    };
    if n <= 0 {
        return invalid_expire(name);
    }
    let mut g = cx.srv.db.lock(key);
    let Some(when) = deadline(g.now(), unit, n) else {
        return invalid_expire(name);
    };
    store(&mut g, key, value.to_vec(), Some(when));
    Frame::ok()
}

pub fn setex(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    setex_with(cx, a, TimeUnit::RelSeconds, "setex")
}

pub fn psetex(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    setex_with(cx, a, TimeUnit::RelMillis, "psetex")
}

pub fn getset(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, value] = a else {
        return syntax_error();
    };
    let mut g = cx.srv.db.lock(key);
    if g.get_string(key).is_err() {
        return wrong_type();
    }
    let old = g.insert(key.to_vec(), value.to_vec(), None);
    old.map_or(Frame::Null, |e| Frame::Bulk(e.value().to_vec()))
}

pub fn getdel(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let mut g = cx.srv.db.lock(key);
    if g.get_string(key).is_err() {
        return wrong_type();
    }
    let old = g.remove(key);
    old.map_or(Frame::Null, |e| Frame::Bulk(e.value().to_vec()))
}

/// GETEX key [EX s | PX ms | EXAT ts | PXAT ms | PERSIST]
pub fn getex(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, opts @ ..] = a else {
        return syntax_error();
    };
    enum Change {
        Keep,
        Persist,
        In(TimeUnit, i64),
    }
    let change = match opts {
        [] => Change::Keep,
        [p] if is(p, "PERSIST") => Change::Persist,
        [o, n] => {
            let Some(unit) = ttl_unit(o) else {
                return syntax_error();
            };
            let Some(n) = parse_i64(n) else {
                return not_integer();
            };
            if n <= 0 {
                return invalid_expire("getex");
            }
            Change::In(unit, n)
        }
        _ => return syntax_error(),
    };
    let mut g = cx.srv.db.lock(key);
    let value = match g.get_string(key) {
        Ok(Some(e)) => e.value().to_vec(),
        Ok(None) => return Frame::Null,
        Err(_) => return wrong_type(),
    };
    match change {
        Change::Keep => {}
        Change::Persist => {
            g.set_expiry(key, None);
        }
        Change::In(unit, n) => match deadline(g.now(), unit, n) {
            None => return invalid_expire("getex"),
            Some(Deadline::Past) => {
                g.remove(key);
            }
            Some(Deadline::At(t)) => {
                g.set_expiry(key, Some(t));
            }
        },
    }
    Frame::Bulk(value)
}

pub fn mget(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let keys = a.get(1..).unwrap_or_default();
    reply::array_len(out, keys.len());
    for k in keys {
        match cx.srv.db.lock(k).get_string(k) {
            Ok(Some(e)) => reply::bulk(out, e.value()),
            _ => super::null(cx, out),
        }
    }
}

/// Key/value pairs after the command name, or `None` if the count is odd.
fn pairs<'a>(a: &[&'a [u8]]) -> Option<Vec<(&'a [u8], &'a [u8])>> {
    let rest = a.get(1..).unwrap_or_default();
    if rest.is_empty() || rest.len() % 2 != 0 {
        return None;
    }
    Some(
        rest.as_chunks::<2>()
            .0
            .iter()
            .map(|&[k, v]| (k, v))
            .collect(),
    )
}

pub fn mset(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let kv = a.get(1..).unwrap_or_default();
    if kv.is_empty() || kv.len() % 2 != 0 {
        return super::wrong_args("mset").encode(out);
    }
    cx.srv.db.put_many(kv);
    reply::ok(out);
}

pub fn msetnx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let Some(kv) = pairs(a) else {
        return super::wrong_args("msetnx");
    };
    let mut m = cx.srv.db.lock_many(kv.iter().map(|(k, _)| *k));
    let any_exists = kv
        .iter()
        .any(|(k, _)| m.shard(k).is_some_and(|g| g.contains(k)));
    if any_exists {
        return Frame::Integer(0);
    }
    for (k, v) in kv {
        if let Some(g) = m.shard(k) {
            g.insert(k.to_vec(), v.to_vec(), None);
        }
    }
    Frame::Integer(1)
}

pub fn append(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, data] = a else {
        return syntax_error();
    };
    let mut g = cx.srv.db.lock(key);
    let current = match g.get_string(key) {
        Ok(e) => e.map_or(0, |e| e.value().len()),
        Err(_) => return wrong_type(),
    };
    if current + data.len() > MAX_BULK_LEN {
        return too_large();
    }
    let len = match g.append(key, data) {
        Some(len) => len,
        None => {
            g.insert(key.to_vec(), data.to_vec(), None);
            data.len()
        }
    };
    Frame::Integer(i64::try_from(len).unwrap_or(i64::MAX))
}

pub fn strlen(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let len = match cx.srv.db.lock(key).get_string(key) {
        Ok(e) => e.map_or(0, |e| e.value().len()),
        Err(_) => return wrong_type(),
    };
    Frame::Integer(i64::try_from(len).unwrap_or(i64::MAX))
}

pub fn getrange(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, start, end] = a else {
        return syntax_error();
    };
    let (Some(start), Some(end)) = (parse_i64(start), parse_i64(end)) else {
        return not_integer();
    };
    let mut g = cx.srv.db.lock(key);
    let e = match g.get_string(key) {
        Ok(Some(e)) => e,
        Ok(None) => return Frame::Bulk(Vec::new()),
        Err(_) => return wrong_type(),
    };
    let v = e.value();
    let len = i64::try_from(v.len()).unwrap_or(i64::MAX);
    if len == 0 || (start < 0 && end < 0 && start > end) {
        return Frame::Bulk(Vec::new());
    }
    let norm = |i: i64| if i < 0 { (i + len).max(0) } else { i };
    let (s, e) = (norm(start), norm(end).min(len - 1));
    if s > e {
        return Frame::Bulk(Vec::new());
    }
    let (s, e) = (
        usize::try_from(s).unwrap_or(0),
        usize::try_from(e).unwrap_or(0),
    );
    Frame::Bulk(v.get(s..=e).unwrap_or_default().to_vec())
}

pub fn setrange(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, offset, data] = a else {
        return syntax_error();
    };
    let Some(offset) = parse_i64(offset) else {
        return not_integer();
    };
    let Ok(offset) = usize::try_from(offset) else {
        return Frame::err("ERR offset is out of range");
    };
    let mut g = cx.srv.db.lock(key);
    let current = match g.get_string(key) {
        Ok(e) => e.map_or(0, |e| e.value().len()),
        Err(_) => return wrong_type(),
    };
    if data.is_empty() {
        return Frame::Integer(i64::try_from(current).unwrap_or(i64::MAX));
    }
    let Some(end) = offset
        .checked_add(data.len())
        .filter(|&e| e <= MAX_BULK_LEN)
    else {
        return too_large();
    };
    let len = match g.set_range(key, offset, data) {
        Some(len) => len,
        None => {
            let mut v = vec![0; end];
            if let Some(dst) = v.get_mut(offset..end) {
                dst.copy_from_slice(data);
            }
            g.insert(key.to_vec(), v, None);
            end
        }
    };
    Frame::Integer(i64::try_from(len).unwrap_or(i64::MAX))
}

/// Add `delta` to the integer at `key`, creating it as 0 if missing.
/// The new number is written into the existing value buffer, so a counter
/// that is already stored is updated without allocating.
fn incr_by(cx: &mut Ctx<'_>, key: &[u8], delta: i64, out: &mut Vec<u8>) {
    let mut g = cx.srv.db.lock(key);
    let current = match g.get_string(key) {
        Ok(None) => 0,
        Ok(Some(e)) => match parse_i64(e.value()) {
            Some(n) => n,
            None => return not_integer().encode(out),
        },
        Err(_) => return reply::error(out, WRONGTYPE),
    };
    let Some(next) = current.checked_add(delta) else {
        return reply::error(out, "ERR increment or decrement would overflow");
    };
    // Format the number once, at the end of the reply buffer, and store
    // that text: no scratch allocation.
    let start = out.len();
    reply::push_i64(out, next);
    let digits = out.get(start..).unwrap_or_default();
    if !g.set_value(key, digits) {
        g.put(key, digits, None);
    }
    out.truncate(start);
    reply::int(out, next);
}

pub fn incr(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    match a {
        [_, key] => incr_by(cx, key, 1, out),
        _ => syntax_error().encode(out),
    }
}

pub fn decr(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    match a {
        [_, key] => incr_by(cx, key, -1, out),
        _ => syntax_error().encode(out),
    }
}

pub fn incrby(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key, delta] = a else {
        return syntax_error().encode(out);
    };
    match parse_i64(delta) {
        Some(d) => incr_by(cx, key, d, out),
        None => not_integer().encode(out),
    }
}

pub fn decrby(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key, delta] = a else {
        return syntax_error().encode(out);
    };
    match parse_i64(delta).map(i64::checked_neg) {
        Some(Some(d)) => incr_by(cx, key, d, out),
        Some(None) => reply::error(out, "ERR decrement would overflow"),
        None => not_integer().encode(out),
    }
}

pub fn incrbyfloat(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, delta] = a else {
        return syntax_error();
    };
    let Some(delta) = parse_f64(delta) else {
        return Frame::err("ERR value is not a valid float");
    };
    let mut g = cx.srv.db.lock(key);
    let current = match g.get_string(key) {
        Ok(None) => 0.0,
        Ok(Some(e)) => match parse_f64(e.value()) {
            Some(f) => f,
            None => return Frame::err("ERR value is not a valid float"),
        },
        Err(_) => return wrong_type(),
    };
    let next = current + delta;
    if !next.is_finite() {
        return Frame::err("ERR increment would produce NaN or Infinity");
    }
    let text = format_float(next).into_bytes();
    if !g.set_value(key, &text) {
        g.insert(key.to_vec(), text.clone(), None);
    }
    Frame::Bulk(text)
}

/// Format like Redis INCRBYFLOAT: up to 17 significant digits, no
/// trailing zeros, no exponent for ordinary magnitudes.
pub fn format_float(f: f64) -> String {
    if f == 0.0 {
        return "0".into();
    }
    let exp = f.abs().log10().floor();
    if !(-5.0..17.0).contains(&exp) {
        return format!("{f:e}");
    }
    // 17 significant digits can show binary noise (0.1 + 0.2); 15 hides it.
    let decimals = (14.0 - exp).max(0.0) as usize;
    let s = format!("{f:.decimals$}");
    if s.contains('.') {
        s.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::format_float;
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    macro_rules! check {
        ($srv:expr, $sess:expr, $($line:expr => $want:expr),* $(,)?) => {
            $( assert_eq!(run(&$srv, &mut $sess, $line), $want, "{}", $line); )*
        };
    }

    #[test]
    fn set_family() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "SET k v NX EX 100" => Frame::ok(),
            "SET k v2 NX" => Frame::Null,
            "TTL k" => Frame::Integer(100),
            "SET k v3 XX KEEPTTL" => Frame::ok(),
            "TTL k" => Frame::Integer(100),
            "SET k v4 GET" => bulk("v3"),
            "TTL k" => Frame::Integer(-1),
            "SET k v EX 0" => Frame::err("ERR invalid expire time in 'set' command"),
            "SET k v NX XX" => Frame::err("ERR syntax error"),
            "SET k v EX" => Frame::err("ERR syntax error"),
            "SET k v EX abc" => Frame::err("ERR value is not an integer or out of range"),
            "SET k v EXAT 1" => Frame::ok(),
            "GET k" => Frame::Null,
            "SETNX n 1" => Frame::Integer(1),
            "SETNX n 2" => Frame::Integer(0),
            "SETEX t 10 x" => Frame::ok(),
            "TTL t" => Frame::Integer(10),
            "GETSET t y" => bulk("x"),
            "TTL t" => Frame::Integer(-1),
            "GETDEL t" => bulk("y"),
            "GET t" => Frame::Null,
        );
    }

    #[test]
    fn getex_and_multi() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "MSET a 1 b 2 c 3" => Frame::ok(),
            "MGET a b x c" => Frame::Array(vec![bulk("1"), bulk("2"), Frame::Null, bulk("3")]),
            "MSETNX a 9 z 9" => Frame::Integer(0),
            "GET z" => Frame::Null,
            "MSETNX y 1 z 2" => Frame::Integer(1),
            "MSET a" => Frame::err("ERR wrong number of arguments for 'mset' command"),
            "GETEX a EX 50" => bulk("1"),
            "TTL a" => Frame::Integer(50),
            "GETEX a PERSIST" => bulk("1"),
            "TTL a" => Frame::Integer(-1),
            "GETEX missing" => Frame::Null,
        );
    }

    #[test]
    fn ranges_and_append() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "APPEND s Hello" => Frame::Integer(5),
            "APPEND s World" => Frame::Integer(10),
            "STRLEN s" => Frame::Integer(10),
            "GETRANGE s 0 4" => bulk("Hello"),
            "GETRANGE s -5 -1" => bulk("World"),
            "GETRANGE s 5 100" => bulk("World"),
            "GETRANGE s 8 2" => bulk(""),
            "SETRANGE s 5 Redis" => Frame::Integer(10),
            "GET s" => bulk("HelloRedis"),
            "SETRANGE p 3 x" => Frame::Integer(4),
            "GET p" => Frame::Bulk(b"\0\0\0x".to_vec()),
            "SETRANGE s -1 x" => Frame::err("ERR offset is out of range"),
            "SETRANGE s 536870911 xx" => Frame::err("ERR string exceeds maximum allowed size (proto-max-bulk-len)"),
        );
    }

    #[test]
    fn counters() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "INCR n" => Frame::Integer(1),
            "INCRBY n 41" => Frame::Integer(42),
            "DECR n" => Frame::Integer(41),
            "DECRBY n 50" => Frame::Integer(-9),
            "DECRBY n -9223372036854775808" => Frame::err("ERR decrement would overflow"),
            "SET m 9223372036854775807" => Frame::ok(),
            "INCR m" => Frame::err("ERR increment or decrement would overflow"),
            "SET w abc" => Frame::ok(),
            "INCR w" => Frame::err("ERR value is not an integer or out of range"),
            "SET p +5" => Frame::ok(),
            "INCR p" => Frame::err("ERR value is not an integer or out of range"),
            "SET f 10.50" => Frame::ok(),
            "INCRBYFLOAT f 0.1" => bulk("10.6"),
            "INCRBYFLOAT f -5" => bulk("5.6"),
            "INCRBYFLOAT g 3.0e3" => bulk("3000"),
            "INCRBYFLOAT f abc" => Frame::err("ERR value is not a valid float"),
        );
        // TTLs survive INCR.
        check!(srv, s,
            "SET t 1 EX 100" => Frame::ok(),
            "INCR t" => Frame::Integer(2),
            "TTL t" => Frame::Integer(100),
        );
    }

    #[test]
    fn float_format() {
        assert_eq!(format_float(0.1 + 0.2), "0.3");
        assert_eq!(format_float(10.5), "10.5");
        assert_eq!(format_float(-3.0), "-3");
        assert_eq!(format_float(1.0e20), "1e20");
    }
}
