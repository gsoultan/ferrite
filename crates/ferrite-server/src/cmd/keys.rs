//! Key-space and TTL commands.

use ferrite_proto::{Frame, reply};
use ferrite_store::Kind;

use super::{
    Ctx, Deadline, TimeUnit, deadline, invalid_expire, is, ms_until, not_integer, parse_i64,
    syntax_error, unix_ms,
};

fn int(n: usize) -> Frame {
    Frame::Integer(i64::try_from(n).unwrap_or(i64::MAX))
}

fn bulk_array(items: Vec<Vec<u8>>) -> Frame {
    Frame::Array(items.into_iter().map(Frame::Bulk).collect())
}

pub fn del(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let removed = match a {
        // One key: lock just its shard, no bookkeeping.
        [_, key] => usize::from(cx.srv.db.lock(key).delete(key)),
        _ => {
            let keys = a.get(1..).unwrap_or_default();
            let mut m = cx.srv.db.lock_many(keys.iter().copied());
            keys.iter()
                .filter(|k| m.shard(k).is_some_and(|g| g.delete(k)))
                .count()
        }
    };
    reply::int(out, i64::try_from(removed).unwrap_or(i64::MAX));
}

pub fn exists(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let keys = a.get(1..).unwrap_or_default();
    let n = keys
        .iter()
        .filter(|k| cx.srv.db.lock(k).contains(k))
        .count();
    reply::int(out, i64::try_from(n).unwrap_or(i64::MAX));
}

pub fn type_(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let kind = cx.srv.db.lock(key).kind(key);
    Frame::Simple(kind.map_or("none", |k| k.name()).into())
}

fn rename_with(cx: &mut Ctx<'_>, a: &[&[u8]], nx: bool) -> Frame {
    let [_, src, dst] = a else {
        return syntax_error();
    };
    let mut m = cx.srv.db.lock_many([*src, *dst]);
    let Some(exists) = m.shard(src).map(|g| g.contains(src)) else {
        return Frame::err("ERR no such key");
    };
    if !exists {
        return Frame::err("ERR no such key");
    }
    if src == dst {
        return if nx { Frame::Integer(0) } else { Frame::ok() };
    }
    if nx && m.shard(dst).is_some_and(|g| g.contains(dst)) {
        return Frame::Integer(0);
    }
    let Some(entry) = m.shard(src).and_then(|g| g.remove(src)) else {
        return Frame::err("ERR no such key");
    };
    if let Some(g) = m.shard(dst) {
        g.insert_entry(dst, entry);
    }
    if nx { Frame::Integer(1) } else { Frame::ok() }
}

pub fn rename(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    rename_with(cx, a, false)
}

pub fn renamenx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    rename_with(cx, a, true)
}

/// EXPIRE / PEXPIRE / EXPIREAT / PEXPIREAT key n [NX | XX | GT | LT]
fn expire_with(cx: &mut Ctx<'_>, a: &[&[u8]], unit: TimeUnit, name: &str) -> Frame {
    let [_, key, amount, opts @ ..] = a else {
        return syntax_error();
    };
    let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
    for o in opts {
        if is(o, "NX") {
            nx = true;
        } else if is(o, "XX") {
            xx = true;
        } else if is(o, "GT") {
            gt = true;
        } else if is(o, "LT") {
            lt = true;
        } else {
            return Frame::err(format!("ERR Unsupported option {}", super::shorten(o)));
        }
    }
    if nx && (xx || gt || lt) {
        return Frame::err("ERR NX and XX, GT or LT options at the same time are not compatible");
    }
    if gt && lt {
        return Frame::err("ERR GT and LT options at the same time are not compatible");
    }
    let Some(n) = parse_i64(amount) else {
        return not_integer();
    };
    let mut g = cx.srv.db.lock(key);
    let Some(when) = deadline(g.now(), unit, n) else {
        return invalid_expire(name);
    };
    let Some(current) = g.get(key).map(|e| e.expires_at()) else {
        return Frame::Integer(0);
    };
    // For GT/LT a key without a TTL counts as never expiring.
    let new_is_later = match (when, current) {
        (_, None) => false,
        (Deadline::Past, Some(_)) => false,
        (Deadline::At(t), Some(c)) => t > c,
    };
    let new_is_sooner = match (when, current) {
        (_, None) => true,
        (Deadline::Past, Some(_)) => true,
        (Deadline::At(t), Some(c)) => t < c,
    };
    let allowed = (!nx || current.is_none())
        && (!xx || current.is_some())
        && (!gt || new_is_later)
        && (!lt || new_is_sooner);
    if !allowed {
        return Frame::Integer(0);
    }
    match when {
        Deadline::Past => {
            g.remove(key);
        }
        Deadline::At(t) => {
            g.set_expiry(key, Some(t));
        }
    }
    Frame::Integer(1)
}

pub fn expire(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    expire_with(cx, a, TimeUnit::RelSeconds, "expire")
}

pub fn pexpire(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    expire_with(cx, a, TimeUnit::RelMillis, "pexpire")
}

pub fn expireat(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    expire_with(cx, a, TimeUnit::UnixSeconds, "expireat")
}

pub fn pexpireat(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    expire_with(cx, a, TimeUnit::UnixMillis, "pexpireat")
}

pub fn persist(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let mut g = cx.srv.db.lock(key);
    let has_ttl = g.get(key).is_some_and(|e| e.expires_at().is_some());
    if has_ttl {
        g.set_expiry(key, None);
    }
    Frame::Integer(i64::from(has_ttl))
}

/// Remaining TTL in ms: -2 missing, -1 no TTL.
pub(super) fn pttl_of(cx: &mut Ctx<'_>, key: &[u8]) -> i64 {
    let mut g = cx.srv.db.lock(key);
    let now = g.now();
    match g.get(key) {
        None => -2,
        Some(e) => e.expires_at().map_or(-1, |t| ms_until(now, t)),
    }
}

pub fn ttl(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let ms = pttl_of(cx, key);
    // Redis rounds to the nearest second.
    Frame::Integer(if ms < 0 {
        ms
    } else {
        ms.saturating_add(500) / 1000
    })
}

pub fn pttl(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    Frame::Integer(pttl_of(cx, key))
}

pub fn expiretime(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let ms = pttl_of(cx, key);
    Frame::Integer(if ms < 0 {
        ms
    } else {
        unix_ms().saturating_add(ms) / 1000
    })
}

pub fn pexpiretime(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    let ms = pttl_of(cx, key);
    Frame::Integer(if ms < 0 {
        ms
    } else {
        unix_ms().saturating_add(ms)
    })
}

pub fn keys(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, pattern] = a else {
        return syntax_error();
    };
    bulk_array(cx.srv.db.keys(pattern))
}

/// SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]
pub fn scan(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, cursor, opts @ ..] = a else {
        return syntax_error();
    };
    let Some(cursor) = std::str::from_utf8(cursor)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    else {
        return Frame::err("ERR invalid cursor");
    };
    let mut pattern = None;
    // A TYPE no key can have matches nothing.
    let mut kind: Option<Option<Kind>> = None;
    let mut it = opts.iter();
    while let Some(o) = it.next() {
        let Some(v) = it.next() else {
            return syntax_error();
        };
        if is(o, "MATCH") {
            pattern = Some(*v);
        } else if is(o, "COUNT") {
            // COUNT is only a hint; each step returns one shard.
            if !parse_i64(v).is_some_and(|n| n > 0) {
                return syntax_error();
            }
        } else if is(o, "TYPE") {
            kind = Some(
                [Kind::String, Kind::Hash, Kind::List, Kind::Set, Kind::ZSet]
                    .into_iter()
                    .find(|k| is(v, k.name())),
            );
        } else {
            return syntax_error();
        }
    }
    let (next, keys) = match kind {
        Some(None) => (cx.srv.db.scan(cursor, Some(b""), None).0, Vec::new()),
        Some(k) => cx.srv.db.scan(cursor, pattern, k),
        None => cx.srv.db.scan(cursor, pattern, None),
    };
    Frame::Array(vec![
        Frame::Bulk(next.to_string().into_bytes()),
        bulk_array(keys),
    ])
}

pub fn randomkey(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    let seed = cx.sess.next_random();
    cx.srv.db.random_key(seed).map_or(Frame::Null, Frame::Bulk)
}

pub fn dbsize(cx: &mut Ctx<'_>, _a: &[&[u8]]) -> Frame {
    int(cx.srv.db.len())
}

pub fn flush(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    match a.get(1..).unwrap_or_default() {
        [] => {}
        [mode] if is(mode, "ASYNC") || is(mode, "SYNC") => {}
        _ => return syntax_error(),
    }
    cx.srv.db.flush();
    Frame::ok()
}

#[cfg(test)]
mod tests {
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
    fn basics_and_rename() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "SET a 1" => Frame::ok(),
            "EXISTS a b a" => Frame::Integer(2),
            "TYPE a" => Frame::Simple("string".into()),
            "TYPE b" => Frame::Simple("none".into()),
            "RENAME b c" => Frame::err("ERR no such key"),
            "EXPIRE a 100" => Frame::Integer(1),
            "RENAME a b" => Frame::ok(),
            "GET a" => Frame::Null,
            "GET b" => bulk("1"),
            "TTL b" => Frame::Integer(100),
            "SET c 2" => Frame::ok(),
            "RENAMENX b c" => Frame::Integer(0),
            "RENAMENX b d" => Frame::Integer(1),
            "DEL d c x" => Frame::Integer(2),
            "DBSIZE" => Frame::Integer(0),
        );
    }

    #[test]
    fn expire_options() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "SET k v" => Frame::ok(),
            "EXPIRE k 100 XX" => Frame::Integer(0),
            "EXPIRE k 100 GT" => Frame::Integer(0),
            "EXPIRE k 100 NX" => Frame::Integer(1),
            "EXPIRE k 50 GT" => Frame::Integer(0),
            "EXPIRE k 200 GT" => Frame::Integer(1),
            "EXPIRE k 300 LT" => Frame::Integer(0),
            "EXPIRE k 30 LT" => Frame::Integer(1),
            "TTL k" => Frame::Integer(30),
            "PERSIST k" => Frame::Integer(1),
            "PERSIST k" => Frame::Integer(0),
            "TTL k" => Frame::Integer(-1),
            "EXPIRE k 1 NX XX" => Frame::err("ERR NX and XX, GT or LT options at the same time are not compatible"),
            "PEXPIRE k 1200" => Frame::Integer(1),
            "TTL k" => Frame::Integer(1),
            "EXPIRE k -1" => Frame::Integer(1),
            "EXISTS k" => Frame::Integer(0),
            "EXPIRE missing 10" => Frame::Integer(0),
            "TTL missing" => Frame::Integer(-2),
            "SET k v" => Frame::ok(),
            "EXPIREAT k 1" => Frame::Integer(1),
            "GET k" => Frame::Null,
            "SET k v" => Frame::ok(),
            "EXPIRETIME k" => Frame::Integer(-1),
        );
    }

    #[test]
    fn keys_scan_random() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        assert_eq!(run(&srv, &mut s, "RANDOMKEY"), Frame::Null);
        check!(srv, s,
            "MSET user:1 a user:2 b other c" => Frame::ok(),
            "SCAN abc" => Frame::err("ERR invalid cursor"),
        );
        let Frame::Array(mut keys) = run(&srv, &mut s, "KEYS user:*") else {
            panic!()
        };
        keys.sort_by_key(|f| format!("{f:?}"));
        assert_eq!(keys, vec![bulk("user:1"), bulk("user:2")]);
        assert!(matches!(run(&srv, &mut s, "RANDOMKEY"), Frame::Bulk(_)));

        let mut cursor = "0".to_string();
        let mut found = 0;
        loop {
            let Frame::Array(reply) = run(
                &srv,
                &mut s,
                &format!("SCAN {cursor} MATCH user:* COUNT 10"),
            ) else {
                panic!()
            };
            let [Frame::Bulk(next), Frame::Array(keys)] = reply.as_slice() else {
                panic!()
            };
            found += keys.len();
            cursor = String::from_utf8(next.clone()).unwrap();
            if cursor == "0" {
                break;
            }
        }
        assert_eq!(found, 2);
        check!(srv, s,
            "FLUSHALL" => Frame::ok(),
            "DBSIZE" => Frame::Integer(0),
        );
    }
}
