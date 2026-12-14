//! Set commands.

use std::collections::HashSet;

use ferrite_proto::{Frame, reply};
use ferrite_store::Kind;
use ferrite_store::types::SetObj;

use super::{Ctx, bulks, int, is, not_integer, parse_i64, syntax_error, typed};

pub fn sadd(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, members @ ..] = a else {
        return syntax_error();
    };
    let n = typed!(cx.srv.db.lock(key).update::<SetObj, _>(key, true, |s| {
        members.iter().filter(|m| s.add(m)).count()
    }));
    int(n.unwrap_or(0))
}

pub fn srem(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, members @ ..] = a else {
        return syntax_error();
    };
    let n = typed!(cx.srv.db.lock(key).update::<SetObj, _>(key, false, |s| {
        members.iter().filter(|m| s.remove(m)).count()
    }));
    int(n.unwrap_or(0))
}

/// SMEMBERS writes the members straight from the set into the reply.
pub fn smembers(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key] = a else {
        return syntax_error().encode(out);
    };
    let resp3 = cx.sess.resp3;
    let done = cx.srv.db.lock(key).view::<SetObj, _>(key, |s| {
        if resp3 {
            reply::set_len(out, s.len());
        } else {
            reply::array_len(out, s.len());
        }
        for m in s.iter() {
            reply::bulk(out, m);
        }
    });
    match done {
        Ok(Some(())) => {}
        Ok(None) if resp3 => reply::set_len(out, 0),
        Ok(None) => reply::array_len(out, 0),
        Err(_) => reply::error(out, super::WRONGTYPE),
    }
}

pub fn sismember(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, m] = a else {
        return syntax_error();
    };
    let found = typed!(
        cx.srv
            .db
            .lock(key)
            .view::<SetObj, _>(key, |s| s.contains(m))
    );
    Frame::Integer(i64::from(found == Some(true)))
}

pub fn smismember(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, members @ ..] = a else {
        return syntax_error();
    };
    let found = typed!(cx.srv.db.lock(key).view::<SetObj, _>(key, |s| {
        members
            .iter()
            .map(|m| Frame::Integer(i64::from(s.contains(m))))
            .collect::<Vec<_>>()
    }));
    Frame::Array(found.unwrap_or_else(|| vec![Frame::Integer(0); members.len()]))
}

pub fn scard(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    int(typed!(cx.srv.db.lock(key).view::<SetObj, _>(key, SetObj::len)).unwrap_or(0))
}

/// SPOP key [count]
pub fn spop(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let (key, count) = match a {
        [_, key] => (*key, None),
        [_, key, n] => match parse_i64(n).and_then(|n| usize::try_from(n).ok()) {
            Some(n) => (*key, Some(n)),
            None => return Frame::err("ERR value is out of range, must be positive"),
        },
        _ => return syntax_error(),
    };
    let seed = cx.sess.next_random();
    let popped = typed!(cx.srv.db.lock(key).update::<SetObj, _>(key, false, |s| {
        let mut rng = seed | 1;
        let n = count.unwrap_or(1).min(s.len());
        (0..n)
            .filter_map(|_| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                s.pop_random(rng)
            })
            .collect::<Vec<_>>()
    }));
    let popped = popped.unwrap_or_default();
    match count {
        Some(_) => bulks(popped),
        None => popped.into_iter().next().map_or(Frame::Null, Frame::Bulk),
    }
}

/// SRANDMEMBER key [count]
pub fn srandmember(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let (key, count) = match a {
        [_, key] => (*key, None),
        [_, key, n] => match parse_i64(n) {
            Some(n) => (*key, Some(n)),
            None => return not_integer(),
        },
        _ => return syntax_error(),
    };
    let seed = cx.sess.next_random();
    let picked = typed!(cx.srv.db.lock(key).view::<SetObj, _>(key, |s| {
        super::pick(
            s.len(),
            count.unwrap_or(1),
            seed,
            |r| s.random(r).map(<[u8]>::to_vec),
            || s.iter().map(<[u8]>::to_vec).collect(),
            |m| m,
        )
    }));
    let picked = picked.unwrap_or_default();
    match count {
        Some(_) => bulks(picked),
        None => picked.into_iter().next().map_or(Frame::Null, Frame::Bulk),
    }
}

pub fn smove(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, src, dst, member] = a else {
        return syntax_error();
    };
    let mut m = cx.srv.db.lock_many([*src, *dst]);
    for k in [*src, *dst] {
        if m.shard(k)
            .and_then(|g| g.kind(k))
            .is_some_and(|t| t != Kind::Set)
        {
            return super::wrong_type();
        }
    }
    let removed = m
        .shard(src)
        .and_then(|g| g.update::<SetObj, _>(src, false, |s| s.remove(member)).ok())
        .flatten()
        == Some(true);
    if removed && let Some(g) = m.shard(dst) {
        let _ = g.update::<SetObj, _>(dst, true, |s| s.add(member));
    }
    Frame::Integer(i64::from(removed))
}

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Inter,
    Union,
    Diff,
}

/// Combine the sets at `keys` (missing keys are empty sets). All their
/// shards stay locked for the whole computation, so the result is one
/// consistent view. With `store`, the result replaces that key.
fn combine(
    cx: &mut Ctx<'_>,
    keys: &[&[u8]],
    op: Op,
    store: Option<&[u8]>,
) -> Result<Vec<Vec<u8>>, Frame> {
    let all_keys = keys.iter().copied().chain(store);
    let mut m = cx.srv.db.lock_many(all_keys);
    // The members of each set, borrowed only while computing.
    let mut sets: Vec<Option<HashSet<Vec<u8>>>> = Vec::with_capacity(keys.len());
    for k in keys {
        let Some(g) = m.shard(k) else {
            sets.push(None);
            continue;
        };
        let members = g
            .view::<SetObj, _>(k, |s| s.iter().map(<[u8]>::to_vec).collect::<HashSet<_>>())
            .map_err(|_| super::wrong_type())?;
        sets.push(members);
    }
    let mut it = sets.into_iter();
    let mut acc = it.next().flatten().unwrap_or_default();
    for s in it {
        match op {
            Op::Inter => match s {
                None => acc.clear(),
                Some(s) => acc.retain(|x| s.contains(x)),
            },
            Op::Union => acc.extend(s.unwrap_or_default()),
            Op::Diff => {
                if let Some(s) = s {
                    acc.retain(|x| !s.contains(x));
                }
            }
        }
        if acc.is_empty() && op != Op::Union {
            break;
        }
    }
    let result: Vec<Vec<u8>> = acc.into_iter().collect();
    if let Some(dst) = store
        && let Some(g) = m.shard(dst)
    {
        g.delete(dst);
        let _ = g.update::<SetObj, _>(dst, true, |s| {
            for x in &result {
                s.add(x);
            }
        });
    }
    Ok(result)
}

fn read_op(cx: &mut Ctx<'_>, a: &[&[u8]], op: Op) -> Frame {
    match combine(cx, a.get(1..).unwrap_or_default(), op, None) {
        Ok(v) => Frame::Set(v.into_iter().map(Frame::Bulk).collect()),
        Err(e) => e,
    }
}

fn store_op(cx: &mut Ctx<'_>, a: &[&[u8]], op: Op) -> Frame {
    let [_, dst, keys @ ..] = a else {
        return syntax_error();
    };
    match combine(cx, keys, op, Some(dst)) {
        Ok(v) => int(v.len()),
        Err(e) => e,
    }
}

pub fn sinter(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_op(cx, a, Op::Inter)
}

pub fn sunion(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_op(cx, a, Op::Union)
}

pub fn sdiff(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_op(cx, a, Op::Diff)
}

pub fn sinterstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_op(cx, a, Op::Inter)
}

pub fn sunionstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_op(cx, a, Op::Union)
}

pub fn sdiffstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_op(cx, a, Op::Diff)
}

/// SINTERCARD numkeys key [key ...] [LIMIT limit]
pub fn sintercard(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, numkeys, rest @ ..] = a else {
        return syntax_error();
    };
    let Some(n) = parse_i64(numkeys)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
    else {
        return Frame::err("ERR numkeys should be greater than 0");
    };
    let (Some(keys), Some(opts)) = (rest.get(..n), rest.get(n..)) else {
        return Frame::err("ERR Number of keys can't be greater than number of args");
    };
    let limit = match opts {
        [] => 0,
        [l, v] if is(l, "LIMIT") => match parse_i64(v).and_then(|v| usize::try_from(v).ok()) {
            Some(v) => v,
            None => return Frame::err("ERR LIMIT can't be negative"),
        },
        _ => return syntax_error(),
    };
    match combine(cx, keys, Op::Inter, None) {
        Ok(v) if limit > 0 => int(v.len().min(limit)),
        Ok(v) => int(v.len()),
        Err(e) => e,
    }
}

/// SSCAN key cursor [MATCH pattern] [COUNT n]
pub fn sscan(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, cursor, opts @ ..] = a else {
        return syntax_error();
    };
    let Some(opts) = super::ScanOpts::parse(cursor, opts, false) else {
        return syntax_error();
    };
    let items = typed!(cx.srv.db.lock(key).view::<SetObj, _>(key, |s| {
        s.iter()
            .filter(|m| opts.matches(m))
            .map(<[u8]>::to_vec)
            .collect::<Vec<_>>()
    }));
    super::scan_reply(items.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    /// The members of a reply array, sorted.
    fn sorted(f: Frame) -> Vec<String> {
        let Frame::Array(items) = f else {
            panic!("{f:?}")
        };
        let mut v: Vec<String> = items
            .into_iter()
            .map(|i| match i {
                Frame::Bulk(b) => String::from_utf8(b).unwrap(),
                other => panic!("{other:?}"),
            })
            .collect();
        v.sort();
        v
    }

    macro_rules! check {
        ($srv:expr, $sess:expr, $($line:expr => $want:expr),* $(,)?) => {
            $( assert_eq!(run(&$srv, &mut $sess, $line), $want, "{}", $line); )*
        };
    }

    #[test]
    fn set_commands() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "SADD a 1 2 3 3" => Frame::Integer(3),
            "SADD b 2 3 4" => Frame::Integer(3),
            "TYPE a" => Frame::Simple("set".into()),
            "SCARD a" => Frame::Integer(3),
            "SISMEMBER a 2" => Frame::Integer(1),
            "SISMEMBER a 9" => Frame::Integer(0),
            "SMISMEMBER a 1 9" => Frame::Array(vec![Frame::Integer(1), Frame::Integer(0)]),
            "SREM a 1 9" => Frame::Integer(1),
            "SINTERCARD 2 a b" => Frame::Integer(2),
            "SINTERCARD 2 a b LIMIT 1" => Frame::Integer(1),
            "SINTERSTORE c a b" => Frame::Integer(2),
            "SUNIONSTORE c a b nope" => Frame::Integer(3),
            "SDIFFSTORE c b a" => Frame::Integer(1),
            "SMEMBERS c" => Frame::Array(vec![bulk("4")]),
            "SINTERSTORE c a nope" => Frame::Integer(0),
            "EXISTS c" => Frame::Integer(0),
            "SMOVE a b 2" => Frame::Integer(1),
            "SMOVE a b 9" => Frame::Integer(0),
            "SET str v" => Frame::ok(),
            "SADD str x" => Frame::err(crate::cmd::WRONGTYPE),
            "SUNION a str" => Frame::err(crate::cmd::WRONGTYPE),
        );
        assert_eq!(sorted(run(&srv, &mut s, "SMEMBERS b")), ["2", "3", "4"]);
        assert_eq!(sorted(run(&srv, &mut s, "SUNION a b")), ["2", "3", "4"]);
        assert_eq!(sorted(run(&srv, &mut s, "SINTER a b")), ["3"]);
        assert_eq!(sorted(run(&srv, &mut s, "SDIFF b a")), ["2", "4"]);
        assert_eq!(sorted(run(&srv, &mut s, "SRANDMEMBER b 10")).len(), 3);
        assert_eq!(sorted(run(&srv, &mut s, "SRANDMEMBER b -10")).len(), 10);
        let Frame::Array(scan) = run(&srv, &mut s, "SSCAN b 0 MATCH 4") else {
            panic!()
        };
        assert_eq!(scan, vec![bulk("0"), Frame::Array(vec![bulk("4")])]);
        assert_eq!(sorted(run(&srv, &mut s, "SPOP b 2")).len(), 2);
        assert!(matches!(run(&srv, &mut s, "SPOP b"), Frame::Bulk(_)));
        check!(srv, s, "EXISTS b" => Frame::Integer(0), "SPOP b" => Frame::Null);
    }

    #[test]
    fn big_sets() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        for i in 0..500 {
            run(&srv, &mut s, &format!("SADD big {i} x{i}"));
        }
        check!(srv, s,
            "SCARD big" => Frame::Integer(1000),
            "SISMEMBER big x499" => Frame::Integer(1),
            "SREM big x499 499" => Frame::Integer(2),
            "SCARD big" => Frame::Integer(998),
        );
    }
}
