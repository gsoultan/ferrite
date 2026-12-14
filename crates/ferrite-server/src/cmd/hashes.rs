//! Hash commands.

use ferrite_proto::{Frame, reply};
use ferrite_store::types::HashObj;

use super::strings::format_float;
use super::{
    Ctx, int, is, not_float, not_integer, parse_f64, parse_i64, syntax_error, typed, wrong_args,
};

/// HSET key field value [field value ...]. Returns the fields added.
fn hset_with(cx: &mut Ctx<'_>, a: &[&[u8]], name: &str) -> Result<usize, Frame> {
    let [_, key, pairs @ ..] = a else {
        return Err(wrong_args(name));
    };
    if pairs.is_empty() || pairs.len() % 2 != 0 {
        return Err(wrong_args(name));
    }
    let added = cx.srv.db.lock(key).update::<HashObj, _>(key, true, |h| {
        let (pairs, _) = pairs.as_chunks::<2>();
        pairs.iter().filter(|[f, v]| h.set(f, v)).count()
    });
    match added {
        Ok(n) => Ok(n.unwrap_or(0)),
        Err(_) => Err(super::wrong_type()),
    }
}

pub fn hset(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    hset_with(cx, a, "hset").map_or_else(|e| e, int)
}

pub fn hmset(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    hset_with(cx, a, "hmset").map_or_else(|e| e, |_| Frame::ok())
}

pub fn hsetnx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, field, value] = a else {
        return syntax_error();
    };
    let added = typed!(
        cx.srv
            .db
            .lock(key)
            .update::<HashObj, _>(key, true, |h| { !h.contains(field) && h.set(field, value) })
    );
    Frame::Integer(i64::from(added == Some(true)))
}

/// HGET copies the value straight into the reply.
pub fn hget(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key, field] = a else {
        return syntax_error().encode(out);
    };
    let done = cx
        .srv
        .db
        .lock(key)
        .view::<HashObj, _>(key, |h| match h.get(field) {
            Some(v) => reply::bulk(out, v),
            None => super::null(cx, out),
        });
    match done {
        Ok(Some(())) => {}
        Ok(None) => super::null(cx, out),
        Err(_) => reply::error(out, super::WRONGTYPE),
    }
}

pub fn hmget(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, fields @ ..] = a else {
        return syntax_error();
    };
    let v = typed!(cx.srv.db.lock(key).view::<HashObj, _>(key, |h| {
        fields
            .iter()
            .map(|f| h.get(f).map_or(Frame::Null, |v| Frame::Bulk(v.to_vec())))
            .collect()
    }));
    Frame::Array(v.unwrap_or_else(|| vec![Frame::Null; fields.len()]))
}

/// What HGETALL, HKEYS and HVALS return.
#[derive(Clone, Copy)]
enum Part {
    Both,
    Fields,
    Values,
}

/// Write the fields and/or values straight from the hash into the reply.
fn all(cx: &mut Ctx<'_>, a: &[&[u8]], part: Part, out: &mut Vec<u8>) {
    let [_, key] = a else {
        return syntax_error().encode(out);
    };
    let resp3 = cx.sess.resp3;
    let done = cx.srv.db.lock(key).view::<HashObj, _>(key, |h| {
        if matches!(part, Part::Both) {
            if resp3 {
                reply::map_len(out, h.len());
            } else {
                reply::array_len(out, h.len() * 2);
            }
        } else {
            reply::array_len(out, h.len());
        }
        for (f, v) in h.iter() {
            if !matches!(part, Part::Values) {
                reply::bulk(out, f);
            }
            if !matches!(part, Part::Fields) {
                reply::bulk(out, v);
            }
        }
    });
    match done {
        Ok(Some(())) => {}
        Ok(None) if resp3 && matches!(part, Part::Both) => reply::map_len(out, 0),
        Ok(None) => reply::array_len(out, 0),
        Err(_) => reply::error(out, super::WRONGTYPE),
    }
}

pub fn hgetall(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    all(cx, a, Part::Both, out);
}

pub fn hkeys(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    all(cx, a, Part::Fields, out);
}

pub fn hvals(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    all(cx, a, Part::Values, out);
}

pub fn hlen(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    int(typed!(cx.srv.db.lock(key).view::<HashObj, _>(key, HashObj::len)).unwrap_or(0))
}

pub fn hexists(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, field] = a else {
        return syntax_error();
    };
    let found = typed!(
        cx.srv
            .db
            .lock(key)
            .view::<HashObj, _>(key, |h| h.contains(field))
    );
    Frame::Integer(i64::from(found == Some(true)))
}

pub fn hstrlen(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, field] = a else {
        return syntax_error();
    };
    let len = typed!(
        cx.srv
            .db
            .lock(key)
            .view::<HashObj, _>(key, |h| h.get(field).map_or(0, <[u8]>::len))
    );
    int(len.unwrap_or(0))
}

pub fn hdel(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, fields @ ..] = a else {
        return syntax_error();
    };
    let n = typed!(cx.srv.db.lock(key).update::<HashObj, _>(key, false, |h| {
        fields.iter().filter(|f| h.remove(f)).count()
    }));
    int(n.unwrap_or(0))
}

pub fn hincrby(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, field, delta] = a else {
        return syntax_error();
    };
    let Some(delta) = parse_i64(delta) else {
        return not_integer();
    };
    let r = typed!(cx.srv.db.lock(key).update::<HashObj, _>(key, true, |h| {
        let current = match h.get(field) {
            None => 0,
            Some(v) => {
                parse_i64(v).ok_or_else(|| Frame::err("ERR hash value is not an integer"))?
            }
        };
        let next = current
            .checked_add(delta)
            .ok_or_else(|| Frame::err("ERR increment or decrement would overflow"))?;
        h.set(field, next.to_string().as_bytes());
        Ok(next)
    }));
    match r {
        Some(Ok(n)) => Frame::Integer(n),
        Some(Err(e)) => e,
        None => Frame::Integer(0),
    }
}

pub fn hincrbyfloat(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, field, delta] = a else {
        return syntax_error();
    };
    let Some(delta) = parse_f64(delta) else {
        return not_float();
    };
    let r = typed!(cx.srv.db.lock(key).update::<HashObj, _>(key, true, |h| {
        let current = match h.get(field) {
            None => 0.0,
            Some(v) => parse_f64(v).ok_or_else(|| Frame::err("ERR hash value is not a float"))?,
        };
        let next = current + delta;
        if !next.is_finite() {
            return Err(Frame::err("ERR increment would produce NaN or Infinity"));
        }
        let text = format_float(next);
        h.set(field, text.as_bytes());
        Ok(text)
    }));
    match r {
        Some(Ok(t)) => Frame::Bulk(t.into_bytes()),
        Some(Err(e)) => e,
        None => Frame::Null,
    }
}

/// HRANDFIELD key [count [WITHVALUES]]
pub fn hrandfield(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let (key, count, with_values) = match a {
        [_, key] => (*key, None, false),
        [_, key, n] => (*key, Some(*n), false),
        [_, key, n, w] if is(w, "WITHVALUES") => (*key, Some(*n), true),
        _ => return syntax_error(),
    };
    let count = match count.map(parse_i64) {
        None => None,
        Some(Some(n)) => Some(n),
        Some(None) => return not_integer(),
    };
    let seed = cx.sess.next_random();
    let picked = typed!(cx.srv.db.lock(key).view::<HashObj, _>(key, |h| {
        let own = |(f, v): (&[u8], &[u8])| (f.to_vec(), v.to_vec());
        super::pick(
            h.len(),
            count.unwrap_or(1),
            seed,
            |r| h.random(r).map(own),
            || h.iter().map(own).collect(),
            |(f, _)| f,
        )
    }));
    let picked = picked.unwrap_or_default();
    if count.is_none() {
        return picked
            .into_iter()
            .next()
            .map_or(Frame::Null, |(f, _)| Frame::Bulk(f));
    }
    if with_values {
        return Frame::Pairs(
            picked
                .into_iter()
                .map(|(f, v)| (Frame::Bulk(f), Frame::Bulk(v)))
                .collect(),
        );
    }
    Frame::Array(picked.into_iter().map(|(f, _)| Frame::Bulk(f)).collect())
}

/// HSCAN key cursor [MATCH pattern] [COUNT n] [NOVALUES]: returns every
/// match in one step (cursor 0), which SCAN's guarantees allow.
pub fn hscan(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, cursor, opts @ ..] = a else {
        return syntax_error();
    };
    let Some(opts) = super::ScanOpts::parse(cursor, opts, true) else {
        return syntax_error();
    };
    let items = typed!(cx.srv.db.lock(key).view::<HashObj, _>(key, |h| {
        let mut out = Vec::new();
        for (f, v) in h.iter().filter(|(f, _)| opts.matches(f)) {
            out.push(f.to_vec());
            if !opts.no_values {
                out.push(v.to_vec());
            }
        }
        out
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

    macro_rules! check {
        ($srv:expr, $sess:expr, $($line:expr => $want:expr),* $(,)?) => {
            $( assert_eq!(run(&$srv, &mut $sess, $line), $want, "{}", $line); )*
        };
    }

    #[test]
    fn hash_commands() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        let wrong = Frame::err(crate::cmd::WRONGTYPE);
        check!(srv, s,
            "HSET h a 1 b 2" => Frame::Integer(2),
            "HSET h a 3 c 4" => Frame::Integer(1),
            "HSET h a" => Frame::err("ERR wrong number of arguments for 'hset' command"),
            "TYPE h" => Frame::Simple("hash".into()),
            "HGET h a" => bulk("3"),
            "HGET h x" => Frame::Null,
            "HGET nope a" => Frame::Null,
            "HMGET h a x c" => Frame::Array(vec![bulk("3"), Frame::Null, bulk("4")]),
            "HLEN h" => Frame::Integer(3),
            "HEXISTS h b" => Frame::Integer(1),
            "HSTRLEN h a" => Frame::Integer(1),
            "HSETNX h a 9" => Frame::Integer(0),
            "HSETNX h d 9" => Frame::Integer(1),
            "HINCRBY h a 10" => Frame::Integer(13),
            "HINCRBY h new -2" => Frame::Integer(-2),
            "HINCRBYFLOAT h f 1.5" => bulk("1.5"),
            "HINCRBY h f 1" => Frame::err("ERR hash value is not an integer"),
            "HDEL h a b x" => Frame::Integer(2),
            "HMSET h z 26" => Frame::ok(),
            "GET h" => wrong.clone(),
            "SET s v" => Frame::ok(),
            "HSET s a 1" => wrong.clone(),
            "HGET s a" => wrong,
            "HDEL h c d new f z" => Frame::Integer(5),
            "EXISTS h" => Frame::Integer(0),
        );
        check!(srv, s, "HSET h a 1 b 2" => Frame::Integer(2));
        let Frame::Array(mut all) = run(&srv, &mut s, "HGETALL h") else {
            panic!()
        };
        assert_eq!(all.len(), 4);
        all.sort_by_key(|f| format!("{f:?}"));
        assert_eq!(all, vec![bulk("1"), bulk("2"), bulk("a"), bulk("b")]);
        let Frame::Array(scan) = run(&srv, &mut s, "HSCAN h 0 MATCH a") else {
            panic!()
        };
        assert_eq!(
            scan,
            vec![bulk("0"), Frame::Array(vec![bulk("a"), bulk("1")])]
        );
        assert!(matches!(run(&srv, &mut s, "HRANDFIELD h"), Frame::Bulk(_)));
        let Frame::Array(r) = run(&srv, &mut s, "HRANDFIELD h -5 WITHVALUES") else {
            panic!()
        };
        assert_eq!(r.len(), 10);
    }
}
