//! List commands. The blocking ones (BLPOP and the like) are not here yet.

use ferrite_proto::{Frame, reply};
use ferrite_store::Kind;
use ferrite_store::types::{ListObj, Side};

use super::{Ctx, bulks, index_range, int, is, not_integer, parse_i64, syntax_error, typed};

#[derive(Clone, Copy, PartialEq)]
enum End {
    Left,
    Right,
}

impl End {
    fn parse(b: &[u8]) -> Option<End> {
        if is(b, "LEFT") {
            Some(End::Left)
        } else if is(b, "RIGHT") {
            Some(End::Right)
        } else {
            None
        }
    }
}

fn push(l: &mut ListObj, end: End, v: &[u8]) {
    match end {
        End::Left => l.push_front(v),
        End::Right => l.push_back(v),
    }
}

fn pop(l: &mut ListObj, end: End) -> Option<Vec<u8>> {
    match end {
        End::Left => l.pop_front(),
        End::Right => l.pop_back(),
    }
}

/// LPUSH / RPUSH / LPUSHX / RPUSHX key element [element ...]
fn push_with(cx: &mut Ctx<'_>, a: &[&[u8]], end: End, create: bool) -> Frame {
    let [_, key, items @ ..] = a else {
        return syntax_error();
    };
    let len = typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, create, |l| {
        for v in items {
            push(l, end, v);
        }
        l.len()
    }));
    int(len.unwrap_or(0))
}

pub fn lpush(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    push_with(cx, a, End::Left, true)
}

pub fn rpush(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    push_with(cx, a, End::Right, true)
}

pub fn lpushx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    push_with(cx, a, End::Left, false)
}

pub fn rpushx(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    push_with(cx, a, End::Right, false)
}

/// LPOP / RPOP key [count]
fn pop_with(cx: &mut Ctx<'_>, a: &[&[u8]], end: End) -> Frame {
    let (key, count) = match a {
        [_, key] => (*key, None),
        [_, key, n] => match parse_i64(n).and_then(|n| usize::try_from(n).ok()) {
            Some(n) => (*key, Some(n)),
            None => return Frame::err("ERR value is out of range, must be positive"),
        },
        _ => return syntax_error(),
    };
    let popped = typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, false, |l| {
        let n = count.unwrap_or(1).min(l.len());
        (0..n).filter_map(|_| pop(l, end)).collect::<Vec<_>>()
    }));
    match (popped, count) {
        (None, Some(_)) => Frame::NullArray,
        (None, None) => Frame::Null,
        (Some(v), Some(_)) => bulks(v),
        (Some(v), None) => v.into_iter().next().map_or(Frame::Null, Frame::Bulk),
    }
}

pub fn lpop(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    pop_with(cx, a, End::Left)
}

pub fn rpop(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    pop_with(cx, a, End::Right)
}

pub fn llen(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    int(typed!(cx.srv.db.lock(key).view::<ListObj, _>(key, ListObj::len)).unwrap_or(0))
}

/// LRANGE writes the items straight from the list into the reply.
pub fn lrange(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    let [_, key, start, end] = a else {
        return syntax_error().encode(out);
    };
    let (Some(start), Some(end)) = (parse_i64(start), parse_i64(end)) else {
        return not_integer().encode(out);
    };
    let done =
        cx.srv
            .db
            .lock(key)
            .view::<ListObj, _>(key, |l| match index_range(start, end, l.len()) {
                None => reply::array_len(out, 0),
                Some((s, e)) => {
                    reply::array_len(out, e - s);
                    for v in l.range(s, e) {
                        reply::bulk(out, v);
                    }
                }
            });
    match done {
        Ok(Some(())) => {}
        Ok(None) => reply::array_len(out, 0),
        Err(_) => reply::error(out, super::WRONGTYPE),
    }
}

/// A list index, negative from the tail, as a position if in range.
fn position(index: i64, len: usize) -> Option<usize> {
    let n = i64::try_from(len).ok()?;
    let i = if index < 0 { index + n } else { index };
    usize::try_from(i).ok().filter(|&i| i < len)
}

pub fn lindex(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, index] = a else {
        return syntax_error();
    };
    let Some(index) = parse_i64(index) else {
        return not_integer();
    };
    let v = typed!(cx.srv.db.lock(key).view::<ListObj, _>(key, |l| {
        position(index, l.len()).and_then(|i| l.get(i).map(<[u8]>::to_vec))
    }));
    v.flatten().map_or(Frame::Null, Frame::Bulk)
}

pub fn lset(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, index, value] = a else {
        return syntax_error();
    };
    let Some(index) = parse_i64(index) else {
        return not_integer();
    };
    let done = typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, false, |l| {
        position(index, l.len()).is_some_and(|i| l.set(i, value))
    }));
    match done {
        None => Frame::err("ERR no such key"),
        Some(false) => Frame::err("ERR index out of range"),
        Some(true) => Frame::ok(),
    }
}

pub fn lrem(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, count, value] = a else {
        return syntax_error();
    };
    let Some(count) = parse_i64(count) else {
        return not_integer();
    };
    let n = typed!(
        cx.srv
            .db
            .lock(key)
            .update::<ListObj, _>(key, false, |l| l.remove(count, value))
    );
    int(n.unwrap_or(0))
}

pub fn ltrim(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, start, end] = a else {
        return syntax_error();
    };
    let (Some(start), Some(end)) = (parse_i64(start), parse_i64(end)) else {
        return not_integer();
    };
    typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, false, |l| {
        match index_range(start, end, l.len()) {
            Some((s, e)) => l.trim(s, e),
            None => l.trim(0, 0),
        }
    }));
    Frame::ok()
}

/// LINSERT key BEFORE | AFTER pivot element
pub fn linsert(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, side, pivot, value] = a else {
        return syntax_error();
    };
    let side = if is(side, "BEFORE") {
        Side::Before
    } else if is(side, "AFTER") {
        Side::After
    } else {
        return syntax_error();
    };
    let r = typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, false, |l| {
        if l.insert(side, pivot, value) {
            i64::try_from(l.len()).unwrap_or(i64::MAX)
        } else {
            -1
        }
    }));
    Frame::Integer(r.unwrap_or(0))
}

/// LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len]
pub fn lpos(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, element, opts @ ..] = a else {
        return syntax_error();
    };
    let (mut rank, mut count, mut maxlen) = (1i64, None, 0usize);
    let mut it = opts.iter();
    while let Some(o) = it.next() {
        let Some(v) = it.next().and_then(|v| parse_i64(v)) else {
            return syntax_error();
        };
        if is(o, "RANK") {
            if v == 0 || v == i64::MIN {
                return Frame::err(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                );
            }
            rank = v;
        } else if is(o, "COUNT") {
            let Ok(n) = usize::try_from(v) else {
                return Frame::err("ERR COUNT can't be negative");
            };
            count = Some(n);
        } else if is(o, "MAXLEN") {
            let Ok(n) = usize::try_from(v) else {
                return Frame::err("ERR MAXLEN can't be negative");
            };
            maxlen = n;
        } else {
            return syntax_error();
        }
    }
    let found = typed!(cx.srv.db.lock(key).view::<ListObj, _>(key, |l| {
        let len = l.len();
        let limit = if maxlen == 0 { len } else { maxlen.min(len) };
        let want = match count {
            Some(0) => usize::MAX,
            Some(n) => n,
            None => 1,
        };
        let skip = usize::try_from(rank.unsigned_abs() - 1).unwrap_or(usize::MAX);
        let items: Vec<&[u8]> = l.iter().collect();
        let hit = |&(_, x): &(usize, &&[u8])| *x == *element;
        let found: Vec<usize> = if rank > 0 {
            let head = items.get(..limit).unwrap_or_default();
            head.iter()
                .enumerate()
                .filter(hit)
                .skip(skip)
                .take(want)
                .map(|(i, _)| i)
                .collect()
        } else {
            let tail = items.get(len - limit..).unwrap_or_default();
            let base = len - limit;
            tail.iter()
                .enumerate()
                .rev()
                .filter(hit)
                .skip(skip)
                .take(want)
                .map(|(i, _)| base + i)
                .collect()
        };
        found
    }));
    let found = found.unwrap_or_default();
    let as_int = |i: usize| Frame::Integer(i64::try_from(i).unwrap_or(i64::MAX));
    match count {
        Some(_) => Frame::Array(found.into_iter().map(as_int).collect()),
        None => found.into_iter().next().map_or(Frame::Null, as_int),
    }
}

/// Pop from `src` and push to `dst`, atomically. `None` if `src` is empty.
fn move_item(
    cx: &mut Ctx<'_>,
    src: &[u8],
    dst: &[u8],
    from: End,
    to: End,
) -> Result<Option<Vec<u8>>, Frame> {
    let mut m = cx.srv.db.lock_many([src, dst]);
    // Check both types before changing anything.
    for k in [src, dst] {
        let kind = m.shard(k).and_then(|g| g.kind(k));
        if kind.is_some_and(|t| t != Kind::List) {
            return Err(super::wrong_type());
        }
    }
    let Some(g) = m.shard(src) else {
        return Ok(None);
    };
    let Ok(Some(Some(v))) = g.update::<ListObj, _>(src, false, |l| pop(l, from)) else {
        return Ok(None);
    };
    if let Some(g) = m.shard(dst) {
        let _ = g.update::<ListObj, _>(dst, true, |l| push(l, to, &v));
    }
    Ok(Some(v))
}

/// LMOVE source destination LEFT | RIGHT LEFT | RIGHT
pub fn lmove(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, src, dst, from, to] = a else {
        return syntax_error();
    };
    let (Some(from), Some(to)) = (End::parse(from), End::parse(to)) else {
        return syntax_error();
    };
    match move_item(cx, src, dst, from, to) {
        Ok(v) => v.map_or(Frame::Null, Frame::Bulk),
        Err(e) => e,
    }
}

pub fn rpoplpush(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, src, dst] = a else {
        return syntax_error();
    };
    match move_item(cx, src, dst, End::Right, End::Left) {
        Ok(v) => v.map_or(Frame::Null, Frame::Bulk),
        Err(e) => e,
    }
}

/// LMPOP numkeys key [key ...] LEFT | RIGHT [COUNT count]
pub fn lmpop(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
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
        return syntax_error();
    };
    let (end, count) = match opts {
        [e] => (End::parse(e), Some(1)),
        [e, c, n] if is(c, "COUNT") => (
            End::parse(e),
            parse_i64(n)
                .and_then(|n| usize::try_from(n).ok())
                .filter(|&n| n > 0),
        ),
        _ => return syntax_error(),
    };
    let (Some(end), Some(count)) = (end, count) else {
        return syntax_error();
    };
    for key in keys {
        let popped = typed!(cx.srv.db.lock(key).update::<ListObj, _>(key, false, |l| {
            let n = count.min(l.len());
            (0..n).filter_map(|_| pop(l, end)).collect::<Vec<_>>()
        }));
        if let Some(items) = popped {
            return Frame::Array(vec![Frame::Bulk(key.to_vec()), bulks(items)]);
        }
    }
    Frame::NullArray
}

#[cfg(test)]
mod tests {
    use crate::cmd::tests::{run, server};
    use ferrite_proto::Frame;
    use std::net::SocketAddr;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }

    fn list(items: &[&str]) -> Frame {
        Frame::Array(items.iter().map(|s| bulk(s)).collect())
    }

    macro_rules! check {
        ($srv:expr, $sess:expr, $($line:expr => $want:expr),* $(,)?) => {
            $( assert_eq!(run(&$srv, &mut $sess, $line), $want, "{}", $line); )*
        };
    }

    #[test]
    fn list_commands() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "RPUSH l a b c" => Frame::Integer(3),
            "LPUSH l z" => Frame::Integer(4),
            "LPUSHX nope x" => Frame::Integer(0),
            "EXISTS nope" => Frame::Integer(0),
            "TYPE l" => Frame::Simple("list".into()),
            "LRANGE l 0 -1" => list(&["z", "a", "b", "c"]),
            "LRANGE l -2 100" => list(&["b", "c"]),
            "LRANGE l 5 10" => list(&[]),
            "LINDEX l -1" => bulk("c"),
            "LINDEX l 9" => Frame::Null,
            "LSET l 1 A" => Frame::ok(),
            "LSET l 9 A" => Frame::err("ERR index out of range"),
            "LSET nope 0 A" => Frame::err("ERR no such key"),
            "LINSERT l BEFORE b x" => Frame::Integer(5),
            "LINSERT l AFTER missing x" => Frame::Integer(-1),
            "LRANGE l 0 -1" => list(&["z", "A", "x", "b", "c"]),
            "RPUSH l x x" => Frame::Integer(7),
            "LPOS l x" => Frame::Integer(2),
            "LPOS l x RANK -1" => Frame::Integer(6),
            "LPOS l x COUNT 0" => Frame::Array(vec![Frame::Integer(2), Frame::Integer(5), Frame::Integer(6)]),
            "LPOS l x RANK 2 COUNT 1" => Frame::Array(vec![Frame::Integer(5)]),
            "LREM l -2 x" => Frame::Integer(2),
            "LRANGE l 0 -1" => list(&["z", "A", "x", "b", "c"]),
            "LTRIM l 1 -2" => Frame::ok(),
            "LRANGE l 0 -1" => list(&["A", "x", "b"]),
            "LPOP l" => bulk("A"),
            "RPOP l 5" => list(&["b", "x"]),
            "EXISTS l" => Frame::Integer(0),
            "LPOP l" => Frame::Null,
            "LPOP l 2" => Frame::NullArray,
            "RPUSH src 1 2 3" => Frame::Integer(3),
            "LMOVE src dst RIGHT LEFT" => bulk("3"),
            "RPOPLPUSH src dst" => bulk("2"),
            "LRANGE dst 0 -1" => list(&["2", "3"]),
            "SET str v" => Frame::ok(),
            "LMOVE src str LEFT LEFT" => Frame::err(crate::cmd::WRONGTYPE),
            "LLEN src" => Frame::Integer(1),
            "LMPOP 2 empty dst RIGHT COUNT 5" => Frame::Array(vec![bulk("dst"), list(&["3", "2"])]),
            "LMPOP 1 empty LEFT" => Frame::NullArray,
            "LTRIM src 5 10" => Frame::ok(),
            "EXISTS src" => Frame::Integer(0),
        );
    }

    #[test]
    fn long_lists_switch_form_and_keep_order() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        for i in 0..300 {
            run(&srv, &mut s, &format!("RPUSH big {i}"));
        }
        check!(srv, s,
            "LLEN big" => Frame::Integer(300),
            "LINDEX big 299" => bulk("299"),
            "LRANGE big 150 152" => list(&["150", "151", "152"]),
            "LREM big 0 7" => Frame::Integer(1),
            "LINDEX big 7" => bulk("8"),
        );
    }
}
