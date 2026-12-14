//! Sorted set commands.

use std::collections::HashMap;
use std::ops::Bound;

use ferrite_proto::{Frame, reply};
use ferrite_store::Kind;
use ferrite_store::types::{Score, SetObj, ZSetObj};

use super::{
    Ctx, double, index_range, int, is, not_float, not_integer, parse_i64, parse_score,
    syntax_error, typed,
};

fn not_range_float() -> Frame {
    Frame::err("ERR min or max is not a float")
}

fn not_range_lex() -> Frame {
    Frame::err("ERR min or max not valid string range item")
}

/// A member with its score, as the replies list them.
type Item = (Vec<u8>, f64);

fn reply(items: Vec<Item>, with_scores: bool) -> Frame {
    if with_scores {
        return Frame::Pairs(
            items
                .into_iter()
                .map(|(m, s)| (Frame::Bulk(m), double(s)))
                .collect(),
        );
    }
    Frame::Array(items.into_iter().map(|(m, _)| Frame::Bulk(m)).collect())
}

// ------------------------------------------------------------------ ZADD

#[derive(Default)]
struct AddFlags {
    nx: bool,
    xx: bool,
    gt: bool,
    lt: bool,
    ch: bool,
    incr: bool,
}

/// What adding one member did.
enum Added {
    New(f64),
    Updated(f64),
    Unchanged(f64),
    Skipped,
    Nan,
}

fn add_one(z: &mut ZSetObj, f: &AddFlags, member: &[u8], score: f64) -> Added {
    let old = z.score(member);
    match (old, f.nx, f.xx) {
        (Some(_), true, _) | (None, _, true) => return Added::Skipped,
        _ => {}
    }
    let new = match (f.incr, old) {
        (true, Some(o)) => o + score,
        _ => score,
    };
    if new.is_nan() {
        return Added::Nan;
    }
    match old {
        None => {
            z.insert(member, new);
            Added::New(new)
        }
        Some(o) => {
            if (f.gt && new <= o) || (f.lt && new >= o) {
                return Added::Skipped;
            }
            if new == o {
                return Added::Unchanged(new);
            }
            z.insert(member, new);
            Added::Updated(new)
        }
    }
}

/// ZADD key [NX | XX] [GT | LT] [CH] [INCR] score member [score member ...]
pub fn zadd(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, rest @ ..] = a else {
        return syntax_error();
    };
    let mut f = AddFlags::default();
    let mut i = 0;
    while let Some(o) = rest.get(i) {
        let flag = match () {
            () if is(o, "NX") => &mut f.nx,
            () if is(o, "XX") => &mut f.xx,
            () if is(o, "GT") => &mut f.gt,
            () if is(o, "LT") => &mut f.lt,
            () if is(o, "CH") => &mut f.ch,
            () if is(o, "INCR") => &mut f.incr,
            () => break,
        };
        *flag = true;
        i += 1;
    }
    let pairs = rest.get(i..).unwrap_or_default();
    if pairs.is_empty() || pairs.len() % 2 != 0 {
        return syntax_error();
    }
    if f.nx && f.xx {
        return Frame::err("ERR XX and NX options at the same time are not compatible");
    }
    if (f.gt && f.lt) || (f.nx && (f.gt || f.lt)) {
        return Frame::err("ERR GT, LT, and/or NX options at the same time are not compatible");
    }
    if f.incr && pairs.len() > 2 {
        return Frame::err("ERR INCR option supports a single increment-element pair");
    }
    let (pairs, _) = pairs.as_chunks::<2>();
    let mut parsed = Vec::with_capacity(pairs.len());
    for [s, m] in pairs {
        let Some(s) = parse_score(s) else {
            return not_float();
        };
        parsed.push((s, *m));
    }
    let r = typed!(cx.srv.db.lock(key).update::<ZSetObj, _>(key, true, |z| {
        let (mut added, mut changed, mut last) = (0, 0, None);
        for &(s, m) in &parsed {
            match add_one(z, &f, m, s) {
                Added::New(s) => {
                    added += 1;
                    last = Some(s);
                }
                Added::Updated(s) => {
                    changed += 1;
                    last = Some(s);
                }
                Added::Unchanged(s) => last = Some(s),
                Added::Skipped => last = None,
                Added::Nan => return Err(()),
            }
        }
        Ok((added, changed, last))
    }));
    match r {
        Some(Err(())) => Frame::err("ERR resulting score is not a number (NaN)"),
        Some(Ok((_, _, last))) if f.incr => last.map_or(Frame::Null, double),
        Some(Ok((added, changed, _))) => int(if f.ch { added + changed } else { added }),
        None => int(0),
    }
}

pub fn zincrby(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, incr, member] = a else {
        return syntax_error();
    };
    let Some(incr) = parse_score(incr) else {
        return not_float();
    };
    let f = AddFlags {
        incr: true,
        ..AddFlags::default()
    };
    let r = typed!(
        cx.srv
            .db
            .lock(key)
            .update::<ZSetObj, _>(key, true, |z| add_one(z, &f, member, incr))
    );
    match r {
        Some(Added::New(s) | Added::Updated(s) | Added::Unchanged(s)) => double(s),
        Some(Added::Nan) => Frame::err("ERR resulting score is not a number (NaN)"),
        _ => Frame::Null,
    }
}

pub fn zscore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, member] = a else {
        return syntax_error();
    };
    let s = typed!(
        cx.srv
            .db
            .lock(key)
            .view::<ZSetObj, _>(key, |z| z.score(member))
    );
    s.flatten().map_or(Frame::Null, double)
}

pub fn zmscore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, members @ ..] = a else {
        return syntax_error();
    };
    let v = typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        members
            .iter()
            .map(|m| z.score(m).map_or(Frame::Null, double))
            .collect::<Vec<_>>()
    }));
    Frame::Array(v.unwrap_or_else(|| vec![Frame::Null; members.len()]))
}

pub fn zcard(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key] = a else { return syntax_error() };
    int(typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, ZSetObj::len)).unwrap_or(0))
}

pub fn zrem(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, members @ ..] = a else {
        return syntax_error();
    };
    let n = typed!(cx.srv.db.lock(key).update::<ZSetObj, _>(key, false, |z| {
        members.iter().filter(|m| z.remove(m)).count()
    }));
    int(n.unwrap_or(0))
}

/// ZRANK / ZREVRANK key member [WITHSCORE]
fn rank_with(cx: &mut Ctx<'_>, a: &[&[u8]], rev: bool) -> Frame {
    let (key, member, with_score) = match a {
        [_, k, m] => (*k, *m, false),
        [_, k, m, w] if is(w, "WITHSCORE") => (*k, *m, true),
        _ => return syntax_error(),
    };
    let r = typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        let rank = z.rank(member)?;
        let rank = if rev { z.len() - 1 - rank } else { rank };
        Some((rank, z.score(member).unwrap_or(0.0)))
    }));
    match r.flatten() {
        None if with_score => Frame::NullArray,
        None => Frame::Null,
        Some((rank, s)) if with_score => Frame::Array(vec![int(rank), double(s)]),
        Some((rank, _)) => int(rank),
    }
}

pub fn zrank(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    rank_with(cx, a, false)
}

pub fn zrevrank(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    rank_with(cx, a, true)
}

// ---------------------------------------------------------------- ranges

/// A score bound: `1.5`, `(1.5` (exclusive), `-inf`, `+inf`.
fn score_bound(b: &[u8]) -> Option<Bound<f64>> {
    match b.strip_prefix(b"(") {
        Some(rest) => parse_score(rest).map(Bound::Excluded),
        None => parse_score(b).map(Bound::Included),
    }
}

/// A member bound: `[a`, `(a`, `-` (lowest) or `+` (highest).
#[derive(Clone, Copy)]
enum Lex<'a> {
    Min,
    Max,
    In(&'a [u8]),
    Ex(&'a [u8]),
}

fn lex_bound(b: &[u8]) -> Option<Lex<'_>> {
    match b {
        b"-" => Some(Lex::Min),
        b"+" => Some(Lex::Max),
        [b'[', rest @ ..] => Some(Lex::In(rest)),
        [b'(', rest @ ..] => Some(Lex::Ex(rest)),
        _ => None,
    }
}

fn above(m: &[u8], lo: Lex<'_>) -> bool {
    match lo {
        Lex::Min => true,
        Lex::Max => false,
        Lex::In(x) => m >= x,
        Lex::Ex(x) => m > x,
    }
}

fn below(m: &[u8], hi: Lex<'_>) -> bool {
    match hi {
        Lex::Min => false,
        Lex::Max => true,
        Lex::In(x) => m <= x,
        Lex::Ex(x) => m < x,
    }
}

/// Which members a range command selects.
enum Range<'a> {
    Rank(i64, i64),
    Score(Bound<f64>, Bound<f64>),
    Lex(Lex<'a>, Lex<'a>),
}

struct Query<'a> {
    range: Range<'a>,
    rev: bool,
    /// LIMIT offset count; a negative count means all.
    limit: Option<(i64, i64)>,
}

/// The members `q` selects, in reply order, borrowed from `z`.
fn select<'z>(z: &'z ZSetObj, q: &Query<'_>) -> Vec<(&'z [u8], f64)> {
    let mut items: Vec<(&[u8], f64)> = match &q.range {
        Range::Rank(start, end) => {
            let Some((s, e)) = index_range(*start, *end, z.len()) else {
                return Vec::new();
            };
            if q.rev {
                z.iter().rev().skip(s).take(e - s).collect()
            } else {
                z.iter().skip(s).take(e - s).collect()
            }
        }
        Range::Score(lo, hi) => {
            let mut v: Vec<(&[u8], f64)> = z.by_score(*lo, *hi).collect();
            if q.rev {
                v.reverse();
            }
            v
        }
        Range::Lex(lo, hi) => {
            let inside = |(m, _): &(&[u8], f64)| above(m, *lo) && below(m, *hi);
            if q.rev {
                z.iter().rev().filter(inside).collect()
            } else {
                z.iter().filter(inside).collect()
            }
        }
    };
    if let Some((offset, count)) = q.limit {
        let Ok(offset) = usize::try_from(offset) else {
            return Vec::new();
        };
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        items = items.into_iter().skip(offset).take(count).collect();
    }
    items
}

/// [`select`], copied out.
fn select_owned(z: &ZSetObj, q: &Query<'_>) -> Vec<Item> {
    select(z, q)
        .into_iter()
        .map(|(m, s)| (m.to_vec(), s))
        .collect()
}

/// Parse `min max` (or `max min` with `rev`) for the given kind of range.
fn parse_range<'a>(
    kind: u8,
    first: &'a [u8],
    second: &'a [u8],
    rev: bool,
) -> Result<Range<'a>, Frame> {
    let (lo, hi) = if rev {
        (second, first)
    } else {
        (first, second)
    };
    match kind {
        b's' => match (score_bound(lo), score_bound(hi)) {
            (Some(lo), Some(hi)) => Ok(Range::Score(lo, hi)),
            _ => Err(not_range_float()),
        },
        b'l' => match (lex_bound(lo), lex_bound(hi)) {
            (Some(lo), Some(hi)) => Ok(Range::Lex(lo, hi)),
            _ => Err(not_range_lex()),
        },
        _ => match (parse_i64(first), parse_i64(second)) {
            (Some(s), Some(e)) => Ok(Range::Rank(s, e)),
            _ => Err(not_integer()),
        },
    }
}

/// Parse the options after `key start stop` of ZRANGE and its older forms.
/// `kind` and `rev` are preset by the older forms.
fn parse_query<'a>(
    start: &'a [u8],
    stop: &'a [u8],
    opts: &[&'a [u8]],
    mut kind: u8,
    mut rev: bool,
    modern: bool,
) -> Result<(Query<'a>, bool), Frame> {
    let (mut limit, mut with_scores) = (None, false);
    let mut i = 0;
    while let Some(o) = opts.get(i) {
        if is(o, "WITHSCORES") {
            with_scores = true;
        } else if is(o, "LIMIT") {
            let (Some(off), Some(n)) = (opts.get(i + 1), opts.get(i + 2)) else {
                return Err(syntax_error());
            };
            let (Some(off), Some(n)) = (parse_i64(off), parse_i64(n)) else {
                return Err(not_integer());
            };
            limit = Some((off, n));
            i += 2;
        } else if modern && is(o, "BYSCORE") {
            kind = b's';
        } else if modern && is(o, "BYLEX") {
            kind = b'l';
        } else if modern && is(o, "REV") {
            rev = true;
        } else {
            return Err(syntax_error());
        }
        i += 1;
    }
    if limit.is_some() && kind == b'r' {
        return Err(Frame::err(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    if with_scores && kind == b'l' {
        return Err(Frame::err(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }
    let range = parse_range(kind, start, stop, rev && kind != b'r')?;
    Ok((Query { range, rev, limit }, with_scores))
}

/// Range reads write the members straight from the set into the reply.
fn range_with(cx: &mut Ctx<'_>, a: &[&[u8]], kind: u8, rev: bool, modern: bool, out: &mut Vec<u8>) {
    let [_, key, start, stop, opts @ ..] = a else {
        return syntax_error().encode(out);
    };
    let (q, with_scores) = match parse_query(start, stop, opts, kind, rev, modern) {
        Ok(q) => q,
        Err(e) => return e.encode(out),
    };
    let resp3 = cx.sess.resp3;
    let done = cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        let items = select(z, &q);
        let pairs = with_scores && resp3;
        reply::array_len(out, items.len() * if with_scores && !resp3 { 2 } else { 1 });
        for (m, s) in items {
            if pairs {
                reply::array_len(out, 2);
            }
            reply::bulk(out, m);
            if with_scores {
                super::push_double(out, s, resp3);
            }
        }
    });
    match done {
        Ok(Some(())) => {}
        Ok(None) => reply::array_len(out, 0),
        Err(_) => reply::error(out, super::WRONGTYPE),
    }
}

/// ZRANGE key start stop [BYSCORE | BYLEX] [REV] [LIMIT offset count] [WITHSCORES]
pub fn zrange(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b'r', false, true, out);
}

pub fn zrevrange(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b'r', true, false, out);
}

pub fn zrangebyscore(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b's', false, false, out);
}

pub fn zrevrangebyscore(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b's', true, false, out);
}

pub fn zrangebylex(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b'l', false, false, out);
}

pub fn zrevrangebylex(cx: &mut Ctx<'_>, a: &[&[u8]], out: &mut Vec<u8>) {
    range_with(cx, a, b'l', true, false, out);
}

/// ZRANGESTORE dst src min max [BYSCORE | BYLEX] [REV] [LIMIT offset count]
pub fn zrangestore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, dst, src, start, stop, opts @ ..] = a else {
        return syntax_error();
    };
    let (q, with_scores) = match parse_query(start, stop, opts, b'r', false, true) {
        Ok(q) => q,
        Err(e) => return e,
    };
    if with_scores {
        return syntax_error();
    }
    let mut m = cx.srv.db.lock_many([*src, *dst]);
    let Some(g) = m.shard(src) else {
        return int(0);
    };
    let items = typed!(g.view::<ZSetObj, _>(src, |z| select_owned(z, &q))).unwrap_or_default();
    let n = items.len();
    if let Some(g) = m.shard(dst) {
        store(g, dst, items);
    }
    int(n)
}

/// Replace `key` with a sorted set of `items` (deleting it if empty).
fn store(g: &mut ferrite_store::ShardGuard<'_>, key: &[u8], items: Vec<Item>) {
    g.delete(key);
    let _ = g.update::<ZSetObj, _>(key, true, |z| {
        for (m, s) in &items {
            z.insert(m, *s);
        }
    });
}

pub fn zcount(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, min, max] = a else {
        return syntax_error();
    };
    let (Some(lo), Some(hi)) = (score_bound(min), score_bound(max)) else {
        return not_range_float();
    };
    let n = typed!(
        cx.srv
            .db
            .lock(key)
            .view::<ZSetObj, _>(key, |z| z.by_score(lo, hi).count())
    );
    int(n.unwrap_or(0))
}

pub fn zlexcount(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, min, max] = a else {
        return syntax_error();
    };
    let (Some(lo), Some(hi)) = (lex_bound(min), lex_bound(max)) else {
        return not_range_lex();
    };
    let n = typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        z.iter()
            .filter(|(m, _)| above(m, lo) && below(m, hi))
            .count()
    }));
    int(n.unwrap_or(0))
}

fn remove_range(cx: &mut Ctx<'_>, key: &[u8], q: &Query<'_>) -> Frame {
    let n = typed!(cx.srv.db.lock(key).update::<ZSetObj, _>(key, false, |z| {
        let gone = select_owned(z, q);
        for (m, _) in &gone {
            z.remove(m);
        }
        gone.len()
    }));
    int(n.unwrap_or(0))
}

fn remrange_with(cx: &mut Ctx<'_>, a: &[&[u8]], kind: u8) -> Frame {
    let [_, key, min, max] = a else {
        return syntax_error();
    };
    match parse_range(kind, min, max, false) {
        Ok(range) => remove_range(
            cx,
            key,
            &Query {
                range,
                rev: false,
                limit: None,
            },
        ),
        Err(e) => e,
    }
}

pub fn zremrangebyrank(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    remrange_with(cx, a, b'r')
}

pub fn zremrangebyscore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    remrange_with(cx, a, b's')
}

pub fn zremrangebylex(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    remrange_with(cx, a, b'l')
}

/// ZPOPMIN / ZPOPMAX key [count]
fn pop_with(cx: &mut Ctx<'_>, a: &[&[u8]], max: bool) -> Frame {
    let (key, count) = match a {
        [_, key] => (*key, 1),
        [_, key, n] => match parse_i64(n).and_then(|n| usize::try_from(n).ok()) {
            Some(n) => (*key, n),
            None => return Frame::err("ERR value is out of range, must be positive"),
        },
        _ => return syntax_error(),
    };
    let popped = typed!(cx.srv.db.lock(key).update::<ZSetObj, _>(key, false, |z| {
        let take: Vec<Item> = if max {
            z.iter()
                .rev()
                .take(count)
                .map(|(m, s)| (m.to_vec(), s))
                .collect()
        } else {
            z.iter().take(count).map(|(m, s)| (m.to_vec(), s)).collect()
        };
        for (m, _) in &take {
            z.remove(m);
        }
        take
    }));
    let popped = popped.unwrap_or_default();
    if a.len() == 2 {
        // Without a count: one flat member-score array, in RESP3 too.
        return Frame::Array(
            popped
                .into_iter()
                .flat_map(|(m, s)| [Frame::Bulk(m), double(s)])
                .collect(),
        );
    }
    reply(popped, true)
}

/// ZMPOP numkeys key... MIN|MAX [COUNT n]: pop from the first non-empty
/// sorted set, `[key, [[member, score]...]]`.
pub fn zmpop(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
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
    let (end, count): (&[u8], &[u8]) = match opts {
        [e] => (e, b"1"),
        [e, c, n] if is(c, "COUNT") => (e, n),
        _ => return syntax_error(),
    };
    let max = if is(end, "MAX") {
        true
    } else if is(end, "MIN") {
        false
    } else {
        return syntax_error();
    };
    if parse_i64(count).is_none_or(|n| n <= 0) {
        return Frame::err("ERR count should be greater than 0");
    }
    for key in keys {
        match pop_with(cx, &[b"zpop", key, count], max) {
            Frame::Pairs(items) if items.is_empty() => {}
            Frame::Pairs(items) => {
                let items = items
                    .into_iter()
                    .map(|(m, s)| Frame::Array(vec![m, s]))
                    .collect();
                return Frame::Array(vec![Frame::Bulk(key.to_vec()), Frame::Array(items)]);
            }
            other => return other,
        }
    }
    Frame::NullArray
}

pub fn zpopmin(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    pop_with(cx, a, false)
}

pub fn zpopmax(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    pop_with(cx, a, true)
}

/// ZRANDMEMBER key [count [WITHSCORES]]
pub fn zrandmember(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let (key, count, with_scores) = match a {
        [_, key] => (*key, None, false),
        [_, key, n] => (*key, Some(*n), false),
        [_, key, n, w] if is(w, "WITHSCORES") => (*key, Some(*n), true),
        _ => return syntax_error(),
    };
    let count = match count.map(parse_i64) {
        None => None,
        Some(Some(n)) => Some(n),
        Some(None) => return not_integer(),
    };
    let seed = cx.sess.next_random();
    let picked = typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        let own = |(m, s): (&[u8], f64)| (m.to_vec(), s);
        super::pick(
            z.len(),
            count.unwrap_or(1),
            seed,
            |r| z.random(r).map(own),
            || z.iter().map(own).collect(),
            |(m, _)| m,
        )
    }));
    let picked = picked.unwrap_or_default();
    match count {
        Some(_) => reply(picked, with_scores),
        None => picked
            .into_iter()
            .next()
            .map_or(Frame::Null, |(m, _)| Frame::Bulk(m)),
    }
}

/// ZSCAN key cursor [MATCH pattern] [COUNT n]
pub fn zscan(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let [_, key, cursor, opts @ ..] = a else {
        return syntax_error();
    };
    let Some(opts) = super::ScanOpts::parse(cursor, opts, false) else {
        return syntax_error();
    };
    let items = typed!(cx.srv.db.lock(key).view::<ZSetObj, _>(key, |z| {
        let mut out = Vec::new();
        for (m, s) in z.iter().filter(|(m, _)| opts.matches(m)) {
            out.push(m.to_vec());
            out.push(super::fmt_double(s).into_bytes());
        }
        out
    }));
    super::scan_reply(items.unwrap_or_default())
}

// ------------------------------------------------- unions, intersections

#[derive(Clone, Copy, PartialEq)]
enum Combine {
    Union,
    Inter,
    Diff,
}

#[derive(Clone, Copy)]
enum Aggregate {
    Sum,
    Min,
    Max,
}

fn aggregate(how: Aggregate, a: f64, b: f64) -> f64 {
    let r = match how {
        Aggregate::Sum => a + b,
        Aggregate::Min => a.min(b),
        Aggregate::Max => a.max(b),
    };
    // inf + -inf: Redis treats the NaN as 0.
    if r.is_nan() { 0.0 } else { r }
}

struct SetArgs<'a> {
    keys: Vec<&'a [u8]>,
    weights: Vec<f64>,
    how: Aggregate,
    with_scores: bool,
}

/// Parse `numkeys key [key ...] [WEIGHTS w ...] [AGGREGATE SUM|MIN|MAX]
/// [WITHSCORES]`. `extras` allows WEIGHTS and AGGREGATE (not for ZDIFF);
/// `scores` allows WITHSCORES (not for the STORE forms).
fn parse_set_args<'a>(a: &[&'a [u8]], extras: bool, scores: bool) -> Result<SetArgs<'a>, Frame> {
    let [numkeys, rest @ ..] = a else {
        return Err(syntax_error());
    };
    let Some(n) = parse_i64(numkeys)
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0)
    else {
        return Err(Frame::err(
            "ERR at least 1 input key is needed for this command",
        ));
    };
    let (Some(keys), Some(mut opts)) = (rest.get(..n), rest.get(n..)) else {
        return Err(syntax_error());
    };
    let mut out = SetArgs {
        keys: keys.to_vec(),
        weights: vec![1.0; n],
        how: Aggregate::Sum,
        with_scores: false,
    };
    while let [o, more @ ..] = opts {
        if extras && is(o, "WEIGHTS") {
            let Some(ws) = more.get(..n) else {
                return Err(syntax_error());
            };
            for (slot, w) in out.weights.iter_mut().zip(ws) {
                *slot =
                    parse_score(w).ok_or_else(|| Frame::err("ERR weight value is not a float"))?;
            }
            opts = more.get(n..).unwrap_or_default();
        } else if extras && is(o, "AGGREGATE") {
            let Some(how) = more.first() else {
                return Err(syntax_error());
            };
            out.how = if is(how, "SUM") {
                Aggregate::Sum
            } else if is(how, "MIN") {
                Aggregate::Min
            } else if is(how, "MAX") {
                Aggregate::Max
            } else {
                return Err(syntax_error());
            };
            opts = more.get(1..).unwrap_or_default();
        } else if scores && is(o, "WITHSCORES") {
            out.with_scores = true;
            opts = more;
        } else {
            return Err(syntax_error());
        }
    }
    Ok(out)
}

/// Combine the sorted sets (or sets, scored 1) at `args.keys`, with every
/// shard involved locked, and store the result at `store` if given.
fn combine(
    cx: &mut Ctx<'_>,
    args: &SetArgs<'_>,
    op: Combine,
    store: Option<&[u8]>,
) -> Result<Vec<Item>, Frame> {
    let mut m = cx.srv.db.lock_many(args.keys.iter().copied().chain(store));
    let mut inputs: Vec<Option<HashMap<Vec<u8>, f64>>> = Vec::with_capacity(args.keys.len());
    for (k, w) in args.keys.iter().zip(&args.weights) {
        let Some(g) = m.shard(k) else {
            inputs.push(None);
            continue;
        };
        let weigh = |s: f64| {
            let r = s * w;
            if r.is_nan() { 0.0 } else { r }
        };
        let members = match g.kind(k) {
            None => None,
            Some(Kind::ZSet) => g
                .view::<ZSetObj, _>(k, |z| {
                    z.iter().map(|(m, s)| (m.to_vec(), weigh(s))).collect()
                })
                .ok()
                .flatten(),
            Some(Kind::Set) => g
                .view::<SetObj, _>(k, |s| s.iter().map(|m| (m.to_vec(), weigh(1.0))).collect())
                .ok()
                .flatten(),
            Some(_) => return Err(super::wrong_type()),
        };
        inputs.push(members);
    }
    let mut it = inputs.into_iter();
    let mut acc: HashMap<Vec<u8>, f64> = it.next().flatten().unwrap_or_default();
    for input in it {
        match (op, input) {
            (Combine::Union, Some(s)) => {
                for (m, x) in s {
                    acc.entry(m)
                        .and_modify(|v| *v = aggregate(args.how, *v, x))
                        .or_insert(x);
                }
            }
            (Combine::Inter, None) => acc.clear(),
            (Combine::Inter, Some(s)) => {
                acc.retain(|m, _| s.contains_key(m));
                for (m, v) in acc.iter_mut() {
                    if let Some(&x) = s.get(m) {
                        *v = aggregate(args.how, *v, x);
                    }
                }
            }
            (Combine::Diff, Some(s)) => acc.retain(|m, _| !s.contains_key(m)),
            (Combine::Union | Combine::Diff, None) => {}
        }
    }
    let mut items: Vec<Item> = acc.into_iter().collect();
    items.sort_by(|(ma, sa), (mb, sb)| (Score(*sa), ma).cmp(&(Score(*sb), mb)));
    if let Some(dst) = store
        && let Some(g) = m.shard(dst)
    {
        store_items(g, dst, &items);
    }
    Ok(items)
}

fn store_items(g: &mut ferrite_store::ShardGuard<'_>, key: &[u8], items: &[Item]) {
    g.delete(key);
    let _ = g.update::<ZSetObj, _>(key, true, |z| {
        for (m, s) in items {
            z.insert(m, *s);
        }
    });
}

fn read_combine(cx: &mut Ctx<'_>, a: &[&[u8]], op: Combine) -> Frame {
    let args = match parse_set_args(a.get(1..).unwrap_or_default(), op != Combine::Diff, true) {
        Ok(args) => args,
        Err(e) => return e,
    };
    match combine(cx, &args, op, None) {
        Ok(items) => reply(items, args.with_scores),
        Err(e) => e,
    }
}

fn store_combine(cx: &mut Ctx<'_>, a: &[&[u8]], op: Combine) -> Frame {
    let [_, dst, rest @ ..] = a else {
        return syntax_error();
    };
    let args = match parse_set_args(rest, op != Combine::Diff, false) {
        Ok(args) => args,
        Err(e) => return e,
    };
    match combine(cx, &args, op, Some(dst)) {
        Ok(items) => int(items.len()),
        Err(e) => e,
    }
}

pub fn zunion(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_combine(cx, a, Combine::Union)
}

pub fn zinter(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_combine(cx, a, Combine::Inter)
}

pub fn zdiff(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    read_combine(cx, a, Combine::Diff)
}

pub fn zunionstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_combine(cx, a, Combine::Union)
}

pub fn zinterstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_combine(cx, a, Combine::Inter)
}

pub fn zdiffstore(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    store_combine(cx, a, Combine::Diff)
}

/// ZINTERCARD numkeys key [key ...] [LIMIT limit]
pub fn zintercard(cx: &mut Ctx<'_>, a: &[&[u8]]) -> Frame {
    let rest = a.get(1..).unwrap_or_default();
    // Split off a trailing LIMIT before parsing the keys.
    let (rest, limit) = match rest {
        [head @ .., l, v] if is(l, "LIMIT") && head.len() > 1 => {
            match parse_i64(v).and_then(|v| usize::try_from(v).ok()) {
                Some(v) => (head, v),
                None => return Frame::err("ERR LIMIT can't be negative"),
            }
        }
        _ => (rest, 0),
    };
    let args = match parse_set_args(rest, false, false) {
        Ok(args) => args,
        Err(e) => return e,
    };
    match combine(cx, &args, Combine::Inter, None) {
        Ok(items) if limit > 0 => int(items.len().min(limit)),
        Ok(items) => int(items.len()),
        Err(e) => e,
    }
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
    fn zadd_and_lookups() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "ZADD z 1 a 2 b 3 c" => Frame::Integer(3),
            "ZADD z 5 a" => Frame::Integer(0),
            "ZADD z CH 6 a 4 d" => Frame::Integer(2),
            "ZADD z NX 9 a" => Frame::Integer(0),
            "ZADD z XX 9 x" => Frame::Integer(0),
            "ZADD z GT 1 a" => Frame::Integer(0),
            "ZADD z GT CH 7 a" => Frame::Integer(1),
            "ZADD z INCR 1 a" => bulk("8"),
            "ZADD z NX INCR 1 a" => Frame::Null,
            "ZADD z NX XX 1 a" => Frame::err("ERR XX and NX options at the same time are not compatible"),
            "ZADD z 1 a 2" => Frame::err("ERR syntax error"),
            "ZADD z abc a" => Frame::err("ERR value is not a valid float"),
            "ZINCRBY z 0.5 b" => bulk("2.5"),
            "ZSCORE z b" => bulk("2.5"),
            "ZSCORE z nope" => Frame::Null,
            "ZMSCORE z a nope" => Frame::Array(vec![bulk("8"), Frame::Null]),
            "ZCARD z" => Frame::Integer(4),
            "TYPE z" => Frame::Simple("zset".into()),
            "ZRANK z b" => Frame::Integer(0),
            "ZREVRANK z b" => Frame::Integer(3),
            "ZRANK z a WITHSCORE" => Frame::Array(vec![Frame::Integer(3), bulk("8")]),
            "ZRANK z nope" => Frame::Null,
            "ZCOUNT z (2.5 +inf" => Frame::Integer(3),
            "ZCOUNT z -inf 3" => Frame::Integer(2),
            "ZCOUNT z x 3" => Frame::err("ERR min or max is not a float"),
            "ZREM z b nope" => Frame::Integer(1),
            "ZADD z inf top -inf bottom" => Frame::Integer(2),
            "ZSCORE z top" => bulk("inf"),
            "ZADD z 1e20 big" => Frame::Integer(1),
            "ZSCORE z big" => bulk("1e+20"),
        );
    }

    #[test]
    fn ranges() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "ZADD z 1 a 2 b 3 c 4 d 5 e" => Frame::Integer(5),
            "ZRANGE z 0 -1" => list(&["a", "b", "c", "d", "e"]),
            "ZRANGE z 1 2 WITHSCORES" => list(&["b", "2", "c", "3"]),
            "ZRANGE z 0 1 REV" => list(&["e", "d"]),
            "ZREVRANGE z 0 0 WITHSCORES" => list(&["e", "5"]),
            "ZRANGE z (1 3 BYSCORE" => list(&["b", "c"]),
            "ZRANGE z +inf -inf BYSCORE REV LIMIT 1 2" => list(&["d", "c"]),
            "ZRANGEBYSCORE z 2 4 LIMIT 1 -1" => list(&["c", "d"]),
            "ZREVRANGEBYSCORE z 4 (2" => list(&["d", "c"]),
            "ZRANGE z 0 -1 LIMIT 0 1" => Frame::err("ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX"),
        );
        check!(srv, s,
            "ZADD l 0 a 0 b 0 c 0 d" => Frame::Integer(4),
            "ZRANGEBYLEX l [b (d" => list(&["b", "c"]),
            "ZRANGE l + - BYLEX REV LIMIT 0 2" => list(&["d", "c"]),
            "ZREVRANGEBYLEX l + (b" => list(&["d", "c"]),
            "ZLEXCOUNT l - [b" => Frame::Integer(2),
            "ZRANGEBYLEX l b c" => Frame::err("ERR min or max not valid string range item"),
            "ZREMRANGEBYLEX l [a [b" => Frame::Integer(2),
            "ZREMRANGEBYRANK z 0 1" => Frame::Integer(2),
            "ZREMRANGEBYSCORE z 5 5" => Frame::Integer(1),
            "ZRANGE z 0 -1" => list(&["c", "d"]),
            "ZRANGESTORE dst z 0 0" => Frame::Integer(1),
            "ZRANGE dst 0 -1 WITHSCORES" => list(&["c", "3"]),
            "ZPOPMIN z" => list(&["c", "3"]),
            "ZPOPMAX z 5" => list(&["d", "4"]),
            "EXISTS z" => Frame::Integer(0),
            "ZPOPMIN z" => list(&[]),
        );
    }

    #[test]
    fn unions_and_intersections() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        check!(srv, s,
            "ZADD a 1 x 2 y" => Frame::Integer(2),
            "ZADD b 10 y 20 z" => Frame::Integer(2),
            "SADD c y" => Frame::Integer(1),
            "ZUNION 2 a b WITHSCORES" => list(&["x", "1", "y", "12", "z", "20"]),
            "ZINTER 2 a b WITHSCORES AGGREGATE MAX" => list(&["y", "10"]),
            "ZINTER 3 a b c WEIGHTS 1 1 100 WITHSCORES" => list(&["y", "112"]),
            "ZDIFF 2 b a" => list(&["z"]),
            "ZUNIONSTORE out 2 a b WEIGHTS 2 1" => Frame::Integer(3),
            "ZRANGE out 0 -1 WITHSCORES" => list(&["x", "2", "y", "14", "z", "20"]),
            "ZINTERSTORE out 2 a nope" => Frame::Integer(0),
            "EXISTS out" => Frame::Integer(0),
            "ZDIFFSTORE out 2 a b" => Frame::Integer(1),
            "ZINTERCARD 2 a b" => Frame::Integer(1),
            "ZINTERCARD 2 a b LIMIT 5" => Frame::Integer(1),
            "SET str v" => Frame::ok(),
            "ZUNION 2 a str" => Frame::err(crate::cmd::WRONGTYPE),
            "ZADD str 1 a" => Frame::err(crate::cmd::WRONGTYPE),
        );
    }

    #[test]
    fn big_sorted_sets() {
        let srv = server();
        let mut s = srv.new_session(SocketAddr::from(([127, 0, 0, 1], 1)));
        for i in 0..400 {
            run(&srv, &mut s, &format!("ZADD big {i} m{i}"));
        }
        check!(srv, s,
            "ZCARD big" => Frame::Integer(400),
            "ZRANK big m250" => Frame::Integer(250),
            "ZRANGE big 398 -1" => list(&["m398", "m399"]),
            "ZRANGEBYSCORE big (100 102" => list(&["m101", "m102"]),
            "ZCOUNT big 0 (200" => Frame::Integer(200),
            "ZADD big 1000 m0" => Frame::Integer(0),
            "ZREVRANGE big 0 0" => list(&["m0"]),
        );
    }
}
