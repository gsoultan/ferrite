//! The collection types: hashes, lists, sets and sorted sets.
//!
//! Each starts out small, packed into one buffer ([`Pack`]), and switches
//! to a hash table, deque or tree once it grows past [`SMALL_ITEMS`] items
//! or holds an item longer than [`SMALL_ITEM_BYTES`], as Redis does with
//! its listpacks. Every type keeps a running estimate of the heap bytes it
//! holds, so memory accounting never has to walk a collection.

use std::cmp::Ordering;
use std::collections::{BTreeSet, VecDeque};
use std::ops::Bound;

use crate::bytesmap::BytesMap;
use crate::hash::KeyHashBuilder;
use crate::pack::{Pack, SMALL_ITEM_BYTES, SMALL_ITEMS};

/// What a key holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    String,
    Hash,
    List,
    Set,
    ZSet,
}

impl Kind {
    /// The name `TYPE` reports.
    pub fn name(self) -> &'static str {
        match self {
            Kind::String => "string",
            Kind::Hash => "hash",
            Kind::List => "list",
            Kind::Set => "set",
            Kind::ZSet => "zset",
        }
    }

    pub(crate) fn code(self) -> u8 {
        match self {
            Kind::String => 0,
            Kind::Hash => 1,
            Kind::List => 2,
            Kind::Set => 3,
            Kind::ZSet => 4,
        }
    }

    pub(crate) fn from_code(c: u8) -> Option<Kind> {
        Some(match c {
            0 => Kind::String,
            1 => Kind::Hash,
            2 => Kind::List,
            3 => Kind::Set,
            4 => Kind::ZSet,
            _ => return None,
        })
    }
}

/// The key holds another type than the command works on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrongType;

impl std::fmt::Display for WrongType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WRONGTYPE Operation against a key holding the wrong kind of value")
    }
}

/// A collection value.
#[derive(Debug, Clone)]
pub enum Object {
    Hash(HashObj),
    List(ListObj),
    Set(SetObj),
    ZSet(ZSetObj),
}

impl Object {
    pub fn kind(&self) -> Kind {
        match self {
            Object::Hash(_) => Kind::Hash,
            Object::List(_) => Kind::List,
            Object::Set(_) => Kind::Set,
            Object::ZSet(_) => Kind::ZSet,
        }
    }

    pub fn bytes(&self) -> usize {
        match self {
            Object::Hash(h) => h.bytes(),
            Object::List(l) => l.bytes(),
            Object::Set(s) => s.bytes(),
            Object::ZSet(z) => z.bytes(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            Object::Hash(h) => h.len(),
            Object::List(l) => l.len(),
            Object::Set(s) => s.len(),
            Object::ZSet(z) => z.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A collection type that commands work on through the keyspace.
pub trait Collection: Sized {
    const KIND: Kind;
    fn create(hasher: KeyHashBuilder) -> Self;
    fn into_object(self) -> Object;
    fn of(o: &Object) -> Option<&Self>;
    fn of_mut(o: &mut Object) -> Option<&mut Self>;
}

macro_rules! collection {
    ($ty:ident, $variant:ident) => {
        impl Collection for $ty {
            const KIND: Kind = Kind::$variant;
            fn create(hasher: KeyHashBuilder) -> Self {
                $ty::new(hasher)
            }
            fn into_object(self) -> Object {
                Object::$variant(self)
            }
            fn of(o: &Object) -> Option<&Self> {
                match o {
                    Object::$variant(x) => Some(x),
                    _ => None,
                }
            }
            fn of_mut(o: &mut Object) -> Option<&mut Self> {
                match o {
                    Object::$variant(x) => Some(x),
                    _ => None,
                }
            }
        }
    };
}

collection!(HashObj, Hash);
collection!(ListObj, List);
collection!(SetObj, Set);
collection!(ZSetObj, ZSet);

/// Rough heap cost of one boxed byte string beyond its bytes (pointer,
/// length and allocator rounding).
const BOX_COST: usize = 24;

fn boxed(b: &[u8]) -> Box<[u8]> {
    b.into()
}

/// `rng` reduced to an index below `n` (which must not be 0).
fn pick_index(rng: u64, n: usize) -> usize {
    usize::try_from(rng % n as u64).unwrap_or(0)
}

fn fits_small(len: usize, item: usize) -> bool {
    len <= SMALL_ITEMS && item <= SMALL_ITEM_BYTES
}

// ---------------------------------------------------------------- hashes

#[derive(Debug, Clone)]
enum HashRepr {
    /// field, value, field, value...
    Small(Pack),
    Big(BytesMap<Box<[u8]>>),
}

#[derive(Debug, Clone)]
pub struct HashObj {
    repr: HashRepr,
    hasher: KeyHashBuilder,
    /// Bytes of fields and values in the big form.
    data: usize,
}

impl HashObj {
    pub fn new(hasher: KeyHashBuilder) -> Self {
        HashObj {
            repr: HashRepr::Small(Pack::new()),
            hasher,
            data: 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            HashRepr::Small(p) => p.len() / 2,
            HashRepr::Big(m) => m.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        match &self.repr {
            HashRepr::Small(p) => p.bytes(),
            HashRepr::Big(m) => self.data + m.len() * 2 * BOX_COST + m.table_bytes(),
        }
    }

    /// Offset of `field`'s item in the small form, and of its value.
    fn small_find(p: &Pack, field: &[u8]) -> Option<(usize, usize, usize)> {
        let mut it = p.iter();
        let mut index = 0;
        while let Some((off, f)) = it.next() {
            let (voff, _) = it.next()?;
            if f == field {
                return Some((index, off, voff));
            }
            index += 1;
        }
        None
    }

    pub fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match &self.repr {
            HashRepr::Small(p) => {
                let mut it = p.iter();
                while let Some((_, f)) = it.next() {
                    let (_, v) = it.next()?;
                    if f == field {
                        return Some(v);
                    }
                }
                None
            }
            HashRepr::Big(m) => m.get(field).map(|v| &**v),
        }
    }

    pub fn contains(&self, field: &[u8]) -> bool {
        self.get(field).is_some()
    }

    /// Set `field`. Returns true if it is new.
    pub fn set(&mut self, field: &[u8], value: &[u8]) -> bool {
        if let HashRepr::Small(p) = &mut self.repr {
            match Self::small_find(p, field) {
                Some((_, _, voff)) if value.len() <= SMALL_ITEM_BYTES => {
                    p.replace_at(voff, value);
                    return false;
                }
                None if fits_small(p.len() / 2 + 1, field.len().max(value.len())) => {
                    p.push_back(field);
                    p.push_back(value);
                    return true;
                }
                _ => self.grow(),
            }
        }
        let HashRepr::Big(m) = &mut self.repr else {
            return false;
        };
        match m.get_mut(field) {
            Some(v) => {
                self.data = self.data - v.len() + value.len();
                *v = boxed(value);
                false
            }
            None => {
                self.data += field.len() + value.len();
                m.insert(field, boxed(value));
                true
            }
        }
    }

    fn grow(&mut self) {
        if let HashRepr::Small(p) = &self.repr {
            let mut m = BytesMap::with_capacity(p.len() / 2 + 1, self.hasher);
            let mut data = 0;
            let mut it = p.iter();
            while let (Some((_, f)), Some((_, v))) = (it.next(), it.next()) {
                data += f.len() + v.len();
                m.insert(f, boxed(v));
            }
            self.data = data;
            self.repr = HashRepr::Big(m);
        }
    }

    /// Remove `field`. Returns true if it was there.
    pub fn remove(&mut self, field: &[u8]) -> bool {
        match &mut self.repr {
            HashRepr::Small(p) => match Self::small_find(p, field) {
                Some((_, off, voff)) => {
                    p.remove_at(voff);
                    p.remove_at(off);
                    true
                }
                None => false,
            },
            HashRepr::Big(m) => match m.remove(field) {
                Some((_, v)) => {
                    self.data -= field.len() + v.len();
                    true
                }
                None => false,
            },
        }
    }

    /// A field and value picked by `rng`.
    pub fn random(&self, rng: u64) -> Option<(&[u8], &[u8])> {
        match &self.repr {
            HashRepr::Small(_) => {
                let n = self.len();
                (n > 0).then(|| self.iter().nth(pick_index(rng, n)))?
            }
            HashRepr::Big(m) => m.random(rng).map(|(k, v)| (k, &**v)),
        }
    }

    /// Every field with its value.
    pub fn iter(&self) -> Box<dyn Iterator<Item = (&[u8], &[u8])> + '_> {
        match &self.repr {
            HashRepr::Small(p) => {
                let mut it = p.iter();
                Box::new(std::iter::from_fn(move || {
                    let (_, f) = it.next()?;
                    let (_, v) = it.next()?;
                    Some((f, v))
                }))
            }
            HashRepr::Big(m) => Box::new(m.iter().map(|(k, v)| (k, &**v))),
        }
    }
}

// ----------------------------------------------------------------- lists

#[derive(Debug, Clone)]
enum ListRepr {
    Small(Pack),
    Big(VecDeque<Box<[u8]>>),
}

#[derive(Debug, Clone)]
pub struct ListObj {
    repr: ListRepr,
    data: usize,
}

/// Where LINSERT puts the new item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Before,
    After,
}

impl ListObj {
    pub fn new(_hasher: KeyHashBuilder) -> Self {
        ListObj {
            repr: ListRepr::Small(Pack::new()),
            data: 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            ListRepr::Small(p) => p.len(),
            ListRepr::Big(d) => d.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        match &self.repr {
            ListRepr::Small(p) => p.bytes(),
            ListRepr::Big(d) => {
                self.data + d.len() * BOX_COST + d.capacity() * std::mem::size_of::<Box<[u8]>>()
            }
        }
    }

    fn grow_for(&mut self, item: usize) {
        let ListRepr::Small(p) = &self.repr else {
            return;
        };
        if fits_small(p.len() + 1, item) {
            return;
        }
        let mut d = VecDeque::with_capacity(p.len() + 1);
        let mut data = 0;
        for (_, v) in p.iter() {
            data += v.len();
            d.push_back(boxed(v));
        }
        self.data = data;
        self.repr = ListRepr::Big(d);
    }

    pub fn push_back(&mut self, v: &[u8]) {
        self.grow_for(v.len());
        match &mut self.repr {
            ListRepr::Small(p) => p.push_back(v),
            ListRepr::Big(d) => {
                self.data += v.len();
                d.push_back(boxed(v));
            }
        }
    }

    pub fn push_front(&mut self, v: &[u8]) {
        self.grow_for(v.len());
        match &mut self.repr {
            ListRepr::Small(p) => p.push_front(v),
            ListRepr::Big(d) => {
                self.data += v.len();
                d.push_front(boxed(v));
            }
        }
    }

    pub fn pop_front(&mut self) -> Option<Vec<u8>> {
        match &mut self.repr {
            ListRepr::Small(p) => {
                let (off, v) = p.iter().next()?;
                let v = v.to_vec();
                p.remove_at(off);
                Some(v)
            }
            ListRepr::Big(d) => {
                let v = d.pop_front()?;
                self.data -= v.len();
                Some(v.into_vec())
            }
        }
    }

    pub fn pop_back(&mut self) -> Option<Vec<u8>> {
        match &mut self.repr {
            ListRepr::Small(p) => {
                let (off, v) = p.iter().last()?;
                let v = v.to_vec();
                p.remove_at(off);
                Some(v)
            }
            ListRepr::Big(d) => {
                let v = d.pop_back()?;
                self.data -= v.len();
                Some(v.into_vec())
            }
        }
    }

    /// The item at `index` (0-based from the head).
    pub fn get(&self, index: usize) -> Option<&[u8]> {
        match &self.repr {
            ListRepr::Small(p) => p.iter().nth(index).map(|(_, v)| v),
            ListRepr::Big(d) => d.get(index).map(|v| &**v),
        }
    }

    /// Replace the item at `index`. False if out of range.
    pub fn set(&mut self, index: usize, v: &[u8]) -> bool {
        if index >= self.len() {
            return false;
        }
        if v.len() > SMALL_ITEM_BYTES {
            self.grow_for(usize::MAX);
        }
        match &mut self.repr {
            ListRepr::Small(p) => match p.iter().nth(index) {
                Some((off, _)) => {
                    p.replace_at(off, v);
                    true
                }
                None => false,
            },
            ListRepr::Big(d) => match d.get_mut(index) {
                Some(slot) => {
                    self.data = self.data - slot.len() + v.len();
                    *slot = boxed(v);
                    true
                }
                None => false,
            },
        }
    }

    /// Items `start..end` (clamped).
    pub fn range(&self, start: usize, end: usize) -> Vec<&[u8]> {
        let end = end.min(self.len());
        if start >= end {
            return Vec::new();
        }
        match &self.repr {
            ListRepr::Small(p) => p
                .iter()
                .skip(start)
                .take(end - start)
                .map(|(_, v)| v)
                .collect(),
            ListRepr::Big(d) => d.range(start..end).map(|v| &**v).collect(),
        }
    }

    /// Every item, head first.
    pub fn iter(&self) -> Box<dyn Iterator<Item = &[u8]> + '_> {
        match &self.repr {
            ListRepr::Small(p) => Box::new(p.iter().map(|(_, v)| v)),
            ListRepr::Big(d) => Box::new(d.iter().map(|v| &**v)),
        }
    }

    /// Keep only items `start..end` (clamped).
    pub fn trim(&mut self, start: usize, end: usize) {
        let len = self.len();
        let end = end.min(len);
        let start = start.min(end);
        match &mut self.repr {
            ListRepr::Small(p) => p.keep_range(start, end),
            ListRepr::Big(d) => {
                for v in d.drain(end..) {
                    self.data -= v.len();
                }
                for v in d.drain(..start) {
                    self.data -= v.len();
                }
                if d.capacity() > 4 * d.len() + 16 {
                    d.shrink_to_fit();
                }
            }
        }
    }

    /// Insert `v` next to the first `pivot`. Returns false if there is none.
    pub fn insert(&mut self, side: Side, pivot: &[u8], v: &[u8]) -> bool {
        let Some(at) = self.iter().position(|x| x == pivot) else {
            return false;
        };
        let at = if side == Side::After { at + 1 } else { at };
        self.grow_for(v.len());
        match &mut self.repr {
            ListRepr::Small(p) => {
                let off = p.iter().nth(at).map_or(usize::MAX, |(o, _)| o);
                p.insert_at(off, v);
            }
            ListRepr::Big(d) => {
                self.data += v.len();
                d.insert(at, boxed(v));
            }
        }
        true
    }

    /// Remove up to `count` items equal to `v`: from the head if `count` is
    /// positive, from the tail if negative, all if zero. Returns how many.
    pub fn remove(&mut self, count: i64, v: &[u8]) -> usize {
        let limit = if count == 0 {
            usize::MAX
        } else {
            usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX)
        };
        let mut hits: Vec<usize> = self
            .iter()
            .enumerate()
            .filter(|(_, x)| *x == v)
            .map(|(i, _)| i)
            .collect();
        if count < 0 {
            hits.reverse();
        }
        hits.truncate(limit);
        hits.sort_unstable();
        let removed = hits.len();
        match &mut self.repr {
            ListRepr::Small(p) => {
                let offsets: Vec<usize> = p.iter().map(|(o, _)| o).collect();
                for &i in hits.iter().rev() {
                    if let Some(&off) = offsets.get(i) {
                        p.remove_at(off);
                    }
                }
            }
            ListRepr::Big(d) => {
                for &i in hits.iter().rev() {
                    if let Some(x) = d.remove(i) {
                        self.data -= x.len();
                    }
                }
            }
        }
        removed
    }
}

// ------------------------------------------------------------------ sets

#[derive(Debug, Clone)]
enum SetRepr {
    Small(Pack),
    Big(BytesMap<()>),
}

#[derive(Debug, Clone)]
pub struct SetObj {
    repr: SetRepr,
    hasher: KeyHashBuilder,
    data: usize,
}

impl SetObj {
    pub fn new(hasher: KeyHashBuilder) -> Self {
        SetObj {
            repr: SetRepr::Small(Pack::new()),
            hasher,
            data: 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            SetRepr::Small(p) => p.len(),
            SetRepr::Big(s) => s.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        match &self.repr {
            SetRepr::Small(p) => p.bytes(),
            SetRepr::Big(s) => self.data + s.len() * BOX_COST + s.table_bytes(),
        }
    }

    pub fn contains(&self, m: &[u8]) -> bool {
        match &self.repr {
            SetRepr::Small(p) => p.iter().any(|(_, x)| x == m),
            SetRepr::Big(s) => s.contains_key(m),
        }
    }

    /// Add `m`. Returns true if it is new.
    pub fn add(&mut self, m: &[u8]) -> bool {
        if self.contains(m) {
            return false;
        }
        if let SetRepr::Small(p) = &self.repr
            && !fits_small(p.len() + 1, m.len())
        {
            let mut s = BytesMap::with_capacity(p.len() + 1, self.hasher);
            let mut data = 0;
            for (_, x) in p.iter() {
                data += x.len();
                s.insert(x, ());
            }
            self.data = data;
            self.repr = SetRepr::Big(s);
        }
        match &mut self.repr {
            SetRepr::Small(p) => p.push_back(m),
            SetRepr::Big(s) => {
                self.data += m.len();
                s.insert(m, ());
            }
        }
        true
    }

    /// Remove `m`. Returns true if it was there.
    pub fn remove(&mut self, m: &[u8]) -> bool {
        match &mut self.repr {
            SetRepr::Small(p) => match p.iter().find(|(_, x)| *x == m) {
                Some((off, _)) => {
                    p.remove_at(off);
                    true
                }
                None => false,
            },
            SetRepr::Big(s) => {
                if s.remove(m).is_some() {
                    self.data -= m.len();
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = &[u8]> + '_> {
        match &self.repr {
            SetRepr::Small(p) => Box::new(p.iter().map(|(_, x)| x)),
            SetRepr::Big(s) => Box::new(s.iter().map(|(x, ())| x)),
        }
    }

    /// A member picked by `rng` (uniform for the small form, and close to
    /// uniform for the large one). O(1) for the large form.
    pub fn random(&self, rng: u64) -> Option<&[u8]> {
        match &self.repr {
            SetRepr::Small(p) => {
                let n = p.len();
                (n > 0).then(|| p.iter().nth(pick_index(rng, n)).map(|(_, x)| x))?
            }
            SetRepr::Big(s) => s.random(rng).map(|(k, ())| k),
        }
    }

    /// Remove and return a member picked by `rng` (SPOP).
    pub fn pop_random(&mut self, rng: u64) -> Option<Vec<u8>> {
        match &mut self.repr {
            SetRepr::Small(p) => {
                let n = p.len();
                if n == 0 {
                    return None;
                }
                let (off, x) = p.iter().nth(pick_index(rng, n))?;
                let x = x.to_vec();
                p.remove_at(off);
                Some(x)
            }
            SetRepr::Big(s) => {
                let (k, ()) = s.pop_random(rng)?;
                self.data -= k.len();
                Some(k.into_vec())
            }
        }
    }
}

// ----------------------------------------------------------- sorted sets

/// A score with a total order (NaN never gets in: commands reject it).
#[derive(Debug, Clone, Copy)]
pub struct Score(pub f64);

impl PartialEq for Score {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Score {}
impl PartialOrd for Score {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Score {
    fn cmp(&self, o: &Self) -> Ordering {
        self.0.total_cmp(&o.0)
    }
}

/// `-0.0` becomes `0.0`, so equal scores compare equal.
fn norm(s: f64) -> f64 {
    if s == 0.0 { 0.0 } else { s }
}

#[derive(Debug, Clone)]
enum ZRepr {
    /// member, score (8 bytes LE), ... in (score, member) order.
    Small(Pack),
    Big {
        scores: BytesMap<f64>,
        order: BTreeSet<(Score, Box<[u8]>)>,
    },
}

#[derive(Debug, Clone)]
pub struct ZSetObj {
    repr: ZRepr,
    hasher: KeyHashBuilder,
    data: usize,
}

fn map_bound(b: Bound<f64>, f: impl Fn(f64) -> f64) -> Bound<f64> {
    match b {
        Bound::Included(x) => Bound::Included(f(x)),
        Bound::Excluded(x) => Bound::Excluded(f(x)),
        Bound::Unbounded => Bound::Unbounded,
    }
}

fn score_bytes(s: f64) -> [u8; 8] {
    s.to_le_bytes()
}

fn read_score(b: &[u8]) -> f64 {
    b.try_into().map_or(0.0, f64::from_le_bytes)
}

impl ZSetObj {
    pub fn new(hasher: KeyHashBuilder) -> Self {
        ZSetObj {
            repr: ZRepr::Small(Pack::new()),
            hasher,
            data: 0,
        }
    }

    pub fn len(&self) -> usize {
        match &self.repr {
            ZRepr::Small(p) => p.len() / 2,
            ZRepr::Big { scores, .. } => scores.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn bytes(&self) -> usize {
        match &self.repr {
            ZRepr::Small(p) => p.bytes(),
            ZRepr::Big { scores, .. } => {
                2 * self.data + scores.len() * (2 * BOX_COST + 48) + scores.table_bytes()
            }
        }
    }

    fn small_pairs(p: &Pack) -> impl Iterator<Item = (usize, usize, &[u8], f64)> {
        let mut it = p.iter();
        std::iter::from_fn(move || {
            let (moff, m) = it.next()?;
            let (soff, s) = it.next()?;
            Some((moff, soff, m, read_score(s)))
        })
    }

    pub fn score(&self, m: &[u8]) -> Option<f64> {
        match &self.repr {
            ZRepr::Small(p) => Self::small_pairs(p).find(|x| x.2 == m).map(|x| x.3),
            ZRepr::Big { scores, .. } => scores.get(m).copied(),
        }
    }

    /// Set `m`'s score. Returns its old score, if it had one.
    pub fn insert(&mut self, m: &[u8], score: f64) -> Option<f64> {
        let score = norm(score);
        let old = self.score(m);
        if old == Some(score) {
            return old;
        }
        if old.is_some() {
            self.remove(m);
        }
        if let ZRepr::Small(p) = &self.repr
            && !fits_small(p.len() / 2 + 1, m.len())
        {
            let mut scores = BytesMap::with_capacity(p.len() / 2 + 1, self.hasher);
            let mut order = BTreeSet::new();
            let mut data = 0;
            for (_, _, x, s) in Self::small_pairs(p) {
                data += x.len();
                scores.insert(x, s);
                order.insert((Score(s), boxed(x)));
            }
            self.data = data;
            self.repr = ZRepr::Big { scores, order };
        }
        match &mut self.repr {
            ZRepr::Small(p) => {
                let key = (Score(score), m);
                let at = Self::small_pairs(p)
                    .find(|&(_, _, x, s)| (Score(s), x) > key)
                    .map_or(usize::MAX, |x| x.0);
                if at == usize::MAX {
                    p.push_back(m);
                    p.push_back(&score_bytes(score));
                } else {
                    p.insert_at(at, &score_bytes(score));
                    p.insert_at(at, m);
                }
            }
            ZRepr::Big { scores, order } => {
                self.data += m.len();
                scores.insert(m, score);
                order.insert((Score(score), boxed(m)));
            }
        }
        old
    }

    /// Remove `m`. Returns true if it was there.
    pub fn remove(&mut self, m: &[u8]) -> bool {
        match &mut self.repr {
            ZRepr::Small(p) => {
                let Some((moff, soff, _, _)) = Self::small_pairs(p).find(|x| x.2 == m) else {
                    return false;
                };
                p.remove_at(soff);
                p.remove_at(moff);
                true
            }
            ZRepr::Big { scores, order } => {
                let Some((k, s)) = scores.remove(m) else {
                    return false;
                };
                order.remove(&(Score(s), k));
                self.data -= m.len();
                true
            }
        }
    }

    /// Members with scores, lowest first.
    pub fn iter(&self) -> Box<dyn DoubleEndedIterator<Item = (&[u8], f64)> + '_> {
        match &self.repr {
            ZRepr::Small(p) => {
                let v: Vec<(&[u8], f64)> = Self::small_pairs(p).map(|x| (x.2, x.3)).collect();
                Box::new(v.into_iter())
            }
            ZRepr::Big { order, .. } => Box::new(order.iter().map(|(s, m)| (&**m, s.0))),
        }
    }

    /// Members with scores within `lo..hi`, lowest first. Finds the start
    /// in O(log n) in the large form.
    pub fn by_score(
        &self,
        lo: Bound<f64>,
        hi: Bound<f64>,
    ) -> Box<dyn Iterator<Item = (&[u8], f64)> + '_> {
        let lo = map_bound(lo, norm);
        let hi = map_bound(hi, norm);
        let inside = move |s: f64| {
            let above = match lo {
                Bound::Included(x) => Score(s) >= Score(x),
                Bound::Excluded(x) => Score(s) > Score(x),
                Bound::Unbounded => true,
            };
            let below = match hi {
                Bound::Included(x) => Score(s) <= Score(x),
                Bound::Excluded(x) => Score(s) < Score(x),
                Bound::Unbounded => true,
            };
            above && below
        };
        match &self.repr {
            ZRepr::Small(_) => Box::new(self.iter().filter(move |&(_, s)| inside(s))),
            ZRepr::Big { order, .. } => {
                let empty: Box<[u8]> = Box::default();
                // The empty member sorts first among equal scores.
                let start = match lo {
                    Bound::Included(x) | Bound::Excluded(x) => {
                        Bound::Included((Score(x), empty.clone()))
                    }
                    Bound::Unbounded => Bound::Unbounded,
                };
                Box::new(
                    order
                        .range((start, Bound::Unbounded))
                        .map(|(s, m)| (&**m, s.0))
                        .skip_while(move |&(_, s)| !inside(s))
                        .take_while(move |&(_, s)| inside(s)),
                )
            }
        }
    }

    /// A member and its score picked by `rng`.
    pub fn random(&self, rng: u64) -> Option<(&[u8], f64)> {
        match &self.repr {
            ZRepr::Small(_) => {
                let n = self.len();
                (n > 0).then(|| self.iter().nth(pick_index(rng, n)))?
            }
            ZRepr::Big { scores, .. } => scores.random(rng).map(|(k, s)| (k, *s)),
        }
    }

    /// 0-based rank of `m`, lowest score first.
    pub fn rank(&self, m: &[u8]) -> Option<usize> {
        let s = self.score(m)?;
        match &self.repr {
            ZRepr::Small(p) => Self::small_pairs(p).position(|x| x.2 == m),
            ZRepr::Big { order, .. } => Some(order.range(..(Score(s), boxed(m))).count()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h() -> KeyHashBuilder {
        KeyHashBuilder::with_seeds(1, 2)
    }

    #[test]
    fn hashes_work_small_and_big() {
        for n in [10usize, 1000] {
            let mut x = HashObj::new(h());
            for i in 0..n {
                assert!(x.set(format!("f{i}").as_bytes(), format!("v{i}").as_bytes()));
            }
            assert!(!x.set(b"f3", b"three"));
            assert_eq!(x.len(), n);
            assert_eq!(x.get(b"f3"), Some(&b"three"[..]));
            assert_eq!(x.get(b"nope"), None);
            assert!(x.remove(b"f3"));
            assert!(!x.remove(b"f3"));
            assert_eq!(x.iter().count(), n - 1);
            assert!(x.bytes() > 0);
        }
        // A long value switches to the big form, keeping what was there.
        let mut x = HashObj::new(h());
        x.set(b"a", b"1");
        x.set(b"b", &[b'x'; 100]);
        assert_eq!(x.get(b"a"), Some(&b"1"[..]));
        assert_eq!(x.get(b"b").map(<[u8]>::len), Some(100));
        assert!(matches!(x.repr, HashRepr::Big(_)));
    }

    #[test]
    fn lists_work_small_and_big() {
        for n in [5usize, 500] {
            let mut l = ListObj::new(h());
            for i in 0..n {
                l.push_back(i.to_string().as_bytes());
            }
            l.push_front(b"head");
            assert_eq!(l.len(), n + 1);
            assert_eq!(l.get(0), Some(&b"head"[..]));
            assert_eq!(l.get(1), Some(&b"0"[..]));
            assert!(l.set(1, b"zero"));
            assert!(!l.set(n + 5, b"x"));
            assert!(l.insert(Side::After, b"zero", b"after"));
            assert!(l.insert(Side::Before, b"head", b"first"));
            assert!(!l.insert(Side::Before, b"missing", b"x"));
            assert_eq!(
                l.range(0, 4),
                vec![&b"first"[..], b"head", b"zero", b"after"]
            );
            assert_eq!(l.pop_front(), Some(b"first".to_vec()));
            let last = (n - 1).to_string().into_bytes();
            assert_eq!(l.pop_back(), Some(last));
            l.push_back(b"dup");
            l.push_front(b"dup");
            l.push_back(b"dup");
            assert_eq!(l.remove(-1, b"dup"), 1);
            assert_eq!(l.get(l.len() - 1), Some(&b"dup"[..]));
            assert_eq!(l.remove(0, b"dup"), 2);
            l.trim(1, 3);
            assert_eq!(l.range(0, 10), vec![&b"zero"[..], b"after"]);
        }
    }

    #[test]
    fn sets_work_small_and_big() {
        for n in [5usize, 500] {
            let mut s = SetObj::new(h());
            for i in 0..n {
                assert!(s.add(i.to_string().as_bytes()));
            }
            assert!(!s.add(b"1"));
            assert!(s.contains(b"1"));
            assert!(s.remove(b"1"));
            assert!(!s.contains(b"1"));
            assert_eq!(s.len(), n - 1);
            assert!(s.random(12345).is_some());
        }
    }

    #[test]
    fn sorted_sets_keep_order_small_and_big() {
        for n in [5usize, 500] {
            let mut z = ZSetObj::new(h());
            for i in (0..n).rev() {
                assert_eq!(z.insert(format!("m{i:04}").as_bytes(), i as f64), None);
            }
            // Same score: ordered by member.
            z.insert(b"a", 2.0);
            assert_eq!(z.insert(b"m0001", 1.0), Some(1.0));
            assert_eq!(z.insert(b"m0000", 10_000.0), Some(0.0));
            let order: Vec<_> = z.iter().map(|(m, _)| m.to_vec()).collect();
            assert_eq!(order[0], b"m0001");
            assert_eq!(order[1], b"a");
            assert_eq!(order.last().unwrap(), b"m0000");
            assert_eq!(z.rank(b"a"), Some(1));
            assert_eq!(z.rank(b"m0000"), Some(n));
            assert_eq!(z.score(b"a"), Some(2.0));
            assert!(z.remove(b"a"));
            assert!(!z.remove(b"a"));
            assert_eq!(z.len(), n);
            let mid: Vec<f64> = z
                .by_score(Bound::Excluded(2.0), Bound::Included(4.0))
                .map(|(_, s)| s)
                .collect();
            assert_eq!(mid, [3.0, 4.0]);
            let top = z
                .by_score(Bound::Included(10_000.0), Bound::Unbounded)
                .count();
            assert_eq!(top, 1);
            assert_eq!(
                z.by_score(Bound::Excluded(10_000.0), Bound::Unbounded)
                    .count(),
                0
            );
            // -0 and 0 are the same score.
            z.insert(b"zero", -0.0);
            assert_eq!(z.insert(b"zero", 0.0), Some(0.0));
        }
    }
}
