//! The hash table inside each shard, and the arena behind it.
//!
//! An open-addressing table in the style of Swiss tables. Slots come in
//! groups of eight; each group has one control word holding a byte per
//! slot: `EMPTY`, `TOMB` (deleted, keep probing) or the key's seven-bit
//! tag. A lookup compares all eight tags of a group at once with plain
//! integer arithmetic, and reads an entry only when its tag matches.
//!
//! A slot is a 4-byte [`Handle`] into the shard's [`Arena`], where the key,
//! value and deadline are packed together (see [`crate::entry`]). A group
//! with its control word is 40 bytes, so a lookup reads one cache line of
//! table and then the entry. Empty slots cost 5 bytes each, which keeps
//! the table small even when it is half full.
//!
//! Hash bits are used as follows, and must not overlap with the bits
//! `Db::shard_index` takes: the low bits pick the group, bits 50..53 pick
//! the slot a key prefers inside its group, and the top seven are the tag.
//! All of it is safe Rust.

use crate::KeyHashBuilder;
use crate::arena::{Arena, Handle, SMALL_MAX};
use crate::entry::{self, EntryRef, Layout};
use crate::prefetch;
use crate::types::Kind;

const GROUP: usize = 8;
const EMPTY: u8 = 0xFF;
const TOMB: u8 = 0x80;
const LOW_BITS: u64 = 0x0101_0101_0101_0101;
const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
const ALL_EMPTY: u64 = u64::MAX;

fn signed(n: usize) -> isize {
    isize::try_from(n).unwrap_or(isize::MAX)
}

/// Table bytes charged to each entry in memory reports: a slot and its
/// control byte, at a typical fill of two thirds.
pub(crate) const SLOT_SHARE: usize = 8;

#[derive(Debug, Clone, Copy)]
struct Group {
    ctrl: u64,
    slots: [Handle; GROUP],
}

const NEW_GROUP: Group = Group {
    ctrl: ALL_EMPTY,
    slots: [0; GROUP],
};

/// Where an entry sits in the table: group and slot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Pos {
    group: usize,
    slot: usize,
}

/// A shard's entries. See the module docs.
#[derive(Debug)]
pub(crate) struct Table {
    /// Zero or a power of two groups.
    groups: Vec<Group>,
    arena: Arena,
    len: usize,
    /// Empty slots that may still be filled before the table must grow.
    growth_left: usize,
    hasher: KeyHashBuilder,
}

/// High bit set in every byte of `word` that equals `tag`. A byte just
/// above a real match can be reported too; callers compare keys anyway.
#[inline(always)]
fn match_tag(word: u64, tag: u8) -> u64 {
    let x = word ^ (LOW_BITS * u64::from(tag));
    x.wrapping_sub(LOW_BITS) & !x & HIGH_BITS
}

/// High bit set in every `EMPTY` byte (bits 7 and 6 both set).
#[inline(always)]
fn match_empty(word: u64) -> u64 {
    word & (word << 1) & HIGH_BITS
}

/// High bit set in every byte that is `EMPTY` or `TOMB`.
#[inline(always)]
fn match_free(word: u64) -> u64 {
    word & HIGH_BITS
}

/// Index of the lowest byte flagged in `mask`.
#[inline(always)]
fn first(mask: u64) -> usize {
    (mask.trailing_zeros() / 8) as usize
}

#[inline(always)]
fn byte(word: u64, i: usize) -> u8 {
    // Truncation keeps exactly the byte we shifted down.
    #[allow(clippy::cast_possible_truncation)]
    let b = (word >> (8 * i)) as u8;
    b
}

#[inline(always)]
fn with_byte(word: u64, i: usize, b: u8) -> u64 {
    (word & !(0xFF << (8 * i))) | (u64::from(b) << (8 * i))
}

#[inline(always)]
fn tag_of(hash: u64) -> u8 {
    // Seven bits: always below 0x80, so never EMPTY or TOMB.
    #[allow(clippy::cast_possible_truncation)]
    let t = (hash >> 57) as u8;
    t
}

/// The slot inside its first group that a key goes to when it is free.
/// Knowing it without reading the table lets `prefetch` fetch that slot.
#[inline(always)]
fn preferred(hash: u64) -> usize {
    ((hash >> 50) & 7) as usize
}

impl Table {
    pub fn with_hasher(hasher: KeyHashBuilder) -> Self {
        Table {
            groups: Vec::new(),
            arena: Arena::new(),
            len: 0,
            growth_left: 0,
            hasher,
        }
    }

    pub fn hasher(&self) -> &KeyHashBuilder {
        &self.hasher
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// Slots allocated.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.groups.len() * GROUP
    }

    /// Bytes the table itself takes, entries aside.
    #[cfg(test)]
    pub fn table_bytes(&self) -> usize {
        self.groups.len() * std::mem::size_of::<Group>()
    }

    #[inline]
    fn group_of(&self, hash: u64) -> usize {
        // Truncation is fine: only the low bits are kept by the mask.
        #[allow(clippy::cast_possible_truncation)]
        let g = hash as usize;
        g & self.groups.len().wrapping_sub(1)
    }

    #[inline]
    fn handle(&self, pos: Pos) -> Option<Handle> {
        self.groups.get(pos.group)?.slots.get(pos.slot).copied()
    }

    fn set_handle(&mut self, pos: Pos, h: Handle) {
        if let Some(s) = self
            .groups
            .get_mut(pos.group)
            .and_then(|g| g.slots.get_mut(pos.slot))
        {
            *s = h;
        }
    }

    /// Start loading the group a lookup of this hash reads first.
    #[inline]
    pub fn prefetch(&self, hash: u64) {
        if let Some(g) = self.groups.get(self.group_of(hash)) {
            prefetch::read(g);
        }
    }

    /// Start loading the entry a lookup of this hash will compare first.
    /// Reads the group, so call it after [`prefetch`](Self::prefetch) has
    /// had time to bring that in.
    #[inline]
    pub fn prefetch_entry(&self, hash: u64) {
        let Some(g) = self.groups.get(self.group_of(hash)) else {
            return;
        };
        let hits = match_tag(g.ctrl, tag_of(hash));
        if hits != 0
            && let Some(&h) = g.slots.get(first(hits))
        {
            self.arena.prefetch(h);
        }
    }

    /// Position of `key`, if present.
    #[inline]
    pub fn find(&self, key: &[u8]) -> Option<Pos> {
        self.lookup(key).map(|(pos, _)| pos)
    }

    /// Position and entry of `key`, if present, reading the entry once.
    #[inline]
    pub fn lookup(&self, key: &[u8]) -> Option<(Pos, EntryRef<'_>)> {
        let hash = self.hasher.hash_bytes(key);
        let groups = self.groups.len();
        let tag = tag_of(hash);
        let mut g = self.group_of(hash);
        // Triangular steps visit every group once when the count is a power
        // of two; the bound makes termination obvious.
        for step in 1..=groups {
            let group = self.groups.get(g)?;
            let mut hits = match_tag(group.ctrl, tag);
            while hits != 0 {
                let slot = first(hits);
                if let Some(&h) = group.slots.get(slot) {
                    let b = self.arena.bytes(h);
                    if let Some(l) = Layout::read(b)
                        && l.key(b) == key
                    {
                        let e = EntryRef::new(l.value(b), l.ttl, l.kind);
                        return Some((Pos { group: g, slot }, e));
                    }
                }
                hits &= hits - 1;
            }
            if match_empty(group.ctrl) != 0 {
                return None;
            }
            g = (g + step) & (groups - 1);
        }
        None
    }

    /// The entry at `pos`.
    #[inline]
    pub fn entry(&self, pos: Pos) -> Option<EntryRef<'_>> {
        let b = self.arena.bytes(self.handle(pos)?);
        let l = Layout::read(b)?;
        Some(EntryRef::new(l.value(b), l.ttl, l.kind))
    }

    pub fn get(&self, key: &[u8]) -> Option<EntryRef<'_>> {
        self.lookup(key).map(|(_, e)| e)
    }

    /// The key of the entry at `pos`.
    pub fn key(&self, pos: Pos) -> Option<&[u8]> {
        let b = self.arena.bytes(self.handle(pos)?);
        Some(Layout::read(b)?.key(b))
    }

    /// The value of the entry at `pos`, to change in place.
    pub fn value_mut(&mut self, pos: Pos) -> Option<&mut [u8]> {
        let h = self.handle(pos)?;
        let b = self.arena.bytes_mut(h);
        let l = Layout::read(b)?;
        b.get_mut(l.value_start()..l.value_start() + l.value_len)
    }

    /// The access bytes of the entry at `pos` (see [`crate::access`]).
    pub fn access(&self, pos: Pos) -> Option<u16> {
        let b = self.arena.bytes(self.handle(pos)?);
        let raw = b.get(entry::ACCESS_AT..entry::ACCESS_AT + 2)?;
        Some(u16::from_le_bytes([*raw.first()?, *raw.get(1)?]))
    }

    /// Record a use of the entry at `pos`.
    pub fn set_access(&mut self, pos: Pos, access: u16) {
        if let Some(h) = self.handle(pos)
            && let Some(dst) = self
                .arena
                .bytes_mut(h)
                .get_mut(entry::ACCESS_AT..entry::ACCESS_AT + 2)
        {
            dst.copy_from_slice(&access.to_le_bytes());
        }
    }

    /// Record what the entry at `pos` holds.
    pub fn set_kind(&mut self, pos: Pos, kind: Kind) {
        if let Some(h) = self.handle(pos)
            && let Some(f) = self.arena.bytes_mut(h).first_mut()
        {
            *f = entry::with_kind(*f, kind);
        }
    }

    /// Up to `out.len()` entries for which `keep` holds, from a pseudo-random
    /// place in the table: `start` picks the first group, and groups follow
    /// in order (keys are spread by hash, so neighbours are as random as
    /// any). Visits at most `max_groups` groups. Returns how many it found.
    pub fn sample(
        &self,
        start: usize,
        max_groups: usize,
        out: &mut [Pos],
        mut keep: impl FnMut(EntryRef<'_>) -> bool,
    ) -> usize {
        let groups = self.groups.len();
        if groups == 0 || self.len == 0 {
            return 0;
        }
        let mut found = 0;
        for i in 0..groups.min(max_groups) {
            let gi = (start + i) & (groups - 1);
            let Some(g) = self.groups.get(gi) else {
                continue;
            };
            for slot in 0..GROUP {
                if byte(g.ctrl, slot) & 0x80 != 0 {
                    continue;
                }
                let pos = Pos { group: gi, slot };
                if self.entry(pos).is_some_and(&mut keep) {
                    let Some(o) = out.get_mut(found) else {
                        return found;
                    };
                    *o = pos;
                    found += 1;
                }
            }
        }
        found
    }

    /// Bytes the entry at `pos` occupies, its share of the table included.
    pub fn footprint(&self, pos: Pos) -> usize {
        self.handle(pos)
            .map_or(0, |h| self.arena.footprint(h) + SLOT_SHARE)
    }

    /// Add `key`, which must not be present. Returns where it went, or
    /// `None` if the arena is full (see [`Arena::alloc`]).
    pub fn insert_new(
        &mut self,
        key: &[u8],
        value: &[u8],
        ttl: u64,
        access: u16,
        kind: Kind,
    ) -> Option<Pos> {
        let hash = self.hasher.hash_bytes(key);
        let h = self
            .arena
            .alloc(entry::packed_len(key.len(), value.len(), ttl))?;
        entry::pack(self.arena.bytes_mut(h), key, value, ttl, access, kind);
        if self.growth_left == 0 {
            self.resize();
        }
        let pos = self.place(hash, h);
        if pos.is_none() {
            self.arena.free(h);
            return None;
        }
        self.len += 1;
        pos
    }

    /// Give the entry at `pos` a value of `value_len` bytes and the deadline
    /// `ttl`, keeping the first bytes of the old value, and return the new
    /// value's bytes for the caller to fill. Bytes beyond the old value are
    /// zero. The entry is rewritten in place when it still fits; otherwise
    /// it moves. On `None` the entry is unchanged.
    pub fn reshape(&mut self, pos: Pos, value_len: usize, ttl: u64) -> Option<(isize, &mut [u8])> {
        let h = self.handle(pos)?;
        let old = Layout::read(self.arena.bytes(h))?;
        if old.value_len == value_len && old.ttl == ttl {
            // Nothing moves: hand back the value as it is.
            let start = old.value_start();
            let v = self.arena.bytes_mut(h).get_mut(start..start + value_len)?;
            return Some((0, v));
        }
        let before = self.arena.footprint(h);
        let key_len = old.key_len;
        let header = entry::header_len(key_len, value_len, ttl);
        let total = header + key_len + value_len;
        let n = key_len + old.value_len.min(value_len);
        let h = if let Some(v) = self.arena.large_mut(h) {
            // Shift key and kept value if the header changed size, then
            // cut or extend. Appends extend in place, amortized by the
            // vector's growth.
            if header > old.header {
                v.splice(0..0, std::iter::repeat_n(0, header - old.header));
            } else if header < old.header {
                v.drain(0..old.header - header);
            }
            v.truncate(header + n);
            v.resize(total, 0);
            if v.capacity() > 2 * total + 64 {
                v.shrink_to(total);
            }
            h
        } else if header == old.header && total <= self.arena.room(h) {
            // Same header size (the common case: a counter or a value of
            // similar length): key and value stay where they are.
            let b = self.arena.bytes_mut(h);
            if let Some(tail) = b.get_mut(header + n..total) {
                tail.fill(0);
            }
            h
        } else if total <= self.arena.room(h) {
            let b = self.arena.bytes_mut(h);
            // Both ranges lie inside the chunk: the old entry did, and the
            // new one fits. Checked anyway, so a mistake cannot panic.
            if old.header + n > b.len() || total > b.len() {
                return None;
            }
            b.copy_within(old.header..old.header + n, header);
            if let Some(tail) = b.get_mut(header + n..total) {
                tail.fill(0);
            }
            h
        } else {
            // Move to a bigger home. A chunk's contents fit on the stack.
            let mut tmp = [0u8; SMALL_MAX];
            let part = tmp.get_mut(..n)?;
            part.copy_from_slice(self.arena.bytes(h).get(old.header..old.header + n)?);
            let new = self.arena.alloc(total)?;
            let b = self.arena.bytes_mut(new);
            match b.get_mut(header..header + n) {
                Some(dst) => dst.copy_from_slice(part),
                None => {
                    self.arena.free(new);
                    return None;
                }
            }
            if let Some(tail) = b.get_mut(header + n..total) {
                tail.fill(0);
            }
            self.arena.free(h);
            self.set_handle(pos, new);
            new
        };
        let after = self.arena.footprint(h);
        let delta = signed(after) - signed(before);
        let b = self.arena.bytes_mut(h);
        entry::write_header(b, key_len, value_len, ttl, old.access, old.kind);
        Some((delta, b.get_mut(header + key_len..total)?))
    }

    /// Put a handle for an absent key into the first free slot on its
    /// probe path. The caller has made sure a free slot exists.
    fn place(&mut self, hash: u64, h: Handle) -> Option<Pos> {
        let groups = self.groups.len();
        let mut g = self.group_of(hash);
        for step in 1..=groups {
            let group = self.groups.get_mut(g)?;
            let free = match_free(group.ctrl);
            if free != 0 {
                let want = preferred(hash);
                let at = if step == 1 && byte(group.ctrl, want) & 0x80 != 0 {
                    want
                } else {
                    first(free)
                };
                if byte(group.ctrl, at) == EMPTY {
                    self.growth_left = self.growth_left.saturating_sub(1);
                }
                group.ctrl = with_byte(group.ctrl, at, tag_of(hash));
                *group.slots.get_mut(at)? = h;
                return Some(Pos { group: g, slot: at });
            }
            g = (g + step) & (groups - 1);
        }
        None
    }

    /// Make room: double when at least half the usable slots hold keys,
    /// otherwise rebuild at the same size to clear deleted markers.
    fn resize(&mut self) {
        let old_groups = self.groups.len();
        let usable = old_groups * GROUP / 8 * 7;
        let groups = if old_groups == 0 {
            1
        } else if self.len >= usable / 2 {
            old_groups * 2
        } else {
            old_groups
        };
        let old = std::mem::replace(&mut self.groups, vec![NEW_GROUP; groups]);
        self.growth_left = groups * GROUP / 8 * 7;
        // Re-hash in arena order, not table order: handles sorted by class
        // and index walk each page front to back, so the keys stream in
        // instead of each costing a cache miss.
        let mut handles: Vec<Handle> = old
            .iter()
            .flat_map(|g| {
                g.slots
                    .iter()
                    .enumerate()
                    .filter(|&(i, _)| byte(g.ctrl, i) & 0x80 == 0)
                    .map(|(_, &h)| h)
            })
            .collect();
        drop(old);
        handles.sort_unstable();
        for h in handles {
            let b = self.arena.bytes(h);
            let key = Layout::read(b).map(|l| l.key(b)).unwrap_or_default();
            let hash = self.hasher.hash_bytes(key);
            self.place(hash, h);
        }
    }

    /// Delete the entry at `pos`.
    pub fn remove_at(&mut self, pos: Pos) {
        let Some(h) = self.handle(pos) else {
            return;
        };
        let Some(group) = self.groups.get_mut(pos.group) else {
            return;
        };
        if byte(group.ctrl, pos.slot) & 0x80 != 0 {
            return;
        }
        // If this group has an empty slot, no probe ever continued past it,
        // so the slot can go straight back to empty. Otherwise leave a
        // marker so longer probes keep going.
        let mark = if match_empty(group.ctrl) != 0 {
            self.growth_left += 1;
            EMPTY
        } else {
            TOMB
        };
        group.ctrl = with_byte(group.ctrl, pos.slot, mark);
        self.len -= 1;
        self.arena.free(h);
    }

    /// Every entry with its key and position.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], EntryRef<'_>, Pos)> {
        self.groups.iter().enumerate().flat_map(move |(gi, g)| {
            g.slots.iter().enumerate().filter_map(move |(i, &h)| {
                if byte(g.ctrl, i) & 0x80 != 0 {
                    return None;
                }
                let b = self.arena.bytes(h);
                let l = Layout::read(b)?;
                Some((
                    l.key(b),
                    EntryRef::new(l.value(b), l.ttl, l.kind),
                    Pos { group: gi, slot: i },
                ))
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn table() -> Table {
        Table::with_hasher(KeyHashBuilder::with_seeds(3, 5))
    }

    fn value(t: &Table, key: &[u8]) -> Option<Vec<u8>> {
        t.get(key).map(|e| e.value().to_vec())
    }

    fn set(t: &mut Table, key: &[u8], v: &[u8]) {
        match t.find(key) {
            Some(p) => {
                let ttl = t.entry(p).map_or(0, |e| e.ttl());
                t.reshape(p, v.len(), ttl).unwrap().1.copy_from_slice(v);
            }
            None => {
                t.insert_new(key, v, 0, 0, Kind::String).unwrap();
            }
        }
    }

    fn del(t: &mut Table, key: &[u8]) -> Option<Vec<u8>> {
        let p = t.find(key)?;
        let v = t.entry(p).map(|e| e.value().to_vec());
        t.remove_at(p);
        v
    }

    #[test]
    fn a_group_is_forty_bytes() {
        assert_eq!(std::mem::size_of::<Group>(), 40);
    }

    #[test]
    fn control_byte_matching() {
        let word = u64::from_le_bytes([0x11, EMPTY, TOMB, 0x11, 0x7F, 0x00, EMPTY, 0x22]);
        let hits = match_tag(word, 0x11);
        assert_eq!(first(hits), 0);
        assert_ne!(hits & (0x80 << 24), 0);
        assert_eq!(match_tag(word, 0x33), 0);
        assert_eq!(match_empty(word), (0x80 << 8) | (0x80 << 48));
        assert_eq!(match_free(word), (0x80 << 8) | (0x80 << 16) | (0x80 << 48));
        assert_eq!(byte(with_byte(word, 5, 0x44), 5), 0x44);
        assert_eq!(with_byte(with_byte(word, 5, 0x44), 5, 0x00), word);
        // Tags never look empty or deleted.
        for t in 0..0x80u8 {
            assert_eq!(match_free(LOW_BITS * u64::from(t)), 0);
        }
    }

    #[test]
    fn insert_get_reshape_remove() {
        let mut t = table();
        assert!(t.get(b"a").is_none());
        assert!(t.find(b"a").is_none());
        let p = t.insert_new(b"a", b"1", 0, 0, Kind::String).unwrap();
        assert_eq!(t.find(b"a"), Some(p));
        assert_eq!(value(&t, b"a"), Some(b"1".to_vec()));
        // Grow the value through every storage: chunk, bigger chunk, own
        // vector, and back down; the key and the kept prefix survive.
        for len in [5, 30, 200, 511, 600, 5000, 70_000, 3, 0, 40] {
            let before = value(&t, b"a").unwrap();
            let v = t.reshape(p, len, 0).unwrap().1;
            assert_eq!(v.len(), len);
            let keep = before.len().min(len);
            assert_eq!(&v[..keep], &before[..keep]);
            assert!(v[keep..].iter().all(|&b| b == 0));
            for (i, b) in v.iter_mut().enumerate() {
                *b = i as u8;
            }
            let got = value(&t, b"a").unwrap();
            assert_eq!(got.len(), len);
            assert!(got.iter().enumerate().all(|(i, &b)| b == i as u8));
            assert_eq!(t.find(b"a"), Some(p));
        }
        // Adding and dropping a deadline changes the header size.
        t.reshape(p, 40, 99).unwrap();
        assert_eq!(t.entry(p).unwrap().ttl(), 99);
        assert!(
            value(&t, b"a")
                .unwrap()
                .iter()
                .enumerate()
                .all(|(i, &b)| b == i as u8)
        );
        t.reshape(p, 40, 0).unwrap();
        assert_eq!(t.entry(p).unwrap().ttl(), 0);
        assert_eq!(del(&mut t, b"a").map(|v| v.len()), Some(40));
        assert_eq!(t.len(), 0);
        assert!(t.get(b"a").is_none());
    }

    #[test]
    fn grows_and_keeps_every_key() {
        let mut t = table();
        for i in 0..50_000u32 {
            let k = format!("key:{i}");
            t.insert_new(k.as_bytes(), k.as_bytes(), 0, 0, Kind::String)
                .unwrap();
        }
        assert_eq!(t.len(), 50_000);
        // Never more than 7/8 full, never less than 7/16.
        assert!(t.capacity() >= 50_000 * 8 / 7);
        assert!(t.capacity() <= 50_000 * 16 / 7 + 8);
        for i in 0..50_000u32 {
            let k = format!("key:{i}");
            assert_eq!(value(&t, k.as_bytes()), Some(k.clone().into_bytes()));
        }
        assert!(t.get(b"key:50000").is_none());
        assert_eq!(t.iter().count(), 50_000);
    }

    #[test]
    fn churn_does_not_grow_the_table_without_bound() {
        // Insert and delete far more keys than are ever live at once:
        // deleted markers must be cleared in place, not by growing.
        let mut t = table();
        for i in 0..200_000u32 {
            let k = format!("k{i}");
            t.insert_new(k.as_bytes(), b"v", 0, 0, Kind::String)
                .unwrap();
            if i >= 100 {
                let gone = format!("k{}", i - 100);
                assert!(del(&mut t, gone.as_bytes()).is_some());
            }
        }
        assert_eq!(t.len(), 100);
        assert!(t.capacity() <= 512, "capacity {}", t.capacity());
    }

    #[test]
    fn behaves_like_a_hash_map_under_random_operations() {
        let mut t = table();
        let mut model: HashMap<Vec<u8>, Vec<u8>> = HashMap::new();
        // A small xorshift generator: repeatable, no dependency.
        let mut s = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            s
        };
        for round in 0..300_000u32 {
            let r = next();
            // A small key space forces replacements and deletions; some
            // long keys and values exercise the large storage.
            let n = r % 3000;
            let key = if n % 50 == 0 {
                format!("a-long-key-that-does-not-fit-a-small-chunk-{n:08}").into_bytes()
            } else {
                format!("k{n}").into_bytes()
            };
            let vlen = match (r >> 20) % 100 {
                0 => 700 + (r >> 40) as usize % 2000,
                1..=10 => (r >> 40) as usize % 400,
                _ => (r >> 40) as usize % 20,
            };
            match (r >> 32) % 10 {
                0..=4 => {
                    let v: Vec<u8> = (0..vlen).map(|i| (i as u32 ^ round) as u8).collect();
                    set(&mut t, &key, &v);
                    model.insert(key, v);
                }
                5..=7 => {
                    assert_eq!(del(&mut t, &key), model.remove(&key));
                }
                _ => {
                    let h = t.hasher().hash_bytes(&key);
                    t.prefetch(h);
                    t.prefetch_entry(h);
                    assert_eq!(value(&t, &key), model.get(&key).cloned());
                }
            }
            assert_eq!(t.len(), model.len());
        }
        let mut seen: Vec<(Vec<u8>, Vec<u8>)> = t
            .iter()
            .map(|(k, e, _)| (k.to_vec(), e.value().to_vec()))
            .collect();
        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = model.into_iter().collect();
        seen.sort();
        expected.sort();
        assert_eq!(seen, expected);
    }

    #[test]
    fn empty_table_owns_no_memory() {
        let t = table();
        assert_eq!(t.capacity(), 0);
        assert_eq!(t.table_bytes(), 0);
        t.prefetch(123);
        t.prefetch_entry(123);
        assert!(t.get(b"x").is_none());
        assert_eq!(t.iter().count(), 0);
    }
}
