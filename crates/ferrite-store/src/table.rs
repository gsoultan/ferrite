//! The hash table inside each shard.
//!
//! An open-addressing table in the style of Swiss tables, written for this
//! store so that a lookup can be announced ahead of time ([`Table::prefetch`])
//! and so that later work (denser slots, our own allocator) has a place to
//! go. All of it is safe Rust.
//!
//! Slots come in groups of eight. Each group has one control word holding a
//! byte per slot: `EMPTY`, `TOMB` (deleted, keep probing) or the key's
//! seven-bit tag. A lookup compares all eight tags of a group at once with
//! plain integer arithmetic, and looks at a slot only when its tag matches.
//!
//! Hash bits are used as follows, and must not overlap with the bits
//! `Db::shard_index` takes: the low bits pick the group, bits 50..53 pick
//! the slot a key prefers inside its group, and the top seven are the tag.

use crate::prefetch;
use crate::{Entry, KeyHashBuilder, SmallBytes};

const GROUP: usize = 8;
const EMPTY: u8 = 0xFF;
const TOMB: u8 = 0x80;
const LOW_BITS: u64 = 0x0101_0101_0101_0101;
const HIGH_BITS: u64 = 0x8080_8080_8080_8080;
const ALL_EMPTY: u64 = u64::MAX;

type Slot = Option<(SmallBytes, Entry)>;

/// A map from keys to entries. See the module docs.
#[derive(Debug)]
pub struct Table {
    /// One control word per group; its length is zero or a power of two.
    ctrl: Vec<u64>,
    /// `ctrl.len() * GROUP` slots.
    slots: Vec<Slot>,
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
            ctrl: Vec::new(),
            slots: Vec::new(),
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

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Slots allocated.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    fn group_of(&self, hash: u64) -> usize {
        // Truncation is fine: only the low bits are kept by the mask.
        #[allow(clippy::cast_possible_truncation)]
        let g = hash as usize;
        g & self.ctrl.len().wrapping_sub(1)
    }

    /// Start loading the memory a lookup of a key with this hash will read.
    #[inline]
    pub fn prefetch(&self, hash: u64) {
        if self.ctrl.is_empty() {
            return;
        }
        let g = self.group_of(hash);
        if let Some(word) = self.ctrl.get(g) {
            prefetch::read(word);
        }
        if let Some(slot) = self.slots.get(g * GROUP + preferred(hash)) {
            prefetch::read(slot);
            prefetch::read_at(slot, 64);
        }
    }

    /// Slot index of `key`, if present.
    #[inline]
    fn find(&self, hash: u64, key: &[u8]) -> Option<usize> {
        let groups = self.ctrl.len();
        let tag = tag_of(hash);
        let mut g = self.group_of(hash);
        // Triangular steps visit every group once when the count is a power
        // of two; the bound makes termination obvious.
        for step in 1..=groups {
            let word = *self.ctrl.get(g)?;
            let mut hits = match_tag(word, tag);
            while hits != 0 {
                let i = g * GROUP + first(hits);
                if let Some(Some((k, _))) = self.slots.get(i)
                    && k.as_slice() == key
                {
                    return Some(i);
                }
                hits &= hits - 1;
            }
            if match_empty(word) != 0 {
                return None;
            }
            g = (g + step) & (groups - 1);
        }
        None
    }

    pub fn get(&self, key: &[u8]) -> Option<&Entry> {
        let i = self.find(self.hasher.hash_bytes(key), key)?;
        self.slots.get(i)?.as_ref().map(|(_, e)| e)
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        let i = self.find(self.hasher.hash_bytes(key), key)?;
        self.slots.get_mut(i)?.as_mut().map(|(_, e)| e)
    }

    #[cfg(test)]
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.find(self.hasher.hash_bytes(key), key).is_some()
    }

    /// Store `entry` under `key`, returning the entry it replaced.
    pub fn insert(&mut self, key: SmallBytes, entry: Entry) -> Option<Entry> {
        let hash = self.hasher.hash_bytes(key.as_slice());
        if let Some(i) = self.find(hash, key.as_slice())
            && let Some(Some((_, e))) = self.slots.get_mut(i)
        {
            return Some(std::mem::replace(e, entry));
        }
        if self.growth_left == 0 {
            self.resize();
        }
        self.place(hash, key, entry);
        self.len += 1;
        None
    }

    /// Put a key known to be absent into the first free slot on its probe
    /// path. The caller has made sure a free slot exists.
    fn place(&mut self, hash: u64, key: SmallBytes, entry: Entry) {
        let groups = self.ctrl.len();
        let mut g = self.group_of(hash);
        for step in 1..=groups {
            let Some(word) = self.ctrl.get_mut(g) else {
                return;
            };
            let free = match_free(*word);
            if free != 0 {
                let want = preferred(hash);
                let at = if step == 1 && byte(*word, want) & 0x80 != 0 {
                    want
                } else {
                    first(free)
                };
                if byte(*word, at) == EMPTY {
                    self.growth_left = self.growth_left.saturating_sub(1);
                }
                *word = with_byte(*word, at, tag_of(hash));
                if let Some(slot) = self.slots.get_mut(g * GROUP + at) {
                    *slot = Some((key, entry));
                }
                return;
            }
            g = (g + step) & (groups - 1);
        }
    }

    /// Make room: double when at least half the usable slots hold keys,
    /// otherwise rebuild at the same size to clear deleted markers.
    fn resize(&mut self) {
        let old_groups = self.ctrl.len();
        let usable = old_groups * GROUP / 8 * 7;
        let groups = if old_groups == 0 {
            1
        } else if self.len >= usable / 2 {
            old_groups * 2
        } else {
            old_groups
        };
        let old = std::mem::take(&mut self.slots);
        self.ctrl = vec![ALL_EMPTY; groups];
        self.slots = std::iter::repeat_with(|| None)
            .take(groups * GROUP)
            .collect();
        self.growth_left = groups * GROUP / 8 * 7;
        for (key, entry) in old.into_iter().flatten() {
            let hash = self.hasher.hash_bytes(key.as_slice());
            self.place(hash, key, entry);
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> Option<Entry> {
        let i = self.find(self.hasher.hash_bytes(key), key)?;
        let (g, at) = (i / GROUP, i % GROUP);
        let word = self.ctrl.get_mut(g)?;
        // If this group has an empty slot, no probe ever continued past it,
        // so the slot can go straight back to empty. Otherwise leave a
        // marker so longer probes keep going.
        let mark = if match_empty(*word) != 0 {
            self.growth_left += 1;
            EMPTY
        } else {
            TOMB
        };
        *word = with_byte(*word, at, mark);
        self.len -= 1;
        self.slots.get_mut(i)?.take().map(|(_, e)| e)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&SmallBytes, &Entry)> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref().map(|(k, e)| (k, e)))
    }

    pub fn keys(&self) -> impl Iterator<Item = &SmallBytes> {
        self.iter().map(|(k, _)| k)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn entry(v: &[u8]) -> Entry {
        Entry {
            value: SmallBytes::from_slice(v),
            expires_at: None,
        }
    }

    fn table() -> Table {
        Table::with_hasher(KeyHashBuilder::with_seeds(3, 5))
    }

    #[test]
    fn a_slot_is_eighty_bytes() {
        assert_eq!(std::mem::size_of::<Slot>(), 80);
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
    fn insert_get_replace_remove() {
        let mut t = table();
        assert!(t.get(b"a").is_none());
        assert!(t.remove(b"a").is_none());
        assert!(
            t.insert(SmallBytes::from_slice(b"a"), entry(b"1"))
                .is_none()
        );
        assert_eq!(t.get(b"a").map(Entry::value), Some(&b"1"[..]));
        let old = t.insert(SmallBytes::from_slice(b"a"), entry(b"2"));
        assert_eq!(old.as_ref().map(Entry::value), Some(&b"1"[..]));
        assert_eq!(t.len(), 1);
        if let Some(e) = t.get_mut(b"a") {
            e.value.set(b"3");
        }
        assert_eq!(t.remove(b"a").as_ref().map(Entry::value), Some(&b"3"[..]));
        assert!(t.is_empty());
        assert!(!t.contains_key(b"a"));
    }

    #[test]
    fn grows_and_keeps_every_key() {
        let mut t = table();
        for i in 0..50_000u32 {
            let k = format!("key:{i}");
            assert!(
                t.insert(SmallBytes::from_slice(k.as_bytes()), entry(k.as_bytes()))
                    .is_none()
            );
        }
        assert_eq!(t.len(), 50_000);
        // Never more than 7/8 full, never less than 7/16.
        assert!(t.capacity() >= 50_000 * 8 / 7);
        assert!(t.capacity() <= 50_000 * 16 / 7 + 8);
        for i in 0..50_000u32 {
            let k = format!("key:{i}");
            assert_eq!(t.get(k.as_bytes()).map(Entry::value), Some(k.as_bytes()));
        }
        assert!(t.get(b"key:50000").is_none());
        assert_eq!(t.iter().count(), 50_000);
        assert_eq!(t.keys().count(), 50_000);
    }

    #[test]
    fn churn_does_not_grow_the_table_without_bound() {
        // Insert and delete far more keys than are ever live at once:
        // deleted markers must be cleared in place, not by growing.
        let mut t = table();
        for i in 0..200_000u32 {
            let k = format!("k{i}");
            t.insert(SmallBytes::from_slice(k.as_bytes()), entry(b"v"));
            if i >= 100 {
                let gone = format!("k{}", i - 100);
                assert!(t.remove(gone.as_bytes()).is_some());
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
            // A small key space forces replacements and deletions; a few
            // long keys exercise heap-stored keys.
            let n = r % 3000;
            let key = if n % 50 == 0 {
                format!("a-long-key-that-does-not-fit-inline-{n:08}").into_bytes()
            } else {
                format!("k{n}").into_bytes()
            };
            match (r >> 32) % 10 {
                0..=4 => {
                    let v = round.to_le_bytes().to_vec();
                    let old = t.insert(SmallBytes::from_slice(&key), entry(&v));
                    let expected = model.insert(key, v);
                    assert_eq!(old.map(|e| e.value().to_vec()), expected);
                }
                5..=7 => {
                    let old = t.remove(&key);
                    assert_eq!(old.map(|e| e.value().to_vec()), model.remove(&key));
                }
                _ => {
                    t.prefetch(t.hasher().hash_bytes(&key));
                    assert_eq!(
                        t.get(&key).map(|e| e.value().to_vec()),
                        model.get(&key).cloned()
                    );
                }
            }
            assert_eq!(t.len(), model.len());
        }
        let mut seen: Vec<Vec<u8>> = t.keys().map(|k| k.as_slice().to_vec()).collect();
        let mut expected: Vec<Vec<u8>> = model.keys().cloned().collect();
        seen.sort();
        expected.sort();
        assert_eq!(seen, expected);
    }

    #[test]
    fn empty_table_owns_no_memory() {
        let t = table();
        assert_eq!(t.capacity(), 0);
        t.prefetch(123);
        assert!(t.get(b"x").is_none());
        assert_eq!(t.iter().count(), 0);
    }
}
