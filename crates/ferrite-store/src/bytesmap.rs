//! An open-addressing hash map from byte strings to values, for the large
//! form of hashes, sets and sorted sets.
//!
//! The standard map cannot pick a random entry without walking it, which
//! made SPOP and SRANDMEMBER linear in the size of the set. Here entries
//! sit in one array of slots, so a random slot followed by a short probe
//! finds a random entry in O(1), as Redis does with its dict.
//!
//! Linear probing with a tag byte per slot (0 = empty, otherwise the top
//! bits of the hash with the high bit set), so most failed comparisons
//! never touch the key. Deletion shifts later entries back instead of
//! leaving tombstones, so lookups never slow down with churn. The table
//! keeps at most 3/4 of its slots full and shrinks when under 1/8.

use crate::hash::KeyHashBuilder;

#[derive(Debug, Clone)]
pub struct BytesMap<V> {
    tags: Vec<u8>,
    slots: Vec<Option<(Box<[u8]>, V)>>,
    len: usize,
    hasher: KeyHashBuilder,
}

const MIN_SLOTS: usize = 8;

fn tag_of(hash: u64) -> u8 {
    // The top seven bits, with the high bit set so it is never 0.
    ((hash >> 57) as u8) | 0x80
}

impl<V> BytesMap<V> {
    pub fn new(hasher: KeyHashBuilder) -> Self {
        BytesMap {
            tags: Vec::new(),
            slots: Vec::new(),
            len: 0,
            hasher,
        }
    }

    /// A map with room for `n` entries before it grows.
    pub fn with_capacity(n: usize, hasher: KeyHashBuilder) -> Self {
        let mut m = Self::new(hasher);
        m.rebuild(slots_for(n));
        m
    }

    pub fn len(&self) -> usize {
        self.len
    }

    /// Slots allocated.
    #[cfg(test)]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Heap bytes of the table itself (not counting the keys' bytes).
    pub fn table_bytes(&self) -> usize {
        self.slots.len() * (1 + std::mem::size_of::<Option<(Box<[u8]>, V)>>())
    }

    fn mask(&self) -> usize {
        self.slots.len().wrapping_sub(1)
    }

    /// The slot holding `key`, if any.
    fn find(&self, key: &[u8]) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let hash = self.hasher.hash_bytes(key);
        let tag = tag_of(hash);
        let mask = self.mask();
        let mut i = (hash as usize) & mask;
        loop {
            match self.tags.get(i).copied()? {
                0 => return None,
                t if t == tag => {
                    if let Some(Some((k, _))) = self.slots.get(i)
                        && **k == *key
                    {
                        return Some(i);
                    }
                }
                _ => {}
            }
            i = (i + 1) & mask;
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&V> {
        let i = self.find(key)?;
        self.slots.get(i)?.as_ref().map(|(_, v)| v)
    }

    pub fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        let i = self.find(key)?;
        self.slots.get_mut(i)?.as_mut().map(|(_, v)| v)
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.find(key).is_some()
    }

    /// Insert or replace. Returns the old value.
    pub fn insert(&mut self, key: &[u8], value: V) -> Option<V> {
        if let Some(v) = self.get_mut(key) {
            return Some(std::mem::replace(v, value));
        }
        if (self.len + 1) * 4 > self.slots.len() * 3 {
            self.rebuild(slots_for(self.len + 1).max(self.slots.len() * 2));
        }
        self.place(key.into(), value);
        self.len += 1;
        None
    }

    /// Put an entry known to be missing into the first free slot.
    fn place(&mut self, key: Box<[u8]>, value: V) {
        let hash = self.hasher.hash_bytes(&key);
        let mask = self.mask();
        let mut i = (hash as usize) & mask;
        while self.tags.get(i).is_some_and(|&t| t != 0) {
            i = (i + 1) & mask;
        }
        if let (Some(t), Some(s)) = (self.tags.get_mut(i), self.slots.get_mut(i)) {
            *t = tag_of(hash);
            *s = Some((key, value));
        }
    }

    /// Remove `key`, returning its entry.
    pub fn remove(&mut self, key: &[u8]) -> Option<(Box<[u8]>, V)> {
        let i = self.find(key)?;
        let out = self.take_slot(i);
        if out.is_some() {
            self.len -= 1;
            if self.slots.len() > MIN_SLOTS && self.len * 8 < self.slots.len() {
                self.rebuild(slots_for(self.len));
            }
        }
        out
    }

    /// Empty slot `i` and shift back the entries after it that probed past
    /// it, so every entry stays reachable from its home slot.
    fn take_slot(&mut self, mut i: usize) -> Option<(Box<[u8]>, V)> {
        let out = self.slots.get_mut(i)?.take();
        if let Some(t) = self.tags.get_mut(i) {
            *t = 0;
        }
        let mask = self.mask();
        let mut j = (i + 1) & mask;
        while self.tags.get(j).is_some_and(|&t| t != 0) {
            let home = match self.slots.get(j) {
                Some(Some((k, _))) => (self.hasher.hash_bytes(k) as usize) & mask,
                _ => j,
            };
            // Move j back to i if its home is not in the cyclic range (i, j].
            let stays = if i <= j {
                i < home && home <= j
            } else {
                i < home || home <= j
            };
            if !stays {
                let moved = self.slots.get_mut(j).and_then(Option::take);
                let tag = self.tags.get(j).copied().unwrap_or(0);
                if let Some(s) = self.slots.get_mut(i) {
                    *s = moved;
                }
                if let Some(t) = self.tags.get_mut(i) {
                    *t = tag;
                }
                if let Some(t) = self.tags.get_mut(j) {
                    *t = 0;
                }
                i = j;
            }
            j = (j + 1) & mask;
        }
        out
    }

    /// Move every entry into a table of `n` slots (a power of two).
    fn rebuild(&mut self, n: usize) {
        let old = std::mem::take(&mut self.slots);
        self.tags = vec![0; n];
        self.slots = std::iter::repeat_with(|| None).take(n).collect();
        for (k, v) in old.into_iter().flatten() {
            self.place(k, v);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &V)> {
        self.slots.iter().flatten().map(|(k, v)| (&**k, v))
    }

    /// The slot of a random entry: a random slot, then the next full one.
    /// Entries after long runs of empty slots are a little more likely, as
    /// with Redis' dict; at most 3/4 full, that bias stays small.
    fn random_slot(&self, rng: u64) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        let mask = self.mask();
        let mut i = (rng as usize) & mask;
        for _ in 0..self.slots.len() {
            if self.tags.get(i).is_some_and(|&t| t != 0) {
                return Some(i);
            }
            i = (i + 1) & mask;
        }
        None
    }

    pub fn random(&self, rng: u64) -> Option<(&[u8], &V)> {
        let i = self.random_slot(rng)?;
        self.slots.get(i)?.as_ref().map(|(k, v)| (&**k, v))
    }

    /// Remove and return a random entry.
    pub fn pop_random(&mut self, rng: u64) -> Option<(Box<[u8]>, V)> {
        let i = self.random_slot(rng)?;
        let out = self.take_slot(i);
        if out.is_some() {
            self.len -= 1;
            if self.slots.len() > MIN_SLOTS && self.len * 8 < self.slots.len() {
                self.rebuild(slots_for(self.len));
            }
        }
        out
    }
}

/// Slots for `n` entries at most 3/4 full: a power of two, at least 8.
fn slots_for(n: usize) -> usize {
    (n.saturating_mul(4) / 3 + 1)
        .max(MIN_SLOTS)
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX / 2 + 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn behaves_like_a_hash_map() {
        let mut m = BytesMap::new(KeyHashBuilder::with_seeds(3, 4));
        let mut want = HashMap::new();
        let mut x = 12345u64;
        for _ in 0..50_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let key = (x % 2000).to_string().into_bytes();
            match x % 3 {
                0 | 1 => assert_eq!(m.insert(&key, x), want.insert(key, x)),
                _ => assert_eq!(m.remove(&key).map(|e| e.1), want.remove(&key)),
            }
            assert_eq!(m.len(), want.len());
        }
        for (k, v) in &want {
            assert_eq!(m.get(k), Some(v));
        }
        assert_eq!(m.iter().count(), want.len());
        // Draining through random pops leaves an empty, shrunk table.
        let mut n = 0;
        while let Some((k, v)) = m.pop_random(x.wrapping_add(n)) {
            assert_eq!(want.remove(&*k), Some(v));
            n += 1;
        }
        assert!(want.is_empty());
        assert!(m.capacity() <= MIN_SLOTS);
    }

    #[test]
    fn random_entries_are_spread() {
        let mut m = BytesMap::new(KeyHashBuilder::with_seeds(5, 6));
        for i in 0..100u32 {
            m.insert(&i.to_le_bytes(), ());
        }
        let mut seen = std::collections::HashSet::new();
        let mut x = 99u64;
        for _ in 0..5000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            seen.insert(m.random(x).map(|(k, _)| k.to_vec()));
        }
        assert_eq!(seen.len(), 100);
    }
}
