//! Byte strings stored inline when short.
//!
//! Most keys and many values are a few dozen bytes. Keeping those inside
//! the hash table slot, instead of in a separate heap block each, removes
//! two cache misses from every lookup and the allocator's per-block
//! overhead from every entry.

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};

/// Longest byte string kept inline. Chosen so [`SmallBytes`] is 32 bytes.
pub const INLINE_CAP: usize = 30;

/// A byte string: inline up to [`INLINE_CAP`] bytes, on the heap above.
#[derive(Clone)]
pub enum SmallBytes {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Heap(Vec<u8>),
}

const _: () = assert!(std::mem::size_of::<SmallBytes>() == 32);

impl SmallBytes {
    fn inline(bytes: &[u8]) -> Option<Self> {
        let len = u8::try_from(bytes.len()).ok()?;
        let mut buf = [0u8; INLINE_CAP];
        buf.get_mut(..bytes.len())?.copy_from_slice(bytes);
        Some(SmallBytes::Inline { len, buf })
    }

    pub fn from_slice(bytes: &[u8]) -> Self {
        Self::inline(bytes).unwrap_or_else(|| SmallBytes::Heap(bytes.to_vec()))
    }

    /// Takes ownership of `v`, keeping its buffer if it is too long to
    /// inline.
    pub fn from_vec(v: Vec<u8>) -> Self {
        Self::inline(&v).unwrap_or(SmallBytes::Heap(v))
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            SmallBytes::Inline { len, buf } => buf.get(..usize::from(*len)).unwrap_or_default(),
            SmallBytes::Heap(v) => v,
        }
    }

    pub fn len(&self) -> usize {
        self.as_slice().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Bytes this value holds on the heap (0 when inline).
    pub fn heap_len(&self) -> usize {
        match self {
            SmallBytes::Inline { .. } => 0,
            SmallBytes::Heap(v) => v.len(),
        }
    }

    /// Replace the contents with a copy of `bytes`. Allocates only when a
    /// long value replaces a short one, or outgrows the current buffer.
    pub fn set(&mut self, bytes: &[u8]) {
        if let Some(small) = Self::inline(bytes) {
            *self = small;
        } else if let SmallBytes::Heap(v) = self {
            v.clear();
            v.extend_from_slice(bytes);
        } else {
            *self = SmallBytes::Heap(bytes.to_vec());
        }
    }

    /// Edit the contents as a `Vec`. An inline value is copied to the heap
    /// for the edit and moved back inline afterwards if it still fits.
    pub fn with_vec<R>(&mut self, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
        let mut v = match std::mem::replace(self, SmallBytes::Heap(Vec::new())) {
            SmallBytes::Heap(v) => v,
            small @ SmallBytes::Inline { .. } => small.as_slice().to_vec(),
        };
        let r = f(&mut v);
        *self = Self::from_vec(v);
        r
    }
}

impl Borrow<[u8]> for SmallBytes {
    fn borrow(&self) -> &[u8] {
        self.as_slice()
    }
}

// Must hash exactly like `[u8]`, because the table is searched with `&[u8]`.
impl Hash for SmallBytes {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl PartialEq for SmallBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for SmallBytes {}

impl std::fmt::Debug for SmallBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", String::from_utf8_lossy(self.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_strings_are_inline_long_ones_are_not() {
        assert_eq!(SmallBytes::from_slice(b"").heap_len(), 0);
        assert_eq!(SmallBytes::from_slice(&[7; INLINE_CAP]).heap_len(), 0);
        assert_eq!(
            SmallBytes::from_slice(&[7; INLINE_CAP + 1]).heap_len(),
            INLINE_CAP + 1
        );
        assert_eq!(
            SmallBytes::from_slice(&[7; INLINE_CAP]).as_slice(),
            &[7; INLINE_CAP]
        );
        assert_eq!(SmallBytes::from_vec(vec![1; 300]).as_slice(), &[1; 300]);
    }

    #[test]
    fn set_moves_between_inline_and_heap() {
        let mut b = SmallBytes::from_slice(b"short");
        b.set(&[9; 100]);
        assert_eq!(b.as_slice(), &[9; 100]);
        b.set(&[8; 200]);
        assert_eq!(b.as_slice(), &[8; 200]);
        b.set(b"tiny");
        assert_eq!((b.as_slice(), b.heap_len()), (&b"tiny"[..], 0));
    }

    #[test]
    fn with_vec_edits_in_both_forms() {
        let mut b = SmallBytes::from_slice(b"ab");
        b.with_vec(|v| v.extend_from_slice(&[b'c'; 40]));
        assert_eq!(b.len(), 42);
        b.with_vec(|v| v.truncate(1));
        assert_eq!((b.as_slice(), b.heap_len()), (&b"a"[..], 0));
    }

    #[test]
    fn hashes_and_compares_like_a_slice() {
        use std::collections::HashMap;
        let mut m: HashMap<SmallBytes, u32> = HashMap::new();
        m.insert(SmallBytes::from_slice(b"k"), 1);
        m.insert(SmallBytes::from_slice(&[b'x'; 64]), 2);
        assert_eq!(m.get(&b"k"[..]), Some(&1));
        assert_eq!(m.get(&[b'x'; 64][..]), Some(&2));
        assert_eq!(m.get(&b"missing"[..]), None);
    }
}
