//! How a key, its value and its deadline are packed into one byte string.
//!
//! ```text
//! flags (1 byte: bit 0 TTL, bits 1-3 kind) | access (2 bytes) | key length (varint)
//! | value length (varint) | deadline (8 bytes, only if flags has TTL)
//! | key | value
//! ```
//!
//! A 16-byte key with a 3-byte value takes 24 bytes. Lengths are LEB128
//! varints, so short ones take one byte. The deadline is in clock ticks
//! (see [`crate::clock`]); 0 means none. `access` records recent use for
//! LRU and LFU eviction (see [`crate::access`]). A key that holds a
//! collection has kind other than string, and its value is the 4-byte id
//! of the collection in its shard (see [`crate::types`]).

use std::time::Instant;

use crate::clock;
use crate::types::{Kind, Object};

const TTL: u8 = 1;
const KIND_SHIFT: u8 = 1;
const KIND_MASK: u8 = 0b1110;

/// The flags byte for a deadline and a kind.
pub(crate) fn flags(ttl: u64, kind: Kind) -> u8 {
    (if ttl == 0 { 0 } else { TTL }) | (kind.code() << KIND_SHIFT)
}

/// The kind recorded in a flags byte.
pub(crate) fn kind_of(flags: u8) -> Kind {
    Kind::from_code((flags & KIND_MASK) >> KIND_SHIFT).unwrap_or(Kind::String)
}

/// `flags` with its kind replaced.
pub(crate) fn with_kind(flags: u8, kind: Kind) -> u8 {
    (flags & !KIND_MASK) | (kind.code() << KIND_SHIFT)
}

/// Bytes a varint takes for `n`.
pub(crate) fn varint_len(n: usize) -> usize {
    let bits = usize::BITS - (n | 1).leading_zeros();
    bits.div_ceil(7) as usize
}

fn put_varint(buf: &mut [u8], mut n: usize) -> usize {
    let mut i = 0;
    loop {
        // Low seven bits; the truncation is the point.
        #[allow(clippy::cast_possible_truncation)]
        let low = (n & 0x7f) as u8;
        n >>= 7;
        let byte = if n == 0 { low } else { low | 0x80 };
        if let Some(b) = buf.get_mut(i) {
            *b = byte;
        }
        i += 1;
        if n == 0 {
            return i;
        }
    }
}

fn get_varint(buf: &[u8]) -> Option<(usize, usize)> {
    let mut n: usize = 0;
    for (i, &b) in buf.iter().enumerate().take(10) {
        let part = usize::from(b & 0x7f).checked_shl(7 * i as u32)?;
        n |= part;
        if b & 0x80 == 0 {
            return Some((n, i + 1));
        }
    }
    None
}

/// Bytes before the lengths: flags and access.
const FIXED: usize = 3;

/// Header bytes for these lengths and deadline.
pub(crate) fn header_len(key_len: usize, value_len: usize, ttl: u64) -> usize {
    FIXED + varint_len(key_len) + varint_len(value_len) + if ttl == 0 { 0 } else { 8 }
}

/// Total packed size.
pub(crate) fn packed_len(key_len: usize, value_len: usize, ttl: u64) -> usize {
    header_len(key_len, value_len, ttl) + key_len + value_len
}

/// Write the header at the start of `buf` and return its length. `buf`
/// must hold at least [`header_len`] bytes; shorter buffers get a cut
/// header, which [`Layout::read`] then rejects.
pub(crate) fn write_header(
    buf: &mut [u8],
    key_len: usize,
    value_len: usize,
    ttl: u64,
    access: u16,
    kind: Kind,
) -> usize {
    if let Some(f) = buf.get_mut(..FIXED) {
        let [a0, a1] = access.to_le_bytes();
        f.copy_from_slice(&[flags(ttl, kind), a0, a1]);
    }
    let mut at = FIXED;
    at += put_varint(buf.get_mut(at..).unwrap_or_default(), key_len);
    at += put_varint(buf.get_mut(at..).unwrap_or_default(), value_len);
    if ttl != 0 {
        if let Some(dst) = buf.get_mut(at..at + 8) {
            dst.copy_from_slice(&ttl.to_le_bytes());
        }
        at += 8;
    }
    at
}

/// Where the access bytes sit in a packed entry.
pub(crate) const ACCESS_AT: usize = 1;

/// Where the parts of a packed entry are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Layout {
    pub header: usize,
    pub key_len: usize,
    pub value_len: usize,
    pub ttl: u64,
    pub access: u16,
    pub kind: Kind,
}

impl Layout {
    /// Read the header of `buf`. `None` if it is cut short or claims more
    /// bytes than `buf` has.
    #[inline]
    pub fn read(buf: &[u8]) -> Option<Layout> {
        let (flags, access, key_len, value_len, mut header) = match buf.get(..FIXED + 2)? {
            // Both lengths under 128: one byte each, the common case.
            &[f, a0, a1, k, v] if (k | v) < 0x80 => (
                f,
                u16::from_le_bytes([a0, a1]),
                usize::from(k),
                usize::from(v),
                FIXED + 2,
            ),
            _ => {
                let fixed: [u8; FIXED] = buf.get(..FIXED)?.try_into().ok()?;
                let (key_len, a) = get_varint(buf.get(FIXED..)?)?;
                let (value_len, b) = get_varint(buf.get(FIXED + a..)?)?;
                let access = u16::from_le_bytes([fixed[1], fixed[2]]);
                (fixed[0], access, key_len, value_len, FIXED + a + b)
            }
        };
        let mut ttl = 0;
        if flags & TTL != 0 {
            let raw: [u8; 8] = buf.get(header..header + 8)?.try_into().ok()?;
            ttl = u64::from_le_bytes(raw);
            header += 8;
        }
        let l = Layout {
            header,
            key_len,
            value_len,
            ttl,
            access,
            kind: kind_of(flags),
        };
        (l.end()? <= buf.len()).then_some(l)
    }

    pub fn key_start(&self) -> usize {
        self.header
    }

    pub fn value_start(&self) -> usize {
        self.header + self.key_len
    }

    pub fn end(&self) -> Option<usize> {
        self.header
            .checked_add(self.key_len)?
            .checked_add(self.value_len)
    }

    pub fn key<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        buf.get(self.key_start()..self.value_start())
            .unwrap_or_default()
    }

    pub fn value<'a>(&self, buf: &'a [u8]) -> &'a [u8] {
        buf.get(self.value_start()..self.value_start() + self.value_len)
            .unwrap_or_default()
    }
}

/// Pack a whole entry into `buf`, which must hold [`packed_len`] bytes.
pub(crate) fn pack(buf: &mut [u8], key: &[u8], value: &[u8], ttl: u64, access: u16, kind: Kind) {
    let h = write_header(buf, key.len(), value.len(), ttl, access, kind);
    if let Some(dst) = buf.get_mut(h..h + key.len()) {
        dst.copy_from_slice(key);
    }
    let v = h + key.len();
    if let Some(dst) = buf.get_mut(v..v + value.len()) {
        dst.copy_from_slice(value);
    }
}

/// A stored value with its optional deadline, borrowed from the keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryRef<'a> {
    value: &'a [u8],
    ttl: u64,
    kind: Kind,
}

impl<'a> EntryRef<'a> {
    pub(crate) fn new(value: &'a [u8], ttl: u64, kind: Kind) -> Self {
        EntryRef { value, ttl, kind }
    }

    /// The string value. For a collection this is its id in the shard;
    /// check [`kind`](Self::kind) first.
    pub fn value(&self) -> &'a [u8] {
        self.value
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }

    /// The id of the collection this entry holds.
    pub(crate) fn object_id(&self) -> Option<u32> {
        if self.kind == Kind::String {
            return None;
        }
        Some(u32::from_le_bytes(self.value.try_into().ok()?))
    }

    pub fn expires_at(&self) -> Option<Instant> {
        (self.ttl != 0).then(|| clock::from_ticks(self.ttl))
    }

    pub(crate) fn ttl(&self) -> u64 {
        self.ttl
    }

    pub(crate) fn is_expired(&self, now: u64) -> bool {
        self.ttl != 0 && self.ttl <= now
    }

    /// An owned copy of a string entry. A collection's copy has an empty
    /// value and no collection: take it with a removal instead.
    pub fn to_owned(&self) -> Entry {
        Entry {
            value: if self.kind == Kind::String {
                self.value.to_vec()
            } else {
                Vec::new()
            },
            expires_at: self.expires_at(),
            object: None,
        }
    }
}

/// A value with its optional deadline, owned (returned by removals). A
/// removed collection comes with it, so RENAME can move it.
#[derive(Debug, Clone)]
pub struct Entry {
    value: Vec<u8>,
    expires_at: Option<Instant>,
    object: Option<Object>,
}

impl PartialEq for Entry {
    /// Strings compare by value and deadline; collections never compare equal.
    fn eq(&self, o: &Self) -> bool {
        self.object.is_none()
            && o.object.is_none()
            && self.value == o.value
            && self.expires_at == o.expires_at
    }
}

impl Entry {
    pub(crate) fn with_object(object: Object, expires_at: Option<Instant>) -> Self {
        Entry {
            value: Vec::new(),
            expires_at,
            object: Some(object),
        }
    }

    pub(crate) fn into_parts(self) -> (Vec<u8>, Option<Instant>, Option<Object>) {
        (self.value, self.expires_at, self.object)
    }

    pub fn kind(&self) -> Kind {
        self.object.as_ref().map_or(Kind::String, Object::kind)
    }

    pub fn value(&self) -> &[u8] {
        &self.value
    }

    pub fn into_value(self) -> Vec<u8> {
        self.value
    }

    pub fn expires_at(&self) -> Option<Instant> {
        self.expires_at
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varints_round_trip() {
        for n in [0, 1, 127, 128, 300, 16_383, 16_384, 1 << 29, usize::MAX] {
            let mut buf = [0u8; 10];
            let w = put_varint(&mut buf, n);
            assert_eq!(w, varint_len(n), "{n}");
            assert_eq!(get_varint(&buf), Some((n, w)));
        }
        // Cut short, or longer than any usize.
        assert_eq!(get_varint(&[0x80]), None);
        assert_eq!(get_varint(&[0xff; 11]), None);
    }

    #[test]
    fn pack_and_read_back() {
        for (key, value, ttl) in [
            (&b"key:000000123456"[..], &b"xxx"[..], 0u64),
            (b"", b"", 0),
            (b"k", &[7u8; 300][..], 123_456_789),
            (&[1u8; 200][..], b"v", u64::MAX),
        ] {
            let len = packed_len(key.len(), value.len(), ttl);
            let mut buf = vec![0xAA; len + 5];
            pack(&mut buf, key, value, ttl, 0xBEEF, Kind::Set);
            let l = Layout::read(&buf).unwrap();
            assert_eq!(l.access, 0xBEEF);
            assert_eq!(l.kind, Kind::Set);
            assert_eq!(l.end(), Some(len));
            assert_eq!(l.key(&buf), key);
            assert_eq!(l.value(&buf), value);
            assert_eq!(l.ttl, ttl);
            // Every shorter cut is rejected, never misread.
            for cut in 0..len {
                assert_eq!(Layout::read(&buf[..cut]), None, "cut {cut}");
            }
        }
        assert_eq!(packed_len(16, 3, 0), 24);
    }
}
