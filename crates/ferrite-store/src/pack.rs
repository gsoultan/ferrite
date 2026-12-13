//! A compact sequence of byte strings in one buffer, for small collections.
//!
//! Each item is a varint length followed by its bytes, so a list of short
//! strings costs one or two bytes of overhead per item instead of a heap
//! allocation each. Like Redis' listpack, it is only used while a
//! collection is small (see [`SMALL_ITEMS`] and [`SMALL_ITEM_BYTES`]);
//! lookups scan it, which is faster than hashing at that size.

/// Collections switch to their large form beyond this many items...
pub const SMALL_ITEMS: usize = 128;
/// ...or once an item is longer than this.
pub const SMALL_ITEM_BYTES: usize = 64;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pack {
    buf: Vec<u8>,
    count: usize,
}

fn varint_len(n: usize) -> usize {
    let bits = usize::BITS - (n | 1).leading_zeros();
    bits.div_ceil(7) as usize
}

fn put_varint(out: &mut Vec<u8>, mut n: usize) {
    loop {
        #[allow(clippy::cast_possible_truncation)]
        let low = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(low);
            return;
        }
        out.push(low | 0x80);
    }
}

/// The item at the start of `buf`: (bytes, total size with its length).
fn item(buf: &[u8]) -> Option<(&[u8], usize)> {
    let mut n: usize = 0;
    for (i, &b) in buf.iter().enumerate().take(10) {
        n |= usize::from(b & 0x7f).checked_shl(7 * i as u32)?;
        if b & 0x80 == 0 {
            let start = i + 1;
            let end = start.checked_add(n)?;
            return Some((buf.get(start..end)?, end));
        }
    }
    None
}

impl Pack {
    pub fn new() -> Self {
        Pack::default()
    }

    pub fn len(&self) -> usize {
        self.count
    }

    /// Heap bytes held.
    pub fn bytes(&self) -> usize {
        self.buf.capacity()
    }

    /// Items in order, each with its offset in the buffer.
    pub fn iter(&self) -> PackIter<'_> {
        PackIter {
            buf: &self.buf,
            at: 0,
        }
    }

    pub fn push_back(&mut self, data: &[u8]) {
        put_varint(&mut self.buf, data.len());
        self.buf.extend_from_slice(data);
        self.count += 1;
    }

    /// Insert `data` as a new item starting at byte `offset`, which must be
    /// the offset of an item or the end.
    pub fn insert_at(&mut self, offset: usize, data: &[u8]) {
        let offset = offset.min(self.buf.len());
        let mut encoded = Vec::with_capacity(varint_len(data.len()) + data.len());
        put_varint(&mut encoded, data.len());
        encoded.extend_from_slice(data);
        self.buf.splice(offset..offset, encoded);
        self.count += 1;
    }

    pub fn push_front(&mut self, data: &[u8]) {
        self.insert_at(0, data);
    }

    /// Remove the item at byte `offset`.
    pub fn remove_at(&mut self, offset: usize) {
        if let Some((_, size)) = self.buf.get(offset..).and_then(item) {
            self.buf.drain(offset..offset + size);
            self.count = self.count.saturating_sub(1);
            self.shrink();
        }
    }

    /// Replace the item at byte `offset` with `data`.
    pub fn replace_at(&mut self, offset: usize, data: &[u8]) {
        if let Some((_, size)) = self.buf.get(offset..).and_then(item) {
            let mut encoded = Vec::with_capacity(varint_len(data.len()) + data.len());
            put_varint(&mut encoded, data.len());
            encoded.extend_from_slice(data);
            self.buf.splice(offset..offset + size, encoded);
        }
    }

    /// Keep only items `from..to` (by index).
    pub fn keep_range(&mut self, from: usize, to: usize) {
        let offsets: Vec<usize> = self.iter().map(|(o, _)| o).collect();
        let end_of = |i: usize| offsets.get(i).copied().unwrap_or(self.buf.len());
        let (start, end) = (end_of(from), end_of(to.max(from)));
        self.buf.truncate(end);
        self.buf.drain(..start);
        self.count = to.max(from).min(self.count) - from.min(self.count);
        self.shrink();
    }

    fn shrink(&mut self) {
        if self.buf.capacity() > 2 * self.buf.len() + 64 {
            self.buf.shrink_to_fit();
        }
    }
}

pub struct PackIter<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Iterator for PackIter<'a> {
    type Item = (usize, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        let (data, size) = item(self.buf.get(self.at..)?)?;
        let offset = self.at;
        self.at += size;
        Some((offset, data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items(p: &Pack) -> Vec<Vec<u8>> {
        p.iter().map(|(_, d)| d.to_vec()).collect()
    }

    #[test]
    fn push_insert_replace_remove() {
        let mut p = Pack::new();
        p.push_back(b"b");
        p.push_front(b"a");
        p.push_back(&[7u8; 300]);
        assert_eq!(p.len(), 3);
        assert_eq!(
            items(&p),
            vec![b"a".to_vec(), b"b".to_vec(), vec![7u8; 300]]
        );
        let off_b = p.iter().nth(1).unwrap().0;
        p.replace_at(off_b, b"bee");
        p.insert_at(off_b, b"");
        assert_eq!(
            items(&p)[..3],
            [b"a".to_vec(), b"".to_vec(), b"bee".to_vec()]
        );
        let off_long = p.iter().nth(3).unwrap().0;
        p.remove_at(off_long);
        assert_eq!(p.len(), 3);
        p.keep_range(1, 3);
        assert_eq!(items(&p), vec![b"".to_vec(), b"bee".to_vec()]);
        p.keep_range(5, 9);
        assert_eq!(p.len(), 0);
        assert_eq!(p.iter().count(), 0);
    }
}
