//! Where a shard keeps its packed entries.
//!
//! Entries up to [`SMALL_MAX`] bytes live in fixed-size chunks cut from
//! pages of 1 to 4 KB, one set of pages per size class, so an entry costs
//! its class size and nothing more: no allocator header, no pointer. A
//! chunk is named by a 4-byte [`Handle`]: six bits of class and 26 bits of
//! index. Larger entries get a vector of their own.
//!
//! Freed chunks go on a per-class free list and are reused first. When a
//! class holds no entries at all, its pages are returned to the system.
//! All of it is safe Rust: chunks are reached by bounds-checked indexing.

use crate::prefetch;

/// Names one stored entry inside its shard.
pub(crate) type Handle = u32;

const INDEX_BITS: u32 = 26;
const INDEX_MASK: u32 = (1 << INDEX_BITS) - 1;
/// Class number of entries stored in their own vector.
const LARGE: u32 = 63;

/// Largest entry stored in a chunk.
pub(crate) const SMALL_MAX: usize = 2048;

/// Chunk sizes: 8 bytes apart at the bottom, at most a quarter apart in
/// the middle (rounding wastes about 10% on average there), and 64 bytes
/// apart from 512 up, under 6% where values of a kilobyte are common.
const SIZES: [usize; 43] = [
    16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384, 448, 512, 576, 640,
    704, 768, 832, 896, 960, 1024, 1088, 1152, 1216, 1280, 1344, 1408, 1472, 1536, 1600, 1664,
    1728, 1792, 1856, 1920, 1984, 2048,
];

/// Largest page.
const PAGE_BYTES: usize = 4096;
/// Most chunks per page, so pages of small classes stay near 1 KB and a
/// shard with few keys holds little spare room.
const MAX_PER_PAGE: usize = 64;

#[derive(Debug)]
struct Class {
    size: usize,
    /// log2 of chunks per page.
    shift: u32,
    pages: Vec<Box<[u8]>>,
    free: Vec<u32>,
    /// Chunks handed out so far, counting freed ones.
    next: u32,
    live: u32,
}

impl Class {
    fn new(size: usize) -> Self {
        let per_page = (PAGE_BYTES / size).clamp(1, MAX_PER_PAGE);
        // Round down to a power of two so the page is a shift away.
        let shift = usize::BITS - 1 - per_page.leading_zeros();
        Class {
            size,
            shift,
            pages: Vec::new(),
            free: Vec::new(),
            next: 0,
            live: 0,
        }
    }

    fn alloc(&mut self) -> Option<u32> {
        let i = match self.free.pop() {
            Some(i) => i,
            None => {
                if self.next > INDEX_MASK {
                    return None;
                }
                let i = self.next;
                if (i >> self.shift) as usize == self.pages.len() {
                    self.pages
                        .push(vec![0; self.size << self.shift].into_boxed_slice());
                }
                self.next += 1;
                i
            }
        };
        self.live += 1;
        Some(i)
    }

    fn free(&mut self, i: u32) {
        self.live = self.live.saturating_sub(1);
        if self.live == 0 {
            // Nothing left in this class: give its memory back.
            *self = Class::new(self.size);
        } else {
            self.free.push(i);
        }
    }

    fn span(&self, i: u32) -> (usize, usize) {
        let page = (i >> self.shift) as usize;
        let at = (i & ((1 << self.shift) - 1)) as usize * self.size;
        (page, at)
    }

    fn chunk(&self, i: u32) -> Option<&[u8]> {
        let (page, at) = self.span(i);
        self.pages.get(page)?.get(at..at + self.size)
    }

    fn chunk_mut(&mut self, i: u32) -> Option<&mut [u8]> {
        let (page, at) = self.span(i);
        let size = self.size;
        self.pages.get_mut(page)?.get_mut(at..at + size)
    }
}

/// The entries of one shard. See the module docs.
#[derive(Debug)]
pub(crate) struct Arena {
    classes: Vec<Class>,
    large: Vec<Option<Vec<u8>>>,
    large_free: Vec<u32>,
}

fn split(h: Handle) -> (u32, u32) {
    (h >> INDEX_BITS, h & INDEX_MASK)
}

fn class_for(len: usize) -> Option<usize> {
    SIZES.iter().position(|&s| s >= len)
}

impl Arena {
    pub fn new() -> Self {
        Arena {
            classes: Vec::new(),
            large: Vec::new(),
            large_free: Vec::new(),
        }
    }

    /// Room for an entry of `len` bytes. The bytes are not cleared. `None`
    /// only when a shard already holds 2^27 entries of one size class,
    /// which needs more than 2 TB of memory.
    pub fn alloc(&mut self, len: usize) -> Option<Handle> {
        if let Some(c) = class_for(len) {
            if self.classes.is_empty() {
                // Made on first use, so an empty shard costs nothing.
                self.classes = SIZES.iter().map(|&s| Class::new(s)).collect();
            }
            let i = self.classes.get_mut(c)?.alloc()?;
            return Some(((c as u32) << INDEX_BITS) | i);
        }
        let i = match self.large_free.pop() {
            Some(i) => i,
            None => {
                let i = u32::try_from(self.large.len())
                    .ok()
                    .filter(|&i| i <= INDEX_MASK)?;
                self.large.push(None);
                i
            }
        };
        let slot = self.large.get_mut(i as usize)?;
        *slot = Some(vec![0; len]);
        Some((LARGE << INDEX_BITS) | i)
    }

    pub fn free(&mut self, h: Handle) {
        let (c, i) = split(h);
        if c == LARGE {
            if let Some(slot) = self.large.get_mut(i as usize)
                && slot.take().is_some()
            {
                self.large_free.push(i);
            }
            if self.large_free.len() == self.large.len() {
                self.large = Vec::new();
                self.large_free = Vec::new();
            }
        } else if let Some(class) = self.classes.get_mut(c as usize) {
            class.free(i);
        }
    }

    /// The bytes behind `h`: the whole chunk for a small entry (the entry
    /// may end before it does), the exact entry for a large one.
    #[inline]
    pub fn bytes(&self, h: Handle) -> &[u8] {
        let (c, i) = split(h);
        let found = if c == LARGE {
            self.large
                .get(i as usize)
                .and_then(Option::as_ref)
                .map(Vec::as_slice)
        } else {
            self.classes.get(c as usize).and_then(|cl| cl.chunk(i))
        };
        found.unwrap_or_default()
    }

    pub fn bytes_mut(&mut self, h: Handle) -> &mut [u8] {
        let (c, i) = split(h);
        let found = if c == LARGE {
            self.large
                .get_mut(i as usize)
                .and_then(Option::as_mut)
                .map(Vec::as_mut_slice)
        } else {
            self.classes
                .get_mut(c as usize)
                .and_then(|cl| cl.chunk_mut(i))
        };
        found.unwrap_or_default()
    }

    /// The vector of a large entry; `None` for a chunk.
    pub fn large_mut(&mut self, h: Handle) -> Option<&mut Vec<u8>> {
        let (c, i) = split(h);
        if c != LARGE {
            return None;
        }
        self.large.get_mut(i as usize)?.as_mut()
    }

    /// Bytes the entry behind `h` occupies.
    pub fn footprint(&self, h: Handle) -> usize {
        let (c, i) = split(h);
        if c == LARGE {
            self.large
                .get(i as usize)
                .and_then(Option::as_ref)
                .map_or(0, Vec::capacity)
        } else {
            SIZES.get(c as usize).copied().unwrap_or(0)
        }
    }

    /// Largest entry the storage behind `h` holds without moving.
    pub fn room(&self, h: Handle) -> usize {
        let (c, _) = split(h);
        if c == LARGE {
            usize::MAX
        } else {
            SIZES.get(c as usize).copied().unwrap_or(0)
        }
    }

    #[inline]
    pub fn prefetch(&self, h: Handle) {
        let (c, i) = split(h);
        if c == LARGE {
            if let Some(Some(v)) = self.large.get(i as usize)
                && let Some(b) = v.first()
            {
                prefetch::read(b);
            }
        } else if let Some(cl) = self.classes.get(c as usize) {
            let (page, at) = cl.span(i);
            if let Some(b) = cl.pages.get(page).and_then(|p| p.get(at)) {
                prefetch::read(b);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classes_and_pages() {
        assert_eq!(class_for(1), Some(0));
        assert_eq!(class_for(22), Some(1));
        assert_eq!(class_for(1043), Some(27));
        assert!(
            SIZES
                .windows(2)
                .all(|w| w[0] < w[1] && w[1] - w[0] <= (w[0] / 4).max(8))
        );
        assert_eq!(class_for(SMALL_MAX), Some(SIZES.len() - 1));
        assert_eq!(class_for(SMALL_MAX + 1), None);
        assert!(SIZES.len() < LARGE as usize);
        for &s in &SIZES {
            let c = Class::new(s);
            let page = s << c.shift;
            assert!(page <= PAGE_BYTES, "{s}");
            assert!(page * 2 > PAGE_BYTES.min(MAX_PER_PAGE * s), "{s}");
        }
    }

    #[test]
    fn chunks_are_distinct_reused_and_released() {
        let mut a = Arena::new();
        let hs: Vec<Handle> = (0..1000u32)
            .map(|i| {
                let h = a.alloc(20).unwrap();
                a.bytes_mut(h)[..4].copy_from_slice(&i.to_le_bytes());
                h
            })
            .collect();
        for (i, &h) in hs.iter().enumerate() {
            assert_eq!(a.bytes(h).len(), 24);
            assert_eq!(&a.bytes(h)[..4], &(i as u32).to_le_bytes());
            assert_eq!(a.footprint(h), 24);
        }
        a.free(hs[10]);
        assert_eq!(a.alloc(23), Some(hs[10]));
        for &h in &hs {
            a.free(h);
        }
        let class = &a.classes[1];
        assert!(class.pages.is_empty() && class.free.is_empty() && class.next == 0);
    }

    #[test]
    fn large_entries_get_their_own_vector() {
        let mut a = Arena::new();
        let h = a.alloc(5000).unwrap();
        assert_eq!(a.bytes(h).len(), 5000);
        assert!(a.footprint(h) >= 5000);
        assert_eq!(a.room(h), usize::MAX);
        a.large_mut(h).unwrap().push(1);
        assert_eq!(a.bytes(h).len(), 5001);
        let h2 = a.alloc(SMALL_MAX + 1).unwrap();
        a.free(h);
        assert_eq!(a.alloc(7000), Some(h));
        a.free(h);
        a.free(h2);
        assert!(a.large.is_empty());
        // A freed or unknown handle reads as empty, never panics.
        assert!(a.bytes(h).is_empty());
        assert!(a.bytes(u32::MAX).is_empty());
        a.free(u32::MAX);
    }
}
