//! A fast, seeded hash for keys.
//!
//! The standard library's SipHash is strong but slow for short keys, and
//! the keyspace hashes every key twice (once to pick a shard, once inside
//! the shard's map). This is a small multiply-and-fold hash in the style of
//! wyhash/foldhash. Each process draws random seeds at start-up, so clients
//! cannot predict which keys collide (hash flooding).

use std::hash::{BuildHasher, Hasher};

const P0: u64 = 0xa076_1d64_78bd_642f;
const P1: u64 = 0xe703_7ed1_a0b4_28db;
const P2: u64 = 0x8ebc_6af0_9c88_c6e3;

#[inline(always)]
fn fold(a: u64, b: u64) -> u64 {
    let full = u128::from(a).wrapping_mul(u128::from(b));
    // Truncation is the point: fold the high half into the low half.
    #[allow(clippy::cast_possible_truncation)]
    let (lo, hi) = (full as u64, (full >> 64) as u64);
    lo ^ hi
}

#[inline(always)]
fn read8(b: &[u8]) -> u64 {
    let mut a = [0u8; 8];
    let n = b.len().min(8);
    if let (Some(dst), Some(src)) = (a.get_mut(..n), b.get(..n)) {
        dst.copy_from_slice(src);
    }
    u64::from_le_bytes(a)
}

/// Seeds for [`KeyHasher`]. Cheap to copy; one per keyspace.
#[derive(Clone, Copy, Debug)]
pub struct KeyHashBuilder {
    seed: u64,
    seed2: u64,
}

impl KeyHashBuilder {
    /// Fresh random seeds, drawn from the OS through the standard library.
    pub fn random() -> Self {
        let rs = std::collections::hash_map::RandomState::new();
        KeyHashBuilder {
            seed: rs.hash_one(0x5eed_u64) | 1,
            seed2: rs.hash_one(0xf00d_u64),
        }
    }

    /// Fixed seeds, for tests that need repeatable hashes.
    pub fn with_seeds(seed: u64, seed2: u64) -> Self {
        KeyHashBuilder {
            seed: seed | 1,
            seed2,
        }
    }

    /// Hash a byte string directly (the same value the map computes for a
    /// `Vec<u8>` or `[u8]` key).
    #[inline]
    pub fn hash_bytes(&self, key: &[u8]) -> u64 {
        self.hash_one(key)
    }
}

impl BuildHasher for KeyHashBuilder {
    type Hasher = KeyHasher;

    #[inline]
    fn build_hasher(&self) -> KeyHasher {
        KeyHasher {
            acc: self.seed,
            seed2: self.seed2,
        }
    }
}

/// The hasher state. See the module docs.
#[derive(Clone, Debug)]
pub struct KeyHasher {
    acc: u64,
    seed2: u64,
}

impl Hasher for KeyHasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut acc = self.acc;
        let (chunks, tail) = bytes.as_chunks::<16>();
        for c in chunks {
            let (a, b) = c.split_at(8);
            acc = fold(read8(a) ^ P0 ^ acc, read8(b) ^ self.seed2);
        }
        let len = tail.len();
        let (a, b) = if len >= 8 {
            (read8(tail), read8(tail.get(len - 8..).unwrap_or_default()))
        } else if len >= 4 {
            let lo = read8(tail.get(..4).unwrap_or_default());
            let hi = read8(tail.get(len - 4..).unwrap_or_default());
            (lo, hi)
        } else if len > 0 {
            let (x, y, z) = (
                tail.first().copied().unwrap_or(0),
                tail.get(len / 2).copied().unwrap_or(0),
                tail.last().copied().unwrap_or(0),
            );
            ((u64::from(x) << 16) | (u64::from(y) << 8) | u64::from(z), 0)
        } else {
            (0, 0)
        };
        acc = fold(a ^ P1 ^ acc, b ^ self.seed2);
        self.acc = acc.rotate_left(5) ^ (bytes.len() as u64);
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.write_u64(u64::from(i));
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.write_u64(i as u64);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.acc = fold(self.acc ^ i ^ P2, self.seed2 ^ P1);
    }

    #[inline]
    fn finish(&self) -> u64 {
        fold(self.acc, self.seed2 ^ P0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn same_key_same_hash_different_seed_different_hash() {
        let a = KeyHashBuilder::with_seeds(1, 2);
        let b = KeyHashBuilder::with_seeds(3, 4);
        assert_eq!(a.hash_bytes(b"key:1"), a.hash_bytes(b"key:1"));
        assert_eq!(a.hash_bytes(b"key:1"), a.hash_one(b"key:1".to_vec()));
        assert_ne!(a.hash_bytes(b"key:1"), b.hash_bytes(b"key:1"));
    }

    #[test]
    fn sequential_keys_spread_over_shards() {
        let h = KeyHashBuilder::with_seeds(7, 9);
        let mut buckets = [0u32; 64];
        for i in 0..64_000 {
            let k = format!("key:{i}");
            let b = (h.hash_bytes(k.as_bytes()) >> 58) as usize;
            buckets[b] += 1;
        }
        // Expect 1000 per bucket; allow wide slack.
        assert!(
            buckets.iter().all(|&n| (700..1300).contains(&n)),
            "{buckets:?}"
        );
        let mut low = [0u32; 64];
        for i in 0..64_000 {
            let k = format!("key:{i}");
            low[(h.hash_bytes(k.as_bytes()) % 64) as usize] += 1;
        }
        assert!(low.iter().all(|&n| (700..1300).contains(&n)), "{low:?}");
    }

    #[test]
    fn no_collisions_on_small_keys() {
        let h = KeyHashBuilder::with_seeds(11, 13);
        let mut seen = HashSet::new();
        assert!(seen.insert(h.hash_bytes(b"")));
        for len in 1..=40usize {
            for b in 0..=255u8 {
                let k = vec![b; len];
                assert!(
                    seen.insert(h.hash_bytes(&k)),
                    "collision at len {len} byte {b}"
                );
            }
        }
    }
}
