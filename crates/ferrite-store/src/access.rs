//! Recent use of a key, for LRU and LFU eviction, in two bytes per entry.
//!
//! Like Redis, eviction does not keep keys in an exact order. Each entry
//! records when (LRU) or how often (LFU) it was used, and eviction samples
//! a few keys and removes the one that looks least useful.
//!
//! - **LRU**: the clock in seconds, modulo 2^16. Idle time is the wrapping
//!   difference to now, so it is exact for keys used in the last 18 hours.
//! - **LFU**: Redis' logarithmic counter in the low byte (new keys start
//!   at 5; each use raises it with probability 1 / ((counter - 5) * 10 + 1),
//!   up to 255) and the minute it was last updated in the high byte. The
//!   counter drops by one per idle minute.
//!
//! What the bytes mean depends on the policy; after a policy change they
//! are reinterpreted, as in Redis, and settle as keys are used again.

use std::cell::Cell;

/// Which kind of use the keyspace records on access.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Track {
    None,
    Lru,
    Lfu,
}

const NANOS_PER_SEC: u64 = 1_000_000_000;
const LFU_INIT: u8 = 5;
const LFU_LOG_FACTOR: u32 = 10;

fn seconds(ticks: u64) -> u16 {
    // Wrapping on purpose: only differences are used.
    #[allow(clippy::cast_possible_truncation)]
    let s = (ticks / NANOS_PER_SEC) as u16;
    s
}

fn minutes(ticks: u64) -> u8 {
    #[allow(clippy::cast_possible_truncation)]
    let m = (ticks / (60 * NANOS_PER_SEC)) as u8;
    m
}

/// The access bytes of a key created now.
pub(crate) fn fresh(track: Track, ticks: u64) -> u16 {
    match track {
        Track::None => 0,
        Track::Lru => seconds(ticks),
        Track::Lfu => u16::from_le_bytes([LFU_INIT, minutes(ticks)]),
    }
}

/// The access bytes after one more use.
pub(crate) fn touched(track: Track, old: u16, ticks: u64) -> u16 {
    match track {
        Track::None => old,
        Track::Lru => seconds(ticks),
        Track::Lfu => {
            let mut counter = lfu_counter(old, ticks);
            if counter < u8::MAX {
                let base = u32::from(counter.saturating_sub(LFU_INIT));
                // Raise with probability 1 / (base * factor + 1).
                let odds = base * LFU_LOG_FACTOR + 1;
                if random().is_multiple_of(odds) {
                    counter += 1;
                }
            }
            u16::from_le_bytes([counter, minutes(ticks)])
        }
    }
}

/// The LFU counter after decay for the minutes since its last update.
fn lfu_counter(access: u16, ticks: u64) -> u8 {
    let [counter, last] = access.to_le_bytes();
    let idle = minutes(ticks).wrapping_sub(last);
    counter.saturating_sub(idle)
}

/// How good a candidate for eviction a key is: higher goes first.
pub(crate) fn eviction_score(track: Track, access: u16, ticks: u64) -> u32 {
    match track {
        Track::None => 0,
        Track::Lru => u32::from(seconds(ticks).wrapping_sub(access)),
        Track::Lfu => u32::from(u8::MAX - lfu_counter(access, ticks)),
    }
}

thread_local! {
    static RNG: Cell<u32> = const { Cell::new(0) };
}

/// A cheap per-thread pseudo-random number (xorshift).
pub(crate) fn random() -> u32 {
    RNG.with(|r| {
        let mut x = r.get();
        if x == 0 {
            // Seed from the thread's stack address and the clock.
            let local = 0u8;
            let addr = std::ptr::from_ref(&local) as usize;
            #[allow(clippy::cast_possible_truncation)]
            let t = crate::clock::now_and_ticks().1 as u32;
            #[allow(clippy::cast_possible_truncation)]
            let a = addr as u32;
            x = (a ^ t.rotate_left(13)) | 1;
        }
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        r.set(x);
        x
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: u64 = NANOS_PER_SEC;
    const MIN: u64 = 60 * SEC;

    #[test]
    fn lru_idle_time_counts_seconds_since_last_use() {
        let a = fresh(Track::Lru, 100 * SEC);
        assert_eq!(eviction_score(Track::Lru, a, 100 * SEC), 0);
        assert_eq!(eviction_score(Track::Lru, a, 130 * SEC), 30);
        let a = touched(Track::Lru, a, 130 * SEC);
        assert_eq!(eviction_score(Track::Lru, a, 131 * SEC), 1);
        // Across the 16-bit wrap.
        let a = fresh(Track::Lru, 65_530 * SEC);
        assert_eq!(eviction_score(Track::Lru, a, 65_540 * SEC), 10);
    }

    #[test]
    fn lfu_counts_up_logarithmically_and_decays_per_minute() {
        let now = 10 * MIN;
        let mut a = fresh(Track::Lfu, now);
        assert_eq!(lfu_counter(a, now), LFU_INIT);
        for _ in 0..10_000 {
            a = touched(Track::Lfu, a, now);
        }
        let hot = lfu_counter(a, now);
        // Ten thousand uses with factor 10 give a counter in the twenties
        // or thirties, as in Redis; never anywhere near the cap.
        assert!((15..60).contains(&hot), "{hot}");
        // Fewer uses, lower counter: frequent keys score lower.
        let mut b = fresh(Track::Lfu, now);
        for _ in 0..10 {
            b = touched(Track::Lfu, b, now);
        }
        assert!(eviction_score(Track::Lfu, a, now) < eviction_score(Track::Lfu, b, now));
        // Five idle minutes take five off.
        assert_eq!(lfu_counter(a, now + 5 * MIN), hot - 5);
        // A long idle drains it.
        assert_eq!(lfu_counter(a, now + 200 * MIN), 0);
    }

    #[test]
    fn no_tracking_leaves_the_bytes_alone() {
        assert_eq!(fresh(Track::None, 123 * SEC), 0);
        assert_eq!(touched(Track::None, 77, 999 * SEC), 77);
    }
}
