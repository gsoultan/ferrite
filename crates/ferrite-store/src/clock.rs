//! The time used for expiry.
//!
//! Reading the system clock costs about 25 ns, which is a large share of a
//! command that otherwise takes under 100 ns. A server can switch to a
//! *coarse* clock instead: one shared timestamp that each event loop
//! refreshes when it wakes up, so every command in the same batch of events
//! sees the same time (Redis does the same with its cached clock).
//!
//! The coarse clock is off by default, so libraries and tests get the real
//! clock. Once it is on, someone must call [`tick`] regularly.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

static COARSE: AtomicBool = AtomicBool::new(false);
static BASE: OnceLock<Instant> = OnceLock::new();
static OFFSET_NANOS: AtomicU64 = AtomicU64::new(0);

fn base() -> Instant {
    *BASE.get_or_init(Instant::now)
}

/// The current time for expiry decisions.
#[inline]
pub fn now() -> Instant {
    if COARSE.load(Ordering::Relaxed) {
        let offset = Duration::from_nanos(OFFSET_NANOS.load(Ordering::Relaxed));
        base().checked_add(offset).unwrap_or_else(Instant::now)
    } else {
        Instant::now()
    }
}

/// Refresh the coarse clock from the system clock. Cheap enough to call on
/// every event-loop wake-up.
pub fn tick() {
    let nanos = u64::try_from(base().elapsed().as_nanos()).unwrap_or(u64::MAX);
    // Never move backwards if two threads tick at once.
    OFFSET_NANOS.fetch_max(nanos, Ordering::Relaxed);
}

/// Switch this process to the coarse clock. From now on [`now`] only
/// advances when [`tick`] is called.
pub fn enable_coarse() {
    tick();
    COARSE.store(true, Ordering::Relaxed);
}
