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

/// `t` as nanoseconds after this process's clock base, at least 1, so 0
/// can mean "no deadline" in packed entries. Times before the base map to
/// 1 (long past); times beyond 584 years saturate.
pub(crate) fn to_ticks(t: Instant) -> u64 {
    let nanos = t.saturating_duration_since(base()).as_nanos();
    u64::try_from(nanos).unwrap_or(u64::MAX).max(1)
}

/// The instant [`to_ticks`] turned into `ticks`.
pub(crate) fn from_ticks(ticks: u64) -> Instant {
    let base = base();
    base.checked_add(Duration::from_nanos(ticks))
        .unwrap_or(base + Duration::from_secs(u64::from(u32::MAX)))
}

/// [`now`] together with its [`to_ticks`] value, without the subtraction
/// when the coarse clock already holds the ticks.
#[inline]
pub(crate) fn now_and_ticks() -> (Instant, u64) {
    if COARSE.load(Ordering::Relaxed) {
        let nanos = OFFSET_NANOS.load(Ordering::Relaxed);
        if let Some(t) = base().checked_add(Duration::from_nanos(nanos)) {
            return (t, nanos.max(1));
        }
    }
    let t = Instant::now();
    (t, to_ticks(t))
}
