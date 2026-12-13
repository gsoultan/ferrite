//! The gate that makes EXEC atomic.
//!
//! Every core runs commands with a shared hold on the gate, taken once per
//! batch of pipelined commands. EXEC takes it alone: it waits until no
//! other core holds it, runs the whole transaction, and lets go, so no
//! other client's command can run in between, as in Redis.
//!
//! The shared side is a counter per slot, each on its own cache line, and
//! a thread always uses the same slot: taking the gate is one atomic add
//! on a line no other core writes, and one read of a flag that only
//! changes during EXEC. Holds nest within a thread without atomics.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const SLOTS: usize = 64;

#[repr(align(128))]
#[derive(Debug, Default)]
struct Slot(AtomicUsize);

#[derive(Debug)]
pub struct Gate {
    exclusive: AtomicBool,
    slots: [Slot; SLOTS],
}

impl Default for Gate {
    fn default() -> Self {
        Gate {
            exclusive: AtomicBool::new(false),
            slots: std::array::from_fn(|_| Slot::default()),
        }
    }
}

static NEXT_SLOT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's slot.
    static SLOT: usize = NEXT_SLOT.fetch_add(1, Ordering::Relaxed) % SLOTS;
    /// Shared holds this thread has on the gate (they nest).
    static HELD: Cell<usize> = const { Cell::new(0) };
    /// Whether this thread is inside `exclusive` (it nests).
    static ALONE: Cell<bool> = const { Cell::new(false) };
}

/// A shared hold, released on drop.
#[derive(Debug)]
pub struct Shared<'a> {
    gate: &'a Gate,
}

impl Drop for Shared<'_> {
    fn drop(&mut self) {
        let left = HELD.with(|h| {
            let n = h.get().saturating_sub(1);
            h.set(n);
            n
        });
        if left == 0 {
            self.gate.slot().fetch_sub(1, Ordering::SeqCst);
        }
    }
}

impl Gate {
    fn slot(&self) -> &AtomicUsize {
        // In bounds: `slots` has exactly SLOTS entries.
        &self.slots[SLOT.with(|s| *s) % SLOTS].0
    }

    /// Take a shared hold, waiting while an EXEC runs.
    pub fn shared(&self) -> Shared<'_> {
        if HELD.with(|h| h.get()) == 0 {
            self.enter(1);
        }
        HELD.with(|h| h.set(h.get() + 1));
        Shared { gate: self }
    }

    /// Add `n` holds to this thread's slot once no EXEC is running.
    fn enter(&self, n: usize) {
        let slot = self.slot();
        loop {
            slot.fetch_add(n, Ordering::SeqCst);
            if !self.exclusive.load(Ordering::SeqCst) {
                return;
            }
            slot.fetch_sub(n, Ordering::SeqCst);
            while self.exclusive.load(Ordering::SeqCst) {
                std::thread::yield_now();
            }
        }
    }

    /// Run `f` with no other thread holding the gate. This thread's own
    /// shared holds are set aside meanwhile and restored after.
    pub fn exclusive<R>(&self, f: impl FnOnce() -> R) -> R {
        if ALONE.with(Cell::get) {
            return f();
        }
        let own = HELD.with(|h| h.get());
        if own > 0 {
            self.slot().fetch_sub(1, Ordering::SeqCst);
        }
        while self
            .exclusive
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            std::thread::yield_now();
        }
        for s in &self.slots {
            while s.0.load(Ordering::SeqCst) != 0 {
                std::thread::yield_now();
            }
        }
        ALONE.with(|a| a.set(true));
        let r = f();
        ALONE.with(|a| a.set(false));
        self.exclusive.store(false, Ordering::SeqCst);
        if own > 0 {
            self.enter(1);
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn exclusive_runs_alone() {
        let gate = Arc::new(Gate::default());
        let value = Arc::new(AtomicU64::new(0));
        let threads: Vec<_> = (0..4)
            .map(|t| {
                let (gate, value) = (gate.clone(), value.clone());
                std::thread::spawn(move || {
                    for i in 0..2000 {
                        let _hold = gate.shared();
                        if (i + t) % 50 == 0 {
                            // Nested inside a shared hold, as EXEC is.
                            gate.exclusive(|| {
                                let v = value.load(Ordering::SeqCst);
                                std::thread::yield_now();
                                // Nobody else ran in between.
                                assert_eq!(value.load(Ordering::SeqCst), v);
                            });
                        } else {
                            value.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }
}
