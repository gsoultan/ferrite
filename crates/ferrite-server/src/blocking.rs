//! Clients waiting in BLPOP, BLMOVE, BZPOPMIN and the like.
//!
//! A blocking command that finds nothing to pop registers its connection
//! under each of its keys and stops reading commands from it. A write to
//! one of those keys, on any core, wakes the waiting connection's core,
//! which runs the command again: it pops, or waits on. A timer thread
//! wakes connections whose timeout ran out, and the command then replies
//! with a null.
//!
//! Writes check one counter, so with no client waiting they cost one
//! atomic read.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::pubsub::Home;

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Every waiting connection of the server.
#[derive(Debug, Default)]
pub struct Blocking {
    waiting: AtomicUsize,
    keys: Mutex<HashMap<Vec<u8>, Vec<Arc<Waiter>>>>,
    timers: Mutex<Vec<Arc<Waiter>>>,
    timer_changed: Condvar,
}

/// One waiting connection.
#[derive(Debug)]
struct Waiter {
    home: Home,
    client: u64,
    deadline: Option<Instant>,
    woken: AtomicBool,
}

impl Waiter {
    /// Have the connection's core run its command again (once).
    fn wake(&self) {
        if !self.woken.swap(true, Ordering::AcqRel) {
            self.home.mail.ready(self.home.slot, self.client);
        }
    }
}

/// A connection's wait: the command to run again, and its deadline. The
/// wait ends when this is dropped (also when the connection closes).
#[derive(Debug)]
pub struct Blocked {
    pub args: Vec<Vec<u8>>,
    pub deadline: Option<Instant>,
    keys: Vec<Vec<u8>>,
    waiter: Arc<Waiter>,
    registry: Arc<Blocking>,
}

impl Drop for Blocked {
    fn drop(&mut self) {
        self.registry.remove(&self.waiter, &self.keys);
    }
}

impl Blocking {
    /// Connections waiting.
    pub fn count(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    /// Whether any connection waits.
    pub fn any(&self) -> bool {
        self.waiting.load(Ordering::Acquire) > 0
    }

    /// Make the connection at `home` wait for a write to one of `keys`,
    /// or until `deadline`, then run `args` again.
    pub fn wait(
        self: &Arc<Self>,
        home: Home,
        client: u64,
        keys: &[&[u8]],
        args: &[&[u8]],
        deadline: Option<Instant>,
    ) -> Blocked {
        let waiter = Arc::new(Waiter {
            home,
            client,
            deadline,
            woken: AtomicBool::new(false),
        });
        {
            let mut map = locked(&self.keys);
            for key in keys {
                map.entry(key.to_vec())
                    .or_default()
                    .push(Arc::clone(&waiter));
            }
        }
        if deadline.is_some() {
            locked(&self.timers).push(Arc::clone(&waiter));
            self.timer_changed.notify_one();
        }
        self.waiting.fetch_add(1, Ordering::AcqRel);
        Blocked {
            args: args.iter().map(|a| a.to_vec()).collect(),
            deadline,
            keys: keys.iter().map(|k| k.to_vec()).collect(),
            waiter,
            registry: Arc::clone(self),
        }
    }

    fn remove(&self, waiter: &Arc<Waiter>, keys: &[Vec<u8>]) {
        {
            let mut map = locked(&self.keys);
            for key in keys {
                if let Some(list) = map.get_mut(key) {
                    list.retain(|w| !Arc::ptr_eq(w, waiter));
                    if list.is_empty() {
                        map.remove(key);
                    }
                }
            }
        }
        if waiter.deadline.is_some() {
            locked(&self.timers).retain(|w| !Arc::ptr_eq(w, waiter));
        }
        self.waiting.fetch_sub(1, Ordering::AcqRel);
    }

    /// A write command ran with these arguments: wake the connections
    /// waiting on any of them. (Arguments that are values, not keys, can
    /// wake a connection for nothing; it then simply waits again.)
    pub fn wrote(&self, args: &[&[u8]]) {
        if !self.any() {
            return;
        }
        let map = locked(&self.keys);
        for arg in args {
            if let Some(list) = map.get(*arg) {
                for w in list {
                    w.wake();
                }
            }
        }
    }

    /// Wake connections whose time ran out, forever (run on a thread).
    pub fn run_timer(&self) {
        let mut timers = locked(&self.timers);
        loop {
            let now = Instant::now();
            let mut next: Option<Instant> = None;
            for w in timers.iter() {
                match w.deadline {
                    Some(d) if d <= now => w.wake(),
                    Some(d) if !w.woken.load(Ordering::Acquire) => {
                        next = Some(next.map_or(d, |n| n.min(d)));
                    }
                    _ => {}
                }
            }
            timers = match next {
                Some(at) => {
                    let wait = at.saturating_duration_since(now);
                    self.timer_changed
                        .wait_timeout(timers, wait)
                        .map_or_else(|e| e.into_inner().0, |(g, _)| g)
                }
                None => self
                    .timer_changed
                    .wait(timers)
                    .unwrap_or_else(|e| e.into_inner()),
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pubsub::CoreMail;
    use std::time::Duration;

    fn home() -> (Arc<CoreMail>, Home) {
        let mail = Arc::new(CoreMail::new(None));
        let home = Home {
            mail: Arc::clone(&mail),
            slot: 7,
        };
        (mail, home)
    }

    #[test]
    fn writes_wake_waiters_once_and_drop_ends_the_wait() {
        let reg = Arc::new(Blocking::default());
        let (mail, home) = home();
        assert!(!reg.any());
        let b = reg.wait(home, 42, &[b"a", b"b"], &[b"BLPOP", b"a", b"b", b"0"], None);
        assert!(reg.any());
        reg.wrote(&[b"other"]);
        assert!(mail.take_ready().is_empty());
        reg.wrote(&[b"b", b"x"]);
        reg.wrote(&[b"a"]);
        assert_eq!(mail.take_ready(), vec![(7, 42)]);
        drop(b);
        assert!(!reg.any());
        assert!(locked(&reg.keys).is_empty());
    }

    #[test]
    fn the_timer_wakes_waiters_whose_time_ran_out() {
        let reg = Arc::new(Blocking::default());
        let r = Arc::clone(&reg);
        std::thread::spawn(move || r.run_timer());
        let (mail, home) = home();
        let soon = Instant::now() + Duration::from_millis(30);
        let _b = reg.wait(home, 1, &[b"k"], &[b"BLPOP", b"k", b"0.03"], Some(soon));
        let start = Instant::now();
        while mail.take_ready().is_empty() {
            assert!(start.elapsed() < Duration::from_secs(5), "never woke");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(Instant::now() >= soon);
    }
}
