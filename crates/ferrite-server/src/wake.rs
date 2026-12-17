//! Waking a core's mail task from any thread.
//!
//! The acceptor hands over connections, and other cores deliver pub/sub
//! messages and blocked-client wake-ups, by queueing them for the core and
//! calling [`Wake::wake`]. Wake-ups before the task looks are merged into
//! one, and a wake-up with nobody waiting is kept for the next look, so
//! none is lost.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

#[derive(Debug, Default)]
pub struct Wake {
    /// Set by `wake`, cleared when the task sees it.
    flag: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl Wake {
    /// Wake the task, or have its next look return at once.
    pub fn wake(&self) {
        if self.flag.swap(true, Ordering::AcqRel) {
            // Already woken and not yet seen.
            return;
        }
        if let Some(w) = locked(&self.waker).as_ref() {
            w.wake_by_ref();
        }
    }

    /// Ready once [`wake`](Self::wake) was called since the last time this
    /// returned ready.
    pub fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.flag.swap(false, Ordering::AcqRel) {
            return Poll::Ready(());
        }
        {
            let mut w = locked(&self.waker);
            if !w.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
                *w = Some(cx.waker().clone());
            }
        }
        // A wake between the first check and storing the waker may have
        // found no waker (or the old one): look again.
        if self.flag.swap(false, Ordering::AcqRel) {
            return Poll::Ready(());
        }
        Poll::Pending
    }

    /// Wait for the next [`wake`](Self::wake).
    pub async fn wait(&self) {
        std::future::poll_fn(|cx| self.poll(cx)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake as StdWake;

    struct Count(AtomicUsize);

    impl StdWake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_wake_before_the_look_is_kept_and_merged() {
        let wake = Wake::default();
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        wake.wake();
        wake.wake();
        assert_eq!(wake.poll(&mut cx), Poll::Ready(()));
        assert_eq!(wake.poll(&mut cx), Poll::Pending);
        wake.wake();
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert_eq!(wake.poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn wakes_from_another_thread_reach_the_waiter() {
        let wake = Arc::new(Wake::default());
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        assert_eq!(wake.poll(&mut cx), Poll::Pending);
        let w = Arc::clone(&wake);
        std::thread::spawn(move || w.wake()).join().unwrap();
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert_eq!(wake.poll(&mut cx), Poll::Ready(()));
    }
}
