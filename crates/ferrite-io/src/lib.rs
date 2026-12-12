//! Event loop backends for ferrite.
//!
//! [`Poller`] waits for socket readiness with **epoll** on Linux and
//! **kqueue** on macOS and the BSDs. Sockets are registered
//! edge-triggered for both reading and writing: the poller reports a
//! socket again only after new data arrives or send space frees up. The
//! [`uring`] (Linux) is the completion-based alternative: it submits the
//! receives and sends of a whole wake-up in one system call.
//!
//! [`signals`] lets a thread wait for SIGINT or SIGTERM without a signal
//! handler.
//!
//! This is one of the few crates allowed to use `unsafe`: system calls
//! need it. Every `unsafe` block carries a `// SAFETY:` comment, which the
//! workspace lints enforce, and nothing unsafe leaks out of the API.

#[cfg(not(unix))]
compile_error!("ferrite-io supports Linux, macOS and the BSDs");

#[cfg(any(target_os = "linux", target_os = "android"))]
mod epoll;
#[cfg(any(target_os = "linux", target_os = "android"))]
use epoll as backend;

#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
))]
mod kqueue;
#[cfg(any(
    target_os = "macos",
    target_os = "ios",
    target_os = "freebsd",
    target_os = "netbsd",
    target_os = "openbsd",
    target_os = "dragonfly"
))]
use kqueue as backend;

pub mod signals;
#[cfg(target_os = "linux")]
pub mod uring;

use std::io;
use std::os::fd::RawFd;
use std::time::Duration;

/// Readiness reported for one registered source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Event {
    /// The token given at registration.
    pub token: usize,
    /// Data (or a hang-up) can be read.
    pub readable: bool,
    /// Send space is available.
    pub writable: bool,
}

/// Reusable storage for the events of one [`Poller::wait`].
pub struct Events {
    inner: backend::Events,
}

impl Events {
    /// Room for up to `capacity` events per wait.
    pub fn with_capacity(capacity: usize) -> Self {
        Events {
            inner: backend::Events::with_capacity(capacity.max(1)),
        }
    }

    /// The events from the last wait.
    pub fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.inner.iter()
    }
}

/// An epoll or kqueue instance. Closed on drop.
pub struct Poller {
    inner: backend::Poller,
}

impl Poller {
    pub fn new() -> io::Result<Self> {
        Ok(Poller {
            inner: backend::Poller::new()?,
        })
    }

    /// Watch `fd` for reading and writing, edge-triggered, reporting
    /// events with `token`. The caller keeps `fd` open until it calls
    /// [`deregister`](Self::deregister) or closes it.
    pub fn register(&self, fd: RawFd, token: usize) -> io::Result<()> {
        self.inner.register(fd, token)
    }

    /// Watch `fd` for reading only, edge-triggered.
    pub fn register_readable(&self, fd: RawFd, token: usize) -> io::Result<()> {
        self.inner.register_readable(fd, token)
    }

    /// Stop watching `fd`. Closing the fd also stops it.
    pub fn deregister(&self, fd: RawFd) -> io::Result<()> {
        self.inner.deregister(fd)
    }

    /// Wait until at least one source is ready or `timeout` passes (`None`
    /// waits forever). An interrupted wait returns with no events.
    pub fn wait(&self, events: &mut Events, timeout: Option<Duration>) -> io::Result<()> {
        self.inner.wait(&mut events.inner, timeout)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    #[test]
    fn reports_readable_once_per_edge() {
        let poller = Poller::new().unwrap();
        let (mut a, b) = UnixStream::pair().unwrap();
        b.set_nonblocking(true).unwrap();
        poller.register(b.as_raw_fd(), 7).unwrap();
        let mut events = Events::with_capacity(8);

        // A fresh socket is writable.
        poller
            .wait(&mut events, Some(Duration::from_millis(100)))
            .unwrap();
        assert!(events.iter().any(|e| e.token == 7 && e.writable));

        a.write_all(b"hi").unwrap();
        poller
            .wait(&mut events, Some(Duration::from_secs(1)))
            .unwrap();
        assert!(events.iter().any(|e| e.token == 7 && e.readable));

        // Edge-triggered: no new event until new data arrives.
        poller
            .wait(&mut events, Some(Duration::from_millis(50)))
            .unwrap();
        assert!(!events.iter().any(|e| e.readable));

        let mut buf = [0u8; 8];
        let mut b = b;
        assert_eq!(b.read(&mut buf).unwrap(), 2);
        a.write_all(b"again").unwrap();
        poller
            .wait(&mut events, Some(Duration::from_secs(1)))
            .unwrap();
        assert!(events.iter().any(|e| e.token == 7 && e.readable));
    }

    #[test]
    fn hang_up_is_readable() {
        let poller = Poller::new().unwrap();
        let (a, b) = UnixStream::pair().unwrap();
        b.set_nonblocking(true).unwrap();
        poller.register_readable(b.as_raw_fd(), 1).unwrap();
        drop(a);
        let mut events = Events::with_capacity(8);
        poller
            .wait(&mut events, Some(Duration::from_secs(1)))
            .unwrap();
        assert!(events.iter().any(|e| e.token == 1 && e.readable));
    }

    #[test]
    fn timeout_returns_no_events() {
        let poller = Poller::new().unwrap();
        let mut events = Events::with_capacity(8);
        poller
            .wait(&mut events, Some(Duration::from_millis(10)))
            .unwrap();
        assert_eq!(events.iter().count(), 0);
    }

    #[test]
    fn deregistered_sources_are_silent() {
        let poller = Poller::new().unwrap();
        let (mut a, b) = UnixStream::pair().unwrap();
        poller.register_readable(b.as_raw_fd(), 3).unwrap();
        poller.deregister(b.as_raw_fd()).unwrap();
        a.write_all(b"x").unwrap();
        let mut events = Events::with_capacity(8);
        poller
            .wait(&mut events, Some(Duration::from_millis(50)))
            .unwrap();
        assert_eq!(events.iter().count(), 0);
    }
}
