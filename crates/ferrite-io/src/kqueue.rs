//! kqueue backend (macOS and the BSDs).

use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;

use crate::Event;

pub struct Poller {
    kq: OwnedFd,
}

fn change(fd: RawFd, filter: i16, flags: u16, token: usize) -> libc::kevent {
    // SAFETY: kevent is a plain C struct; all-zero is a valid value, and
    // every field we rely on is set below.
    let mut ev: libc::kevent = unsafe { std::mem::zeroed() };
    ev.ident = fd as libc::uintptr_t;
    ev.filter = filter as _;
    ev.flags = flags as _;
    ev.udata = token as _;
    ev
}

impl Poller {
    pub fn new() -> io::Result<Self> {
        // SAFETY: kqueue takes no arguments; we check the result.
        let fd = unsafe { libc::kqueue() };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a new, valid descriptor that nothing else owns.
        let kq = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: F_SETFD with FD_CLOEXEC on a descriptor we own.
        unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
        Ok(Poller { kq })
    }

    fn apply(&self, changes: &[libc::kevent]) -> io::Result<()> {
        let n = i32::try_from(changes.len()).unwrap_or(i32::MAX);
        // SAFETY: `changes` holds `n` valid kevent structs for the call; no
        // event list is passed, so the kernel writes nothing back.
        let rc = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                changes.as_ptr(),
                n,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn register(&self, fd: RawFd, token: usize) -> io::Result<()> {
        let flags = libc::EV_ADD | libc::EV_CLEAR;
        self.apply(&[
            change(fd, libc::EVFILT_READ, flags, token),
            change(fd, libc::EVFILT_WRITE, flags, token),
        ])
    }

    pub fn register_readable(&self, fd: RawFd, token: usize) -> io::Result<()> {
        self.apply(&[change(
            fd,
            libc::EVFILT_READ,
            libc::EV_ADD | libc::EV_CLEAR,
            token,
        )])
    }

    pub fn deregister(&self, fd: RawFd) -> io::Result<()> {
        // A source registered for reading only has no write filter; delete
        // each filter on its own so that case is not an error.
        let read = self.apply(&[change(fd, libc::EVFILT_READ, libc::EV_DELETE, 0)]);
        let _ = self.apply(&[change(fd, libc::EVFILT_WRITE, libc::EV_DELETE, 0)]);
        read
    }

    pub fn wait(&self, events: &mut Events, timeout: Option<Duration>) -> io::Result<()> {
        events.len = 0;
        let ts = timeout.map(|d| libc::timespec {
            tv_sec: libc::time_t::try_from(d.as_secs()).unwrap_or(libc::time_t::MAX),
            tv_nsec: d.subsec_nanos().into(),
        });
        let ts_ptr = ts
            .as_ref()
            .map_or(std::ptr::null(), |t| t as *const libc::timespec);
        let cap = i32::try_from(events.buf.len()).unwrap_or(i32::MAX);
        // SAFETY: the event buffer holds `cap` writable slots and `ts_ptr`
        // is null or points at `ts`; both outlive the call.
        let n = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                std::ptr::null(),
                0,
                events.buf.as_mut_ptr(),
                cap,
                ts_ptr,
            )
        };
        if n < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                return Ok(());
            }
            return Err(err);
        }
        events.len = usize::try_from(n).unwrap_or(0);
        Ok(())
    }
}

pub struct Events {
    buf: Vec<libc::kevent>,
    len: usize,
}

impl Events {
    pub fn with_capacity(capacity: usize) -> Self {
        Events {
            buf: (0..capacity).map(|_| change(0, 0, 0, 0)).collect(),
            len: 0,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = Event> + '_ {
        self.buf.iter().take(self.len).map(|ev| {
            let failed = ev.flags & libc::EV_ERROR != 0;
            Event {
                token: ev.udata as usize,
                readable: ev.filter == libc::EVFILT_READ || failed,
                writable: ev.filter == libc::EVFILT_WRITE || failed,
            }
        })
    }
}
