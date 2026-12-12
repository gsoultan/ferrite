//! Waiting for SIGINT and SIGTERM without a signal handler.
//!
//! Call [`block_shutdown_signals`] on the main thread before starting any
//! other thread (new threads inherit the mask), then call
//! [`wait_for_shutdown`] on one thread. The signals stay pending until
//! that thread takes them, so no handler runs on an arbitrary thread.

use std::io;

fn shutdown_set() -> libc::sigset_t {
    // SAFETY: sigset_t is plain data; sigemptyset fully initializes it
    // before sigaddset reads it. Both only fail for invalid signal numbers.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&raw mut set);
        libc::sigaddset(&raw mut set, libc::SIGINT);
        libc::sigaddset(&raw mut set, libc::SIGTERM);
        set
    }
}

/// Block SIGINT and SIGTERM on this thread and on threads it starts later.
pub fn block_shutdown_signals() -> io::Result<()> {
    let set = shutdown_set();
    // SAFETY: `set` is an initialized signal set; the old mask is not
    // requested.
    let rc =
        unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &raw const set, std::ptr::null_mut()) };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc));
    }
    Ok(())
}

/// Block until SIGINT or SIGTERM arrives, and return its number.
pub fn wait_for_shutdown() -> io::Result<i32> {
    let set = shutdown_set();
    let mut sig: libc::c_int = 0;
    loop {
        // SAFETY: `set` is initialized and `sig` is a valid place for the
        // kernel to write the signal number.
        let rc = unsafe { libc::sigwait(&raw const set, &raw mut sig) };
        match rc {
            0 => return Ok(sig),
            libc::EINTR => continue,
            e => return Err(io::Error::from_raw_os_error(e)),
        }
    }
}
