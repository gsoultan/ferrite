//! io_uring backend (Linux 6.1 and later).
//!
//! Instead of asking which sockets are ready and then calling `read` and
//! `write` on each, the core queues the receives and sends it wants and
//! hands them all to the kernel in one system call, which also waits for
//! the next completions. A wake-up that serves a hundred connections then
//! costs one system call instead of two hundred and one.
//!
//! Receives use a ring of buffers the kernel picks from (`provided
//! buffers`), so a connection waiting for data holds no buffer at all.
//! Sends take ownership of the bytes they send until the kernel is done
//! with them, and hand them back in the completion for reuse.
//!
//! Everything the kernel may touch (the rings, the receive buffers, the
//! bytes being sent) lives in memory this type owns, and it is never freed
//! while an operation that uses it is still in flight: if the ring is
//! dropped with operations outstanding, that memory is leaked instead.

use std::collections::VecDeque;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU16, AtomicU32, Ordering};

// Kernel ABI constants (include/uapi/linux/io_uring.h).
const IORING_SETUP_CQSIZE: u32 = 1 << 3;
const IORING_SETUP_SUBMIT_ALL: u32 = 1 << 7;
const IORING_SETUP_COOP_TASKRUN: u32 = 1 << 8;
const IORING_SETUP_SINGLE_ISSUER: u32 = 1 << 12;
const IORING_SETUP_DEFER_TASKRUN: u32 = 1 << 13;

const IORING_FEAT_SINGLE_MMAP: u32 = 1 << 0;
const IORING_FEAT_NODROP: u32 = 1 << 1;
const IORING_FEAT_FAST_POLL: u32 = 1 << 5;

const IORING_OFF_SQ_RING: i64 = 0;
const IORING_OFF_SQES: i64 = 0x1000_0000;

const IORING_ENTER_GETEVENTS: u32 = 1 << 0;

const IORING_REGISTER_PBUF_RING: u32 = 22;
const IORING_UNREGISTER_PBUF_RING: u32 = 23;

const IORING_OP_POLL_ADD: u8 = 6;
const IORING_OP_ASYNC_CANCEL: u8 = 14;
const IORING_OP_SEND: u8 = 26;
const IORING_OP_RECV: u8 = 27;

const IOSQE_BUFFER_SELECT: u8 = 1 << 5;
const IORING_CQE_F_BUFFER: u32 = 1 << 0;
const IORING_CQE_F_MORE: u32 = 1 << 1;
const IORING_RECV_MULTISHOT: u16 = 1 << 1;
const IORING_CQE_BUFFER_SHIFT: u32 = 16;

/// The buffer group of the receive buffers (one per ring).
const BUFFER_GROUP: u16 = 0;

#[repr(C)]
#[derive(Default)]
struct SqringOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    flags: u32,
    dropped: u32,
    array: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
struct CqringOffsets {
    head: u32,
    tail: u32,
    ring_mask: u32,
    ring_entries: u32,
    overflow: u32,
    cqes: u32,
    flags: u32,
    resv1: u32,
    user_addr: u64,
}

#[repr(C)]
#[derive(Default)]
struct Params {
    sq_entries: u32,
    cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    features: u32,
    wq_fd: u32,
    resv: [u32; 3],
    sq_off: SqringOffsets,
    cq_off: CqringOffsets,
}

/// A submission queue entry, as the kernel reads it.
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct Sqe {
    opcode: u8,
    flags: u8,
    ioprio: u16,
    fd: i32,
    off: u64,
    addr: u64,
    len: u32,
    op_flags: u32,
    user_data: u64,
    buf_group: u16,
    personality: u16,
    splice_fd_in: i32,
    addr3: u64,
    pad: u64,
}

/// A completion queue entry, as the kernel writes it.
#[repr(C)]
#[derive(Clone, Copy)]
struct Cqe {
    user_data: u64,
    res: i32,
    flags: u32,
}

/// One entry of the provided-buffer ring. The kernel keeps the ring's tail
/// in the last two bytes of entry 0 (where `resv` sits).
#[repr(C)]
struct BufEntry {
    addr: u64,
    len: u32,
    bid: u16,
    resv: u16,
}

#[repr(C)]
struct BufReg {
    ring_addr: u64,
    ring_entries: u32,
    bgid: u16,
    flags: u16,
    resv: [u64; 3],
}

const _: () = assert!(std::mem::size_of::<Params>() == 120);
const _: () = assert!(std::mem::size_of::<Sqe>() == 64);
const _: () = assert!(std::mem::size_of::<Cqe>() == 16);
const _: () = assert!(std::mem::size_of::<BufEntry>() == 16);
const _: () = assert!(std::mem::size_of::<BufReg>() == 40);

/// An anonymous or ring memory mapping, unmapped on drop.
struct Mmap {
    ptr: NonNull<u8>,
    len: usize,
}

impl Mmap {
    fn ring(fd: RawFd, len: usize, offset: i64) -> io::Result<Mmap> {
        // SAFETY: a fresh shared mapping of the ring fd; the kernel checks
        // the offset and length. We check the result before use.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                fd,
                offset,
            )
        };
        Self::checked(p, len)
    }

    fn anonymous(len: usize) -> io::Result<Mmap> {
        // SAFETY: a fresh private anonymous mapping; no existing memory is
        // affected. Pages are zeroed and only touched when used.
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        Self::checked(p, len)
    }

    fn checked(p: *mut libc::c_void, len: usize) -> io::Result<Mmap> {
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let ptr = NonNull::new(p.cast::<u8>()).ok_or_else(|| io::Error::other("mmap: null"))?;
        Ok(Mmap { ptr, len })
    }

    /// A pointer `offset` bytes into the mapping, if `size` bytes fit there.
    fn at(&self, offset: usize, size: usize) -> io::Result<*mut u8> {
        if offset.checked_add(size).is_none_or(|end| end > self.len) {
            return Err(io::Error::other("io_uring: ring offset out of range"));
        }
        // SAFETY: `offset + size <= len`, so the pointer stays inside the
        // mapping.
        Ok(unsafe { self.ptr.as_ptr().add(offset) })
    }
}

impl Drop for Mmap {
    fn drop(&mut self) {
        // SAFETY: we own this mapping and nothing uses it any more (the
        // ring makes sure the kernel is done with it, or leaks it).
        unsafe {
            libc::munmap(self.ptr.as_ptr().cast(), self.len);
        }
    }
}

/// What a completion was for, stored in the low byte of `user_data`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Recv = 1,
    Send = 2,
    Poll = 3,
    Cancel = 4,
}

const KIND_BITS: u32 = 8;
/// Tokens may use this many bits.
pub const TOKEN_BITS: u32 = 64 - KIND_BITS;

fn user_data(kind: Kind, payload: u64) -> u64 {
    (payload << KIND_BITS) | kind as u64
}

/// A send the kernel is working on: the bytes stay here until it is done.
struct SendOp {
    token: u64,
    buf: Vec<u8>,
    offset: usize,
}

/// The submission side: everything needed to queue new operations.
pub struct Queue {
    ring_fd: RawFd,
    head: *const AtomicU32,
    tail: *const AtomicU32,
    mask: u32,
    entries: u32,
    sqes: *mut Sqe,
    /// Our copy of the tail: entries written but not yet published.
    local_tail: u32,
    /// Entries that did not fit in the ring, in order.
    overflow: VecDeque<Sqe>,
    sends: Vec<Option<SendOp>>,
    free_sends: Vec<u32>,
    /// Operations the kernel has been given (or will be) whose completion
    /// has not arrived yet.
    in_flight: usize,
    recv_len: u32,
}

impl Queue {
    fn push(&mut self, sqe: Sqe) {
        self.in_flight += 1;
        if !self.overflow.is_empty() || !self.try_push(sqe) {
            self.overflow.push_back(sqe);
        }
    }

    fn try_push(&mut self, sqe: Sqe) -> bool {
        // SAFETY: `head` points into the live ring mapping; the kernel
        // updates it atomically.
        let head = unsafe { &*self.head }.load(Ordering::Acquire);
        if self.local_tail.wrapping_sub(head) >= self.entries {
            return false;
        }
        let idx = (self.local_tail & self.mask) as usize;
        // SAFETY: `idx < entries`, the number of SQEs mapped at `sqes`; the
        // kernel does not read this slot until we publish the new tail.
        unsafe { self.sqes.add(idx).write(sqe) };
        self.local_tail = self.local_tail.wrapping_add(1);
        true
    }

    /// Move overflowed entries into the ring and publish the tail. Returns
    /// how many entries wait for the kernel.
    fn publish(&mut self) -> u32 {
        while let Some(&sqe) = self.overflow.front() {
            if !self.try_push(sqe) {
                break;
            }
            self.overflow.pop_front();
        }
        // SAFETY: as in `try_push`; the release store makes the entries
        // written above visible to the kernel before the new tail.
        unsafe { &*self.tail }.store(self.local_tail, Ordering::Release);
        // SAFETY: as above.
        let head = unsafe { &*self.head }.load(Ordering::Acquire);
        self.local_tail.wrapping_sub(head)
    }

    /// Receive into one of the ring's buffers. The completion carries
    /// `token` (at most [`TOKEN_BITS`] bits).
    pub fn recv(&mut self, fd: RawFd, token: u64) {
        self.push(Sqe {
            opcode: IORING_OP_RECV,
            flags: IOSQE_BUFFER_SELECT,
            fd,
            len: self.recv_len,
            user_data: user_data(Kind::Recv, token),
            buf_group: BUFFER_GROUP,
            ..Sqe::default()
        });
    }

    /// Keep receiving into the ring's buffers: one completion per arrival,
    /// each with `more` set while the receive stays armed. It ends on
    /// end-of-stream, an error, no free buffer, or [`cancel_recv`].
    ///
    /// [`cancel_recv`]: Self::cancel_recv
    pub fn recv_multishot(&mut self, fd: RawFd, token: u64) {
        self.push(Sqe {
            opcode: IORING_OP_RECV,
            flags: IOSQE_BUFFER_SELECT,
            ioprio: IORING_RECV_MULTISHOT,
            fd,
            user_data: user_data(Kind::Recv, token),
            buf_group: BUFFER_GROUP,
            ..Sqe::default()
        });
    }

    /// Ask the kernel to end the receive with `token`. Its last completion
    /// (an error, `more` unset) still arrives.
    pub fn cancel_recv(&mut self, token: u64) {
        self.push(Sqe {
            opcode: IORING_OP_ASYNC_CANCEL,
            addr: user_data(Kind::Recv, token),
            user_data: user_data(Kind::Cancel, 0),
            ..Sqe::default()
        });
    }

    /// Send `buf[offset..]`. The ring keeps `buf` until the completion,
    /// which hands it back.
    pub fn send(&mut self, fd: RawFd, token: u64, buf: Vec<u8>, offset: usize) {
        let offset = offset.min(buf.len());
        let len = u32::try_from(buf.len() - offset).unwrap_or(u32::MAX);
        let addr = buf.as_ptr().wrapping_add(offset) as u64;
        let op = SendOp { token, buf, offset };
        let id = match self.free_sends.pop() {
            Some(id) => {
                if let Some(slot) = self.sends.get_mut(id as usize) {
                    *slot = Some(op);
                }
                id
            }
            None => {
                self.sends.push(Some(op));
                u32::try_from(self.sends.len() - 1).unwrap_or(u32::MAX)
            }
        };
        // The Vec's heap buffer does not move when the Vec itself moves
        // into `sends`, so `addr` stays valid until the completion.
        self.push(Sqe {
            opcode: IORING_OP_SEND,
            fd,
            addr,
            len,
            op_flags: libc::MSG_NOSIGNAL as u32,
            user_data: user_data(Kind::Send, u64::from(id)),
            ..Sqe::default()
        });
    }

    /// Report once when `fd` has data to read (or hangs up).
    pub fn poll_readable(&mut self, fd: RawFd, token: u64) {
        self.push(Sqe {
            opcode: IORING_OP_POLL_ADD,
            fd,
            op_flags: (libc::POLLIN | libc::POLLRDHUP) as u32,
            user_data: user_data(Kind::Poll, token),
            ..Sqe::default()
        });
    }

    /// Operations still waiting for a completion.
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }
}

/// The completion side.
struct Completions {
    head: *const AtomicU32,
    tail: *const AtomicU32,
    mask: u32,
    cqes: *const Cqe,
}

/// The provided receive buffers and the ring that offers them to the kernel.
struct Buffers {
    ring: Mmap,
    data: Mmap,
    tail: *const AtomicU16,
    local_tail: u16,
    mask: u16,
    count: u16,
    size: usize,
}

impl Buffers {
    /// Offer buffer `bid` to the kernel again.
    fn give_back(&mut self, bid: u16) {
        if bid >= self.count {
            return;
        }
        let idx = usize::from(self.local_tail & self.mask);
        let entry = self.ring.ptr.as_ptr().cast::<BufEntry>();
        let addr = self.data.ptr.as_ptr() as u64 + u64::from(bid) * self.size as u64;
        // SAFETY: `idx <= mask < count` entries are mapped. We write the
        // fields one by one so the tail, which shares entry 0's `resv`, is
        // left alone; the kernel reads this entry only after the tail
        // moves past it.
        unsafe {
            let e = entry.add(idx);
            (&raw mut (*e).addr).write(addr);
            (&raw mut (*e).len).write(u32::try_from(self.size).unwrap_or(u32::MAX));
            (&raw mut (*e).bid).write(bid);
        }
        self.local_tail = self.local_tail.wrapping_add(1);
        // SAFETY: the tail lives in the ring mapping; the release store
        // publishes the entry written above.
        unsafe { &*self.tail }.store(self.local_tail, Ordering::Release);
    }

    /// The first `len` bytes of buffer `bid`, if both are in range.
    fn slice(&self, bid: u16, len: usize) -> Option<&[u8]> {
        if bid >= self.count || len > self.size {
            return None;
        }
        let start = usize::from(bid) * self.size;
        // SAFETY: `start + len` lies inside the data mapping. The kernel
        // only writes into buffers that are on offer, and this one is not:
        // it was just handed to us and goes back only after the borrow
        // ends.
        Some(unsafe { std::slice::from_raw_parts(self.data.ptr.as_ptr().add(start), len) })
    }
}

/// Result of one finished operation.
pub enum Completion<'a> {
    /// Received bytes; empty means the peer closed its side. `more`: the
    /// receive is still armed (multishot) and more completions follow.
    Recv {
        token: u64,
        result: io::Result<&'a [u8]>,
        more: bool,
    },
    /// A send finished. `buf` is handed back; `result` is the offset up to
    /// which it has now been sent.
    Send {
        token: u64,
        buf: Vec<u8>,
        result: io::Result<usize>,
    },
    /// The polled descriptor is readable.
    Poll { token: u64, result: io::Result<()> },
}

/// Sizes of a [`Ring`].
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Submission queue entries (rounded up to a power of two).
    pub entries: u32,
    /// Receive buffers (a power of two, at most 32768).
    pub buffers: u16,
    /// Bytes per receive buffer.
    pub buffer_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            entries: 4096,
            buffers: 64,
            buffer_size: 32 * 1024,
        }
    }
}

/// One io_uring instance with its receive buffers.
pub struct Ring {
    // Field order matters for drop: the queue and buffers point into the
    // mappings, and the mappings must go before the fd... except that the
    // kernel keeps its own reference, so any order is sound once nothing
    // is in flight. See `Drop`.
    queue: Queue,
    cq: Completions,
    bufs: Buffers,
    _sq_map: Mmap,
    _sqe_map: Mmap,
    fd: OwnedFd,
}

/// Each flag set is tried in turn until the kernel accepts one.
const SETUP_FLAGS: [u32; 3] = [
    IORING_SETUP_CQSIZE
        | IORING_SETUP_SUBMIT_ALL
        | IORING_SETUP_SINGLE_ISSUER
        | IORING_SETUP_DEFER_TASKRUN,
    IORING_SETUP_CQSIZE | IORING_SETUP_SUBMIT_ALL | IORING_SETUP_COOP_TASKRUN,
    IORING_SETUP_CQSIZE,
];

fn setup(entries: u32, flags: u32) -> io::Result<(OwnedFd, Params)> {
    let mut p = Params {
        flags,
        cq_entries: entries.saturating_mul(4),
        ..Params::default()
    };
    // SAFETY: `p` is a valid io_uring_params the kernel fills in.
    let fd = unsafe { libc::syscall(libc::SYS_io_uring_setup, entries, &raw mut p) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let fd = i32::try_from(fd).map_err(|_| io::Error::other("io_uring: bad fd"))?;
    // SAFETY: a new descriptor that nothing else owns.
    Ok((unsafe { OwnedFd::from_raw_fd(fd) }, p))
}

impl Ring {
    /// Set up a ring, or fail if this kernel (or a seccomp filter, as in
    /// Docker's default profile) does not allow what it needs. Callers
    /// fall back to [`Poller`](crate::Poller) then.
    ///
    /// Must be called on the thread that will use the ring.
    pub fn new(cfg: Config) -> io::Result<Ring> {
        let entries = cfg.entries.clamp(8, 32768).next_power_of_two();
        let mut last = io::Error::other("io_uring: no setup flags accepted");
        let mut made = None;
        for flags in SETUP_FLAGS {
            match setup(entries, flags) {
                Ok(r) => {
                    made = Some(r);
                    break;
                }
                Err(e) => last = e,
            }
        }
        let (fd, p) = made.ok_or(last)?;
        let need = IORING_FEAT_SINGLE_MMAP | IORING_FEAT_NODROP | IORING_FEAT_FAST_POLL;
        if p.features & need != need {
            return Err(io::Error::other("io_uring: kernel too old"));
        }
        let raw = fd.as_raw_fd();

        // With SINGLE_MMAP the SQ and CQ rings share one mapping.
        let sq_len = p.sq_off.array as usize + p.sq_entries as usize * 4;
        let cq_len = p.cq_off.cqes as usize + p.cq_entries as usize * std::mem::size_of::<Cqe>();
        let ring_len = sq_len.max(cq_len);
        let sq_map = Mmap::ring(raw, ring_len, IORING_OFF_SQ_RING)?;
        let sqe_len = p.sq_entries as usize * std::mem::size_of::<Sqe>();
        let sqe_map = Mmap::ring(raw, sqe_len, IORING_OFF_SQES)?;

        let u32_at =
            |off: u32| -> io::Result<*mut u32> { Ok(sq_map.at(off as usize, 4)?.cast::<u32>()) };
        // SAFETY: the offsets come from the kernel and were bounds-checked
        // by `at`; these words are plain u32s at setup time.
        let (sq_mask, sq_entries, cq_mask) = unsafe {
            (
                u32_at(p.sq_off.ring_mask)?.read(),
                u32_at(p.sq_off.ring_entries)?.read(),
                u32_at(p.cq_off.ring_mask)?.read(),
            )
        };
        // The SQ array maps ring slots to SQE indexes; make it the identity
        // once, so slot i always means SQE i.
        let array = sq_map
            .at(p.sq_off.array as usize, sq_entries as usize * 4)?
            .cast::<u32>();
        for i in 0..sq_entries {
            // SAFETY: `i < sq_entries` slots were bounds-checked above.
            unsafe { array.add(i as usize).write(i) };
        }
        sqe_map.at(0, sqe_len)?;
        sq_map.at(
            p.cq_off.cqes as usize,
            p.cq_entries as usize * std::mem::size_of::<Cqe>(),
        )?;

        let queue = Queue {
            ring_fd: raw,
            head: u32_at(p.sq_off.head)?.cast::<AtomicU32>(),
            tail: u32_at(p.sq_off.tail)?.cast::<AtomicU32>(),
            mask: sq_mask,
            entries: sq_entries,
            sqes: sqe_map.ptr.as_ptr().cast::<Sqe>(),
            // SAFETY: as above.
            local_tail: unsafe { u32_at(p.sq_off.tail)?.read() },
            overflow: VecDeque::new(),
            sends: Vec::new(),
            free_sends: Vec::new(),
            in_flight: 0,
            recv_len: u32::try_from(cfg.buffer_size).unwrap_or(u32::MAX),
        };
        let cq = Completions {
            head: u32_at(p.cq_off.head)?.cast::<AtomicU32>(),
            tail: u32_at(p.cq_off.tail)?.cast::<AtomicU32>(),
            mask: cq_mask,
            cqes: sq_map.at(p.cq_off.cqes as usize, 0)?.cast::<Cqe>(),
        };
        let bufs = register_buffers(raw, cfg)?;
        Ok(Ring {
            queue,
            cq,
            bufs,
            _sq_map: sq_map,
            _sqe_map: sqe_map,
            fd,
        })
    }

    /// Queue new operations.
    pub fn queue(&mut self) -> &mut Queue {
        &mut self.queue
    }

    /// Hand every queued operation to the kernel and wait until at least
    /// `want` completions are ready. An interrupted wait returns early.
    pub fn submit_and_wait(&mut self, want: u32) -> io::Result<()> {
        let to_submit = self.queue.publish();
        let flags = if want > 0 { IORING_ENTER_GETEVENTS } else { 0 };
        // SAFETY: plain integer arguments; no signal mask is passed.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                self.queue.ring_fd,
                to_submit,
                want,
                flags,
                std::ptr::null::<libc::c_void>(),
                0usize,
            )
        };
        if rc < 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                // Interrupted, or completions must be reaped before more
                // can be submitted: the caller drains and calls again.
                Some(libc::EINTR | libc::EBUSY | libc::EAGAIN) => Ok(()),
                _ => Err(err),
            };
        }
        Ok(())
    }

    /// Hand each ready completion to `f`, together with the queue for
    /// follow-up operations. Received bytes are only valid inside `f`.
    /// Returns how many completions were handled.
    pub fn drain(&mut self, mut f: impl FnMut(Completion<'_>, &mut Queue)) -> usize {
        let mut handled = 0;
        loop {
            // SAFETY: the CQ head and tail live in the ring mapping.
            let tail = unsafe { &*self.cq.tail }.load(Ordering::Acquire);
            // SAFETY: as above; only we write the head.
            let mut head = unsafe { &*self.cq.head }.load(Ordering::Relaxed);
            if head == tail {
                return handled;
            }
            while head != tail {
                // SAFETY: `head & mask` is within the CQ ring, bounds-checked
                // at setup; the kernel wrote this entry before moving the
                // tail we loaded with acquire ordering.
                let cqe = unsafe { self.cq.cqes.add((head & self.cq.mask) as usize).read() };
                head = head.wrapping_add(1);
                // SAFETY: as above; the release store tells the kernel the
                // entry may be reused. We copied it out first.
                unsafe { &*self.cq.head }.store(head, Ordering::Release);
                if cqe.flags & IORING_CQE_F_MORE == 0 {
                    self.queue.in_flight = self.queue.in_flight.saturating_sub(1);
                }
                handled += 1;
                self.complete(cqe, &mut f);
            }
        }
    }

    fn complete(&mut self, cqe: Cqe, f: &mut impl FnMut(Completion<'_>, &mut Queue)) {
        let payload = cqe.user_data >> KIND_BITS;
        let kind = (cqe.user_data & 0xff) as u8;
        let error = || io::Error::from_raw_os_error(cqe.res.saturating_neg());
        match kind {
            k if k == Kind::Recv as u8 => {
                let bid = (cqe.flags & IORING_CQE_F_BUFFER != 0)
                    .then_some((cqe.flags >> IORING_CQE_BUFFER_SHIFT) as u16);
                let result = if cqe.res < 0 {
                    Err(error())
                } else if cqe.res == 0 {
                    Ok(&[][..])
                } else {
                    let len = cqe.res as usize;
                    bid.and_then(|b| self.bufs.slice(b, len))
                        .ok_or_else(|| io::Error::other("io_uring: bad receive buffer"))
                };
                f(
                    Completion::Recv {
                        token: payload,
                        result,
                        more: cqe.flags & IORING_CQE_F_MORE != 0,
                    },
                    &mut self.queue,
                );
                if let Some(bid) = bid {
                    self.bufs.give_back(bid);
                }
            }
            k if k == Kind::Send as u8 => {
                let id = usize::try_from(payload).unwrap_or(usize::MAX);
                let Some(op) = self.queue.sends.get_mut(id).and_then(Option::take) else {
                    return;
                };
                self.queue.free_sends.push(id as u32);
                let result = if cqe.res < 0 {
                    Err(error())
                } else {
                    Ok(op.offset + cqe.res as usize)
                };
                f(
                    Completion::Send {
                        token: op.token,
                        buf: op.buf,
                        result,
                    },
                    &mut self.queue,
                );
            }
            k if k == Kind::Poll as u8 => {
                let result = if cqe.res < 0 { Err(error()) } else { Ok(()) };
                f(
                    Completion::Poll {
                        token: payload,
                        result,
                    },
                    &mut self.queue,
                );
            }
            _ => {}
        }
    }
}

fn register_buffers(ring_fd: RawFd, cfg: Config) -> io::Result<Buffers> {
    let count = cfg.buffers.clamp(1, 32768).next_power_of_two();
    let size = cfg.buffer_size.clamp(512, 1 << 30);
    let ring = Mmap::anonymous(usize::from(count) * std::mem::size_of::<BufEntry>())?;
    let data = Mmap::anonymous(usize::from(count) * size)?;
    let reg = BufReg {
        ring_addr: ring.ptr.as_ptr() as u64,
        ring_entries: u32::from(count),
        bgid: BUFFER_GROUP,
        flags: 0,
        resv: [0; 3],
    };
    // SAFETY: `reg` describes a page-aligned mapping of `count` entries
    // that lives as long as the ring (see `Ring`'s drop).
    let rc = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            ring_fd,
            IORING_REGISTER_PBUF_RING,
            &raw const reg,
            1u32,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    // The tail is the u16 at byte 14 of entry 0.
    let tail = ring.at(14, 2)?.cast::<AtomicU16>();
    let mut bufs = Buffers {
        ring,
        data,
        tail,
        local_tail: 0,
        mask: count - 1,
        count,
        size,
    };
    for bid in 0..count {
        bufs.give_back(bid);
    }
    Ok(bufs)
}

impl Drop for Ring {
    fn drop(&mut self) {
        if self.queue.in_flight > 0 {
            // The kernel may still write into receive buffers or read
            // bytes being sent. Closing the fd cancels the operations, but
            // not synchronously, so keep their memory forever instead of
            // freeing it under the kernel's feet.
            let sends = std::mem::take(&mut self.queue.sends);
            std::mem::forget(sends);
            let placeholder = || Mmap {
                ptr: NonNull::dangling(),
                len: 0,
            };
            std::mem::forget(std::mem::replace(&mut self.bufs.data, placeholder()));
            std::mem::forget(std::mem::replace(&mut self.bufs.ring, placeholder()));
            return;
        }
        let reg = BufReg {
            ring_addr: 0,
            ring_entries: 0,
            bgid: BUFFER_GROUP,
            flags: 0,
            resv: [0; 3],
        };
        // SAFETY: unregisters our buffer group; nothing is in flight.
        unsafe {
            libc::syscall(
                libc::SYS_io_uring_register,
                self.fd.as_raw_fd(),
                IORING_UNREGISTER_PBUF_RING,
                &raw const reg,
                1u32,
            );
        }
    }
}

/// Whether a failed receive only found no free buffer (try again once
/// buffers are back).
pub fn is_out_of_buffers(e: &io::Error) -> bool {
    e.raw_os_error() == Some(libc::ENOBUFS)
}

/// Whether an operation ended because it was cancelled.
pub fn is_cancelled(e: &io::Error) -> bool {
    e.raw_os_error() == Some(libc::ECANCELED)
}

/// Whether io_uring with everything ferrite needs works here.
pub fn supported() -> bool {
    Ring::new(Config {
        entries: 8,
        buffers: 1,
        buffer_size: 512,
    })
    .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    fn small() -> Config {
        Config {
            entries: 16,
            buffers: 4,
            buffer_size: 1024,
        }
    }

    /// Wait for completions and collect what `f` makes of them.
    fn wait_for<T>(
        ring: &mut Ring,
        mut f: impl FnMut(Completion<'_>, &mut Queue) -> Option<T>,
    ) -> T {
        loop {
            ring.submit_and_wait(1).unwrap();
            let mut got = None;
            ring.drain(|c, q| {
                if got.is_none() {
                    got = f(c, q);
                }
            });
            if let Some(v) = got {
                return v;
            }
        }
    }

    #[test]
    fn receives_into_provided_buffers_and_reuses_them() {
        if !supported() {
            eprintln!("io_uring not available here; skipping");
            return;
        }
        let mut ring = Ring::new(small()).unwrap();
        let (mut a, b) = UnixStream::pair().unwrap();
        // More receives than buffers: each buffer must come back.
        for round in 0..20u8 {
            ring.queue().recv(b.as_raw_fd(), 42);
            a.write_all(&[round; 100]).unwrap();
            let data = wait_for(&mut ring, |c, _| match c {
                Completion::Recv { token, result, .. } => {
                    assert_eq!(token, 42);
                    Some(result.unwrap().to_vec())
                }
                _ => None,
            });
            assert_eq!(data, vec![round; 100]);
        }
        assert_eq!(ring.queue().in_flight(), 0);
    }

    #[test]
    fn multishot_receives_until_cancelled() {
        if !supported() {
            return;
        }
        let mut ring = Ring::new(small()).unwrap();
        let (mut a, b) = UnixStream::pair().unwrap();
        ring.queue().recv_multishot(b.as_raw_fd(), 5);
        for round in 0..10u8 {
            a.write_all(&[round; 50]).unwrap();
            let (data, more) = wait_for(&mut ring, |c, _| match c {
                Completion::Recv { result, more, .. } => Some((result.unwrap().to_vec(), more)),
                _ => None,
            });
            assert_eq!(data, vec![round; 50]);
            assert!(more);
        }
        assert_eq!(ring.queue().in_flight(), 1);
        ring.queue().cancel_recv(5);
        let mut ended = false;
        while !ended || ring.queue().in_flight() > 0 {
            ring.submit_and_wait(1).unwrap();
            ring.drain(|c, _| {
                if let Completion::Recv { result, more, .. } = c {
                    assert!(result.is_err());
                    assert!(!more);
                    ended = true;
                }
            });
        }
    }

    #[test]
    fn reports_end_of_stream() {
        if !supported() {
            return;
        }
        let mut ring = Ring::new(small()).unwrap();
        let (a, b) = UnixStream::pair().unwrap();
        ring.queue().recv(b.as_raw_fd(), 1);
        drop(a);
        let len = wait_for(&mut ring, |c, _| match c {
            Completion::Recv { result, .. } => Some(result.unwrap().len()),
            _ => None,
        });
        assert_eq!(len, 0);
    }

    #[test]
    fn sends_and_hands_the_buffer_back() {
        if !supported() {
            return;
        }
        let mut ring = Ring::new(small()).unwrap();
        let (a, mut b) = UnixStream::pair().unwrap();
        let buf = b"hello world".to_vec();
        ring.queue().send(a.as_raw_fd(), 9, buf, 6);
        let (token, buf, end) = wait_for(&mut ring, |c, _| match c {
            Completion::Send { token, buf, result } => Some((token, buf, result.unwrap())),
            _ => None,
        });
        assert_eq!((token, end), (9, 11));
        assert_eq!(buf, b"hello world");
        let mut got = [0u8; 5];
        b.read_exact(&mut got).unwrap();
        assert_eq!(&got, b"world");
    }

    #[test]
    fn polls_and_overflows_the_submission_queue() {
        if !supported() {
            return;
        }
        let mut ring = Ring::new(small()).unwrap();
        let pairs: Vec<_> = (0..40).map(|_| UnixStream::pair().unwrap()).collect();
        // 40 polls into a 16-entry queue: the rest wait in user space.
        for (i, (_, b)) in pairs.iter().enumerate() {
            ring.queue().poll_readable(b.as_raw_fd(), i as u64);
        }
        for (a, _) in &pairs {
            (&*a).write_all(b"x").unwrap();
        }
        let mut seen = vec![false; pairs.len()];
        while seen.iter().any(|s| !s) {
            ring.submit_and_wait(1).unwrap();
            ring.drain(|c, _| {
                if let Completion::Poll { token, result } = c {
                    result.unwrap();
                    seen[token as usize] = true;
                }
            });
        }
        assert_eq!(ring.queue().in_flight(), 0);
    }

    #[test]
    fn running_out_of_buffers_is_an_error_not_a_hang() {
        if !supported() {
            return;
        }
        let mut ring = Ring::new(Config {
            entries: 16,
            buffers: 1,
            buffer_size: 512,
        })
        .unwrap();
        let (mut a1, b1) = UnixStream::pair().unwrap();
        let (mut a2, b2) = UnixStream::pair().unwrap();
        a1.write_all(b"one").unwrap();
        a2.write_all(b"two").unwrap();
        ring.queue().recv(b1.as_raw_fd(), 1);
        ring.queue().recv(b2.as_raw_fd(), 2);
        let mut results = Vec::new();
        while results.len() < 2 {
            ring.submit_and_wait(1).unwrap();
            ring.drain(|c, _| {
                if let Completion::Recv { token, result, .. } = c {
                    results.push((
                        token,
                        result.map(|d| d.to_vec()).map_err(|e| e.raw_os_error()),
                    ));
                }
            });
        }
        // Both finish: one with data. The other has data too if the first
        // buffer came back in time, or fails with "no buffers".
        assert!(results.iter().any(|r| r.1.is_ok()));
        for (_, r) in &results {
            match r {
                Ok(d) => assert!(d == b"one" || d == b"two"),
                Err(code) => assert_eq!(*code, Some(libc::ENOBUFS)),
            }
        }
    }
}
