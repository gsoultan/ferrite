//! Ask the CPU to start loading memory we are about to read.
//!
//! A lookup in a big table misses the cache, and the CPU then waits about
//! as long as a hundred ordinary instructions take. When several lookups
//! are known in advance (a pipelined batch), starting all the loads first
//! lets those waits overlap instead of queueing up.
#![allow(unsafe_code)]

/// Hint that the cache line holding the start of `target` will be read.
#[inline(always)]
pub fn read<T>(target: &T) {
    line(std::ptr::from_ref(target).cast::<u8>());
}

/// As [`read`], for the cache line `offset` bytes into `target`. Does
/// nothing if that is past its end.
#[inline(always)]
pub fn read_at<T>(target: &T, offset: usize) {
    if offset < std::mem::size_of::<T>() {
        line(std::ptr::from_ref(target).cast::<u8>().wrapping_add(offset));
    }
}

#[inline(always)]
fn line(p: *const u8) {
    #[cfg(target_arch = "x86_64")]
    {
        use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        // SAFETY: a prefetch is only a hint. It reads nothing the program
        // can observe and cannot fault, whatever the address; here the
        // address is inside a live object anyway. SSE is part of every
        // x86_64 CPU.
        unsafe { _mm_prefetch::<_MM_HINT_T0>(p.cast::<i8>()) }
    }
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: `prfm` is a hint with no architectural effect: it cannot
        // fault and changes no register, flag or memory. The address is
        // inside a live object.
        unsafe {
            core::arch::asm!(
                "prfm pldl1keep, [{p}]",
                p = in(reg) p,
                options(nostack, preserves_flags, readonly)
            );
        }
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = p;
}
