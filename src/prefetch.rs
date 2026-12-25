//! Asks the CPU to load memory before it is needed.

/// Starts loading the cache line at `at`, without waiting for it. Only a hint:
/// any address will do, as one that cannot be read is passed over.
pub fn prefetch<T>(at: *const T) {
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    // SAFETY: the instruction never faults, and changes nothing but the cache.
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{}]", in(reg) at, options(nostack, preserves_flags, readonly));
    }

    #[cfg(all(target_arch = "x86_64", not(miri)))]
    // SAFETY: as above.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(at.cast());
    }

    #[cfg(any(miri, not(any(target_arch = "aarch64", target_arch = "x86_64"))))]
    let _ = at;
}
