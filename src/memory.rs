//! Counts heap bytes in use, for `maxmemory`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static USED: AtomicUsize = AtomicUsize::new(0);

/// The system allocator, counting the blocks it hands out for what is asked.
pub struct Counting;

/// About what an allocation of `size` bytes takes: allocators have set sizes,
/// and asking one how large a block turned out would cost a call each time.
#[cfg(target_os = "macos")]
const fn block(size: usize) -> usize {
    /// Up to here the sizes are 16 bytes apart.
    const TINY: usize = 128;
    /// Up to here there are four between a power of two and the next.
    const SMALL: usize = 32 * 1024;
    const PAGE: usize = 16 * 1024;

    if size <= TINY {
        size.next_multiple_of(16)
    } else if size <= SMALL {
        size.next_multiple_of(size.next_power_of_two() / 8)
    } else {
        size.next_multiple_of(PAGE)
    }
}

/// As glibc does: a header of 8 bytes, then steps of 16 from 32 on.
#[cfg(not(target_os = "macos"))]
const fn block(size: usize) -> usize {
    let whole = (size + 8).next_multiple_of(16);

    if whole < 32 { 32 } else { whole }
}

// SAFETY: every call goes to `System` with the caller's arguments unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };

        if !ptr.is_null() {
            USED.fetch_add(block(layout.size()), Ordering::Relaxed);
        }

        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        USED.fetch_sub(block(layout.size()), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, size) };

        if !new.is_null() {
            USED.fetch_add(block(size), Ordering::Relaxed);
            USED.fetch_sub(block(layout.size()), Ordering::Relaxed);
        }

        new
    }
}

/// What one allocation of `size` bytes is counted as; none is made for 0.
pub fn taken(size: usize) -> usize {
    if size == 0 { 0 } else { block(size) }
}

/// Heap bytes currently taken.
pub fn used() -> usize {
    USED.load(Ordering::Relaxed)
}

/// What the system knows and does about this process's memory.
#[cfg(target_os = "macos")]
mod os {
    use std::ffi::{c_int, c_void};

    #[repr(C)]
    #[derive(Default)]
    struct Usage {
        uuid: [u8; 16],
        /// Times, wakeups and page-ins.
        other: [u64; 5],
        wired: u64,
        resident: u64,
        footprint: u64,
        started: u64,
        exited: u64,
    }

    unsafe extern "C" {
        fn malloc_zone_pressure_relief(zone: *mut c_void, goal: usize) -> usize;
        fn proc_pid_rusage(pid: c_int, flavor: c_int, buffer: *mut Usage) -> c_int;
    }

    /// Pages with nothing left in them are given back anyway; this asks for what
    /// the allocator holds on to.
    pub fn purge() {
        // SAFETY: a null zone stands for all of them, and 0 for all there is.
        unsafe { malloc_zone_pressure_relief(std::ptr::null_mut(), 0) };
    }

    /// The footprint, as the resident size also counts pages that were given
    /// back until the system needs them.
    pub fn resident() -> Option<usize> {
        let pid = c_int::try_from(std::process::id()).ok()?;
        let mut usage = Usage::default();
        // SAFETY: flavor 0 fills in a `rusage_info_v0`, laid out as `Usage`.
        let status = unsafe { proc_pid_rusage(pid, 0, &raw mut usage) };
        (status == 0)
            .then(|| usize::try_from(usage.footprint).ok())
            .flatten()
    }
}

#[cfg(target_os = "linux")]
mod os {
    pub fn purge() {
        #[cfg(target_env = "gnu")]
        {
            unsafe extern "C" {
                fn malloc_trim(pad: usize) -> std::ffi::c_int;
            }

            // SAFETY: it takes any number, and may be called at any time.
            unsafe { malloc_trim(0) };
        }
    }

    pub fn resident() -> Option<usize> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let line = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
        let kilobytes: usize = line.trim().strip_suffix(" kB")?.parse().ok()?;
        Some(kilobytes * 1024)
    }
}

#[cfg(windows)]
mod os {
    use std::ffi::c_void;

    /// `PROCESS_MEMORY_COUNTERS`.
    #[repr(C)]
    #[derive(Default)]
    struct Counters {
        size: u32,
        page_faults: u32,
        peak_working_set: usize,
        working_set: usize,
        /// Pools and the page file.
        other: [usize; 6],
    }

    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn K32GetProcessMemoryInfo(process: *mut c_void, counters: *mut Counters, size: u32)
        -> i32;
    }

    pub fn purge() {}

    pub fn resident() -> Option<usize> {
        let size = size_of::<Counters>() as u32;
        let mut counters = Counters {
            size,
            ..Counters::default()
        };
        // SAFETY: the first gives a handle to this process that is never closed,
        // and `counters` may be written for `size` bytes, laid out as asked.
        let done = unsafe { K32GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, size) };
        (done != 0).then_some(counters.working_set)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
mod os {
    pub fn purge() {}

    pub fn resident() -> Option<usize> {
        None
    }
}

/// Gives memory that was freed back to the system, where that is possible.
pub fn purge() {
    os::purge();
}

/// Memory the process has from the system, if that is known: what is in use,
/// what was freed but kept, and the program itself.
pub fn resident() -> Option<usize> {
    os::resident()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_holds_what_is_asked_and_little_more() {
        for size in 1..100_000 {
            let block = block(size);
            assert!(block >= size, "{size}");
            assert!(block <= size + size / 4 + 16 * 1024, "{size}");
        }
    }

    /// Above 32 KB it goes by pages, which is near enough.
    #[cfg(target_os = "macos")]
    #[test]
    fn small_blocks_are_as_large_as_the_system_says() {
        unsafe extern "C" {
            fn malloc_size(ptr: *const std::ffi::c_void) -> usize;
        }

        for size in 1..=32 * 1024 {
            let layout = Layout::from_size_align(size, 8).unwrap();
            // SAFETY: the layout is not empty, and what it gives is freed with it.
            unsafe {
                let ptr = System.alloc(layout);
                assert!(!ptr.is_null());
                assert_eq!(block(size), malloc_size(ptr.cast()), "{size}");
                System.dealloc(ptr, layout);
            }
        }
    }
}
