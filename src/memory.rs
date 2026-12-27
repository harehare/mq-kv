//! Counts heap bytes in use, for `maxmemory`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static USED: AtomicUsize = AtomicUsize::new(0);

/// The system allocator, counting requested bytes (not resident size).
pub struct Counting;

// SAFETY: every call goes to `System` with the caller's arguments unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };

        if !ptr.is_null() {
            USED.fetch_add(layout.size(), Ordering::Relaxed);
        }

        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        USED.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, size) };

        if !new.is_null() {
            USED.fetch_add(size, Ordering::Relaxed);
            USED.fetch_sub(layout.size(), Ordering::Relaxed);
        }

        new
    }
}

/// Heap bytes currently allocated.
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

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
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
