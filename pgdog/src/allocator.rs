#[cfg(all(test, not(feature = "bench")))]
use std::alloc::System;

#[cfg(not(test))]
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
pub(crate) static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(test, not(feature = "bench")))]
#[global_allocator]
pub(crate) static GLOBAL: &stats_alloc::StatsAlloc<System> = &stats_alloc::INSTRUMENTED_SYSTEM;

/// Enable jemalloc's background purge threads so freed memory is returned to
/// the OS after allocation bursts.
#[cfg(all(not(test), not(target_env = "msvc")))]
pub(crate) fn enable_jemalloc_background_thread() {
    let _ = tikv_jemalloc_ctl::background_thread::write(true);
}

/// No-op fallback where jemalloc is not the active allocator.
#[cfg(any(test, target_env = "msvc"))]
pub(crate) fn enable_jemalloc_background_thread() {}
