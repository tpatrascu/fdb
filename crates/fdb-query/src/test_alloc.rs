//! Test-only allocation probe: a counting wrapper around the system allocator that counts
//! allocations made by the *current thread* while a [`Probe`] is alive. Used to
//! prove Stage-3 view publication performs no allocation (R06 / F-005).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

#[doc(hidden)]
pub struct CountingAlloc;

// `const`-initialized, `Drop`-free thread locals: accessing them never allocates and never
// registers a destructor, so they are safe to touch from inside the global allocator.
thread_local! {
    static DEPTH: Cell<u32> = const { Cell::new(0) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<u64> = const { Cell::new(0) };
    static DEALLOC_BYTES: Cell<u64> = const { Cell::new(0) };
    static NET_BYTES: Cell<i64> = const { Cell::new(0) };
    static PEAK_NET_BYTES: Cell<i64> = const { Cell::new(0) };
}

#[inline]
fn note_alloc(bytes: usize) {
    // `try_with`: thread-local storage may already be gone during thread teardown.
    let _ = DEPTH.try_with(|d| {
        if d.get() > 0 {
            let b = bytes as u64;
            let _ = COUNT.try_with(|c| c.set(c.get().saturating_add(1)));
            let _ = ALLOC_BYTES.try_with(|a| a.set(a.get().saturating_add(b)));
            let _ = NET_BYTES.try_with(|n| {
                let next = n.get().saturating_add(bytes as i64);
                n.set(next);
                let _ = PEAK_NET_BYTES.try_with(|p| {
                    if next > p.get() {
                        p.set(next);
                    }
                });
            });
        }
    });
}

#[inline]
fn note_dealloc(bytes: usize) {
    let _ = DEPTH.try_with(|d| {
        if d.get() > 0 {
            let _ = DEALLOC_BYTES.try_with(|a| a.set(a.get().saturating_add(bytes as u64)));
            let _ = NET_BYTES.try_with(|n| n.set(n.get().saturating_sub(bytes as i64)));
        }
    });
}

// SAFETY: every method forwards the caller's arguments unchanged to `System`, which upholds
// the `GlobalAlloc` contract; the only extra work is a thread-local counter update that
// neither allocates nor unwinds.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note_alloc(layout.size());
        // SAFETY: forwarded verbatim; the caller upholds `GlobalAlloc::alloc`'s contract.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note_alloc(layout.size());
        // SAFETY: forwarded verbatim; the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if new_size >= layout.size() {
            note_alloc(new_size - layout.size());
        } else {
            note_alloc(0);
            note_dealloc(layout.size() - new_size);
        }
        // SAFETY: forwarded verbatim; `ptr`/`layout` come from this allocator, i.e. `System`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        note_dealloc(layout.size());
        // SAFETY: forwarded verbatim; `ptr`/`layout` come from this allocator, i.e. `System`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// Allocations counted so far on this thread while any [`AllocScope`] was alive.
pub(crate) fn thread_alloc_count() -> u64 {
    COUNT.with(Cell::get)
}

/// Snapshot of thread-local allocation activity recorded inside an [`AllocScope`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct AllocMetrics {
    pub(crate) alloc_count: u64,
    pub(crate) alloc_bytes: u64,
    pub(crate) dealloc_bytes: u64,
    #[doc(hidden)]
    pub peak_net_bytes: u64,
}

/// RAII guard measuring this thread's heap allocations and peak live delta bytes independently
/// of `MemoryManager` counters.
#[doc(hidden)]
pub struct AllocScope {
    start_count: u64,
    start_alloc_bytes: u64,
    start_dealloc_bytes: u64,
    start_net: i64,
    prev_peak: i64,
}

impl AllocScope {
    #[doc(hidden)]
    pub fn start() -> Self {
        DEPTH.with(|d| d.set(d.get() + 1));
        let start_net = NET_BYTES.with(Cell::get);
        let prev_peak = PEAK_NET_BYTES.with(|p| {
            let prev = p.get();
            p.set(start_net);
            prev
        });
        Self {
            start_count: COUNT.with(Cell::get),
            start_alloc_bytes: ALLOC_BYTES.with(Cell::get),
            start_dealloc_bytes: DEALLOC_BYTES.with(Cell::get),
            start_net,
            prev_peak,
        }
    }

    #[doc(hidden)]
    pub fn snapshot(&self) -> AllocMetrics {
        let peak = PEAK_NET_BYTES.with(Cell::get);
        AllocMetrics {
            alloc_count: COUNT.with(Cell::get).saturating_sub(self.start_count),
            alloc_bytes: ALLOC_BYTES
                .with(Cell::get)
                .saturating_sub(self.start_alloc_bytes),
            dealloc_bytes: DEALLOC_BYTES
                .with(Cell::get)
                .saturating_sub(self.start_dealloc_bytes),
            peak_net_bytes: peak.saturating_sub(self.start_net).max(0) as u64,
        }
    }
}

impl Drop for AllocScope {
    fn drop(&mut self) {
        PEAK_NET_BYTES.with(|p| {
            if self.prev_peak > p.get() {
                p.set(self.prev_peak);
            }
        });
        DEPTH.with(|d| d.set(d.get() - 1));
    }
}

/// Counts this thread's allocations until dropped (also on unwind), then adds them to `sink`.
#[doc(hidden)]
pub struct Probe<'a> {
    start: u64,
    sink: &'a AtomicU64,
}

impl<'a> Probe<'a> {
    #[doc(hidden)]
    pub fn start(sink: &'a AtomicU64) -> Self {
        DEPTH.with(|d| d.set(d.get() + 1));
        Self {
            start: COUNT.with(Cell::get),
            sink,
        }
    }
}

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        let n = COUNT.with(Cell::get) - self.start;
        DEPTH.with(|d| d.set(d.get() - 1));
        self.sink.fetch_add(n, Ordering::SeqCst);
    }
}
