//! Runtime support linked only into a function file.

use core::alloc::{GlobalAlloc, Layout};
use core::ptr;
use core::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// A worker supplies one arena. Allocations are reclaimed together.
pub struct Scratch {
    start: AtomicUsize,
    next: AtomicUsize,
    end: AtomicUsize,
}

pub static SCRATCH: Scratch = Scratch::empty();

impl Scratch {
    const fn empty() -> Self {
        Self {
            start: AtomicUsize::new(0),
            next: AtomicUsize::new(0),
            end: AtomicUsize::new(0),
        }
    }

    /// # Safety
    /// The arena must be exclusively writable for the allocator's lifetime.
    /// No allocations may be live and no calls may race initialization.
    pub unsafe fn init(&self, base: *mut u8, len: usize) {
        let start = base.expose_provenance();
        self.start.store(start, Relaxed);
        self.end
            .store(start.checked_add(len).unwrap_or(start), Relaxed);
        self.next.store(start, Relaxed);
    }

    /// # Safety
    /// Only between calls when no allocations are live.
    pub unsafe fn reset(&self) {
        self.next.store(self.start.load(Relaxed), Relaxed);
    }
}

// SAFETY: init supplies an exclusive live allocation. The monotonically
// increasing cursor reserves disjoint aligned ranges until the next reset.
unsafe impl GlobalAlloc for &Scratch {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let end = self.end.load(Relaxed);
        let mut next = self.next.load(Relaxed);
        loop {
            let Some(start) = next.checked_next_multiple_of(layout.align()) else {
                return ptr::null_mut();
            };
            let Some(after) = start.checked_add(layout.size()).filter(|&p| p <= end) else {
                return ptr::null_mut();
            };
            match self
                .next
                .compare_exchange_weak(next, after, Relaxed, Relaxed)
            {
                Ok(_) => return ptr::with_exposed_provenance_mut(start),
                Err(actual) => next = actual,
            }
        }
    }

    unsafe fn dealloc(&self, _: *mut u8, _: Layout) {}
}

/// Include once at the root of a freestanding cdylib. Implements the
/// reserved startup export, global allocator, abort and compiler libcalls.
#[macro_export]
macro_rules! runtime {
    () => {
        #[global_allocator]
        static FDB_ALLOC: &$crate::runtime::Scratch = &$crate::runtime::SCRATCH;

        /// # Safety
        /// See the V1 scratch contract in fdb_udf.h.
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn fdb_udf_init(base: *mut u8, length: usize) {
            // SAFETY: the worker calls once with its exclusive arena.
            unsafe { FDB_ALLOC.init(base, length) }
        }

        #[panic_handler]
        fn panic(_: &core::panic::PanicInfo<'_>) -> ! {
            // SAFETY: terminate the worker without calling the OS or unwinding.
            unsafe { core::arch::asm!("ud2", options(noreturn, nostack)) }
        }

        // System V x86-64 calling convention. Hidden definitions prevent
        // dynamic symbol lookup. Assembly prevents LLVM turning a loop back
        // into a recursive call to the very routine it implements.
        core::arch::global_asm!(
            r#"
.text
.global memcpy, memmove, memset, memcmp, bcmp
.hidden memcpy, memmove, memset, memcmp, bcmp

memmove:
    cmp rdi, rsi
    jbe memcpy
    mov rax, rdi
    mov rcx, rdx
    lea rdi, [rdi + rcx - 1]
    lea rsi, [rsi + rcx - 1]
    std
    rep movsb
    cld
    ret

memcpy:
    mov rax, rdi
    mov rcx, rdx
    rep movsb
    ret

memset:
    mov rcx, rdx
    mov rdx, rdi
    mov eax, esi
    rep stosb
    mov rax, rdx
    ret

bcmp:
memcmp:
    xor eax, eax
    test rdx, rdx
    jz 2f
    mov rcx, rdx
    repe cmpsb
    movzx eax, byte ptr [rdi - 1]
    movzx ecx, byte ptr [rsi - 1]
    sub eax, ecx
2:
    ret
            "#
        );
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_aligns_exhausts_and_reuses_the_same_range() {
        let arena = Scratch::empty();
        let mut memory = [0u8; 64];
        let layout = Layout::from_size_align(32, 32).unwrap();
        // SAFETY: memory outlives the allocator's use here. No references
        // to the returned space survive reset.
        unsafe {
            arena.init(memory.as_mut_ptr().add(1), 63);
            let p = (&arena).alloc(layout);
            assert!(!p.is_null());
            assert_eq!(p.addr() % 32, 0);
            assert!((&arena).alloc(layout).is_null());
            arena.reset();
            assert_eq!((&arena).alloc(layout), p);
        }
    }
}
