//! Fixed-capacity retirement storage for Stage-3 publication.
//!
//! Stage 3 runs under the commit sequencer and must neither allocate nor perform I/O. Every
//! container that receives retired owners there is a [`RetireSlots`]: its storage is allocated
//! once, before the WAL write, and [`RetireSlots::push`] only moves a value into a preallocated
//! slot. The capacity check is a release-mode branch, not a `debug_assert!`, so an undersized
//! container can never fall back to a reallocation in production.

use std::sync::atomic::{AtomicU64, Ordering};

/// Number of retirement pushes that found no free slot, process-wide. Always zero when every
/// caller sizes its container correctly; tests assert on it.
static RETIRE_SLOT_OVERFLOWS: AtomicU64 = AtomicU64::new(0);

/// Process-wide count of [`RetireSlots::push`] calls that found the container full.
pub fn retire_slot_overflows() -> u64 {
    RETIRE_SLOT_OVERFLOWS.load(Ordering::Relaxed)
}

/// Preallocated slots with a write cursor. Values drop in slot order when the container drops.
pub struct RetireSlots<T> {
    slots: Box<[Option<T>]>,
    len: usize,
}

impl<T> Default for RetireSlots<T> {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl<T> RetireSlots<T> {
    /// Allocate `capacity` empty slots. Call before Stage 3.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            slots: (0..capacity).map(|_| None).collect(),
            len: 0,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Move `value` into the next free slot without allocating.
    ///
    /// A full container is a sizing bug. Release builds still never allocate here: the value is
    /// dropped in place (its owners are released immediately rather than after the publication
    /// lock) and the overflow is counted. Debug builds additionally panic so tests catch it.
    #[inline]
    pub fn push(&mut self, value: T) {
        if let Some(slot) = self.slots.get_mut(self.len) {
            *slot = Some(value);
            self.len += 1;
        } else {
            RETIRE_SLOT_OVERFLOWS.fetch_add(1, Ordering::Relaxed);
            debug_assert!(
                false,
                "retirement storage of capacity {} was not sized before Stage 3",
                self.slots.len()
            );
            drop(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_fills_preallocated_slots_in_order() {
        let mut slots = RetireSlots::with_capacity(3);
        slots.push(1u32);
        slots.push(2);
        assert_eq!(slots.len(), 2);
        assert_eq!(slots.capacity(), 3);
        slots.push(3);
        assert_eq!(slots.len(), 3);
    }

    #[test]
    fn push_into_preallocated_slots_does_not_allocate() {
        let allocs = AtomicU64::new(0);
        let mut slots = RetireSlots::with_capacity(4);
        let values: Vec<String> = (0..4).map(|i| i.to_string()).collect();
        {
            let _probe = crate::test_alloc::Probe::start(&allocs);
            for v in values {
                slots.push(v);
            }
        }
        assert_eq!(allocs.load(Ordering::SeqCst), 0);
        assert_eq!(slots.len(), 4);
    }
}
