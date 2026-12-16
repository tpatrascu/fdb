//! Same-worker memory pressure relief (A1.2.2).
//!
//! A stateless operator such as `ProjectOp` cannot spill, but the sink at the end of its
//! pipeline often retains spillable state on the same worker. While a worker drives batches
//! through its operators, it installs a relief hook that asks its sink to release that state
//! ([`PipelineSink::relieve_pressure`]). A refused operator calls
//! [`relieve_local_pressure`] and retries instead of waiting for memory to be freed by luck.
//!
//! [`PipelineSink::relieve_pressure`]: crate::exec::pipeline::PipelineSink::relieve_pressure

use std::cell::Cell;

use crate::error::Result;

type Hook<'a> = dyn Fn() -> Result<usize> + 'a;

thread_local! {
    /// The innermost installed hook. The pointer is valid only while the `with_relief` frame
    /// that installed it is live; it is cleared while the hook runs, so a re-entrant call
    /// finds no hook instead of aliasing the sink's local state.
    static RELIEF: Cell<Option<*const Hook<'static>>> = const { Cell::new(None) };
}

struct Restore(Option<*const Hook<'static>>);

impl Drop for Restore {
    fn drop(&mut self) {
        RELIEF.with(|slot| slot.set(self.0));
    }
}

/// Run `body` with `hook` installed as this thread's pressure relief.
pub(crate) fn with_relief<R>(hook: &Hook<'_>, body: impl FnOnce() -> R) -> R {
    // SAFETY: only the lifetime is erased. The pointer is stored in the slot for exactly the
    // duration of this call: `Restore` puts the previous value back when `body` returns or
    // unwinds, before `hook` can be dropped, and `relieve_local_pressure` only dereferences it
    // while the slot still holds it.
    let erased: *const Hook<'static> =
        unsafe { std::mem::transmute::<*const Hook<'_>, *const Hook<'static>>(hook) };
    let _restore = Restore(RELIEF.with(|slot| slot.replace(Some(erased))));
    body()
}

/// Ask this worker's sink to release retained memory. Returns the bytes it released, or 0 when
/// no hook is installed (or a relief is already running on this thread).
pub(crate) fn relieve_local_pressure() -> Result<usize> {
    let Some(hook) = RELIEF.with(Cell::take) else {
        return Ok(0);
    };
    let _restore = Restore(Some(hook));
    // SAFETY: `hook` was installed by a live `with_relief` frame on this thread (the slot is
    // restored before that frame returns), so the referent is alive. Taking it out of the slot
    // first prevents re-entrant use while it runs.
    unsafe { (*hook)() }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    #[test]
    fn relief_is_scoped_non_reentrant_and_restored_after_unwind() {
        assert_eq!(relieve_local_pressure().unwrap(), 0);
        let released = RefCell::new(0usize);
        let hook = || {
            // Re-entrant relief finds no hook.
            assert_eq!(relieve_local_pressure().unwrap(), 0);
            *released.borrow_mut() += 10;
            Ok(10)
        };
        with_relief(&hook, || {
            assert_eq!(relieve_local_pressure().unwrap(), 10);
            let inner = || Ok(1);
            with_relief(&inner, || assert_eq!(relieve_local_pressure().unwrap(), 1));
            assert_eq!(relieve_local_pressure().unwrap(), 10);
        });
        assert_eq!(*released.borrow(), 20);
        assert_eq!(relieve_local_pressure().unwrap(), 0);
        let panicked = std::panic::catch_unwind(|| {
            let hook = || Ok(5);
            with_relief(&hook, || panic!("unwind"));
        });
        assert!(panicked.is_err());
        assert_eq!(relieve_local_pressure().unwrap(), 0);
    }
}
