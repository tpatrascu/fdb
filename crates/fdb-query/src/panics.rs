//! Keeps a panic inside the work of one view.
//!
//! Many users share a table, and every commit to it computes their views. Without this, a bug that
//! one query triggers would stop all of them.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind};

use crate::error::{Error, Result, shorten};

/// Run `work` and turn a panic in it into [`Error::Panicked`]. The panic hook still runs, so the
/// place of the panic is on `stderr` as usual.
///
/// The caller holds its locks outside of `work`, so they are not poisoned. After a panic it can use
/// only state that `work` leaves complete at any time. That is the case for state that `work` only
/// reads, and for spines: whatever changes one computes the new runs first and then swaps them in.
///
/// This cannot help if the program aborts instead: with `panic = "abort"`, when the stack
/// overflows, or when the system refuses memory.
pub fn contained<T>(work: impl FnOnce() -> Result<T>) -> Result<T> {
    #[cfg(any(test, feature = "test-hooks"))]
    let _inside = injection::Inside::enter();
    catch_unwind(AssertUnwindSafe(work))
        .unwrap_or_else(|payload| Err(Error::Panicked(shorten(text(&*payload).to_string()))))
}

fn text(payload: &(dyn Any + Send)) -> &str {
    (payload.downcast_ref::<String>().map(String::as_str))
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("panic without a text")
}

/// A place where tests can let the work of a view panic, see [`panic_at_nth`].
#[inline]
pub(crate) fn point() {
    #[cfg(any(test, feature = "test-hooks"))]
    injection::point();
}

#[cfg(any(test, feature = "test-hooks"))]
pub use injection::{SECRET, panic_at_nth};

#[cfg(any(test, feature = "test-hooks"))]
mod injection {
    use std::cell::Cell;

    /// In the text of each panic that [`panic_at_nth`] causes.
    pub const SECRET: &str = "a value that only the host may see";

    thread_local! {
        /// How often [`super::contained`] is active on this thread.
        static DEPTH: Cell<usize> = const { Cell::new(0) };
        static REMAINING: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(super) struct Inside;

    impl Inside {
        pub(super) fn enter() -> Self {
            DEPTH.set(DEPTH.get() + 1);
            Self
        }
    }

    impl Drop for Inside {
        fn drop(&mut self) {
            DEPTH.set(DEPTH.get() - 1);
        }
    }

    pub(super) fn point() {
        if DEPTH.get() == 0 {
            return;
        }
        match REMAINING.get() {
            Some(0) => {
                REMAINING.set(None);
                panic!("test panic: {SECRET}");
            }
            Some(n) => REMAINING.set(Some(n - 1)),
            None => {}
        }
    }

    /// Run `run`, and panic at the `nth` (zero-based) point that the work of views reaches on this
    /// thread. Returns whether there were that many.
    pub fn panic_at_nth<T>(nth: usize, run: impl FnOnce() -> T) -> (T, bool) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                REMAINING.set(None);
            }
        }
        let _reset = Reset;
        REMAINING.set(Some(nth));
        let value = run();
        (value, REMAINING.get().is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panic_becomes_an_error_with_its_text() {
        let text = |result: Result<()>| match result {
            Err(Error::Panicked(text)) => text,
            other => panic!("{other:?}"),
        };
        assert_eq!(text(contained(|| panic!("plain"))), "plain");
        assert_eq!(text(contained(|| panic!("with {}", 1))), "with 1");
        assert_eq!(
            text(contained(|| std::panic::panic_any(7))),
            "panic without a text"
        );
        let long = text(contained(|| panic!("{}", "ä".repeat(5000))));
        assert!(long.len() < 1010 && long.ends_with('…'));
        assert_eq!(contained(|| Ok(1)).unwrap(), 1);
        assert!(matches!(
            contained::<()>(|| Err(Error::Cancelled)),
            Err(Error::Cancelled)
        ));
    }

    #[test]
    fn injected_panics_only_happen_in_contained_work() {
        let (result, fired) = panic_at_nth(1, || {
            point();
            contained(|| {
                point();
                Ok(())
            })
        });
        assert!(result.is_ok() && !fired);
        let (result, fired) = panic_at_nth(1, || {
            contained(|| {
                point();
                point();
                Ok(())
            })
        });
        assert!(result.is_err() && fired);
    }
}
