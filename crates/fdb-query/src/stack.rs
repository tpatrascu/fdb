//! Stack headroom for recursive statement processing.
//!
//! Relational walks over the plan graph use explicit work lists. Three kinds of
//! recursion remain: the external parser, walks over owned expression trees, and
//! operators that push batches into the next operator. Each is bounded by a budget,
//! but the budget does not fit every caller's stack, least of all in debug builds.
//! These helpers continue on a temporary segment instead of overflowing.
//!
//! Segments are charged to the database's [`MemoryManager`] while they are mapped, except
//! for the first [`ALLOWANCE`] bytes on each thread. The entry points name that manager
//! with [`preparing`] or [`charging`].

use std::cell::{Cell, RefCell};
use std::sync::Arc;

use crate::error::{Error, MemoryLimitScope, Result};
use crate::exec::spill::{MemoryManager, MemoryReservation};

/// Free stack a guarded frame may rely on. It must exceed the deepest unguarded
/// call chain between two guards.
const RED_ZONE: usize = 512 * 1024;
const SEGMENT: usize = 2 * 1024 * 1024;
const LABEL: &str = "statement_stack";

/// Mapped bytes per thread that are not charged, like the thread's own stack. Headroom is
/// an upper bound that ordinary statements barely touch, so charging all of it would fail
/// them under a small memory limit.
const ALLOWANCE: usize = 4 * 1024 * 1024;

/// Upper bound for the stack one recursive level of syntax needs while it is parsed and
/// bound. The most expensive level, a parenthesized table, takes 104 KiB in debug builds
/// and 20 KiB in release builds.
const BYTES_PER_LEVEL: usize = if cfg!(debug_assertions) {
    128 * 1024
} else {
    32 * 1024
};
/// The parser limits its own recursion. The deepest syntax it accepts touches 40 MiB in
/// debug builds and 9 MiB in release builds.
const MAX_SYNTAX_STACK: usize = if cfg!(debug_assertions) {
    64 * 1024 * 1024
} else {
    16 * 1024 * 1024
};
/// Upper bound for one level of a chain the parser builds in a loop. The parser needs nothing for
/// it, but the walks over the finished tree do: copying a level takes 1 KiB in release builds,
/// and printing one, for an error message, takes 11 KiB in debug builds.
const BYTES_PER_CHAINED_LEVEL: usize = if cfg!(debug_assertions) {
    14 * 1024
} else {
    1536
};

thread_local! {
    static ACCOUNT: RefCell<Option<Arc<MemoryManager>>> = const { RefCell::new(None) };
    /// First refusal in a walk that could not return it, as `(requested, limit, scope)`.
    static REFUSED: Cell<Option<(usize, usize, MemoryLimitScope)>> = const { Cell::new(None) };
    /// Bytes of segments mapped on this thread, charged or not.
    static MAPPED: Cell<usize> = const { Cell::new(0) };
}

/// Restores the enclosing account, also when the scope unwinds.
struct Scope {
    account: Option<Arc<MemoryManager>>,
    refused: Option<(usize, usize, MemoryLimitScope)>,
}

impl Scope {
    fn enter(account: Option<Arc<MemoryManager>>) -> Self {
        Self {
            account: ACCOUNT.replace(account),
            refused: REFUSED.take(),
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        ACCOUNT.set(self.account.take());
        REFUSED.set(self.refused);
    }
}

/// The manager that pays for segments on this thread, to hand to a helper thread.
pub(crate) fn account() -> Option<Arc<MemoryManager>> {
    ACCOUNT.with_borrow(Clone::clone)
}

/// Charge the segments `f` maps on this thread to `account`.
///
/// For execution: only [`try_guarded`] can fail, so a refusal never turns a statement that
/// has already committed into an error.
#[doc(hidden)]
pub fn charging<R>(account: Option<Arc<MemoryManager>>, f: impl FnOnce() -> R) -> R {
    let _scope = Scope::enter(account);
    f()
}

/// Like [`charging`], for parsing and planning: a refusal inside [`guarded`] also fails `f`.
/// Planning has no side effects, so its result can be discarded.
#[doc(hidden)]
pub fn preparing<R>(manager: &Arc<MemoryManager>, f: impl FnOnce() -> Result<R>) -> Result<R> {
    let _scope = Scope::enter(Some(Arc::clone(manager)));
    let result = f()?;
    match REFUSED.get() {
        Some((requested, limit, scope)) => Err(Error::MemoryLimitExceeded {
            requested,
            limit,
            scope,
        }),
        None => Ok(result),
    }
}

#[inline]
fn fits(bytes: usize) -> bool {
    stacker::remaining_stack().is_some_and(|free| free >= bytes)
}

/// Accounting for one mapped segment.
struct Segment {
    bytes: usize,
    _charge: Option<MemoryReservation>,
}

impl Segment {
    fn charged(bytes: usize) -> Result<Self> {
        let mapped = MAPPED.get();
        let over = (mapped + bytes).saturating_sub(mapped.max(ALLOWANCE));
        let charge = match account() {
            Some(manager) if over > 0 => {
                let mut reservation = manager.reserve(LABEL, None);
                reservation.try_grow(over)?;
                Some(reservation)
            }
            _ => None,
        };
        Ok(Self::new(bytes, charge))
    }

    fn new(bytes: usize, charge: Option<MemoryReservation>) -> Self {
        MAPPED.set(MAPPED.get() + bytes);
        Self {
            bytes,
            _charge: charge,
        }
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        MAPPED.set(MAPPED.get() - self.bytes);
    }
}

#[cold]
#[inline(never)]
fn try_grow<R>(bytes: usize, f: impl FnOnce() -> Result<R>) -> Result<R> {
    // Declared before the segment, so the charge outlives the mapping.
    let _segment = Segment::charged(bytes)?;
    stacker::grow(bytes, f)
}

/// Run one level of a recursion, on a new segment when little stack remains.
/// Costs a thread-local read otherwise. Fails if the budget cannot hold the segment.
#[inline]
pub(crate) fn try_guarded<R>(f: impl FnOnce() -> Result<R>) -> Result<R> {
    if fits(RED_ZONE) {
        f()
    } else {
        try_grow(SEGMENT, f)
    }
}

/// [`try_guarded`] for walks that cannot return an error. If the budget refuses, the walk
/// still finishes on an uncharged segment, and [`preparing`] fails the statement.
#[inline]
pub(crate) fn guarded<R>(f: impl FnOnce() -> R) -> R {
    if fits(RED_ZONE) { f() } else { grow(f) }
}

#[cold]
#[inline(never)]
fn grow<R>(f: impl FnOnce() -> R) -> R {
    let _segment = match Segment::charged(SEGMENT) {
        Ok(segment) => segment,
        Err(error) => {
            if let Error::MemoryLimitExceeded {
                requested,
                limit,
                scope,
            } = error
                && REFUSED.get().is_none()
            {
                REFUSED.set(Some((requested, limit, scope)));
            }
            Segment::new(SEGMENT, None)
        }
    };
    stacker::grow(SEGMENT, f)
}

/// Run `f` with stack for syntax trees of at most `levels` levels, `recursive` of which the
/// parser reaches by recursion.
#[doc(hidden)]
pub fn with_syntax_headroom<R>(
    recursive: usize,
    levels: usize,
    f: impl FnOnce() -> Result<R>,
) -> Result<R> {
    let bytes = RED_ZONE
        + (recursive * BYTES_PER_LEVEL).min(MAX_SYNTAX_STACK)
        + levels * BYTES_PER_CHAINED_LEVEL;
    if fits(bytes) { f() } else { try_grow(bytes, f) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recurse(depth: usize) -> Result<usize> {
        try_guarded(|| {
            let frame = std::hint::black_box([0u8; 16 * 1024]);
            if depth == 0 {
                return Ok(account().map_or(0, |m| m.used_bytes()));
            }
            recurse(depth - 1).map(|used| used + usize::from(frame[0]))
        })
    }

    fn recurse_infallible(depth: usize) -> usize {
        guarded(|| {
            let frame = std::hint::black_box([0u8; 16 * 1024]);
            match depth {
                0 => 0,
                _ => 1 + recurse_infallible(depth - 1) + usize::from(frame[0]),
            }
        })
    }

    fn on_small_stack<R: Send>(f: impl FnOnce() -> R + Send) -> R {
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(1024 * 1024)
                .spawn_scoped(scope, f)
                .unwrap()
                .join()
                .unwrap()
        })
    }

    #[test]
    fn mapped_segments_are_charged_until_they_are_released() {
        let manager = Arc::new(MemoryManager::new(64 << 20, 0.8));
        on_small_stack(|| {
            let shallow = charging(Some(Arc::clone(&manager)), || recurse(2)).unwrap();
            assert_eq!(shallow, 0, "the caller's own stack is not charged");
            let deep = charging(Some(Arc::clone(&manager)), || recurse(800)).unwrap();
            assert!(
                deep >= 800 * 16 * 1024 - (1 << 20) - ALLOWANCE,
                "charged {deep}"
            );
            assert_eq!(deep % SEGMENT, 0);
            assert_eq!(MAPPED.get(), 0);
            assert!(account().is_none());
        });
        assert_eq!(manager.used_bytes(), 0);
    }

    #[test]
    fn the_first_segments_on_a_thread_are_free() {
        let manager = Arc::new(MemoryManager::new(1, 0.8));
        on_small_stack(|| {
            let within = charging(Some(Arc::clone(&manager)), || {
                try_grow(SEGMENT, || try_grow(SEGMENT, || Ok(MAPPED.get())))
            });
            assert_eq!(within.unwrap(), ALLOWANCE);
            let exact = charging(Some(Arc::clone(&manager)), || {
                try_grow(ALLOWANCE, || Ok(()))
            });
            assert!(exact.is_ok());
            let over = charging(Some(Arc::clone(&manager)), || {
                try_grow(ALLOWANCE + 2, || Ok(()))
            });
            assert!(matches!(over, Err(Error::MemoryLimitExceeded { .. })));
        });
    }

    #[test]
    fn a_refused_segment_is_an_error_and_leaves_nothing_charged() {
        let manager = Arc::new(MemoryManager::new(SEGMENT * 3 / 2, 0.8));
        on_small_stack(|| {
            let error = charging(Some(Arc::clone(&manager)), || recurse(800)).unwrap_err();
            assert!(matches!(error, Error::MemoryLimitExceeded { .. }));
            let headroom = preparing(&manager, || with_syntax_headroom(2000, 2000, || Ok(())));
            assert!(matches!(headroom, Err(Error::MemoryLimitExceeded { .. })));
        });
        assert_eq!(manager.used_bytes(), 0);
    }

    #[test]
    fn a_refusal_in_an_infallible_walk_fails_planning_but_not_execution() {
        let manager = Arc::new(MemoryManager::new(SEGMENT / 2, 0.8));
        on_small_stack(|| {
            let planned = preparing(&manager, || Ok(recurse_infallible(800)));
            assert!(matches!(planned, Err(Error::MemoryLimitExceeded { .. })));
            // The refusal belongs to the statement that hit it.
            assert_eq!(
                preparing(&manager, || Ok(recurse_infallible(1))).unwrap(),
                1
            );
            let executed = charging(Some(Arc::clone(&manager)), || recurse_infallible(800));
            assert_eq!(executed, 800);
        });
        assert_eq!(manager.used_bytes(), 0);
    }

    #[test]
    fn pool_helpers_charge_the_manager_of_the_query_they_serve() {
        let manager = Arc::new(MemoryManager::new(64 << 20, 0.8));
        let pool = crate::exec::pipeline::ExecThreadPool::new(2);
        let (inline, helpers) = charging(Some(Arc::clone(&manager)), || {
            pool.scope(std::iter::once(account), account)
        });
        for served in std::iter::once(inline).chain(helpers) {
            assert!(Arc::ptr_eq(&served.unwrap().unwrap(), &manager));
        }
        let (_, helpers) = pool.scope(std::iter::once(account), account);
        assert!(helpers.into_iter().all(|idle| idle.unwrap().is_none()));
    }
}
