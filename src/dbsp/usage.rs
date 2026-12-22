//! When users last used a materialized view, for the TTL option.
//!
//! Only operations a user asked for count. The engine maintains, checkpoints and copies views
//! through [`MaterializedView::snapshot_uncounted`](super::view::MaterializedView), so a write
//! to a source table never keeps a view alive.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::error::Result;

/// Set in [`ViewUsage::active`] while expiry decides about a view, and for good once it dropped
/// the view.
const CLOSING: u64 = 1 << 63;

/// Milliseconds since this clock was made. Monotonic, so that correcting the wall clock never
/// deletes a view.
#[derive(Debug)]
pub(crate) struct UsageClock {
    start: Instant,
    #[cfg(test)]
    skipped_ms: AtomicU64,
}

impl Default for UsageClock {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            #[cfg(test)]
            skipped_ms: AtomicU64::new(0),
        }
    }
}

impl UsageClock {
    fn now_ms(&self) -> u64 {
        let ms = u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX);
        #[cfg(test)]
        let ms = ms.saturating_add(self.skipped_ms.load(Ordering::Acquire));
        ms
    }

    #[cfg(test)]
    pub(crate) fn skip(&self, by: Duration) {
        self.skipped_ms
            .fetch_add(by.as_millis() as u64, Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub(crate) struct ViewUsage {
    /// Uses in progress, with [`CLOSING`] in the top bit.
    active: AtomicU64,
    /// End of the last use, by `clock`.
    last_end_ms: AtomicU64,
    /// Zero means that the view never expires.
    ttl_secs: AtomicU32,
    clock: Arc<UsageClock>,
}

impl ViewUsage {
    pub(crate) fn new(clock: Arc<UsageClock>, ttl_secs: Option<u32>) -> Arc<Self> {
        Arc::new(Self {
            active: AtomicU64::new(0),
            last_end_ms: AtomicU64::new(clock.now_ms()),
            ttl_secs: AtomicU32::new(ttl_secs.unwrap_or(0)),
            clock,
        })
    }

    /// Start a use. `None` while expiry decides about the view or after it dropped the view.
    pub(crate) fn begin(self: &Arc<Self>) -> Option<ViewUse> {
        self.active
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n & CLOSING == 0).then_some(n + 1)
            })
            .ok()?;
        Some(ViewUse {
            usage: Arc::clone(self),
            counts: true,
        })
    }

    /// Restart the idle time.
    pub(crate) fn touch(&self) {
        self.last_end_ms
            .fetch_max(self.clock.now_ms(), Ordering::AcqRel);
    }

    pub(crate) fn idle(&self) -> Duration {
        // The count is read first. A use stores its end before it leaves the count.
        if self.active.load(Ordering::Acquire) & !CLOSING != 0 {
            return Duration::ZERO;
        }
        self.idle_since_last_end()
    }

    fn idle_since_last_end(&self) -> Duration {
        let end = self.last_end_ms.load(Ordering::Acquire);
        Duration::from_millis(self.clock.now_ms().saturating_sub(end))
    }

    pub(crate) fn ttl_secs(&self) -> Option<u32> {
        Some(self.ttl_secs.load(Ordering::Acquire)).filter(|&s| s != 0)
    }

    pub(crate) fn set_ttl_secs(&self, ttl_secs: Option<u32>) {
        self.ttl_secs
            .store(ttl_secs.unwrap_or(0), Ordering::Release);
    }

    pub(crate) fn is_expired(&self) -> bool {
        self.ttl_secs()
            .is_some_and(|ttl| self.idle() >= Duration::from_secs(ttl.into()))
    }

    /// Keep new uses out if the view is unused and past its TTL. The caller holds the registry
    /// write lock until it has dropped the view or called [`Self::reopen`], because users who
    /// find the view closing wait for that lock.
    pub(crate) fn close_if_expired(&self) -> bool {
        if self
            .active
            .compare_exchange(0, CLOSING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        // A use can have come and gone since the caller looked.
        if self.is_expired() {
            return true;
        }
        self.reopen();
        false
    }

    pub(crate) fn reopen(&self) {
        self.active.store(0, Ordering::Release);
    }
}

/// One user operation on a view. The view does not expire while this exists. It holds only the
/// counter, so a forgotten reader does not keep the state of a dropped view in memory.
#[derive(Debug)]
pub(crate) struct ViewUse {
    usage: Arc<ViewUsage>,
    counts: bool,
}

impl ViewUse {
    /// The operation failed, so it does not restart the idle time.
    pub(crate) fn discard(mut self) {
        self.counts = false;
    }

    /// End the use together with the operation whose outcome is `result`.
    pub(crate) fn finish<T>(self, result: Result<T>) -> Result<T> {
        if result.is_err() {
            self.discard();
        }
        result
    }
}

impl Drop for ViewUse {
    fn drop(&mut self) {
        if self.counts {
            self.usage.touch();
        }
        self.usage.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The uses of one statement. Does not allocate for a statement without views.
#[derive(Debug, Default)]
pub(crate) struct ViewUses(Vec<ViewUse>);

impl ViewUses {
    pub(crate) fn push(&mut self, one: ViewUse) {
        self.0.push(one);
    }

    pub(crate) fn discard(self) {
        self.0.into_iter().for_each(ViewUse::discard);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(ttl: u32) -> (Arc<UsageClock>, Arc<ViewUsage>) {
        let clock = Arc::new(UsageClock::default());
        (Arc::clone(&clock), ViewUsage::new(clock, Some(ttl)))
    }

    #[test]
    fn a_use_holds_the_clock_and_restarts_it_when_it_ends() {
        let (clock, u) = usage(10);
        let one = u.begin().unwrap();
        clock.skip(Duration::from_secs(100));
        assert_eq!(u.idle(), Duration::ZERO);
        assert!(!u.close_if_expired());
        drop(one);
        assert!(!u.is_expired());
        clock.skip(Duration::from_secs(10));
        assert!(u.is_expired());
    }

    #[test]
    fn a_failed_use_does_not_restart_the_clock() {
        let (clock, u) = usage(10);
        clock.skip(Duration::from_secs(10));
        u.begin().unwrap().discard();
        assert!(u.is_expired());
    }

    #[test]
    fn closing_keeps_uses_out_until_it_is_undone() {
        let (clock, u) = usage(10);
        assert!(!u.close_if_expired());
        assert!(u.begin().is_some(), "a refused close leaves the view open");
        clock.skip(Duration::from_secs(10));
        assert!(u.close_if_expired());
        assert!(u.begin().is_none());
        u.reopen();
        assert!(u.begin().is_some());
    }

    #[test]
    fn a_view_without_a_ttl_never_expires() {
        let (clock, u) = usage(10);
        u.set_ttl_secs(None);
        clock.skip(Duration::from_secs(u32::MAX.into()));
        assert!(!u.is_expired());
    }
}
