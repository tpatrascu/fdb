//! Stopping work deep inside of a call that has no cancellation flag.
//!
//! Most loops get a flag passed and look at it between batches. That is often enough as long as a
//! batch is small, but a few long texts make a batch take many milliseconds, and encoding keys,
//! sorting, copying and evaluating expressions know no flag. Reading and writing pages and rows
//! does not know one either. These functions look at a flag through the thread. Without one, a look
//! costs next to nothing and finds nothing.
//!
//! There are two kinds of work with a flag:
//! - A step of a view runs [`polling`] its own flag. It has to end soon after its time is up.
//! - A statement that the host can cancel runs [`cancellable`]. What has a flag of its own, such as
//!   a view, is linked to its [`Cancellation`], see [`link`].
//!
//! Whatever must not stop halfway holds a [`shield`]: a commit once its record may be written,
//! undoing, and giving back pages after an error. **New code that changes something in several steps
//! needs one too,** because everything it calls may look at the flag, now or later.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, make_array};
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};

/// Work between two looks, in bytes. Every use takes well below a millisecond for it.
const INTERVAL: usize = 64 * 1024;

thread_local! {
    static CURRENT: RefCell<Option<Current>> = const { RefCell::new(None) };
}

/// What the work of a thread looks at.
#[derive(Clone)]
pub(crate) struct Current {
    flag: Arc<AtomicBool>,
    /// The statement that the work belongs to, if it can be cancelled.
    statement: Option<Arc<Cancellation>>,
}

/// Restores what the thread looked at before, also on a panic.
#[must_use]
#[doc(hidden)]
pub struct Restore {
    before: Option<Current>,
    /// It belongs to this thread.
    _thread: PhantomData<*const ()>,
}

impl Drop for Restore {
    fn drop(&mut self) {
        CURRENT.set(self.before.take());
    }
}

fn enter(current: Option<Current>) -> Restore {
    Restore {
        before: CURRENT.replace(current),
        _thread: PhantomData,
    }
}

/// Run `work` on this thread so that [`check`] looks at `flag`. It still belongs to the same
/// statement, which should be [linked](link) to the flag.
#[doc(hidden)]
pub fn polling<T>(flag: &Arc<AtomicBool>, work: impl FnOnce() -> T) -> T {
    let _restore = enter(Some(Current {
        flag: Arc::clone(flag),
        statement: statement(),
    }));
    work()
}

/// Run `work` on this thread so that `statement` can cancel it. Without one, `work` keeps what the
/// thread looks at.
#[doc(hidden)]
pub fn cancellable<T>(statement: Option<&Arc<Cancellation>>, work: impl FnOnce() -> T) -> T {
    let _restore = statement.map(|statement| {
        enter(Some(Current {
            flag: Arc::clone(&statement.flag),
            statement: Some(Arc::clone(statement)),
        }))
    });
    work()
}

/// Until the result is dropped, nothing on this thread stops.
#[doc(hidden)]
pub fn shield() -> Restore {
    enter(None)
}

/// What this thread looks at, to hand to a helper thread.
pub(crate) fn current() -> Option<Current> {
    CURRENT.with_borrow(Clone::clone)
}

/// Run `work` on a helper thread with the [`current`] of the thread that it helps.
pub(crate) fn helping<T>(current: Option<Current>, work: impl FnOnce() -> T) -> T {
    let _restore = enter(current);
    work()
}

/// The flag that [`check`] looks at, to pass to work that polls one. Without one, a flag that nobody
/// sets.
#[doc(hidden)]
pub fn flag() -> Arc<AtomicBool> {
    CURRENT.with_borrow(|current| match current {
        Some(current) => Arc::clone(&current.flag),
        None => Arc::default(),
    })
}

/// Whether [`check`] looks at a flag.
pub(crate) fn is_polling() -> bool {
    CURRENT.with_borrow(Option::is_some)
}

/// The statement that this thread works for, if it can be cancelled.
#[doc(hidden)]
pub fn statement() -> Option<Arc<Cancellation>> {
    CURRENT.with_borrow(|current| current.as_ref()?.statement.clone())
}

/// Call `stop` if the statement of this thread is cancelled before the result is dropped, or if it
/// already was. `None` if it cannot be cancelled.
#[doc(hidden)]
pub fn link(stop: impl Fn() + Send + 'static) -> Option<Link> {
    statement().map(|statement| statement.link(stop))
}

/// [`Error::Cancelled`] if the work of this thread was stopped.
#[inline]
#[doc(hidden)]
pub fn check() -> Result<()> {
    let stopped = CURRENT.with_borrow(|current| {
        current
            .as_ref()
            .is_some_and(|current| current.flag.load(Ordering::Relaxed))
    });
    if stopped {
        Err(Error::Cancelled)
    } else {
        Ok(())
    }
}

/// [`Error::Cancelled`] if the statement of this thread was cancelled. Other than [`check`], it does
/// not count that a view was stopped.
#[doc(hidden)]
pub fn check_statement() -> Result<()> {
    match statement() {
        Some(statement) if statement.is_cancelled() => Err(Error::Cancelled),
        _ => Ok(()),
    }
}

/// Cancels statements, and with them everything that has a flag of its own.
///
/// Lock order: `links`, then whatever a link locks.
#[derive(Default)]
#[doc(hidden)]
pub struct Cancellation {
    flag: Arc<AtomicBool>,
    links: Mutex<Links>,
}

#[derive(Default)]
struct Links {
    next_id: u64,
    stops: Vec<(u64, Box<dyn Fn() + Send>)>,
}

impl Cancellation {
    #[doc(hidden)]
    pub fn flag(&self) -> &AtomicBool {
        &self.flag
    }

    #[doc(hidden)]
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    /// Cannot be undone.
    #[doc(hidden)]
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
        for (_, stop) in &self.lock_links().stops {
            stop();
        }
    }

    /// Call `stop` when this is cancelled, or now if it already is, but not once the result was
    /// dropped. The oldest link comes first. It must not block for long, or drop a link of the same `Cancellation`.
    #[doc(hidden)]
    pub fn link(self: &Arc<Self>, stop: impl Fn() + Send + 'static) -> Link {
        let mut links = self.lock_links();
        // Under the lock: either `cancel` finds the link, or this finds the flag.
        if self.is_cancelled() {
            stop();
        }
        let id = links.next_id;
        links.next_id += 1;
        links.stops.push((id, Box::new(stop)));
        Link {
            cancellation: Arc::clone(self),
            id,
        }
    }

    fn lock_links(&self) -> MutexGuard<'_, Links> {
        self.links.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// See [`Cancellation::link`].
#[must_use]
#[doc(hidden)]
pub struct Link {
    cancellation: Arc<Cancellation>,
    id: u64,
}

impl Drop for Link {
    fn drop(&mut self) {
        let stop = {
            // Waits for a `cancel` that is calling it.
            let mut links = self.cancellation.lock_links();
            let at = links.stops.iter().position(|(id, _)| *id == self.id);
            // Keeps the order: what sets a flag was linked before what wakes up its waiters.
            at.map(|at| links.stops.remove(at))
        };
        drop(stop);
    }
}

/// Calls [`check`] once in a while.
#[derive(Default)]
pub(crate) struct Poller(usize);

impl Poller {
    /// Count one item of a loop that reads or writes `bytes`.
    #[inline]
    pub(crate) fn spend(&mut self, bytes: usize) -> Result<()> {
        self.0 = self.0.saturating_add(bytes).saturating_add(16);
        if self.0 < INTERVAL {
            return Ok(());
        }
        self.0 = 0;
        check()
    }
}

/// Sort `items` by `cmp`, a total order without equal items. `bytes` is the size of what they stand
/// for. The sort of the standard library cannot be stopped, so inside of [`polling`] it only gets
/// inputs that are quick to sort.
pub(crate) fn sort(
    items: &mut Vec<u32>,
    bytes: usize,
    mut cmp: impl FnMut(&u32, &u32) -> std::cmp::Ordering,
) -> Result<()> {
    const QUICK_ITEMS: usize = 4096;
    let average = bytes / items.len().max(1);
    if !is_polling() || (items.len() <= QUICK_ITEMS && bytes <= INTERVAL * 4) {
        items.sort_unstable_by(cmp);
        return Ok(());
    }
    let mut poller = Poller::default();
    let mut width = (INTERVAL / (average + 1)).clamp(1, QUICK_ITEMS);
    for run in items.chunks_mut(width) {
        run.sort_unstable_by(&mut cmp);
        check()?;
    }
    let mut merged: Vec<u32> = Vec::with_capacity(items.len());
    while width < items.len() {
        merged.clear();
        for pair in items.chunks(width.saturating_mul(2)) {
            let (mut a, mut b) = pair.split_at(width.min(pair.len()));
            while let ([x, rest_a @ ..], [y, rest_b @ ..]) = (a, b) {
                poller.spend(average)?;
                if cmp(x, y).is_le() {
                    merged.push(*x);
                    a = rest_a;
                } else {
                    merged.push(*y);
                    b = rest_b;
                }
            }
            merged.extend_from_slice(a);
            merged.extend_from_slice(b);
        }
        std::mem::swap(items, &mut merged);
        width = width.saturating_mul(2);
    }
    Ok(())
}

/// [`arrow_select::concat::concat_batches`] for a schema with columns.
pub(crate) fn concat_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    /// Rows that are quick to copy.
    const QUICK_ROWS: usize = 64 * 1024;
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if !is_polling() || rows <= QUICK_ROWS {
        check()?;
        return Ok(arrow_select::concat::concat_batches(schema, batches)?);
    }
    let concat = |column: usize| -> Result<ArrayRef> {
        let parts: Vec<_> = batches
            .iter()
            .map(|batch| batch.column(column).to_data())
            .collect();
        let mut out = MutableArrayData::with_capacities(
            parts.iter().collect(),
            false,
            Capacities::Array(rows),
        );
        for (i, part) in parts.iter().enumerate() {
            for start in (0..part.len()).step_by(QUICK_ROWS) {
                check()?;
                out.try_extend(i, start, part.len().min(start + QUICK_ROWS))?;
            }
        }
        Ok(make_array(out.freeze()))
    };
    let columns = (0..schema.fields().len())
        .map(concat)
        .collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// [`arrow_select::take::take_record_batch`] for a batch with columns.
pub(crate) fn take_batch(batch: &RecordBatch, rows: &UInt32Array) -> Result<RecordBatch> {
    let take = |column: &ArrayRef| -> Result<ArrayRef> {
        check()?;
        Ok(arrow_select::take::take(column.as_ref(), rows, None)?)
    };
    let columns = batch.columns().iter().map(take).collect::<Result<_>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stopped_thread_notices_and_the_flag_goes_with_the_work() {
        let flag = Arc::new(AtomicBool::new(true));
        assert!(check().is_ok());
        polling(&flag, || {
            assert!(matches!(check(), Err(Error::Cancelled)));
            // An inner step has its own flag.
            polling(&Arc::default(), || assert!(check().is_ok()));
            assert!(check().is_err());
            assert!(Poller::default().spend(INTERVAL).is_err());
            assert!(Poller::default().spend(1).is_ok());
        });
        assert!(check().is_ok());
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            polling(&flag, || std::panic::resume_unwind(Box::new(())))
        }));
        assert!(unwound.is_err() && !is_polling());
    }

    #[test]
    fn a_shield_and_a_helper_thread_see_what_they_should() {
        let statement: Arc<Cancellation> = Arc::default();
        cancellable(Some(&statement), || {
            assert!(check().is_ok());
            statement.cancel();
            assert!(check().is_err() && check_statement().is_err());
            {
                let _shield = shield();
                assert!(check().is_ok() && check_statement().is_ok() && link(|| ()).is_none());
            }
            assert!(check().is_err());
            // Another flag does not hide which statement it is.
            polling(&Arc::default(), || {
                assert!(check().is_ok() && check_statement().is_err());
            });
            // Nothing to replace it with.
            cancellable(None, || assert!(check().is_err()));

            let current = current();
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    assert!(check().is_ok());
                    helping(current, || assert!(check().is_err()));
                    assert!(!is_polling());
                });
            });
        });
        assert!(!is_polling());
        // A step that ran out of time is not a cancelled statement.
        let stopped = Arc::new(AtomicBool::new(true));
        cancellable(Some(&Arc::default()), || {
            polling(&stopped, || {
                assert!(check().is_err() && check_statement().is_ok());
            });
        });
    }

    #[test]
    fn a_link_is_called_unless_it_was_dropped() {
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let add = |n: usize| {
            let count = Arc::clone(&count);
            move || {
                count.fetch_add(n, Ordering::Relaxed);
            }
        };
        let statement: Arc<Cancellation> = Arc::default();
        let kept = statement.link(add(1));
        drop(statement.link(add(10)));
        assert_eq!(count.load(Ordering::Relaxed), 0);
        statement.cancel();
        assert_eq!(count.load(Ordering::Relaxed), 1);
        // Too late for `cancel` to find it.
        let late = statement.link(add(100));
        assert_eq!(count.load(Ordering::Relaxed), 101);
        drop((kept, late));
        assert!(statement.lock_links().stops.is_empty());
    }

    #[test]
    fn a_sort_that_can_be_stopped_gives_the_same_order() {
        let flag: Arc<AtomicBool> = Arc::default();
        for n in [0u32, 1, 2, 4095, 4096, 4097, 30_000] {
            for bytes in [0, 1 << 20, 1 << 30] {
                let key = |i: u32| (i.wrapping_mul(2_654_435_761) >> 20, i);
                let by_key = |a: &u32, b: &u32| key(*a).cmp(&key(*b));
                let mut expected: Vec<u32> = (0..n).collect();
                expected.sort_by_key(|&i| key(i));
                let mut items: Vec<u32> = (0..n).collect();
                polling(&flag, || sort(&mut items, bytes, by_key)).unwrap();
                assert!(items == expected, "{n} items, {bytes} bytes");
            }
        }
        flag.store(true, Ordering::Relaxed);
        let mut items: Vec<u32> = (0..30_000).collect();
        let stopped = polling(&flag, || sort(&mut items, 0, |a, b| b.cmp(a)));
        assert!(matches!(stopped, Err(Error::Cancelled)));
    }
}
