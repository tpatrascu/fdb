//! Stopping work deep inside of a call that has no cancellation flag.
//!
//! Most loops get a flag passed and look at it between batches. That is often enough as long as a
//! batch is small, but a few long texts make a batch take many milliseconds, and encoding keys,
//! sorting, copying and evaluating expressions know no flag. A step of a view has to end soon after
//! its time is up, so it runs [`polling`] its flag, and these functions look at it through the
//! thread. Outside of [`polling`] a look costs next to nothing and finds nothing.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, make_array};
use arrow_data::transform::{Capacities, MutableArrayData};
use arrow_schema::SchemaRef;

use crate::error::{Error, Result};

/// Work between two looks, in bytes. Every use takes well below a millisecond for it.
const INTERVAL: usize = 64 * 1024;

thread_local! {
    static FLAG: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Run `work` on this thread so that [`check`] looks at `flag`.
pub(crate) fn polling<T>(flag: &Arc<AtomicBool>, work: impl FnOnce() -> T) -> T {
    struct Restore(Option<Arc<AtomicBool>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            FLAG.set(self.0.take());
        }
    }
    let _restore = Restore(FLAG.replace(Some(Arc::clone(flag))));
    work()
}

/// Whether this thread is inside of [`polling`].
pub(crate) fn is_polling() -> bool {
    FLAG.with_borrow(Option::is_some)
}

/// [`Error::Cancelled`] if the work of this thread was stopped.
#[inline]
pub(crate) fn check() -> Result<()> {
    let stopped = FLAG.with_borrow(|flag| {
        flag.as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
    });
    if stopped {
        Err(Error::Cancelled)
    } else {
        Ok(())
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
