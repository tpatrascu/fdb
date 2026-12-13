//! Lock-free execution memory manager (`MemoryManager`), per-query telemetry tracker
//! (`QueryMemoryAccount`), RAII reservations (`MemoryReservation`), and Arrow batch sizing.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Array, RecordBatch};

use crate::error::{Error, Result};
use crate::exec::ExecutionConfig;
use crate::exec::batch::ExecBatch;

/// Outcome of growing a [`MemoryReservation`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    /// Global tracked usage is at or below `spill_trigger_bytes`.
    Ok,
    /// Global tracked usage exceeded `spill_trigger_bytes` (still `<= limit_bytes`).
    ShouldSpill,
}

/// Per-query memory usage and peak watermark tracker embedded inside `AtomicExecutionStats`.
///
/// Shared across all [`MemoryReservation`]s belonging to one query (including upstream breaker
/// pipelines and lazy `SqlBatchStream` stages) so `ExecutionStats::peak_memory_bytes` reflects
/// this query's exact peak tracked memory rather than another concurrent query's global peak.
#[derive(Debug, Default)]
pub struct QueryMemoryAccount {
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}

impl QueryMemoryAccount {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    fn add(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        let prev = self.used_bytes.fetch_add(delta, Ordering::AcqRel);
        let new_used = prev.saturating_add(delta);
        self.peak_bytes.fetch_max(new_used, Ordering::Relaxed);
    }

    #[inline]
    fn sub(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(delta);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Lock-free database-wide execution memory budget tracker.
///
/// Enforces a hard `limit_bytes` cap across all concurrent OLAP operators (and Phase 5 DBSP
/// `ColumnarSpine` in-memory levels) and signals spill pressure once usage crosses
/// `spill_trigger_bytes`.
#[derive(Debug)]
pub struct MemoryManager {
    limit_bytes: usize,
    spill_trigger_bytes: usize,
    used_bytes: AtomicUsize,
    peak_bytes: AtomicUsize,
}

impl MemoryManager {
    /// Construct a `MemoryManager` with hard cap `limit_bytes` and spill threshold ratio in `(0, 1]`.
    pub fn new(limit_bytes: usize, spill_trigger_ratio: f64) -> Self {
        let limit_bytes = limit_bytes.max(1);
        let ratio = if spill_trigger_ratio.is_finite() {
            spill_trigger_ratio.clamp(0.0, 1.0)
        } else {
            0.75
        };
        let spill_trigger_bytes = ((limit_bytes as f64) * ratio)
            .floor()
            .clamp(1.0, limit_bytes as f64) as usize;
        Self {
            limit_bytes,
            spill_trigger_bytes,
            used_bytes: AtomicUsize::new(0),
            peak_bytes: AtomicUsize::new(0),
        }
    }

    /// Construct a `MemoryManager` from an [`ExecutionConfig`].
    pub fn from_config(cfg: &ExecutionConfig) -> Self {
        Self::new(cfg.memory_limit_bytes, cfg.spill_trigger_ratio)
    }

    #[inline]
    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    #[inline]
    pub fn spill_trigger_bytes(&self) -> usize {
        self.spill_trigger_bytes
    }

    #[inline]
    pub fn used_bytes(&self) -> usize {
        self.used_bytes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn peak_bytes(&self) -> usize {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn available_bytes(&self) -> usize {
        self.limit_bytes.saturating_sub(self.used_bytes())
    }

    #[inline]
    pub fn should_spill(&self) -> bool {
        self.used_bytes() > self.spill_trigger_bytes
    }

    /// Create an empty RAII [`MemoryReservation`] attached to this manager and optional query account.
    pub fn reserve(
        self: &Arc<Self>,
        label: &'static str,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> MemoryReservation {
        MemoryReservation {
            mgr: Arc::clone(self),
            query_account,
            reserved: 0,
            label,
        }
    }

    fn try_alloc(&self, delta: usize) -> Result<MemoryPressure> {
        if delta == 0 {
            return Ok(if self.should_spill() {
                MemoryPressure::ShouldSpill
            } else {
                MemoryPressure::Ok
            });
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = match cur.checked_add(delta) {
                Some(n) if n <= self.limit_bytes => n,
                _ => {
                    return Err(Error::MemoryLimitExceeded {
                        requested: cur.saturating_add(delta),
                        limit: self.limit_bytes,
                    });
                }
            };
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.peak_bytes.fetch_max(next, Ordering::Relaxed);
                    return Ok(if next > self.spill_trigger_bytes {
                        MemoryPressure::ShouldSpill
                    } else {
                        MemoryPressure::Ok
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }

    fn free(&self, delta: usize) {
        if delta == 0 {
            return;
        }
        let mut cur = self.used_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(delta);
            match self.used_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// RAII guard holding tracked bytes against a [`MemoryManager`] (and optional [`QueryMemoryAccount`]).
///
/// Automatically releases all reserved bytes on drop, including on early `LIMIT` stop,
/// query cancellation, runtime errors, or panic unwinds.
#[derive(Debug)]
pub struct MemoryReservation {
    mgr: Arc<MemoryManager>,
    query_account: Option<Arc<QueryMemoryAccount>>,
    reserved: usize,
    label: &'static str,
}

impl MemoryReservation {
    /// Create an empty reservation for an independently owned allocation in this query.
    pub(crate) fn sibling(&self, label: &'static str) -> Self {
        self.mgr.reserve(label, self.query_account.clone())
    }

    #[inline]
    pub fn label(&self) -> &'static str {
        self.label
    }

    #[inline]
    pub fn reserved(&self) -> usize {
        self.reserved
    }

    #[inline]
    pub fn manager(&self) -> &Arc<MemoryManager> {
        &self.mgr
    }

    #[inline]
    pub fn should_spill(&self) -> bool {
        self.mgr.should_spill()
    }

    #[inline]
    pub fn limit_bytes(&self) -> usize {
        self.mgr.limit_bytes()
    }

    #[inline]
    pub fn spill_trigger_bytes(&self) -> usize {
        self.mgr.spill_trigger_bytes()
    }

    #[inline]
    pub fn available_bytes(&self) -> usize {
        self.mgr.available_bytes()
    }

    /// Attempt to reserve `delta` additional bytes.
    ///
    /// Returns [`Error::MemoryLimitExceeded`] without modifying the reservation if adding `delta`
    /// would exceed `mgr.limit_bytes()`.
    pub fn try_grow(&mut self, delta: usize) -> Result<MemoryPressure> {
        let pressure = self.mgr.try_alloc(delta)?;
        self.reserved = self.reserved.saturating_add(delta);
        if let Some(acct) = &self.query_account {
            acct.add(delta);
        }
        Ok(pressure)
    }

    /// Release `delta` bytes (clamped to `self.reserved`).
    pub fn shrink(&mut self, delta: usize) {
        let actual = delta.min(self.reserved);
        if actual == 0 {
            return;
        }
        self.reserved -= actual;
        // Retire the query charge before another reservation can reuse this capacity.
        if let Some(acct) = &self.query_account {
            acct.sub(actual);
        }
        self.mgr.free(actual);
    }

    /// Adjust this reservation to exactly `new_bytes` (growing or shrinking as needed).
    pub fn resize(&mut self, new_bytes: usize) -> Result<MemoryPressure> {
        if new_bytes > self.reserved {
            self.try_grow(new_bytes - self.reserved)
        } else {
            self.shrink(self.reserved - new_bytes);
            Ok(if self.mgr.should_spill() {
                MemoryPressure::ShouldSpill
            } else {
                MemoryPressure::Ok
            })
        }
    }

    /// Move already-admitted bytes to an independent allocation in the same query.
    pub(crate) fn split_off(&mut self, bytes: usize) -> Self {
        assert!(bytes <= self.reserved);
        let mut part = self.sibling(self.label);
        self.reserved -= bytes;
        part.reserved = bytes;
        part
    }

    /// Release all bytes currently held by this reservation.
    #[inline]
    pub fn release_all(&mut self) {
        let all = self.reserved;
        self.shrink(all);
    }

    /// Transfer all reserved bytes out of `other` into `self` with zero global churn.
    ///
    /// # Panics
    ///
    /// Panics if `other` has reserved bytes against a different manager.
    pub fn absorb(&mut self, other: &mut MemoryReservation) {
        if other.reserved == 0 {
            return;
        }
        assert!(
            Arc::ptr_eq(&self.mgr, &other.mgr),
            "cannot absorb a reservation from a different memory manager"
        );
        let transferred = other.reserved;
        other.reserved = 0;
        self.reserved = self.reserved.saturating_add(transferred);
        match (&self.query_account, &other.query_account) {
            (Some(a), Some(b)) if Arc::ptr_eq(a, b) => {}
            (dst, src) => {
                if let Some(s) = src {
                    s.sub(transferred);
                }
                if let Some(d) = dst {
                    d.add(transferred);
                }
            }
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Estimate heap memory occupied by a [`RecordBatch`], including variadic byte-view buffers.
///
/// Returns at least a small fixed floor per non-empty zero-column batch so zero-column rows are
/// still accounted for under tight memory caps.
pub fn record_batch_memory_bytes(batch: &RecordBatch) -> usize {
    let mut total = 0usize;
    for col in batch.columns() {
        total = total.saturating_add(col.get_array_memory_size());
    }
    if total == 0 && batch.num_rows() > 0 {
        total = batch.num_rows().saturating_mul(8).max(64);
    }
    total
}

/// Estimate heap memory occupied by an [`ExecBatch`] (payload columns plus optional weights).
pub fn exec_batch_memory_bytes(batch: &ExecBatch) -> usize {
    let mut total = record_batch_memory_bytes(&batch.batch);
    if let Some(w) = &batch.weights {
        total = total.saturating_add(w.get_array_memory_size());
    }
    total
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
    use arrow_array::{Int64Array, RecordBatch, RecordBatchOptions};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;

    #[test]
    fn spill_pressure_starts_above_the_configured_trigger() {
        let mgr = Arc::new(MemoryManager::new(1_000_000, 0.001));
        assert_eq!(mgr.spill_trigger_bytes(), 1000);
        let mut res = mgr.reserve("trigger boundary", None);

        assert_eq!(res.try_grow(999).unwrap(), MemoryPressure::Ok);
        assert_eq!(res.try_grow(1).unwrap(), MemoryPressure::Ok);
        assert_eq!(res.try_grow(0).unwrap(), MemoryPressure::Ok);
        assert!(!mgr.should_spill());
        assert_eq!(res.try_grow(1).unwrap(), MemoryPressure::ShouldSpill);
        assert!(mgr.should_spill());
        assert_eq!(res.resize(1000).unwrap(), MemoryPressure::Ok);
    }

    #[test]
    fn memory_manager_enforces_limit_trigger_and_drop_cleanup() {
        let mgr = Arc::new(MemoryManager::new(1000, 0.75));
        assert_eq!(mgr.limit_bytes(), 1000);
        assert_eq!(mgr.spill_trigger_bytes(), 750);
        assert_eq!(mgr.used_bytes(), 0);

        let acct = Arc::new(QueryMemoryAccount::new());
        {
            let mut r1 = mgr.reserve("r1", Some(Arc::clone(&acct)));
            assert_eq!(r1.try_grow(500).unwrap(), MemoryPressure::Ok);
            assert_eq!(mgr.used_bytes(), 500);
            assert_eq!(acct.used_bytes(), 500);

            assert_eq!(r1.try_grow(300).unwrap(), MemoryPressure::ShouldSpill);
            assert_eq!(mgr.used_bytes(), 800);
            assert_eq!(mgr.peak_bytes(), 800);
            assert_eq!(acct.peak_bytes(), 800);

            let err = r1.try_grow(201).unwrap_err();
            assert!(matches!(
                err,
                Error::MemoryLimitExceeded {
                    requested: 1001,
                    limit: 1000
                }
            ));
            // Failed try_grow must not corrupt tracked usage.
            assert_eq!(r1.reserved(), 800);
            assert_eq!(mgr.used_bytes(), 800);

            r1.shrink(300);
            assert_eq!(mgr.used_bytes(), 500);
            assert_eq!(acct.used_bytes(), 500);
        }
        // Drop releases all remaining bytes cleanly.
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(acct.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 800);
        assert_eq!(acct.peak_bytes(), 800);
    }

    #[test]
    fn concurrent_queries_have_isolated_query_peaks_under_shared_limit() {
        let mgr = Arc::new(MemoryManager::new(1000, 0.8));
        let queries = [
            Arc::new(QueryMemoryAccount::new()),
            Arc::new(QueryMemoryAccount::new()),
        ];
        let attempt = Barrier::new(2);
        let shrink = Barrier::new(2);
        let outcomes = thread::scope(|scope| {
            let workers = queries.each_ref().map(|query| {
                let mut reservation = mgr.reserve("query", Some(Arc::clone(query)));
                let attempt = &attempt;
                let shrink = &shrink;
                scope.spawn(move || {
                    let initial = reservation.try_grow(400);
                    attempt.wait();
                    let extra = reservation.try_grow(200);
                    let admitted = reservation.reserved();
                    shrink.wait();
                    reservation.shrink(100);
                    (initial, extra, admitted, reservation.reserved())
                })
            });
            workers.map(|worker| worker.join().unwrap())
        });

        let mut peaks = Vec::new();
        for (query, (initial, extra, admitted, remaining)) in queries.iter().zip(outcomes) {
            assert_eq!(initial.unwrap(), MemoryPressure::Ok);
            match extra {
                Ok(MemoryPressure::ShouldSpill) => assert_eq!(admitted, 600),
                Err(Error::MemoryLimitExceeded {
                    requested: 1200,
                    limit: 1000,
                }) => {
                    assert_eq!(admitted, 400);
                }
                other => panic!("unexpected outcome under contention: {other:?}"),
            }
            assert_eq!(remaining, admitted - 100);
            assert_eq!(query.used_bytes(), 0);
            assert_eq!(query.peak_bytes(), admitted);
            peaks.push(admitted);
        }
        peaks.sort_unstable();
        assert_eq!(peaks, [400, 600]);
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 1000);
    }

    #[test]
    fn concurrent_same_query_handoffs_keep_peak_within_budget() {
        let mgr = Arc::new(MemoryManager::new(1, 1.0));
        let acct = Arc::new(QueryMemoryAccount::new());
        let handoff = Barrier::new(2);
        let mut releasing = mgr.reserve("releasing", Some(Arc::clone(&acct)));
        let mut acquiring = mgr.reserve("acquiring", Some(Arc::clone(&acct)));

        thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..1024 {
                    releasing.try_grow(1).unwrap();
                    handoff.wait();
                    releasing.release_all();
                    handoff.wait();
                }
            });
            for _ in 0..1024 {
                handoff.wait();
                while acquiring.try_grow(1).is_err() {
                    std::hint::spin_loop();
                }
                acquiring.release_all();
                handoff.wait();
            }
        });

        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(acct.used_bytes(), 0);
        assert_eq!(mgr.peak_bytes(), 1);
        assert_eq!(acct.peak_bytes(), 1);
    }

    #[test]
    fn split_reservation_preserves_global_and_query_charges() {
        let memory = Arc::new(MemoryManager::new(100, 1.0));
        let query = Arc::new(QueryMemoryAccount::new());
        let mut original = memory.reserve("test_split", Some(Arc::clone(&query)));
        original.try_grow(100).unwrap();
        let part = original.split_off(60);
        assert_eq!(original.reserved(), 40);
        assert_eq!(part.reserved(), 60);
        assert_eq!(memory.used_bytes(), 100);
        assert_eq!(query.used_bytes(), 100);
        drop(original);
        assert_eq!(memory.used_bytes(), 60);
        assert_eq!(query.used_bytes(), 60);
        drop(part);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(query.used_bytes(), 0);
    }

    #[test]
    fn absorb_rejects_cross_manager_transfer_without_changing_charges() {
        let dst_mgr = Arc::new(MemoryManager::new(100, 1.0));
        let src_mgr = Arc::new(MemoryManager::new(100, 1.0));
        let dst_acct = Arc::new(QueryMemoryAccount::new());
        let src_acct = Arc::new(QueryMemoryAccount::new());
        let mut dst = dst_mgr.reserve("dst", Some(Arc::clone(&dst_acct)));
        let mut src = src_mgr.reserve("src", Some(Arc::clone(&src_acct)));
        dst.try_grow(11).unwrap();
        src.try_grow(13).unwrap();

        assert!(catch_unwind(AssertUnwindSafe(|| dst.absorb(&mut src))).is_err());
        assert_eq!(dst.reserved(), 11);
        assert_eq!(src.reserved(), 13);
        assert_eq!(dst_mgr.used_bytes(), 11);
        assert_eq!(src_mgr.used_bytes(), 13);
        assert_eq!(dst_acct.used_bytes(), 11);
        assert_eq!(src_acct.used_bytes(), 13);
        drop((dst, src));
        assert_eq!(dst_mgr.used_bytes(), 0);
        assert_eq!(src_mgr.used_bytes(), 0);
        assert_eq!(dst_acct.used_bytes(), 0);
        assert_eq!(src_acct.used_bytes(), 0);
    }

    #[test]
    fn exec_batch_memory_bytes_counts_long_string_views_and_weights() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("s", ArrowDataType::Utf8View, true),
        ]));
        let ids = Arc::new(Int64Array::from((0..100).collect::<Vec<i64>>()));
        let mut sb = StringViewBuilder::new();
        let long_str = "x".repeat(512);
        for _ in 0..100 {
            sb.append_value(&long_str);
        }
        let rb = RecordBatch::try_new(schema, vec![ids, Arc::new(sb.finish())]).unwrap();
        let unweighted = ExecBatch::new(rb.clone());
        let mem_u = exec_batch_memory_bytes(&unweighted);
        assert!(
            mem_u >= 51_200,
            "expected StringView out-of-line data buffers to be counted, got {mem_u}"
        );
        let weighted = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 100])).unwrap();
        let mem_w = exec_batch_memory_bytes(&weighted);
        assert!(mem_w >= mem_u + 800);
    }

    #[test]
    fn exec_batch_memory_bytes_counts_binary_views_and_zero_column_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "b",
            ArrowDataType::BinaryView,
            true,
        )]));
        let mut builder = BinaryViewBuilder::new();
        for _ in 0..10 {
            builder.append_value([0xff; 512]);
        }
        builder.append_null();
        let values = builder.finish();
        assert!(values.get_array_memory_size() >= 512 * 10);
        let rb = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();
        assert_eq!(
            record_batch_memory_bytes(&rb),
            rb.column(0).get_array_memory_size()
        );

        let schema = Arc::new(Schema::empty());
        for (rows, expected) in [(0, 0), (1, 64), (100, 800)] {
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            let rb =
                RecordBatch::try_new_with_options(Arc::clone(&schema), vec![], &options).unwrap();
            assert_eq!(record_batch_memory_bytes(&rb), expected);
            let weights = Int64Array::from(vec![1; rows]);
            let weight_bytes = weights.get_array_memory_size();
            let batch = ExecBatch::with_weights(rb, weights).unwrap();
            assert_eq!(exec_batch_memory_bytes(&batch), expected + weight_bytes);
        }
    }
}
