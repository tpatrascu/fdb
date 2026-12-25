//! `fdb`: OLTP/HTAP storage engine with Arrow-native mutable PAX pages inside a
//! `RowId`-clustered B+ tree, CoW Apache Arrow buffer pool, append-only in-page MVCC,
//! secondary B+ tree indexes, group-commit WAL + checkpoint recovery, a logical Z-set CDC
//! log feeding DBSP incremental materialized views, and a synchronous SQL engine with a
//! cost-based optimizer and a bounded-memory vectorized executor.
//!
//! Base-table storage is purely relational: PAX leaves carry no Z-set weight column. Each
//! commit consolidates its mutations into logical Z-set deltas that are logged with
//! `TxnCommit` and appended to `<db_dir>/cdc/`, where DBSP views and external consumers
//! read them through [`CdcReader`] and durable slots.

pub mod btree;
pub mod cdc;
pub mod checksum;
pub mod db;
pub mod dbsp;
pub mod error;
pub mod exec;
pub mod index;
pub mod ingest;
pub mod mvcc;
pub mod page;
mod private_fs;
pub mod rights;
pub mod sql;
mod stack;
pub mod storage;
pub mod types;
pub mod wal;

/// Test-only allocation probe: a counting wrapper around the system allocator that counts
/// allocations made by the *current thread* while a [`test_alloc::Probe`] is alive. Used to
/// prove Stage-3 view publication performs no allocation (R06 / F-005).
#[cfg(test)]
pub(crate) mod test_alloc {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;
    use std::sync::atomic::{AtomicU64, Ordering};

    pub(crate) struct CountingAlloc;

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
    pub(crate) struct AllocMetrics {
        pub(crate) alloc_count: u64,
        pub(crate) alloc_bytes: u64,
        pub(crate) dealloc_bytes: u64,
        pub(crate) peak_net_bytes: u64,
    }

    /// RAII guard measuring this thread's heap allocations and peak live delta bytes independently
    /// of `MemoryManager` counters.
    pub(crate) struct AllocScope {
        start_count: u64,
        start_alloc_bytes: u64,
        start_dealloc_bytes: u64,
        start_net: i64,
        prev_peak: i64,
    }

    impl AllocScope {
        pub(crate) fn start() -> Self {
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

        pub(crate) fn snapshot(&self) -> AllocMetrics {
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
    pub(crate) struct Probe<'a> {
        start: u64,
        sink: &'a AtomicU64,
    }

    impl<'a> Probe<'a> {
        pub(crate) fn start(sink: &'a AtomicU64) -> Self {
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
}

#[cfg(test)]
#[global_allocator]
static TEST_ALLOC: test_alloc::CountingAlloc = test_alloc::CountingAlloc;

pub use btree::{TableMorselPlan, VacuumStats};
pub use cdc::{
    CdcBatch, CdcBootstrap, CdcCaptureMode, CdcConfig, CdcDdlEvent, CdcDegradation,
    CdcEffectiveRetention, CdcEntry, CdcLog, CdcReadEvent, CdcReader, CdcRecordingScope,
    CdcRetentionOverride, CdcSlot, CdcSlotReader, CdcSlotReaderStats, CdcSnapshot, CdcStats,
    CdcSubscription, CdcTableSubscription, DEFAULT_CDC_MAX_RETENTION_BYTES,
    DEFAULT_CDC_MAX_TXN_DELTA_BYTES, DEFAULT_CDC_MAX_TXN_DELTA_ROWS,
    DEFAULT_CDC_SEGMENT_SIZE_BYTES, DEFAULT_CDC_WAL_CHUNK_BYTES, DEFAULT_CDC_WAL_CHUNK_ROWS,
    MAX_FRAME_PAYLOAD_LEN, MIN_CDC_WAL_CHUNK_BYTES, ViewCdcStats,
};
pub use db::CdcViewSnapshot;
pub use db::{
    Database, DatabaseStats, DbConfig, InMemoryViewStats, OwnedTransaction, Transaction,
    VacuumStep, ViewCheckpointStats, ViewEventTime, ViewRecoveryStats, ViewSeedStats, ViewTtl,
    ViewTtlStats,
};
pub use dbsp::AbelianGroup;
pub use dbsp::circuit::{DbspCircuit, ViewSpineStats};
pub use dbsp::operator::{
    AggSpec, AggValue, Delay, Differentiate, IncrementalDistinct, IncrementalFilter,
    IncrementalGroupBy, IncrementalJoin, IncrementalMap, Integrate,
};
pub use dbsp::view::{MaterializedView, ViewMemoryStats};
pub use dbsp::zset::{ArrowZSetBatch, IndexedZSet, ZSet};
pub use error::{Error, EvictionReason, RecursionLimitKind, Result};
pub use exec::spill::ViewPoolStats;
pub use exec::telemetry::{
    AnalyzeTelemetry, ExecutionProgress, RecursionProgress, RecursionTermination,
    RecursiveTelemetry, StageKey, StageTelemetry,
};
pub use exec::{
    ArrowPaxBatch, AtomicExecutionStats, BoxedOp, BoxedSink, BoxedSource, ColumnPredicate,
    ColumnarSpine, ColumnarValue, DEFAULT_CURSOR_CHUNK_LEAVES, DEFAULT_IN_MEMORY_VIEW_BUDGET_BYTES,
    DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES, DEFAULT_MEMORY_LIMIT_BYTES, DEFAULT_SPILL_TRIGGER_RATIO,
    DEFAULT_SPINE_MEM_BUDGET_BYTES, DEFAULT_TARGET_BATCH_BYTES, DEFAULT_TARGET_BATCH_SIZE,
    ExecBatch, ExecBatchCoalescer, ExecContext, ExecutionConfig, ExecutionStats,
    MAX_WORKER_THREADS, MIN_TARGET_BATCH_BYTES, MemoryManager, MemoryReservation, MergeCursor,
    MergeMode, NumericAggSummary, OpContext, PaxRangeCursor, PaxScanConfig, Pipeline,
    PipelineBatchIter, PipelineSink, PipelineSource, SpillManager, SpineKeySpec, SpineSnapshot,
    SpineStats, VecExpr, VectorizedOp, aggregate_f64_batches, aggregate_i64_batches,
    execute_pipeline, execute_pipelines,
};
pub use ingest::{
    AbandonedSlot, ConflictKind, DatabaseSource, Frame, FrameDecoder, IngestConfig, IngestCounts,
    IngestDelta, IngestPosition, IngestStream, IngestStreamInfo, IngestTarget, OnDrop, PushOutcome,
    ReplicationScope, ReplicationSource, RowConflict, SnapshotEvent, SourceEvent, SourceIdentity,
    SourceSlotState, StepOutcome, Subscription, SubscriptionActivity, SubscriptionEntry,
    SubscriptionOptions, SubscriptionState, SubscriptionStatus, SubscriptionWorker,
};
pub use mvcc::hint_sweeper::{HintSweepResult, HintSweeperConfig, HintSweeperStats};
pub use page::DEFAULT_PAGE_SIZE;
pub use page::meta::{ViewRefreshMode, ViewStorage};
pub use rights::{RestrictedScope, SlotRights};
pub use sql::statement_plan::PreparedStatement;
pub use sql::types::ColumnMeta;
pub use sql::{
    CancelToken, ReadOnlyGuard, SqlBatchStream, SqlResult, SqlSession, StatementKind, ViewChange,
    ViewReader, ViewRows,
};
pub use storage::buffer_pool::{BufferPoolStats, FetchHint};
pub use storage::usage::DatabaseSize;
pub use types::{
    ColumnDef, DataType, DatabaseId, IndexDef, IndexId, Lsn, MAX_ARRAY_ELEMENTS, MAX_LIST_DEPTH,
    OrdValue, PageId, Row, RowId, RowTuple, ScalarType, SubscriptionId, TableId, TableSchema,
    TxnId, UserId, Value, ViewId, Weight, values_to_tuple,
};
pub use wal::manager::{GroupCommitConfig, WalStats};
