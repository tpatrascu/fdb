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
pub mod mvcc;
pub mod page;
pub mod sql;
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
    }

    #[inline]
    fn note_alloc() {
        // `try_with`: thread-local storage may already be gone during thread teardown.
        let _ = DEPTH.try_with(|d| {
            if d.get() > 0 {
                let _ = COUNT.try_with(|c| c.set(c.get() + 1));
            }
        });
    }

    // SAFETY: every method forwards the caller's arguments unchanged to `System`, which upholds
    // the `GlobalAlloc` contract; the only extra work is a thread-local counter update that
    // neither allocates nor unwinds.
    unsafe impl GlobalAlloc for CountingAlloc {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            note_alloc();
            // SAFETY: forwarded verbatim; the caller upholds `GlobalAlloc::alloc`'s contract.
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            note_alloc();
            // SAFETY: forwarded verbatim; the caller upholds `GlobalAlloc::alloc_zeroed`'s contract.
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            note_alloc();
            // SAFETY: forwarded verbatim; `ptr`/`layout` come from this allocator, i.e. `System`.
            unsafe { System.realloc(ptr, layout, new_size) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: forwarded verbatim; `ptr`/`layout` come from this allocator, i.e. `System`.
            unsafe { System.dealloc(ptr, layout) }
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
    CdcBatch, CdcConfig, CdcDdlEvent, CdcDegradation, CdcEntry, CdcLog, CdcReader, CdcSlot,
    CdcStats, DEFAULT_CDC_MAX_RETENTION_BYTES, DEFAULT_CDC_MAX_TXN_DELTA_BYTES,
    DEFAULT_CDC_MAX_TXN_DELTA_ROWS, DEFAULT_CDC_SEGMENT_SIZE_BYTES, DEFAULT_CDC_WAL_CHUNK_BYTES,
    DEFAULT_CDC_WAL_CHUNK_ROWS, MAX_FRAME_PAYLOAD_LEN, MIN_CDC_WAL_CHUNK_BYTES,
};
pub use db::{Database, DatabaseStats, DbConfig, OwnedTransaction, Transaction};
pub use dbsp::AbelianGroup;
pub use dbsp::circuit::{DbspCircuit, ViewSpineStats};
pub use dbsp::operator::{
    AggSpec, AggValue, Delay, Differentiate, IncrementalDistinct, IncrementalFilter,
    IncrementalGroupBy, IncrementalJoin, IncrementalMap, Integrate,
};
pub use dbsp::view::MaterializedView;
pub use dbsp::zset::{ArrowZSetBatch, IndexedZSet, ZSet};
pub use error::{Error, Result};
pub use exec::{
    ArrowPaxBatch, AtomicExecutionStats, BoxedOp, BoxedSink, BoxedSource, ColumnPredicate,
    ColumnarSpine, ColumnarValue, DEFAULT_CURSOR_CHUNK_LEAVES, DEFAULT_MEMORY_LIMIT_BYTES,
    DEFAULT_SPILL_TRIGGER_RATIO, DEFAULT_SPINE_MEM_BUDGET_BYTES, DEFAULT_TARGET_BATCH_SIZE,
    ExecBatch, ExecBatchCoalescer, ExecContext, ExecutionConfig, ExecutionStats,
    MAX_WORKER_THREADS, MemoryManager, MemoryReservation, MergeCursor, MergeMode,
    NumericAggSummary, PaxRangeCursor, PaxScanConfig, Pipeline, PipelineBatchIter, PipelineSink,
    PipelineSource, SpillManager, SpineKeySpec, SpineSnapshot, SpineStats, VecExpr, VectorizedOp,
    aggregate_f64_batches, aggregate_i64_batches, execute_pipeline, execute_pipelines,
};
pub use mvcc::hint_sweeper::{HintSweepResult, HintSweeperConfig, HintSweeperStats};
pub use page::DEFAULT_PAGE_SIZE;
pub use page::meta::ViewRefreshMode;
pub use sql::planner::PreparedStatement;
pub use sql::types::ColumnMeta;
pub use sql::{CancelToken, ReadOnlyGuard, SqlBatchStream, SqlResult, SqlSession};
pub use storage::buffer_pool::{BufferPoolStats, FetchHint};
pub use types::{
    ColumnDef, DataType, IndexDef, IndexId, Lsn, OrdValue, PageId, Row, RowId, RowTuple, TableId,
    TableSchema, TxnId, Value, ViewId, Weight, values_to_tuple,
};
pub use wal::manager::{GroupCommitConfig, WalStats};
