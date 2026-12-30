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
pub mod db;
pub mod dbsp;
pub mod exec;
#[cfg(any(fuzzing, test))]
#[doc(hidden)]
pub mod fuzz;
pub mod index;
pub mod ingest;
pub mod mvcc;
pub mod page;
pub mod rights;
pub mod sql;
pub mod storage;
pub mod udf;
pub mod wal;

pub use fdb_query::{checksum, error, types};
pub(crate) use fdb_query::{panics, private_fs, stack};

/// Counts for the hooks of both crates.
#[cfg(test)]
pub(crate) use fdb_query::test_alloc;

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
    CheckpointOutcome, Database, DatabaseStats, DbConfig, InMemoryViewStats, OwnedTransaction,
    StatisticsStats, Transaction, VacuumStep, ViewCheckpointStats, ViewEventTime,
    ViewRecoveryStats, ViewSeedStats, ViewTtl, ViewTtlStats,
};
pub use dbsp::AbelianGroup;
pub use dbsp::circuit::{DbspCircuit, ViewSpineStats};
pub use dbsp::operator::{
    AggSpec, AggValue, Delay, Differentiate, IncrementalDistinct, IncrementalFilter,
    IncrementalGroupBy, IncrementalJoin, IncrementalMap, Integrate,
};
pub use dbsp::view::{MaterializedView, ViewMemoryStats};
pub use dbsp::zset::{ArrowZSetBatch, IndexedZSet, ZSet};
pub use error::{
    Error, EvictionReason, InvalidFunctionReason, MemoryLimitScope, RecoveryCause,
    RecursionLimitKind, Result, UdfFailure, UdfUnavailableReason,
};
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
    IngestDelta, IngestPosition, IngestRowsDelta, IngestStream, IngestStreamInfo, IngestTarget,
    OnDrop, PushOutcome, ReplicationScope, ReplicationSource, RowConflict, SnapshotEvent,
    SourceEvent, SourceIdentity, SourceSlotState, StepOutcome, Subscription, SubscriptionActivity,
    SubscriptionEntry, SubscriptionOptions, SubscriptionState, SubscriptionStatus,
    SubscriptionWorker,
};
pub use mvcc::hint_sweeper::{HintSweepResult, HintSweeperConfig, HintSweeperStats};
pub use page::DEFAULT_PAGE_SIZE;
pub use page::meta::{InMemoryViewOptions, ViewRefreshMode, ViewStorage};
pub use rights::{Action, RestrictedScope, RightsStatement, SlotRights, TableGrantSpec};
pub use sql::prepared::PreparedStatement;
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
pub use udf::{
    FunctionInfo, FunctionSpec, UdfConfig, UdfStats, WorkerHandles, WorkerLauncher, WorkerProcess,
};
pub use wal::manager::{GroupCommitConfig, WalStats};
