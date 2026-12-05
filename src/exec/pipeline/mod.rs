//! Synchronous morsel-driven vectorized push-pipeline runtime (`Source -> VectorizedOp* -> Sink`).
//!
//! Zero `tokio` or async runtime: pipelines run inline on the caller's thread when single-threaded
//! or single-morsel, and fan out across `std::thread::scope` workers when multiple morsels exist.

pub mod agg;
pub mod join;
pub mod plan;
pub mod scan;
pub mod scheduler;
pub mod sort;
pub mod spool;
pub mod window;

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::db::{Database, OwnedTransaction};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::types::Value;

pub use agg::{DistinctSink, HashAggregateSink, VecAggSpec};
pub use join::{
    HashJoinBuildSink, HashJoinProbeOp, HashJoinState, IndexNestedLoopJoinOp,
    NestedLoopJoinBuildSink, NestedLoopJoinProbeOp, NestedLoopJoinState,
};
pub use plan::{
    OpDesc, PipelinePlan, PipelineStageDesc, SinkDesc, SourceDesc, StreamingStageDesc,
    execute_pipeline_plan, open_pipeline_plan_stream,
};
pub use scan::{
    ConcatSource, EmptySource, IndexScanSource, PaxMorselSource, ValuesSource, ViewScanSource,
};
pub use scheduler::{Pipeline, PipelineBatchIter, execute_pipeline, execute_pipelines};
pub use sort::{SortKeySpec, SortSink, TopKSink};
pub use spool::{
    CteSpoolSink, FilterOp, LimitOffsetOp, NegateOp, ProjectOp, ResultBuffer, ResultSink,
    SpoolBuffer, SpoolSource,
};
pub use window::{VecWindowFunc, WindowSink};

/// Shared read-only execution context borrowed by all pipeline workers inside a query invocation.
pub struct ExecContext<'a> {
    db: Option<&'a Database>,
    txn: Option<&'a OwnedTransaction>,
    pub params: &'a [Value],
    pub config: &'a ExecutionConfig,
    pub stats: &'a AtomicExecutionStats,
    pub cancelled: &'a AtomicBool,
}

impl<'a> ExecContext<'a> {
    /// Construct a full database execution context backed by an active MVCC transaction snapshot.
    pub fn new(
        db: &'a Database,
        txn: &'a OwnedTransaction,
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
    ) -> Self {
        Self {
            db: Some(db),
            txn: Some(txn),
            params,
            config,
            stats,
            cancelled,
        }
    }

    /// Construct a lightweight context without a database handle (for pure in-memory operator tests).
    pub fn for_test(
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
    ) -> Self {
        Self {
            db: None,
            txn: None,
            params,
            config,
            stats,
            cancelled,
        }
    }

    #[inline]
    pub fn db(&self) -> Result<&'a Database> {
        self.db.ok_or_else(|| {
            Error::SqlExec("execution context has no database handle attached".into())
        })
    }

    #[inline]
    pub fn txn(&self) -> Result<&'a OwnedTransaction> {
        self.txn.ok_or_else(|| {
            Error::SqlExec("execution context has no active transaction attached".into())
        })
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    #[inline]
    pub fn worker_threads(&self) -> usize {
        self.config.worker_threads.max(1)
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.config.target_batch_size.max(1)
    }
}

/// Pulls work units (morsels) and produces coalesced `ExecBatch`es.
pub trait PipelineSource: Send + Sync {
    type LocalState: Send + 'static;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState>;

    /// Returns `Ok(None)` when no more batches remain for this worker.
    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>>;

    /// Maximum degree of parallelism this source can productively exploit (default: 1).
    /// Returning `> 1` enables the scheduler to spawn up to `min(worker_threads, max_parallelism)` workers.
    fn max_parallelism(&self, _ctx: &ExecContext<'_>) -> usize {
        1
    }
}

/// Stateless or per-worker streaming operator transforming `ExecBatch` -> `0..N` `ExecBatch`es.
pub trait VectorizedOp: Send + Sync {
    type LocalState: Send + 'static;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState>;

    /// Process one input batch, invoking `emit` for each output batch.
    /// Returning `Ok(false)` signals early stop (e.g., `LIMIT` satisfied).
    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool>;

    /// Whether multiple worker threads may run this operator concurrently (default: `true`).
    /// Order-sensitive streaming operators (e.g., `LimitOffsetOp`) return `false`.
    fn supports_parallel(&self) -> bool {
        true
    }
}

/// Pipeline breaker consuming `ExecBatch`es with per-worker `LocalState` merged in `combine`.
pub trait PipelineSink: Send + Sync {
    type LocalState: Send + 'static;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState>;

    /// Consume one batch into this worker's local state. The scheduler removes zero-weight rows.
    /// Returning `Ok(false)` requests early stop.
    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool>;

    /// Merge a finished worker's `LocalState` into shared sink state (called deterministically
    /// on the coordinator thread after workers join).
    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()>;

    /// Finalize shared sink state once all workers have been combined.
    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()>;

    /// Whether multiple workers may concurrently call `consume` with separate `LocalState`s (default: `true`).
    fn supports_parallel(&self) -> bool {
        true
    }
}

// =========================================================================
// Type-Erased Dynamic Adapters for Heterogeneous Pipeline Composition
// =========================================================================

pub type LocalStateBox = Box<dyn Any + Send>;
pub type BoxedSource = Box<dyn DynPipelineSource>;
pub type BoxedOp = Box<dyn DynVectorizedOp>;
pub type BoxedSink = Box<dyn DynPipelineSink>;

pub trait DynPipelineSource: Send + Sync {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox>;
    fn next_batch_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>>;
    fn max_parallelism_dyn(&self, ctx: &ExecContext<'_>) -> usize;
}

impl<T: PipelineSource> DynPipelineSource for T {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox> {
        Ok(Box::new(self.init_local(ctx)?))
    }

    fn next_batch_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        let state = local
            .downcast_mut::<T::LocalState>()
            .expect("PipelineSource LocalState type mismatch");
        self.next_batch(state, ctx)
    }

    fn max_parallelism_dyn(&self, ctx: &ExecContext<'_>) -> usize {
        self.max_parallelism(ctx)
    }
}

pub trait DynVectorizedOp: Send + Sync {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox>;
    fn process_dyn(
        &self,
        batch: ExecBatch,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool>;
    fn supports_parallel_dyn(&self) -> bool;
}

impl<T: VectorizedOp> DynVectorizedOp for T {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox> {
        Ok(Box::new(self.init_local(ctx)?))
    }

    fn process_dyn(
        &self,
        batch: ExecBatch,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let state = local
            .downcast_mut::<T::LocalState>()
            .expect("VectorizedOp LocalState type mismatch");
        self.process(batch, state, ctx, emit)
    }

    fn supports_parallel_dyn(&self) -> bool {
        self.supports_parallel()
    }
}

pub trait DynPipelineSink: Send + Sync {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox>;
    fn consume_dyn(
        &self,
        batch: ExecBatch,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<bool>;
    fn combine_dyn(&self, local: LocalStateBox, ctx: &ExecContext<'_>) -> Result<()>;
    fn finalize_dyn(&self, ctx: &ExecContext<'_>) -> Result<()>;
    fn supports_parallel_dyn(&self) -> bool;
}

impl<T: PipelineSink> DynPipelineSink for T {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox> {
        Ok(Box::new(self.init_local(ctx)?))
    }

    fn consume_dyn(
        &self,
        batch: ExecBatch,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        let state = local
            .downcast_mut::<T::LocalState>()
            .expect("PipelineSink LocalState type mismatch");
        self.consume(batch, state, ctx)
    }

    fn combine_dyn(&self, local: LocalStateBox, ctx: &ExecContext<'_>) -> Result<()> {
        let state = *local
            .downcast::<T::LocalState>()
            .expect("PipelineSink LocalState type mismatch");
        self.combine(state, ctx)
    }

    fn finalize_dyn(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.finalize(ctx)
    }

    fn supports_parallel_dyn(&self) -> bool {
        self.supports_parallel()
    }
}
