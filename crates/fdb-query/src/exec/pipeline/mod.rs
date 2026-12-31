//! Synchronous morsel-driven vectorized push-pipeline runtime (`Source -> VectorizedOp* -> Sink`).
//!
//! Zero `tokio` or async runtime: pipelines run inline on the caller's thread when single-threaded
//! or single-morsel, and fan out across the database's [`ExecThreadPool`] when multiple morsels exist.

mod access;
pub mod agg;
pub mod join;
mod keyed_state;
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod memory_tables;
pub mod multiway_join;
pub mod plan;
pub mod pool;
#[doc(hidden)]
pub mod pressure;
pub mod recursive;
mod recursive_group;
pub mod scan;
pub mod scheduler;
mod seen;
pub mod sort;
pub mod spool;
pub mod table_func;
pub mod window;

use std::any::Any;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::spill::{MemoryManager, MemoryReservation, OpContext, SpillManager};
use crate::exec::{
    AtomicExecutionStats, ExecutionConfig, MAX_WORKER_THREADS, MIN_TARGET_BATCH_BYTES,
};
use crate::sql::settings::SessionExecSettings;
use crate::types::Value;

pub use access::{EntryBudget, ExecResources, IndexJoin, IndexScan, TableAccess, TableScan};
pub use agg::{DistinctSink, HashAggregateSink, VecAggSpec};
pub use join::{
    BandBounds, HashJoinBuildSink, HashJoinProbeOp, HashJoinState, NestedLoopJoinBuildSink,
    NestedLoopJoinProbeOp, NestedLoopJoinState, TemporalJoinBuildSink, TemporalJoinMode,
    TemporalJoinProbeOp, TemporalJoinState,
};
pub use plan::{
    FirstRowsDesc, OpDesc, PipelinePlan, PipelineStageDesc, RecursiveLookupTarget, SinkDesc,
    SourceDesc, StreamingStageDesc, execute_pipeline_plan, open_pipeline_plan_stream,
};
pub use pool::{EnterHelper, ExecThreadPool};
pub use recursive::{
    DEFAULT_MAX_RECURSION_ROUNDS, DEFAULT_RECURSIVE_LAZY_BUILD_THRESHOLD, MultiRowIndexSpec,
    RecMemberDriverDesc, RecursiveGroupDriverDesc, StepExternalSpool, StepVariantDesc,
};
pub use scan::{ConcatSource, EmptySource, SpineScanSource, ValuesSource};
pub use scheduler::{Pipeline, PipelineBatchIter, execute_pipeline, execute_pipelines};
pub use sort::{SortKeySpec, SortSink, TopKSink};
pub use spool::{
    CteSpoolSink, FilterOp, LimitOffsetOp, NegateOp, ProjectOp, ResultBuffer, ResultSink,
    SpoolBuffer, SpoolSource,
};
pub use window::{VecWindowFunc, WindowSink};

/// Shared read-only execution context borrowed by all pipeline workers inside a query invocation.
pub struct ExecContext<'a> {
    tables: Option<&'a dyn TableAccess>,
    pub params: &'a [Value],
    pub config: &'a ExecutionConfig,
    pub stats: &'a AtomicExecutionStats,
    pub cancelled: &'a AtomicBool,
    memory: Arc<MemoryManager>,
    spill: Arc<SpillManager>,
    pool: Arc<ExecThreadPool>,
    query_id: u64,
    session_settings: SessionExecSettings,
    stmt_state: Arc<crate::exec::xxh3::StatementExecState>,
    relief: OnceLock<Arc<pressure::ReliefRegistry>>,
    /// Wakes up `relief` if the statement is cancelled.
    relief_link: OnceLock<super::stop::Link>,
}

impl<'a> ExecContext<'a> {
    /// The context of a query over `tables`. In `fdb`, these are its database and its transaction.
    pub fn new(
        resources: &impl ExecResources,
        tables: &'a dyn TableAccess,
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
    ) -> Self {
        let query_id = resources.spill_manager().alloc_query_id();
        Self::new_with_query_id(
            resources, tables, params, config, stats, cancelled, query_id,
        )
    }

    /// Rebuild the context for a query whose ID was allocated by an earlier execution phase.
    pub(crate) fn new_with_query_id(
        resources: &impl ExecResources,
        tables: &'a dyn TableAccess,
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
        query_id: u64,
    ) -> Self {
        Self::new_with_session(
            resources,
            tables,
            params,
            config,
            stats,
            cancelled,
            query_id,
            Arc::clone(resources.memory_manager()),
            SessionExecSettings::from_config(config),
        )
    }

    /// Rebuild the context with explicit session memory manager and execution-time settings.
    #[allow(clippy::too_many_arguments)]
    #[doc(hidden)]
    pub fn new_with_session(
        resources: &impl ExecResources,
        tables: &'a dyn TableAccess,
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
        query_id: u64,
        memory: Arc<MemoryManager>,
        session_settings: SessionExecSettings,
    ) -> Self {
        let spill = Arc::clone(resources.spill_manager());
        let pool = Arc::clone(resources.exec_pool());
        Self {
            tables: Some(tables),
            params,
            config,
            stats,
            cancelled,
            memory,
            spill,
            pool,
            query_id,
            session_settings,
            stmt_state: crate::exec::xxh3::StatementExecState::current_or_new(
                session_settings.random_seed,
            ),
            relief: OnceLock::new(),
            relief_link: OnceLock::new(),
        }
    }

    /// Construct a standalone execution context backed by an explicit [`MemoryManager`] and
    /// [`SpillManager`] (used by DBSP operators reusing shared spill-capable evaluators).
    pub(crate) fn for_spill_eval(
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
        memory: Arc<MemoryManager>,
        spill: Arc<SpillManager>,
    ) -> Self {
        let query_id = spill.alloc_query_id();
        Self {
            tables: None,
            params: &[],
            config,
            stats,
            cancelled,
            memory,
            spill,
            pool: Arc::new(ExecThreadPool::new(config.worker_threads)),
            query_id,
            session_settings: SessionExecSettings::from_config(config),
            stmt_state: crate::exec::xxh3::StatementExecState::current_or_new(None),
            relief: OnceLock::new(),
            relief_link: OnceLock::new(),
        }
    }

    /// Construct a lightweight context without tables (for pure in-memory operator tests).
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn for_test(
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
    ) -> Self {
        let memory = Arc::new(MemoryManager::from_config(config));
        let spill = Arc::new(SpillManager::ephemeral());
        let query_id = spill.alloc_query_id();
        Self {
            tables: None,
            params,
            config,
            stats,
            cancelled,
            memory,
            spill,
            pool: Arc::new(ExecThreadPool::new(config.worker_threads)),
            query_id,
            session_settings: SessionExecSettings::from_config(config),
            stmt_state: crate::exec::xxh3::StatementExecState::current_or_new(None),
            relief: OnceLock::new(),
            relief_link: OnceLock::new(),
        }
    }

    /// Construct a test context with an explicit shared `MemoryManager` and `SpillManager`.
    #[cfg(test)]
    pub(crate) fn for_test_with_spill(
        params: &'a [Value],
        config: &'a ExecutionConfig,
        stats: &'a AtomicExecutionStats,
        cancelled: &'a AtomicBool,
        memory: Arc<MemoryManager>,
        spill: Arc<SpillManager>,
    ) -> Self {
        let query_id = spill.alloc_query_id();
        Self {
            tables: None,
            params,
            config,
            stats,
            cancelled,
            memory,
            spill,
            pool: Arc::new(ExecThreadPool::new(config.worker_threads)),
            query_id,
            session_settings: SessionExecSettings::from_config(config),
            stmt_state: crate::exec::xxh3::StatementExecState::current_or_new(None),
            relief: OnceLock::new(),
            relief_link: OnceLock::new(),
        }
    }

    #[inline]
    pub fn memory_manager(&self) -> &Arc<MemoryManager> {
        &self.memory
    }

    #[inline]
    pub fn spill_manager(&self) -> &Arc<SpillManager> {
        &self.spill
    }

    /// Helper threads for parallel stages: the database's pool, or a private one for a
    /// standalone context.
    #[inline]
    pub fn exec_pool(&self) -> &ExecThreadPool {
        &self.pool
    }

    #[inline]
    pub fn query_id(&self) -> u64 {
        self.query_id
    }

    #[inline]
    pub fn max_recursion_rounds(&self) -> usize {
        self.session_settings.max_recursion_rounds
    }

    #[inline]
    pub fn max_recursion_rows(&self) -> u64 {
        self.session_settings.max_recursion_rows
    }

    /// Session `recursive_lazy_build_threshold` θ (ENG-4) in `0.0..=1.0`.
    #[inline]
    pub fn recursive_lazy_build_threshold(&self) -> f64 {
        self.session_settings.recursive_lazy_build_threshold
    }

    #[inline]
    pub fn random_seed(&self) -> Option<f64> {
        self.session_settings.random_seed
    }

    #[inline]
    pub(crate) fn stmt_state(&self) -> &Arc<crate::exec::xxh3::StatementExecState> {
        &self.stmt_state
    }

    /// Create an RAII [`MemoryReservation`] attached to this query's memory manager & stats account.
    #[inline]
    pub fn reserve_memory(&self, label: &'static str) -> MemoryReservation {
        self.memory
            .reserve(label, Some(Arc::clone(self.stats.query_memory_account())))
    }

    /// The tables of the statement. An operator that is used on its own has none.
    #[inline]
    pub fn tables(&self) -> Result<&'a dyn TableAccess> {
        self.tables
            .ok_or_else(|| Error::SqlExec("execution context has no tables attached".into()))
    }

    #[inline]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    #[inline]
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(relief) = self.relief.get() {
            relief.wake();
        }
    }

    pub(crate) fn relief_registry(&self) -> &Arc<pressure::ReliefRegistry> {
        self.relief.get_or_init(|| {
            let relief = Arc::new(pressure::ReliefRegistry::new(self.worker_threads()));
            // Whoever waits there looks at the flag only when it is woken up.
            let waiting = Arc::downgrade(&relief);
            let wake = move || {
                if let Some(relief) = waiting.upgrade() {
                    relief.wake();
                }
            };
            if let Some(link) = super::stop::link(wake) {
                _ = self.relief_link.set(link);
            }
            relief
        })
    }

    pub(crate) fn active_relief_registry(&self) -> Option<&pressure::ReliefRegistry> {
        self.relief.get().map(Arc::as_ref)
    }

    #[inline]
    pub fn worker_threads(&self) -> usize {
        self.config.worker_threads.clamp(1, MAX_WORKER_THREADS)
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.config.target_batch_size.max(1)
    }

    #[inline]
    pub fn target_batch_bytes(&self) -> usize {
        self.config.target_batch_bytes.max(MIN_TARGET_BATCH_BYTES)
    }

    /// Borrow a lightweight [`OpContext`] carrying this query's memory, spill, stats,
    /// cancellation flag, and batch row/byte targets.
    #[inline]
    pub fn op_context(&self) -> OpContext<'_> {
        OpContext::from_engine(
            &self.memory,
            &self.spill,
            Some(self.stats),
            self.cancelled,
            self.target_batch_size(),
            self.target_batch_bytes(),
            self.query_id,
        )
    }

    /// Row count above which a `LIMIT` is large enough for parallel execution to pay off
    /// (`target_batch_size * worker_threads`).
    ///
    /// A limit at or below this threshold fits in roughly one batch per worker, so splitting
    /// it across workers would cost more in coordination than it saves; such limits stay on
    /// one worker and therefore keep returning rows in scan order. Above it, `LimitOffsetOp`
    /// switches to a shared atomic row budget and `PaxMorselSource` stops collapsing its
    /// morsel list, so the limit is satisfied by an arbitrary qualifying subset.
    ///
    /// Both halves must read the threshold from here so a parallel scan can never be paired
    /// with a serial limit (or the reverse).
    #[inline]
    pub fn parallel_limit_threshold(&self) -> usize {
        self.target_batch_size()
            .saturating_mul(self.worker_threads())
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

    /// Returns `true` when this source is guaranteed to produce no more batches from `local`.
    ///
    /// Conservative default is `false` (unknown until `next_batch` returns `Ok(None)`).
    /// Must never return a false positive: returning `true` permits streaming iterators to
    /// report end-of-stream immediately without an extra pull.
    fn is_exhausted(&self, _local: &Self::LocalState) -> bool {
        false
    }
}

/// Result of one incremental EOF flush step on a [`VectorizedOp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushStatus {
    /// More buffered or spilled output remains; call `flush_next` again.
    More,
    /// This operator has finished emitting all buffered/spilled output.
    Done,
    /// Downstream requested early stop (`emit` returned `Ok(false)`).
    Stopped,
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

    /// Incrementally flush any buffered or spilled output after upstream reaches EOF.
    ///
    /// Stateless operators use the default no-op returning [`FlushStatus::Done`].
    /// Spilled Grace `HashJoinProbeOp` emits at most one bounded output batch per call so both push
    /// pipelines and lazy `SqlBatchStream` iterators keep buffered output bounded.
    fn flush_next(
        &self,
        _local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
        _emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        Ok(FlushStatus::Done)
    }

    /// Whether multiple worker threads may run this operator concurrently (default: `true`).
    /// Order-sensitive streaming operators (e.g., a serial `LimitOffsetOp`) return `false`.
    fn supports_parallel(&self) -> bool {
        true
    }

    /// Return `false` if this operator is guaranteed to emit no rows for any input.
    /// The scheduler can then skip source and operator initialization and polling.
    fn requires_input(&self) -> bool {
        true
    }

    /// Whether this operator can amplify one input batch into many output rows/batches
    /// (e.g., join probes). Streaming iterators use this to bound buffered output memory
    /// via adaptive input sub-slicing. Default: `false`.
    fn can_amplify(&self) -> bool {
        false
    }

    /// Returns `true` if [`Self::flush_next`] may still emit output batches for `local`.
    ///
    /// Stateless operators that inherit the default no-op `flush_next` keep the default
    /// `false`. Any operator that overrides `flush_next` to emit rows must override this
    /// conservatively so [`PipelineBatchIter::is_exhausted`] never reports premature EOF.
    fn has_flush_output(&self, _local: &Self::LocalState) -> bool {
        false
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

    /// Estimate independently releasable bytes in this local sink state.
    fn relievable_bytes(&self, _local: &Self::LocalState) -> usize {
        0
    }

    /// Release memory this worker's `local` state retains (for example by spilling staged
    /// batches), so an operator upstream on the same worker can admit its output. Returns the
    /// bytes released. Called between `consume` calls, never during one. Default: none.
    fn relieve_pressure(
        &self,
        _local: &mut Self::LocalState,
        _ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        Ok(0)
    }
}

// =========================================================================
// Type-Erased Dynamic Adapters for Heterogeneous Pipeline Composition
// =========================================================================

pub(crate) type LocalStateBox = Box<dyn Any + Send>;

/// Opaque type-erased [`PipelineSource`] for composing heterogeneous pipelines.
pub struct BoxedSource(#[doc(hidden)] pub Box<dyn DynPipelineSource>);

impl BoxedSource {
    pub fn new<T: PipelineSource + 'static>(source: T) -> Self {
        Self(Box::new(source))
    }
}

impl<T: PipelineSource + 'static> From<T> for BoxedSource {
    fn from(source: T) -> Self {
        Self::new(source)
    }
}

/// Opaque type-erased [`VectorizedOp`] for composing heterogeneous pipelines.
pub struct BoxedOp(#[doc(hidden)] pub Box<dyn DynVectorizedOp>);

impl BoxedOp {
    pub fn new<T: VectorizedOp + 'static>(op: T) -> Self {
        Self(Box::new(op))
    }
}

impl<T: VectorizedOp + 'static> From<T> for BoxedOp {
    fn from(op: T) -> Self {
        Self::new(op)
    }
}

/// Opaque type-erased [`PipelineSink`] for composing heterogeneous pipelines.
pub struct BoxedSink(pub(crate) Box<dyn DynPipelineSink>);

impl BoxedSink {
    pub fn new<T: PipelineSink + 'static>(sink: T) -> Self {
        Self(Box::new(sink))
    }
}

impl<T: PipelineSink + 'static> From<T> for BoxedSink {
    fn from(sink: T) -> Self {
        Self::new(sink)
    }
}

#[doc(hidden)]
pub trait DynPipelineSource: Send + Sync {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox>;
    fn next_batch_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>>;
    fn max_parallelism_dyn(&self, ctx: &ExecContext<'_>) -> usize;
    fn is_exhausted_dyn(&self, local: &LocalStateBox) -> bool;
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
            .ok_or_else(|| Error::SqlExec("PipelineSource LocalState type mismatch".into()))?;
        self.next_batch(state, ctx)
    }

    fn max_parallelism_dyn(&self, ctx: &ExecContext<'_>) -> usize {
        self.max_parallelism(ctx)
    }

    fn is_exhausted_dyn(&self, local: &LocalStateBox) -> bool {
        local
            .downcast_ref::<T::LocalState>()
            .is_some_and(|state| self.is_exhausted(state))
    }
}

#[doc(hidden)]
pub trait DynVectorizedOp: Send + Sync {
    fn init_local_dyn(&self, ctx: &ExecContext<'_>) -> Result<LocalStateBox>;
    fn process_dyn(
        &self,
        batch: ExecBatch,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool>;
    fn flush_next_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus>;
    fn supports_parallel_dyn(&self) -> bool;
    fn requires_input_dyn(&self) -> bool;
    fn can_amplify_dyn(&self) -> bool;
    fn has_flush_output_dyn(&self, local: &LocalStateBox) -> bool;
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
            .ok_or_else(|| Error::SqlExec("VectorizedOp LocalState type mismatch".into()))?;
        self.process(batch, state, ctx, emit)
    }

    fn flush_next_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let state = local
            .downcast_mut::<T::LocalState>()
            .ok_or_else(|| Error::SqlExec("VectorizedOp LocalState type mismatch".into()))?;
        self.flush_next(state, ctx, emit)
    }

    fn supports_parallel_dyn(&self) -> bool {
        self.supports_parallel()
    }

    fn requires_input_dyn(&self) -> bool {
        self.requires_input()
    }

    fn can_amplify_dyn(&self) -> bool {
        self.can_amplify()
    }

    fn has_flush_output_dyn(&self, local: &LocalStateBox) -> bool {
        local
            .downcast_ref::<T::LocalState>()
            .is_none_or(|state| self.has_flush_output(state))
    }
}

pub(crate) trait DynPipelineSink: Send + Sync {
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
    fn relievable_bytes_dyn(&self, local: &LocalStateBox) -> usize;
    fn relieve_pressure_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<usize>;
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
            .ok_or_else(|| Error::SqlExec("PipelineSink LocalState type mismatch".into()))?;
        self.consume(batch, state, ctx)
    }

    fn combine_dyn(&self, local: LocalStateBox, ctx: &ExecContext<'_>) -> Result<()> {
        let state = *local
            .downcast::<T::LocalState>()
            .map_err(|_| Error::SqlExec("PipelineSink LocalState type mismatch".into()))?;
        self.combine(state, ctx)
    }

    fn finalize_dyn(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.finalize(ctx)
    }

    fn supports_parallel_dyn(&self) -> bool {
        self.supports_parallel()
    }

    fn relievable_bytes_dyn(&self, local: &LocalStateBox) -> usize {
        self.relievable_bytes(local.downcast_ref::<T::LocalState>().unwrap())
    }

    fn relieve_pressure_dyn(
        &self,
        local: &mut LocalStateBox,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let state = local
            .downcast_mut::<T::LocalState>()
            .ok_or_else(|| Error::SqlExec("PipelineSink LocalState type mismatch".into()))?;
        self.relieve_pressure(state, ctx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use arrow_schema::Schema;
    use std::sync::Arc;

    use super::*;
    use crate::exec::pipeline::scan::EmptySource;
    use crate::exec::pipeline::spool::{NegateOp, ResultBuffer, ResultSink};

    #[test]
    fn exec_context_for_test_has_no_tables_and_clamps_config() {
        let zero_cfg = ExecutionConfig {
            worker_threads: 0,
            target_batch_size: 0,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &zero_cfg, &stats, &cancelled);

        assert!(matches!(ctx.tables(), Err(Error::SqlExec(_))));
        assert_eq!(ctx.worker_threads(), 1);
        assert_eq!(ctx.target_batch_size(), 1);
        assert!(!ctx.is_cancelled());
        ctx.cancel();
        assert!(ctx.is_cancelled());

        let huge_cfg = ExecutionConfig {
            worker_threads: MAX_WORKER_THREADS + 500,
            ..ExecutionConfig::default()
        };
        assert!(matches!(huge_cfg.validate(), Err(Error::InvalidConfig(_))));
        let huge_ctx = ExecContext::for_test(&[], &huge_cfg, &stats, &cancelled);
        assert_eq!(huge_ctx.worker_threads(), MAX_WORKER_THREADS);
    }

    #[test]
    fn dyn_adapters_return_err_on_local_state_mismatch_instead_of_panicking() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let empty = ExecBatch::empty(Arc::new(Schema::empty()));

        let src = BoxedSource::new(EmptySource);
        let mut wrong: LocalStateBox = Box::new(42usize);
        assert!(matches!(
            src.0.next_batch_dyn(&mut wrong, &ctx),
            Err(Error::SqlExec(_))
        ));

        let op = BoxedOp::new(NegateOp);
        assert!(matches!(
            op.0.process_dyn(empty.clone(), &mut wrong, &ctx, &mut |_| Ok(true)),
            Err(Error::SqlExec(_))
        ));

        let sink = BoxedSink::new(ResultSink::new(Arc::new(ResultBuffer::new())));
        assert!(matches!(
            sink.0.consume_dyn(empty, &mut wrong, &ctx),
            Err(Error::SqlExec(_))
        ));
        assert!(matches!(
            sink.0.combine_dyn(wrong, &ctx),
            Err(Error::SqlExec(_))
        ));
    }
}
