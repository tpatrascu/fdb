//! Spine-backed incremental DBSP operators (`Distinct`, `Join`, `GroupBy`, `Window`, `TopK`)
//! and bounded-memory delta consolidation helpers.

pub mod agg;
pub mod distinct;
pub mod fixed_point;
pub mod join;
pub(crate) mod temporal;
pub mod topk;
pub mod window;

use std::cmp::Ordering as CmpOrdering;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array, UInt64Array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;

use crate::error::{Error, Result};
use crate::exec::batch::{
    ExecBatch, arrow_type_to_fdb, compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::block::EncodedKeys;
use crate::exec::spill::run_file::{spill_gather_max_row_bytes, spill_gather_row_bytes};
use crate::exec::spill::workspace::{SpillWorkspace, admission_scope};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, MemSpineRun, MemoryManager, MemoryReservation, MergeCursor,
    MergeMode, MergeRunSource, OpContext, OwnedEncodedKeys, ReservationKind, RunFileReader,
    RunFileWriter, RunWriteOptions, SpillManager, SpineBacking, SpineKeySpec, SpineRun,
    SpineSnapshot, exec_batch_memory_bytes, logical_record_batch_bytes, record_batch_memory_bytes,
    reduce_sorted_runs,
};
use crate::exec::stop;
use crate::exec::vec_expr::ColumnarValue;
use crate::exec::{AtomicExecutionStats, ExecutionConfig};
use crate::index::key::encode_row_key_columns;

/// What one spine of a circuit holds. The tags are persisted in view manifests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
#[doc(hidden)]
pub enum SlotRole {
    Output = 0,
    Distinct = 1,
    JoinLeft = 2,
    JoinRight = 3,
    /// Net right-side weight per join key of a left, semi or anti join without a residual.
    JoinRightCount = 4,
    GroupState = 5,
    /// Values under a `MIN` or `MAX`.
    Extremum = 6,
    /// Values under a `DISTINCT` aggregate.
    DistinctArg = 7,
    Window = 8,
    TopK = 9,
    FixedPointCandidates = 10,
    FixedPointDiscovered = 11,
    FixedPointSide = 12,
    FixedPointJoinInput = 13,
    ArgExtremum = 14,
    ArrayAgg = 15,
    JoinLeftCount = 16,
    FixedPointSideCount = 17,
    /// Values and separators under a `STRING_AGG`.
    StringAgg = 18,
}

impl SlotRole {
    #[doc(hidden)]
    pub fn from_u8(tag: u8) -> Option<Self> {
        Some(match tag {
            0 => Self::Output,
            1 => Self::Distinct,
            2 => Self::JoinLeft,
            3 => Self::JoinRight,
            4 => Self::JoinRightCount,
            5 => Self::GroupState,
            6 => Self::Extremum,
            7 => Self::DistinctArg,
            8 => Self::Window,
            9 => Self::TopK,
            10 => Self::FixedPointCandidates,
            11 => Self::FixedPointDiscovered,
            12 => Self::FixedPointSide,
            13 => Self::FixedPointJoinInput,
            14 => Self::ArgExtremum,
            15 => Self::ArrayAgg,
            16 => Self::JoinLeftCount,
            17 => Self::FixedPointSideCount,
            18 => Self::StringAgg,
            _ => return None,
        })
    }
}

/// Every spine an operator keeps state in, with the aggregate ordinal where there is one spine
/// per aggregate. An operator has no other state that outlives a step, so a checkpoint of these
/// spines is a checkpoint of the operator.
pub(crate) trait StateSlots {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)>;
    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)>;
}

/// Factory creating [`ColumnarSpine`]s and bounded temporary [`DeltaConsolidator`]s with
/// shared memory/spill management and global compaction telemetry.
#[derive(Clone)]
pub struct SpineFactory {
    pub max_recursion_rounds: usize,
    pub memory: Arc<MemoryManager>,
    pub spill: Arc<SpillManager>,
    /// Where [`Self::create_spine`] keeps state, if that differs from `memory` and `spill`,
    /// which serve all other work.
    state: Option<StatePlacement>,
    /// Keep live spines in directories below this one instead of the spill namespace. Views do
    /// not use it: a checkpoint writes its own copy.
    pub dir_root: Option<PathBuf>,
    pub mem_budget_bytes: usize,
    pub target_batch_size: usize,
    /// Per-chunk byte target for bounded DBSP evaluation (`>= MIN_TARGET_BATCH_BYTES`).
    pub target_batch_bytes: usize,
    pub global_compactions: Option<Arc<AtomicU64>>,
    pub exec_stats: Option<Arc<AtomicExecutionStats>>,
    next_dir_spine_idx: Arc<AtomicU64>,
    consolidator_staged_rows: Arc<AtomicU64>,
    /// Cancellation token shared by every spine, consolidator and operator step this factory
    /// creates. A materialized view sets it on DROP or database shutdown, so in-flight
    /// preparation, compaction and replay return [`Error::Cancelled`] at the next batch,
    /// prefix or block boundary.
    cancel: Arc<AtomicBool>,
    /// Per-operator test hooks of the circuit this factory belongs to.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub test_op_hooks: Option<Arc<TestOpHooks>>,
}

/// The pool that state must stay in, and the manager that refuses to write it to disk.
#[derive(Clone)]
struct StatePlacement {
    memory: Arc<MemoryManager>,
    spill: Arc<SpillManager>,
}

/// A one-shot hook run at the start of the next step of a stateful operator kind, and the
/// outcome of that step (cfg(test)).
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Default)]
#[doc(hidden)]
pub struct TestOpHooks {
    armed: std::sync::Mutex<Option<(&'static str, TestOpHook)>>,
    /// `Some(cancelled)` once the hooked step returned: whether it returned `Error::Cancelled`.
    outcome: std::sync::Mutex<Option<bool>>,
    outcome_cv: std::sync::Condvar,
}

/// Receives the circuit's cancellation token.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) type TestOpHook = Box<dyn FnOnce(&AtomicBool) + Send>;

#[cfg(any(test, feature = "test-hooks"))]
impl TestOpHooks {
    /// Run `hook` at the start of the next step of an operator labelled `label`: `"distinct"`,
    /// `"join"`, `"group_by"`, `"window"` or `"top_k"`.
    #[doc(hidden)]
    pub fn arm(&self, label: &'static str, hook: TestOpHook) {
        *self.outcome.lock().unwrap() = None;
        *self.armed.lock().unwrap() = Some((label, hook));
    }

    /// Wait for the hooked step to return; `Some(true)` if it returned `Error::Cancelled`.
    #[doc(hidden)]
    pub fn wait_outcome(&self, timeout: std::time::Duration) -> Option<bool> {
        let deadline = std::time::Instant::now() + timeout;
        let mut out = self.outcome.lock().unwrap();
        while out.is_none() {
            let now = std::time::Instant::now();
            if now >= deadline {
                return None;
            }
            out = self.outcome_cv.wait_timeout(out, deadline - now).unwrap().0;
        }
        *out
    }

    /// Run the hook if it is armed for `label`; returns whether it ran.
    fn run(&self, label: &'static str, cancelled: &AtomicBool) -> bool {
        let hook = {
            let mut armed = self.armed.lock().unwrap();
            match armed.take() {
                Some((l, hook)) if l == label => Some(hook),
                other => {
                    *armed = other;
                    None
                }
            }
        };
        match hook {
            Some(hook) => {
                hook(cancelled);
                true
            }
            None => false,
        }
    }

    fn finish(&self, cancelled: bool) {
        *self.outcome.lock().unwrap() = Some(cancelled);
        self.outcome_cv.notify_all();
    }
}

impl SpineFactory {
    pub fn ephemeral(
        memory: Arc<MemoryManager>,
        spill: Arc<SpillManager>,
        mem_budget_bytes: usize,
        target_batch_size: usize,
        global_compactions: Option<Arc<AtomicU64>>,
    ) -> Self {
        Self {
            memory,
            spill,
            state: None,
            dir_root: None,
            mem_budget_bytes: mem_budget_bytes.max(1),
            max_recursion_rounds: crate::exec::pipeline::DEFAULT_MAX_RECURSION_ROUNDS,
            target_batch_size: target_batch_size.max(1),
            target_batch_bytes: crate::exec::DEFAULT_TARGET_BATCH_BYTES,
            global_compactions,
            exec_stats: None,
            next_dir_spine_idx: Arc::new(AtomicU64::new(0)),
            consolidator_staged_rows: Arc::new(AtomicU64::new(0)),
            cancel: Arc::new(AtomicBool::new(false)),
            #[cfg(any(test, feature = "test-hooks"))]
            test_op_hooks: None,
        }
    }

    /// Keep all state in RAM, charged to `pool`. Temporary work of a step still uses this
    /// factory's own memory and may spill, until [`Self::seal_ram_only`]. That lets a view read
    /// tables larger than its limit while it is created.
    #[doc(hidden)]
    pub fn with_ram_only_state(mut self, pool: Arc<MemoryManager>) -> Self {
        let spill = SpillManager::refusing(Arc::clone(self.spill.fd_pool()), Arc::clone(&pool));
        self.state = Some(StatePlacement {
            memory: pool,
            spill: Arc::new(spill),
        });
        self
    }

    /// From now on, temporary work uses the pool of the state too and creates no files.
    pub(crate) fn seal_ram_only(&mut self) {
        if let Some(state) = &self.state {
            self.memory = Arc::clone(&state.memory);
            self.spill = Arc::clone(&state.spill);
            // The pool is the only limit.
            self.mem_budget_bytes = state.memory.limit_bytes();
        }
    }

    /// Whether temporary work of this factory must stay in RAM.
    pub(crate) fn is_ram_only(&self) -> bool {
        self.spill.is_refusing()
    }

    /// Run one stateful operator step labelled `label`, through the test hook if armed.
    #[inline]
    pub(crate) fn run_op_step<T>(
        &self,
        label: &'static str,
        step: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        #[cfg(any(test, feature = "test-hooks"))]
        let hooked = self
            .test_op_hooks
            .as_ref()
            .is_some_and(|h| h.run(label, &self.cancel));
        #[cfg(not(any(test, feature = "test-hooks")))]
        let _ = label;
        let out = step();
        #[cfg(any(test, feature = "test-hooks"))]
        if hooked {
            self.test_op_hooks
                .as_ref()
                .unwrap()
                .finish(matches!(out, Err(Error::Cancelled)));
        }
        out
    }

    /// Use `cancel` as the cancellation token of everything this factory creates.
    pub fn with_cancellation(mut self, cancel: Arc<AtomicBool>) -> Self {
        self.cancel = cancel;
        self
    }

    /// The shared cancellation token (see [`Self::with_cancellation`]).
    #[inline]
    pub fn cancelled(&self) -> &AtomicBool {
        &self.cancel
    }

    /// A shared handle to the cancellation token.
    #[inline]
    pub fn cancellation(&self) -> &Arc<AtomicBool> {
        &self.cancel
    }

    /// Return [`Error::Cancelled`] once the token is set.
    #[inline]
    pub fn check_cancelled(&self) -> Result<()> {
        if self.cancel.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    /// Use `bytes` (clamped to at least `MIN_TARGET_BATCH_BYTES`) as the per-chunk byte target.
    pub fn with_target_batch_bytes(mut self, bytes: usize) -> Self {
        self.target_batch_bytes = bytes.max(crate::exec::MIN_TARGET_BATCH_BYTES);
        self
    }

    /// Bounded-execution context for DBSP operators driven by this factory.
    pub(crate) fn op_context<'a>(&'a self, cancelled: &'a AtomicBool) -> OpContext<'a> {
        OpContext::from_engine(
            &self.memory,
            &self.spill,
            self.exec_stats.as_deref(),
            cancelled,
            self.target_batch_size,
            self.target_batch_bytes,
            0,
        )
    }

    /// Attach a per-statement / per-commit [`AtomicExecutionStats`] accumulator so spines
    /// created by this factory also credit `ExecutionStats::spine_compactions`.
    pub fn with_exec_stats(mut self, stats: Arc<AtomicExecutionStats>) -> Self {
        self.exec_stats = Some(stats);
        self
    }

    /// Total intermediate rows staged into [`DeltaConsolidator`]s created by this factory.
    #[inline]
    pub fn consolidator_staged_rows(&self) -> u64 {
        self.consolidator_staged_rows.load(Ordering::Relaxed)
    }

    /// Reset the consolidator intermediate row counter (for diagnostics and tests).
    #[inline]
    pub fn reset_consolidator_staged_rows(&self) {
        self.consolidator_staged_rows.store(0, Ordering::Relaxed);
    }

    /// Create a persistent/stateful [`ColumnarSpine`] owned by an operator.
    pub fn create_spine(&self, schema: SchemaRef, key_spec: SpineKeySpec) -> Result<ColumnarSpine> {
        let backing = match &self.dir_root {
            Some(root) => {
                let idx = self.next_dir_spine_idx.fetch_add(1, Ordering::Relaxed);
                SpineBacking::Directory {
                    dir: root.join(format!("spine_{idx}")),
                    next_run_id: Arc::new(AtomicU64::new(1)),
                    fd_pool: Arc::clone(self.spill.fd_pool()),
                }
            }
            None => SpineBacking::ephemeral(Arc::clone(
                self.state.as_ref().map_or(&self.spill, |s| &s.spill),
            )),
        };
        let (memory, budget) = match &self.state {
            Some(state) => (&state.memory, state.memory.limit_bytes()),
            None => (&self.memory, self.mem_budget_bytes),
        };
        let mut spine = ColumnarSpine::new(
            schema,
            key_spec,
            budget,
            Arc::clone(memory),
            backing,
            self.target_batch_size,
            self.global_compactions.clone(),
        )?;
        spine.set_exec_stats(self.exec_stats.clone());
        spine.set_cancellation(Arc::clone(&self.cancel));
        Ok(spine)
    }

    /// Create a temporary ephemeral [`ColumnarSpine`] (always spill-backed, never under
    /// `dir_root`) for step-local state such as nested fixed-point exclusion sets.
    pub fn create_temp_spine(
        &self,
        schema: SchemaRef,
        key_spec: SpineKeySpec,
    ) -> Result<ColumnarSpine> {
        let mut spine = ColumnarSpine::new(
            schema,
            key_spec,
            self.mem_budget_bytes,
            Arc::clone(&self.memory),
            SpineBacking::ephemeral(Arc::clone(&self.spill)),
            self.target_batch_size,
            self.global_compactions.clone(),
        )?;
        spine.set_exec_stats(self.exec_stats.clone());
        spine.set_cancellation(Arc::clone(&self.cancel));
        Ok(spine)
    }

    /// Create a temporary ephemeral [`DeltaConsolidator`] for intermediate or output deltas.
    pub fn create_temp_consolidator(&self, schema: SchemaRef) -> DeltaConsolidator {
        DeltaConsolidator::new(schema, self)
    }

    /// Construct an empty [`SpineSnapshot`] sharing this factory's memory manager & batch size.
    pub fn empty_snapshot(&self, schema: SchemaRef) -> SpineSnapshot {
        SpineSnapshot::empty(schema, Arc::clone(&self.memory), self.target_batch_size)
    }

    /// Build an [`ExecutionConfig`] matching this factory's memory/batch settings for shared
    /// pipeline spill evaluators (`WindowPartition`).
    pub fn exec_config(&self) -> ExecutionConfig {
        let limit = self.memory.limit_bytes();
        let trigger = self.memory.spill_trigger_bytes();
        let ratio = (trigger as f64 / limit.max(1) as f64).clamp(0.01, 1.0);
        ExecutionConfig {
            memory_limit_bytes: limit,
            spill_trigger_ratio: ratio,
            spill_dir: None,
            max_spill_bytes: None,
            worker_threads: 1,
            target_batch_size: self.target_batch_size,
            // `ExecutionConfig::validate` rejects targets below `MIN_TARGET_BATCH_BYTES`.
            target_batch_bytes: self
                .target_batch_bytes
                .min(limit.max(1))
                .max(crate::exec::MIN_TARGET_BATCH_BYTES),
            cursor_chunk_leaves: 64,
            spine_mem_budget_bytes: self.mem_budget_bytes,
            view_checkpoint_delta_bytes: 0,
            in_memory_view_budget_bytes: 0,
            in_memory_view_user_budget_bytes: 0,
            in_memory_view_default_limit_bytes: crate::exec::DEFAULT_IN_MEMORY_VIEW_LIMIT_BYTES,
            in_memory_view_default_limit_step_ms: 0,
            in_memory_view_user_limit_step_ms: 0,
            user_views_in_memory_only: false,
            max_recursion_rounds: self.max_recursion_rounds,
            max_recursion_rows: 0,
            recursive_lazy_build_threshold:
                crate::exec::pipeline::DEFAULT_RECURSIVE_LAZY_BUILD_THRESHOLD,
        }
    }
}

/// Columnar batch paired with exact `i128` row weights for wide intermediate Z-set terms
/// (such as join products exceeding `i64::MAX`) that may cancel before final `i64` emission.
#[derive(Debug, Clone)]
pub struct WideWeightedBatch {
    pub batch: ExecBatch,
    pub weights_i128: Vec<i128>,
}

impl WideWeightedBatch {
    pub fn new(batch: RecordBatch, weights_i128: Vec<i128>) -> Result<Self> {
        if batch.num_rows() != weights_i128.len() {
            return Err(Error::InvalidSchema(format!(
                "WideWeightedBatch row count {} != weights length {}",
                batch.num_rows(),
                weights_i128.len()
            )));
        }
        Ok(Self {
            batch: ExecBatch::new(batch),
            weights_i128,
        })
    }
}

#[inline]
fn split_i128(w: i128) -> (i64, u64) {
    ((w >> 64) as i64, w as u64)
}

#[inline]
fn join_i128(hi: i64, lo: u64) -> i128 {
    ((hi as i128) << 64) | i128::from(lo)
}

enum WideRun {
    InMemory {
        batch: ExecBatch,
        keys: Arc<EncodedKeys>,
        res: Arc<MemoryReservation>,
    },
    OnDisk(Arc<RunFileReader>),
}

impl WideRun {
    fn to_merge_source(&self) -> MergeRunSource {
        match self {
            WideRun::InMemory { batch, keys, res } => MergeRunSource::InMemoryShared {
                batch: batch.clone(),
                keys: Arc::clone(keys),
                owner: Arc::clone(res),
            },
            WideRun::OnDisk(reader) => MergeRunSource::OnDisk(Arc::clone(reader)),
        }
    }
}

struct KeyedRowStream {
    cursor: MergeCursor,
    batch: Option<ExecBatch>,
    keys: Option<OwnedEncodedKeys>,
    row: usize,
}

impl KeyedRowStream {
    fn new(cursor: MergeCursor, cancelled: &AtomicBool) -> Result<Self> {
        let mut s = Self {
            cursor,
            batch: None,
            keys: None,
            row: 0,
        };
        s.refill(cancelled)?;
        Ok(s)
    }

    fn refill(&mut self, cancelled: &AtomicBool) -> Result<()> {
        self.batch = None;
        self.keys = None;
        self.row = 0;
        while let Some((eb, keys)) = self.cursor.next_batch(cancelled)? {
            if eb.num_rows() > 0 {
                self.batch = Some(eb);
                self.keys = Some(keys);
                self.row = 0;
                return Ok(());
            }
        }
        Ok(())
    }

    #[inline]
    fn current_key(&self) -> Option<&[u8]> {
        self.keys.as_ref().map(|k| k.key_at(self.row))
    }

    #[inline]
    fn current_i64_weight(&self) -> i64 {
        self.batch
            .as_ref()
            .and_then(|eb| eb.weights_slice())
            .map_or(1, |ws| ws[self.row])
    }

    #[inline]
    fn current_wide_weight(&self, payload_cols: usize) -> i128 {
        let rb = &self.batch.as_ref().unwrap().batch;
        let hi = rb
            .column(payload_cols)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("__fdb_w_hi Int64Array")
            .value(self.row);
        let lo = rb
            .column(payload_cols + 1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("__fdb_w_lo UInt64Array")
            .value(self.row);
        join_i128(hi, lo)
    }

    /// Zero-copy 1-row slice of the payload columns (`0..payload_cols`) for the current row.
    fn slice_current_payload(&self, payload_schema: &SchemaRef) -> Result<RecordBatch> {
        let payload_cols = payload_schema.fields().len();
        if payload_cols == 0 {
            return zero_col_record_batch(Arc::clone(payload_schema), 1);
        }
        let rb = &self.batch.as_ref().unwrap().batch;
        let cols: Vec<ArrayRef> = (0..payload_cols)
            .map(|c| rb.column(c).slice(self.row, 1))
            .collect();
        Ok(RecordBatch::try_new(Arc::clone(payload_schema), cols)?)
    }

    fn advance(&mut self, cancelled: &AtomicBool) -> Result<()> {
        let n = self.batch.as_ref().map_or(0, ExecBatch::num_rows);
        self.row += 1;
        if self.row >= n {
            self.refill(cancelled)?;
        }
        Ok(())
    }
}

/// Concatenate non-empty strictly-sorted `(ExecBatch, OwnedEncodedKeys)` chunks into a single
/// [`MemSpineRun`] without re-encoding or re-sorting, spilling to a single sorted `.spine` run
/// if memory headroom is insufficient for concatenation.
fn package_sorted_consolidated_ram(
    schema: &SchemaRef,
    memory: &Arc<MemoryManager>,
    spill: &Arc<SpillManager>,
    target_batch_size: usize,
    mut batches: Vec<ExecBatch>,
    mut keys_vec: Vec<OwnedEncodedKeys>,
) -> Result<SpineSnapshot> {
    if batches.is_empty() {
        return Ok(SpineSnapshot::empty(
            Arc::clone(schema),
            Arc::clone(memory),
            target_batch_size,
        ));
    }
    if batches.len() == 1 {
        let eb = batches.pop().unwrap();
        let owned_keys = keys_vec.pop().unwrap();
        let (keys, key_res) = owned_keys.into_parts();
        let mut run_res =
            memory.reserve_with_kind("delta_consolidate_run", ReservationKind::Spine, None);
        if let Some(mut kr) = key_res {
            run_res.absorb(&mut kr);
        }
        let mem_run = MemSpineRun::from_sorted_consolidated(eb, keys, false, run_res)?;
        return Ok(SpineSnapshot::from_runs(
            Arc::clone(schema),
            vec![SpineRun::InMemory(mem_run)],
            Arc::clone(memory),
            target_batch_size,
        ));
    }

    let total_rows: usize = batches.iter().map(ExecBatch::num_rows).sum();
    let total_key_bytes: usize = keys_vec.iter().map(|k| k.bytes.len()).sum();
    let total_batch_bytes: usize = batches
        .iter()
        .map(exec_batch_memory_bytes)
        .fold(0usize, usize::saturating_add);
    let est_concat_bytes = total_batch_bytes
        .saturating_add(total_key_bytes)
        .saturating_add(total_rows.saturating_add(1).saturating_mul(4))
        .saturating_add(128);

    let mut run_res =
        memory.reserve_with_kind("delta_consolidate_run", ReservationKind::Spine, None);
    let can_concat_in_ram =
        total_key_bytes <= u32::MAX as usize && run_res.try_grow(est_concat_bytes).is_ok();
    if can_concat_in_ram {
        let rbs: Vec<RecordBatch> = batches.iter().map(|b| b.batch.clone()).collect();
        let mut ws = Vec::with_capacity(total_rows);
        for b in &batches {
            if let Some(s) = b.weights_slice() {
                ws.extend_from_slice(s);
            } else {
                ws.resize(ws.len() + b.num_rows(), 1);
            }
        }
        let rb = if schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(schema), ws.len())?
        } else {
            let c = stop::concat_batches(schema, &rbs)?;
            compact_owned_byte_view_record_batch(c)?
        };
        let combined_eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
        let mut combined_keys = EncodedKeys::with_capacity(total_rows, total_key_bytes);
        for ks in &keys_vec {
            for r in 0..ks.len() {
                combined_keys.push_key(ks.key_at(r))?;
            }
        }
        drop(rbs);
        drop(batches);
        drop(keys_vec);
        let mem_run =
            MemSpineRun::from_sorted_consolidated(combined_eb, combined_keys, false, run_res)?;
        return Ok(SpineSnapshot::from_runs(
            Arc::clone(schema),
            vec![SpineRun::InMemory(mem_run)],
            Arc::clone(memory),
            target_batch_size,
        ));
    }

    // Tight memory fallback: stream already-sorted, consolidated chunks directly into one disk run.
    drop(run_res);
    let writer_res =
        memory.reserve_with_kind("delta_consolidate_spill", ReservationKind::Spine, None);
    let opts = RunWriteOptions {
        sorted: true,
        has_weights: true,
        enable_bloom: false,
        sort_dirs: Vec::new(),
        bloom_extractor: BloomKeyExtractor::FullKey,
        expected_rows: 0,
        block_bytes: usize::MAX,
    };
    let mut writer = RunFileWriter::create_spine(
        spill,
        spill.alloc_spine_id(),
        1,
        Arc::clone(schema),
        opts,
        writer_res,
    )?;
    for (eb, ks) in batches.into_iter().zip(keys_vec) {
        writer.append_block(&eb, Some(ks.as_encoded_keys()), None)?;
    }
    let reader = writer.finish(None)?;
    Ok(SpineSnapshot::from_runs(
        Arc::clone(schema),
        vec![SpineRun::OnDisk(reader)],
        Arc::clone(memory),
        target_batch_size,
    ))
}

/// Bounded-memory, spill-capable full-row Z-set delta consolidator.
///
/// Accumulates signed batches in `i128`, cancels opposing weights, discards zero-weight rows,
/// validates final `i64` output weights, and produces a replayable [`SpineSnapshot`] (in-memory
/// when small, spill-backed when oversized).
///
/// Weights exceeding `i64` (such as wide intermediate join products) are stored as single rows
/// with `(w_hi: i64, w_lo: u64)` columns in spillable sorted runs rather than expanded into
/// `|w| / i64::MAX` physical row copies, so cancelling wide pairs stage `O(1)` intermediate rows.
pub struct DeltaConsolidator {
    spine: ColumnarSpine,
    schema: SchemaRef,
    memory: Arc<MemoryManager>,
    spill: Arc<SpillManager>,
    mem_budget_bytes: usize,
    target_batch_size: usize,
    target_batch_bytes: usize,
    pushed_any: bool,
    total_abs_weight: u128,
    wide_schema: Option<SchemaRef>,
    wide_runs: Vec<WideRun>,
    wide_mem_bytes: usize,
    staged_rows_written: u64,
    factory_staged_rows: Option<Arc<AtomicU64>>,
}

impl DeltaConsolidator {
    pub(crate) fn new(schema: SchemaRef, factory: &SpineFactory) -> Self {
        let backing = SpineBacking::ephemeral(Arc::clone(&factory.spill));
        let mut spine = ColumnarSpine::new(
            Arc::clone(&schema),
            SpineKeySpec::FullRow,
            factory.mem_budget_bytes,
            Arc::clone(&factory.memory),
            backing,
            factory.target_batch_size,
            None,
        )
        .expect("FullRow SpineKeySpec is always valid");
        spine.set_enable_bloom(false);
        spine.set_cancellation(Arc::clone(&factory.cancel));
        Self {
            spine,
            schema,
            memory: Arc::clone(&factory.memory),
            spill: Arc::clone(&factory.spill),
            mem_budget_bytes: factory.mem_budget_bytes,
            target_batch_size: factory.target_batch_size,
            target_batch_bytes: factory.target_batch_bytes,
            pushed_any: false,
            total_abs_weight: 0,
            wide_schema: None,
            wide_runs: Vec::new(),
            wide_mem_bytes: 0,
            staged_rows_written: 0,
            factory_staged_rows: Some(Arc::clone(&factory.consolidator_staged_rows)),
        }
    }

    #[inline]
    fn record_staged_rows(&mut self, rows: u64) {
        if rows == 0 {
            return;
        }
        self.staged_rows_written = self.staged_rows_written.saturating_add(rows);
        if let Some(ref counter) = self.factory_staged_rows {
            counter.fetch_add(rows, Ordering::Relaxed);
        }
    }

    /// Total intermediate rows staged into this consolidator across both narrow and wide paths.
    #[inline]
    pub fn staged_rows_written(&self) -> u64 {
        self.staged_rows_written
    }

    fn wide_schema(&mut self) -> SchemaRef {
        if let Some(ref s) = self.wide_schema {
            return Arc::clone(s);
        }
        let mut fields: Vec<Field> = self
            .schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new("__fdb_w_hi", ArrowDataType::Int64, false));
        fields.push(Field::new("__fdb_w_lo", ArrowDataType::UInt64, false));
        let ws = Arc::new(Schema::new(fields));
        self.wide_schema = Some(Arc::clone(&ws));
        ws
    }

    /// Push a weighted `ExecBatch` into the consolidator (spilling automatically if large).
    pub fn push_batch(&mut self, batch: &ExecBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.spine.insert_delta(batch)?;
        self.pushed_any = true;
        self.record_staged_rows(batch.num_rows() as u64);
        if let Some(ws) = batch.weights_slice() {
            for &w in ws {
                self.total_abs_weight = self
                    .total_abs_weight
                    .saturating_add(u128::from(w.unsigned_abs()));
            }
        } else {
            self.total_abs_weight = self
                .total_abs_weight
                .saturating_add(batch.num_rows() as u128);
        }
        Ok(())
    }

    /// Push a [`WideWeightedBatch`] whose rows carry exact `i128` weights.
    pub fn push_wide_batch(&mut self, batch: WideWeightedBatch) -> Result<()> {
        // Keep the input owner alive across all conversion chunks.
        self.push_wide_weighted_batch(batch.batch.batch.clone(), &batch.weights_i128)
    }

    /// Push a single weighted `RecordBatch` whose rows carry exact `i128` weights.
    ///
    /// Takes the fast `i64` spine path whenever every non-zero weight fits in `i64`. When any
    /// weight exceeds `i64`, consolidates the batch in `i128` and stages wide rows as 1 row each
    /// with `(i64, u64)` weight columns so cancelling wide pairs execute in `O(1)` intermediate rows.
    pub fn push_wide_weighted_batch(&mut self, rb: RecordBatch, weights: &[i128]) -> Result<()> {
        let n = rb.num_rows();
        if n == 0 {
            return Ok(());
        }
        if n != weights.len() {
            return Err(Error::InvalidSchema(format!(
                "push_wide_weighted_batch row count {n} != weights length {}",
                weights.len()
            )));
        }
        let _scope = admission_scope("delta_consolidator", "wide_conversion");
        // Sorted row keys (including escaping), positions, exact weight columns and the
        // encoded output can coexist. Reserve before constructing any of these builders.
        let template = self.memory.reserve_with_kind(
            "consolidator_wide_conversion",
            ReservationKind::Spine,
            None,
        );
        let mut workspace = SpillWorkspace::new(&template, "consolidator_wide_workspace");
        let row_bytes = spill_gather_max_row_bytes(&rb)
            .saturating_mul(8)
            .saturating_add(192);
        let budget = (self.memory.limit_bytes() / 8).min(self.target_batch_bytes);
        let mut rows = (budget / row_bytes.max(1))
            .clamp(1, n)
            .min(self.target_batch_size.max(1));
        let metadata = rb.num_columns().saturating_add(3).saturating_mul(384);
        let mut start = 0;
        while start < n {
            let count = rows.min(n - start);
            let convert = row_bytes.saturating_mul(count).saturating_add(metadata);
            // The converted chunk and its sort/gather or encode can overlap.
            let required = convert.saturating_add(row_bytes).saturating_add(metadata);
            if !workspace.ensure(required)? {
                if count > 1 {
                    rows = count.div_ceil(2);
                    continue;
                }
                return Err(self.memory.refusal(workspace.shortfall(required)));
            }
            workspace.drain(|| {
                let mut conversion = template.sibling("consolidator_wide_conversion");
                conversion.try_grow(convert)?;
                self.push_wide_chunk(rb.slice(start, count), &weights[start..start + count])
            })?;
            start += count;
        }
        Ok(())
    }

    fn push_wide_chunk(&mut self, rb: RecordBatch, weights: &[i128]) -> Result<()> {
        let n = rb.num_rows();
        let mut fast_all_fit = true;
        for &w in weights {
            if w != 0 && i64::try_from(w).is_err() {
                fast_all_fit = false;
                break;
            }
        }
        if fast_all_fit {
            let ws: Vec<i64> = weights.iter().map(|&w| w as i64).collect();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
            return self.push_batch(&eb);
        }

        self.pushed_any = true;
        let row_keys = encode_row_key_columns(&rb)?;
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_unstable_by(|&a, &b| row_keys[a].cmp(&row_keys[b]));

        let mut i64_indices: Vec<u32> = Vec::new();
        let mut i64_ws: Vec<i64> = Vec::new();
        let mut wide_indices: Vec<u32> = Vec::new();
        let mut wide_hi: Vec<i64> = Vec::new();
        let mut wide_lo: Vec<u64> = Vec::new();
        let mut wide_keys: Vec<Vec<u8>> = Vec::new();

        let mut pos = 0usize;
        while pos < order.len() {
            let rep = order[pos];
            let rep_key = &row_keys[rep];
            let mut sum = 0i128;
            while pos < order.len() && row_keys[order[pos]] == *rep_key {
                sum = sum
                    .checked_add(weights[order[pos]])
                    .ok_or_else(|| Error::SqlExec("Z-set delta weight overflow".into()))?;
                pos += 1;
            }
            if sum == 0 {
                continue;
            }
            self.total_abs_weight = self.total_abs_weight.saturating_add(sum.unsigned_abs());
            if let Ok(w64) = i64::try_from(sum) {
                i64_indices.push(rep as u32);
                i64_ws.push(w64);
            } else {
                let (hi, lo) = split_i128(sum);
                wide_indices.push(rep as u32);
                wide_hi.push(hi);
                wide_lo.push(lo);
                wide_keys.push(rep_key.clone());
            }
        }

        if !i64_indices.is_empty() {
            let sub_rb = take_rows_compact(&self.schema, &rb, &i64_indices)?;
            let eb = ExecBatch::with_weights(sub_rb, Int64Array::from(i64_ws))?;
            self.push_batch(&eb)?;
        }

        if !wide_indices.is_empty() {
            self.stage_sorted_wide_rows(&rb, &wide_indices, wide_hi, wide_lo, &wide_keys)?;
        }
        Ok(())
    }

    /// Stage sorted wide-weight rows in byte-bounded chunks. Each chunk's gathered copy,
    /// weight columns and keys are admitted before they are materialized (`F-006`); a refused
    /// single row fails without allocating.
    fn stage_sorted_wide_rows(
        &mut self,
        rb: &RecordBatch,
        indices: &[u32],
        w_hi: Vec<i64>,
        w_lo: Vec<u64>,
        sorted_keys: &[Vec<u8>],
    ) -> Result<()> {
        let chunk_budget = (self.memory.limit_bytes() / 4)
            .min(self.target_batch_bytes)
            .max(1);
        let row_bytes = |i: usize| {
            spill_gather_row_bytes(rb, indices[i] as usize)
                .saturating_add(2 * size_of::<i64>())
                .saturating_add(sorted_keys[i].len())
                .saturating_add(size_of::<u32>())
        };
        let mut start = 0usize;
        while start < indices.len() {
            let mut end = start;
            let mut bytes = 0usize;
            while end < indices.len() {
                let next = row_bytes(end);
                if end > start && bytes.saturating_add(next) > chunk_budget {
                    break;
                }
                bytes = bytes.saturating_add(next);
                end += 1;
            }
            let mut stage_res = self.memory.reserve_with_kind(
                "consolidator_wide_stage",
                ReservationKind::Spine,
                None,
            );
            loop {
                match stage_res.try_grow(bytes) {
                    Ok(_) => break,
                    Err(Error::MemoryLimitExceeded { .. }) if end - start > 1 => {
                        end = start + (end - start) / 2;
                        bytes = (start..end).map(row_bytes).fold(0, usize::saturating_add);
                    }
                    Err(err) => return Err(err),
                }
            }
            self.stage_wide_chunk(
                rb,
                &indices[start..end],
                &w_hi[start..end],
                &w_lo[start..end],
                &sorted_keys[start..end],
                stage_res,
            )?;
            start = end;
        }
        Ok(())
    }

    fn stage_wide_chunk(
        &mut self,
        rb: &RecordBatch,
        indices: &[u32],
        w_hi: &[i64],
        w_lo: &[u64],
        sorted_keys: &[Vec<u8>],
        mut stage_res: MemoryReservation,
    ) -> Result<()> {
        let wide_schema = self.wide_schema();
        let payload_rb = take_rows_compact(&self.schema, rb, indices)?;
        let mut cols: Vec<ArrayRef> = Vec::with_capacity(self.schema.fields().len() + 2);
        cols.extend(payload_rb.columns().iter().cloned());
        cols.push(Arc::new(Int64Array::from(w_hi.to_vec())));
        cols.push(Arc::new(UInt64Array::from(w_lo.to_vec())));
        let wide_rb = RecordBatch::try_new(Arc::clone(&wide_schema), cols)?;
        let keys = EncodedKeys::from_row_keys(sorted_keys)?;
        let wide_eb = ExecBatch::new(wide_rb);
        let n = wide_eb.num_rows() as u64;
        let run_bytes = exec_batch_memory_bytes(&wide_eb).saturating_add(keys.memory_bytes());
        if self.wide_mem_bytes.saturating_add(run_bytes) <= self.mem_budget_bytes
            && !self.memory.should_spill()
            && stage_res.resize(run_bytes).is_ok()
        {
            self.wide_mem_bytes = self.wide_mem_bytes.saturating_add(run_bytes);
            self.wide_runs.push(WideRun::InMemory {
                batch: wide_eb,
                keys: Arc::new(keys),
                res: Arc::new(stage_res),
            });
            self.record_staged_rows(n);
            return Ok(());
        }

        // The admitted staging charge stays on the chunk until it has been written.
        let writer_res =
            self.memory
                .reserve_with_kind("consolidator_wide_spill", ReservationKind::Spine, None);
        let opts = RunWriteOptions {
            sorted: true,
            has_weights: false,
            enable_bloom: false,
            sort_dirs: Vec::new(),
            bloom_extractor: BloomKeyExtractor::FullKey,
            expected_rows: 0,
            block_bytes: usize::MAX,
        };
        let mut writer = RunFileWriter::create_spine(
            &self.spill,
            self.spill.alloc_spine_id(),
            1,
            wide_schema,
            opts,
            writer_res,
        )?;
        writer.append_block(&wide_eb, Some(&keys), None)?;
        let reader = writer.finish(None)?;
        drop(wide_eb);
        drop(stage_res);
        self.wide_runs.push(WideRun::OnDisk(reader));
        self.record_staged_rows(n);
        Ok(())
    }

    /// Only surviving join candidates need a representable output weight.
    /// Keep normal rows on the vector filter path. For a potential overflow,
    /// compare the fully consolidated candidate before reporting an error.
    fn finish_candidates(
        self,
        predicate: &crate::exec::vec_expr::VecExpr,
    ) -> Result<SpineSnapshot> {
        if self.total_abs_weight <= i64::MAX as u128 && self.wide_runs.is_empty() {
            return self.finish();
        }
        self.finish_with_wide_runs(Some(predicate))
    }

    fn finish_with_wide_runs(
        mut self,
        overflow_filter: Option<&crate::exec::vec_expr::VecExpr>,
    ) -> Result<SpineSnapshot> {
        let cancelled = self.spine.cancellation();
        let wide_schema = self.wide_schema();
        let payload_cols = self.schema.fields().len();

        // Stream A: narrow `self.spine` (if non-empty), keeping split pieces unvalidated so
        // cancellation against `wide_runs` happens in exact `i128`.
        let mut stream_a = {
            let snap = self.spine.snapshot();
            if snap.is_physically_empty() {
                drop(snap);
                None
            } else {
                let has_disk = snap.runs().iter().any(|r| matches!(r, SpineRun::OnDisk(_)));
                let sources = if !self.spine.is_ram_only()
                    && (has_disk || snap.run_count() > 8 || self.memory.should_spill())
                {
                    drop(snap);
                    match self.spine.compact_into_single_disk_run(true)? {
                        Some(reader) => vec![MergeRunSource::OnDisk(reader)],
                        None => Vec::new(),
                    }
                } else {
                    let srcs: Vec<MergeRunSource> = snap
                        .runs()
                        .iter()
                        .filter(|r| !r.is_empty())
                        .map(SpineRun::to_merge_source)
                        .collect();
                    drop(snap);
                    srcs
                };
                if sources.is_empty() {
                    None
                } else {
                    let cursor = MergeCursor::new(
                        Arc::clone(&self.schema),
                        sources,
                        MergeMode::SpineConsolidate {
                            split_overflow_pieces: true,
                        },
                        self.target_batch_size,
                        self.memory.reserve_with_kind(
                            "delta_wide_merge_narrow",
                            ReservationKind::Spine,
                            None,
                        ),
                    )?;
                    Some(KeyedRowStream::new(cursor, &cancelled)?)
                }
            }
        };

        // Stream B: wide `i128` runs in sorted `FullRow(payload)` key order.
        let mut wide_mem_sources = Vec::new();
        let mut wide_disk_runs = Vec::new();
        for run in self.wide_runs.drain(..) {
            match run {
                WideRun::InMemory { .. } => wide_mem_sources.push(run.to_merge_source()),
                WideRun::OnDisk(r) => wide_disk_runs.push(r),
            }
        }
        // None in a RAM-only step.
        if wide_disk_runs.len() > 16 {
            let dummy_stats = AtomicExecutionStats::default();
            wide_disk_runs = reduce_sorted_runs(
                wide_disk_runs,
                &wide_schema,
                &[],
                MergeMode::RawSort,
                16,
                self.target_batch_size,
                0,
                &self.memory,
                &self.spill,
                &dummy_stats,
                &cancelled,
            )?;
        }
        let mut wide_sources = wide_mem_sources;
        wide_sources.extend(wide_disk_runs.into_iter().map(MergeRunSource::OnDisk));
        let mut stream_b = {
            let cursor = MergeCursor::new(
                wide_schema,
                wide_sources,
                MergeMode::RawSort,
                self.target_batch_size,
                self.memory.reserve_with_kind(
                    "delta_wide_merge_wide",
                    ReservationKind::Spine,
                    None,
                ),
            )?;
            KeyedRowStream::new(cursor, &cancelled)?
        };

        // 2-way lockstep merge summing exact `i128` weights per key, cancelling zeros, and
        // narrowing surviving weights to `i64` once at final emission.
        let max_block = (self.memory.limit_bytes() / 16).clamp(32 * 1024, 256 * 1024);
        let mut out_rbs: Vec<RecordBatch> = Vec::new();
        let mut out_ws: Vec<i64> = Vec::new();
        let mut out_keys = EncodedKeys::new();
        let mut out_bytes = 0usize;

        let mut ram_batches: Vec<ExecBatch> = Vec::new();
        let mut ram_keys: Vec<OwnedEncodedKeys> = Vec::new();
        let mut ram_bytes = 0usize;
        let mut disk_writer: Option<RunFileWriter> = None;

        let flush_chunk = |out_rbs: &mut Vec<RecordBatch>,
                           out_ws: &mut Vec<i64>,
                           out_keys: &mut EncodedKeys,
                           out_bytes: &mut usize,
                           ram_batches: &mut Vec<ExecBatch>,
                           ram_keys: &mut Vec<OwnedEncodedKeys>,
                           ram_bytes: &mut usize,
                           disk_writer: &mut Option<RunFileWriter>,
                           schema: &SchemaRef,
                           memory: &Arc<MemoryManager>,
                           spill: &Arc<SpillManager>,
                           mem_budget_bytes: usize|
         -> Result<()> {
            if out_ws.is_empty() {
                return Ok(());
            }
            let ws = std::mem::take(out_ws);
            let ks = std::mem::take(out_keys);
            let rbs = std::mem::take(out_rbs);
            *out_bytes = 0;

            let rb = if schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(schema), ws.len())?
            } else if rbs.len() == 1 {
                compact_owned_byte_view_record_batch(rbs.into_iter().next().unwrap())?
            } else {
                let c = stop::concat_batches(schema, &rbs)?;
                compact_owned_byte_view_record_batch(c)?
            };
            let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
            let eb_bytes = exec_batch_memory_bytes(&eb);
            let ks_bytes = ks.memory_bytes();

            let must_spill = disk_writer.is_some()
                || ram_bytes.saturating_add(eb_bytes).saturating_add(ks_bytes) > mem_budget_bytes
                || memory.should_spill();

            if !must_spill {
                let mut eb_res =
                    memory.reserve_with_kind("delta_wide_out_batch", ReservationKind::Spine, None);
                let mut ks_res =
                    memory.reserve_with_kind("delta_wide_out_keys", ReservationKind::Spine, None);
                if eb_res.try_grow(eb_bytes).is_ok() && ks_res.try_grow(ks_bytes).is_ok() {
                    *ram_bytes = ram_bytes.saturating_add(eb_bytes).saturating_add(ks_bytes);
                    ram_batches.push(eb.attach_reservation(eb_res));
                    ram_keys.push(OwnedEncodedKeys::with_reservation(ks, ks_res));
                    return Ok(());
                }
            }

            if disk_writer.is_none() {
                let opts = RunWriteOptions {
                    sorted: true,
                    has_weights: true,
                    enable_bloom: false,
                    sort_dirs: Vec::new(),
                    bloom_extractor: BloomKeyExtractor::FullKey,
                    expected_rows: 0,
                    block_bytes: usize::MAX,
                };
                let mut w = RunFileWriter::create_spine(
                    spill,
                    spill.alloc_spine_id(),
                    1,
                    Arc::clone(schema),
                    opts,
                    memory.reserve_with_kind("delta_wide_out_spill", ReservationKind::Spine, None),
                )?;
                for (prev_eb, prev_ks) in ram_batches.drain(..).zip(ram_keys.drain(..)) {
                    w.append_block(&prev_eb, Some(prev_ks.as_encoded_keys()), None)?;
                }
                *ram_bytes = 0;
                *disk_writer = Some(w);
            }
            disk_writer
                .as_mut()
                .unwrap()
                .append_block(&eb, Some(&ks), None)?;
            Ok(())
        };

        loop {
            let ka = stream_a.as_ref().and_then(KeyedRowStream::current_key);
            let kb = stream_b.current_key();
            let pick_a = match (ka, kb) {
                (None, None) => break,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some(a), Some(b)) => a.cmp(b) != CmpOrdering::Greater,
            };

            let (min_key, rep_slice) = if pick_a {
                let sa = stream_a.as_ref().unwrap();
                (
                    sa.current_key().unwrap().to_vec(),
                    sa.slice_current_payload(&self.schema)?,
                )
            } else {
                (
                    stream_b.current_key().unwrap().to_vec(),
                    stream_b.slice_current_payload(&self.schema)?,
                )
            };

            let mut sum = 0i128;
            if let Some(ref mut sa) = stream_a {
                while sa.current_key() == Some(min_key.as_slice()) {
                    sum = sum
                        .checked_add(i128::from(sa.current_i64_weight()))
                        .ok_or_else(|| Error::SqlExec("Z-set delta weight overflow".into()))?;
                    sa.advance(&cancelled)?;
                }
            }
            while stream_b.current_key() == Some(min_key.as_slice()) {
                sum = sum
                    .checked_add(stream_b.current_wide_weight(payload_cols))
                    .ok_or_else(|| Error::SqlExec("Z-set delta weight overflow".into()))?;
                stream_b.advance(&cancelled)?;
            }

            if sum == 0 {
                continue;
            }
            let final_w = match i64::try_from(sum) {
                Ok(weight) => weight,
                Err(_)
                    if let Some(pred) = overflow_filter
                        && !pred.eval_bool_mask(&rep_slice, &[])?.value(0) =>
                {
                    continue;
                }
                Err(_) => {
                    return Err(Error::SqlExec(format!(
                        "Z-set delta weight overflow: {sum}"
                    )));
                }
            };

            let row_bytes = spill_gather_row_bytes(&rep_slice, 0)
                .saturating_add(min_key.len())
                .saturating_add(16);
            if !self.schema.fields().is_empty() {
                out_rbs.push(compact_owned_byte_view_record_batch(rep_slice)?);
            }
            out_ws.push(final_w);
            out_keys.push_key(&min_key)?;
            out_bytes = out_bytes.saturating_add(row_bytes);

            if out_ws.len() >= self.target_batch_size || out_bytes >= max_block {
                flush_chunk(
                    &mut out_rbs,
                    &mut out_ws,
                    &mut out_keys,
                    &mut out_bytes,
                    &mut ram_batches,
                    &mut ram_keys,
                    &mut ram_bytes,
                    &mut disk_writer,
                    &self.schema,
                    &self.memory,
                    &self.spill,
                    self.mem_budget_bytes,
                )?;
            }
        }

        flush_chunk(
            &mut out_rbs,
            &mut out_ws,
            &mut out_keys,
            &mut out_bytes,
            &mut ram_batches,
            &mut ram_keys,
            &mut ram_bytes,
            &mut disk_writer,
            &self.schema,
            &self.memory,
            &self.spill,
            self.mem_budget_bytes,
        )?;
        drop(stream_a);
        drop(stream_b);

        if let Some(writer) = disk_writer {
            let reader = writer.finish(None)?;
            if reader.row_count() == 0 {
                return Ok(SpineSnapshot::empty(
                    self.schema,
                    self.memory,
                    self.target_batch_size,
                ));
            }
            return Ok(SpineSnapshot::from_runs(
                self.schema,
                vec![SpineRun::OnDisk(reader)],
                self.memory,
                self.target_batch_size,
            ));
        }

        package_sorted_consolidated_ram(
            &self.schema,
            &self.memory,
            &self.spill,
            self.target_batch_size,
            ram_batches,
            ram_keys,
        )
    }

    /// Finalize consolidation: eliminate zero-weight rows, validate final `i64` weights, and
    /// return an immutable, constant-time cloneable [`SpineSnapshot`].
    pub fn finish(self) -> Result<SpineSnapshot> {
        if !self.pushed_any {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        if !self.wide_runs.is_empty() {
            return self.finish_with_wide_runs(None);
        }
        let snap = self.spine.snapshot();
        if snap.is_physically_empty() {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        // Fast path: a single run (in-memory or on-disk) when total absolute weight <= i64::MAX
        // is guaranteed already consolidated, zero-weight eliminated, and free of split pieces.
        if snap.run_count() == 1 && self.total_abs_weight <= i64::MAX as u128 {
            return Ok(snap);
        }
        if snap.run_count() == 1 {
            match &snap.runs()[0] {
                SpineRun::InMemory(mem) => {
                    let keys = mem.keys();
                    let all_distinct =
                        (1..keys.len()).all(|i| keys.key_at(i - 1) != keys.key_at(i));
                    if all_distinct {
                        return Ok(snap);
                    }
                }
                SpineRun::OnDisk(reader) => {
                    if !reader.has_split_pieces() {
                        return Ok(snap);
                    }
                }
            }
        }

        if self.spine.is_ram_only() {
            let merged = self.spine.merge_runs_in_ram(snap.runs(), false)?;
            return Ok(match merged {
                Some(run) => SpineSnapshot::from_runs(
                    self.schema,
                    vec![SpineRun::InMemory(run)],
                    self.memory,
                    self.target_batch_size,
                ),
                None => SpineSnapshot::empty(self.schema, self.memory, self.target_batch_size),
            });
        }

        // If any run has already spilled to disk (or memory pressure is active), delegate to
        // `ColumnarSpine::compact_into_single_disk_run(false)` which performs multi-pass fan-in
        // reduction and releases intermediate runs as each pass completes.
        let has_disk_runs = snap.runs().iter().any(|r| matches!(r, SpineRun::OnDisk(_)));
        if has_disk_runs || self.memory.should_spill() {
            drop(snap);
            return match self.spine.compact_into_single_disk_run(false)? {
                Some(reader) => Ok(SpineSnapshot::from_runs(
                    self.schema,
                    vec![SpineRun::OnDisk(reader)],
                    self.memory,
                    self.target_batch_size,
                )),
                None => Ok(SpineSnapshot::empty(
                    self.schema,
                    self.memory,
                    self.target_batch_size,
                )),
            };
        }

        // All-in-memory small delta consolidation path.
        let sources: Vec<MergeRunSource> = snap
            .runs()
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(SpineSnapshot::empty(
                self.schema,
                self.memory,
                self.target_batch_size,
            ));
        }
        let cancelled = self.spine.cancellation();
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("delta_consolidate_merge", ReservationKind::Spine, None),
        )?;

        let mut ram_batches: Vec<ExecBatch> = Vec::new();
        let mut ram_keys: Vec<OwnedEncodedKeys> = Vec::new();
        let mut ram_bytes = 0usize;
        let max_block = (self.memory.limit_bytes() / 16).clamp(32 * 1024, 256 * 1024);
        cursor.set_output_limit(max_block);
        let mut fell_back_to_disk = false;
        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            if eb.is_empty() {
                continue;
            }
            let added = exec_batch_memory_bytes(&eb).saturating_add(keys.memory_bytes());
            if ram_bytes.saturating_add(added) > self.mem_budget_bytes || self.memory.should_spill()
            {
                fell_back_to_disk = true;
                break;
            }
            ram_bytes = ram_bytes.saturating_add(added);
            ram_batches.push(eb);
            ram_keys.push(keys);
        }
        drop(cursor);
        if fell_back_to_disk {
            drop(ram_batches);
            drop(ram_keys);
            drop(snap);
            return match self.spine.compact_into_single_disk_run(false)? {
                Some(reader) => Ok(SpineSnapshot::from_runs(
                    self.schema,
                    vec![SpineRun::OnDisk(reader)],
                    self.memory,
                    self.target_batch_size,
                )),
                None => Ok(SpineSnapshot::empty(
                    self.schema,
                    self.memory,
                    self.target_batch_size,
                )),
            };
        }
        drop(snap);
        drop(self.spine);

        // Package already-sorted, consolidated `(ram_batches, ram_keys)` directly into a
        // `MemSpineRun` without creating a throwaway `ColumnarSpine` or re-sorting.
        package_sorted_consolidated_ram(
            &self.schema,
            &self.memory,
            &self.spill,
            self.target_batch_size,
            ram_batches,
            ram_keys,
        )
    }
}

/// Gather `indices` from `batch` and compact byte-view buffers (handling 0-column schemas cleanly).
pub(crate) fn take_rows_compact(
    schema: &SchemaRef,
    batch: &RecordBatch,
    indices: &[u32],
) -> Result<RecordBatch> {
    if indices.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(schema), indices.len());
    }
    let idx_arr = UInt32Array::from(indices.to_vec());
    let taken = take_record_batch(batch, &idx_arr)?;
    compact_owned_byte_view_record_batch(taken)
}

/// Align a `RecordBatch` to `target_schema` (matching exact field names, nullability, and
/// coercing column types when `UnionAll` branches differ in type, e.g. `Int32` vs `Int64`).
pub(crate) fn align_batch_schema(
    batch: RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if target_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(target_schema), n);
    }
    if batch.schema() == *target_schema {
        return Ok(batch);
    }
    if batch.num_columns() != target_schema.fields().len() {
        return Err(Error::InvalidSchema(format!(
            "cannot align batch with {} columns to target schema with {} columns",
            batch.num_columns(),
            target_schema.fields().len()
        )));
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for (col, field) in batch.columns().iter().zip(target_schema.fields().iter()) {
        if col.data_type() == field.data_type() {
            cols.push(Arc::clone(col));
        } else {
            let dt = arrow_type_to_fdb(field.data_type())?;
            let coerced = ColumnarValue::Array(Arc::clone(col)).into_array(n, dt)?;
            cols.push(coerced);
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(target_schema), cols)?)
}

/// Attach a uniform constant `weight` to an unweighted `ExecBatch`.
pub(crate) fn with_uniform_weight(batch: RecordBatch, weight: i64) -> Result<ExecBatch> {
    let n = batch.num_rows();
    let weights = Int64Array::from(vec![weight; n]);
    ExecBatch::with_weights(batch, weights)
}

/// Stateful chunked positive-weight expander: expands rows with `weight > 0` into unweighted
/// `ExecBatch`es bounded by both `chunk_size` rows and `max_chunk_bytes` (with pre-admission of
/// gathered copies into `MemoryManager` so wide rows with high multiplicity cannot bypass the cap).
pub(crate) struct PositiveWeightExpander {
    batch: Option<ExecBatch>,
    schema: SchemaRef,
    row_idx: usize,
    remaining_for_row: u64,
    chunk_size: usize,
    max_chunk_bytes: usize,
    res_template: MemoryReservation,
    all_unit_weights: bool,
}

impl PositiveWeightExpander {
    pub(crate) fn new(
        batch: ExecBatch,
        chunk_size: usize,
        max_chunk_bytes: usize,
        res_template: MemoryReservation,
    ) -> Self {
        let schema = batch.schema();
        let all_unit_weights = batch
            .weights_slice()
            .is_none_or(|ws| ws.iter().all(|&w| w == 1));
        let mut exp = Self {
            batch: Some(batch),
            schema,
            row_idx: 0,
            remaining_for_row: 0,
            chunk_size: chunk_size.max(1),
            max_chunk_bytes: max_chunk_bytes.max(1),
            res_template,
            all_unit_weights,
        };
        exp.advance_to_next_positive();
        exp
    }

    fn advance_to_next_positive(&mut self) {
        let Some(batch) = self.batch.as_ref() else {
            self.remaining_for_row = 0;
            return;
        };
        let n = batch.num_rows();
        let ws = batch.weights_slice();
        while self.row_idx < n {
            let w = ws.map_or(1i64, |s| s[self.row_idx]);
            if w > 0 {
                self.remaining_for_row = w as u64;
                return;
            }
            self.row_idx += 1;
        }
        self.remaining_for_row = 0;
    }

    /// Returns `true` when no positive-weight rows remain in this expander.
    #[inline]
    pub(crate) fn is_exhausted(&self) -> bool {
        self.batch.is_none() || self.remaining_for_row == 0
    }

    /// Return the next unweighted chunk (bounded by `chunk_size` rows and `max_chunk_bytes`), or
    /// `Ok(None)` when done.
    pub(crate) fn next_chunk(&mut self) -> Result<Option<ExecBatch>> {
        let n = match self.batch.as_ref() {
            Some(b) => b.num_rows(),
            None => return Ok(None),
        };
        if self.row_idx >= n {
            self.batch = None;
            return Ok(None);
        }

        // Fast path: all weights == 1 -> emit zero-copy slices preserving `BatchOwnership`.
        if self.all_unit_weights {
            let rb = &self.batch.as_ref().unwrap().batch;
            if self.row_idx == 0
                && n <= self.chunk_size
                && logical_record_batch_bytes(rb) <= self.max_chunk_bytes
            {
                let eb = self.batch.take().unwrap();
                self.row_idx = n;
                self.remaining_for_row = 0;
                return Ok(Some(ExecBatch::from_parts(eb.batch, None, eb.ownership)));
            }
            let start = self.row_idx;
            let mut len = 0usize;
            let mut acc_bytes = 0usize;
            while start + len < n && len < self.chunk_size {
                let row_bytes = spill_gather_row_bytes(rb, start + len).max(8);
                if len > 0 && acc_bytes.saturating_add(row_bytes) > self.max_chunk_bytes {
                    break;
                }
                acc_bytes = acc_bytes.saturating_add(row_bytes);
                len += 1;
            }
            let end = start + len;
            self.row_idx = end;
            if end >= n {
                let eb = self.batch.take().unwrap();
                self.remaining_for_row = 0;
                let sliced = eb.slice_owned(start, len);
                return Ok(Some(ExecBatch::from_parts(
                    sliced.batch,
                    None,
                    sliced.ownership,
                )));
            }
            self.remaining_for_row = 1;
            let sliced = self.batch.as_ref().unwrap().slice(start, len);
            return Ok(Some(ExecBatch::from_parts(
                sliced.batch,
                None,
                sliced.ownership,
            )));
        }

        let avail = self.res_template.available_bytes();
        let byte_cap = self.max_chunk_bytes.min(avail.saturating_div(2).max(1));
        let has_views = self.schema.fields().iter().any(|f| {
            matches!(
                f.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        });
        let mut max_take = self.chunk_size;
        loop {
            // Pass 1: size the chunk without allocating (`F-006`).
            let plan = self.plan_chunk(max_take, byte_cap, None);
            if plan.rows == 0 {
                self.batch = None;
                return Ok(None);
            }
            // Pass 2: admit the gathered copy, its index vector, and (for byte views) the
            // compaction copy before anything is allocated.
            let payload = if has_views {
                plan.bytes.saturating_mul(2)
            } else {
                plan.bytes
            };
            let need = payload
                .saturating_add(plan.rows.saturating_mul(size_of::<u32>()))
                .max(64);
            let mut chunk_res = self.res_template.sibling("positive_weight_expander");
            match chunk_res.try_grow(need) {
                Ok(_) => {}
                Err(Error::MemoryLimitExceeded { .. }) if plan.rows > 1 => {
                    max_take = (plan.rows / 2).max(1);
                    continue;
                }
                // A refused single row fails before any allocation.
                Err(err) => return Err(err),
            }
            // Pass 3: materialize exactly the admitted rows.
            let mut indices = Vec::with_capacity(plan.rows);
            let plan = self.plan_chunk(max_take, byte_cap, Some(&mut indices));
            self.row_idx = plan.next_row;
            self.remaining_for_row = plan.next_remaining;
            let rb =
                take_rows_compact(&self.schema, &self.batch.as_ref().unwrap().batch, &indices)?;
            drop(indices);
            if self.row_idx >= n {
                // Drop input batch early so its reservation is released before any alignment growth.
                self.batch = None;
            }
            let actual = record_batch_memory_bytes(&rb);
            chunk_res.resize(actual)?;
            return Ok(Some(ExecBatch::new(rb).attach_reservation(chunk_res)));
        }
    }

    /// Walk the expansion from the current position, bounded by `max_take` rows and `byte_cap`
    /// bytes (always at least one row). Pushes row indices into `out` when given; otherwise it
    /// allocates nothing.
    fn plan_chunk(
        &self,
        max_take: usize,
        byte_cap: usize,
        mut out: Option<&mut Vec<u32>>,
    ) -> ExpansionPlan {
        let mut plan = ExpansionPlan {
            rows: 0,
            bytes: 0,
            next_row: self.row_idx,
            next_remaining: self.remaining_for_row,
        };
        let Some(batch) = self.batch.as_ref() else {
            return plan;
        };
        let n = batch.num_rows();
        let ws = batch.weights_slice();
        let max_take = max_take.min(self.chunk_size).max(1);
        while plan.next_row < n && plan.rows < max_take {
            let row_bytes = spill_gather_row_bytes(&batch.batch, plan.next_row).max(8);
            if plan.rows > 0 && plan.bytes.saturating_add(row_bytes) > byte_cap {
                break;
            }
            let max_by_rows = max_take - plan.rows;
            let max_by_bytes =
                (byte_cap.saturating_sub(plan.bytes) / row_bytes).max(usize::from(plan.rows == 0));
            let take = (max_by_rows.min(max_by_bytes) as u64).min(plan.next_remaining);
            if take == 0 {
                break;
            }
            if let Some(out) = out.as_deref_mut() {
                out.extend(std::iter::repeat_n(plan.next_row as u32, take as usize));
            }
            plan.rows += take as usize;
            plan.bytes = plan
                .bytes
                .saturating_add((take as usize).saturating_mul(row_bytes));
            plan.next_remaining -= take;
            if plan.next_remaining == 0 {
                plan.next_row += 1;
                while plan.next_row < n {
                    let w = ws.map_or(1i64, |s| s[plan.next_row]);
                    if w > 0 {
                        plan.next_remaining = w as u64;
                        break;
                    }
                    plan.next_row += 1;
                }
            }
        }
        plan
    }
}

/// Rows, gathered bytes, and resume position of one planned expansion chunk.
struct ExpansionPlan {
    rows: usize,
    bytes: usize,
    next_row: usize,
    next_remaining: u64,
}

/// Extract column values at `row` from a `RecordBatch`.
#[doc(hidden)]
pub fn extract_row_values(batch: &RecordBatch, row: usize) -> Result<Vec<crate::types::Value>> {
    let mut out = Vec::with_capacity(batch.num_columns());
    for col in batch.columns() {
        out.push(crate::exec::batch::extract_value_at(col.as_ref(), row)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_alloc::AllocScope;
    use arrow_array::StringViewArray;

    fn wide_weighted_row(len: usize, weight: i64) -> ExecBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "s",
            ArrowDataType::Utf8View,
            false,
        )]));
        let value = "x".repeat(len);
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringViewArray::from(vec![value.as_str()]))],
        )
        .unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(vec![weight])).unwrap()
    }

    fn int_rows(values: &[i64]) -> ExecBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            false,
        )]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(values.to_vec()))])
            .unwrap();
        ExecBatch::new(rb)
    }

    /// A4: a factory's cancellation token reaches every spine and consolidator it creates.
    /// Once set, spine compaction (in memory and to disk), the flush-to-disk path and
    /// consolidation return `Error::Cancelled` instead of running to completion.
    #[test]
    fn cancellation_token_stops_spine_compaction_flush_and_consolidation() {
        let memory = Arc::new(MemoryManager::new(64 * 1024 * 1024, 0.75));
        let spill = Arc::new(SpillManager::ephemeral());
        let token = Arc::new(AtomicBool::new(false));
        let factory =
            SpineFactory::ephemeral(Arc::clone(&memory), Arc::clone(&spill), 1 << 20, 64, None)
                .with_cancellation(Arc::clone(&token));
        let schema = int_rows(&[]).schema();

        let mut spine = factory
            .create_spine(Arc::clone(&schema), SpineKeySpec::FullRow)
            .unwrap();
        for chunk in 0..3i64 {
            let values: Vec<i64> = (0..100).map(|i| (i * 3 + chunk) % 150).collect();
            spine.insert_delta(&int_rows(&values)).unwrap();
        }
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&schema));
        for chunk in 0..3i64 {
            let values: Vec<i64> = (0..100).map(|i| (i * 5 + chunk) % 120).collect();
            consolidator.push_batch(&int_rows(&values)).unwrap();
        }

        token.store(true, Ordering::Release);
        // Staging a delta that merges with existing runs.
        assert!(matches!(
            spine.insert_delta(&int_rows(&(0..100).collect::<Vec<_>>())),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            spine.flush_all_to_disk(false),
            Err(Error::Cancelled)
        ));
        assert!(matches!(
            spine.compact_into_single_disk_run(false),
            Err(Error::Cancelled)
        ));
        assert!(matches!(consolidator.finish(), Err(Error::Cancelled)));
    }

    #[test]
    fn wide_weight_conversion_refusal_preserves_the_unpublished_delta() {
        let memory = Arc::new(MemoryManager::new(256 * 1024, 0.75));
        let spill = Arc::new(SpillManager::ephemeral());
        let factory =
            SpineFactory::ephemeral(Arc::clone(&memory), Arc::clone(&spill), 32 * 1024, 64, None);
        let row = wide_weighted_row(4096, 1);
        let mut delta = factory.create_temp_consolidator(row.schema());
        let mut competitor = memory.reserve("wide_conversion_competitor", None);
        competitor.try_grow(memory.available_bytes()).unwrap();
        assert!(competitor.try_grow(1).is_err());
        let weight = i128::from(i64::MAX) + 1;
        assert!(matches!(
            delta.push_wide_weighted_batch(row.batch.clone(), &[weight]),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        assert!(!delta.pushed_any);
        assert_eq!(delta.staged_rows_written(), 0);
        assert_eq!(spill.active_file_count(), 0);
        drop(competitor);

        delta
            .push_wide_weighted_batch(row.batch.clone(), &[weight])
            .unwrap();
        delta
            .push_wide_weighted_batch(row.batch, &[-weight])
            .unwrap();
        let snapshot = delta.finish().unwrap();
        let cancelled = AtomicBool::new(false);
        let mut reader = snapshot.scan_all(&cancelled).unwrap();
        assert!(reader.next_payload_batch().unwrap().is_none());
        drop(reader);
        drop(snapshot);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(spill.active_file_count(), 0);
    }

    /// `F-006`: a weight-2 row whose single expansion cannot be admitted fails with
    /// `MemoryLimitExceeded` before anything is allocated, and expands once memory frees up.
    #[test]
    fn positive_weight_expander_refused_singleton_allocates_nothing() {
        let mgr = Arc::new(MemoryManager::new(64 * 1024, 0.9));
        let mut hog = mgr.reserve("hog", None);
        hog.try_grow(64 * 1024 - 30 * 1024).unwrap();
        let mut exp = PositiveWeightExpander::new(
            wide_weighted_row(20 * 1024, 2),
            1024,
            1 << 20,
            mgr.reserve_with_kind("expander", ReservationKind::Spine, None),
        );

        let scope = AllocScope::start();
        let refused = exp.next_chunk();
        let metrics = scope.snapshot();
        drop(scope);
        assert!(
            matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
            "{refused:?}"
        );
        assert_eq!(metrics.alloc_count, 0, "{metrics:?}");

        drop(hog);
        let mut rows = 0;
        while let Some(chunk) = exp.next_chunk().unwrap() {
            assert!(chunk.weights.is_none());
            assert!(chunk.is_charged_or_pinned());
            rows += chunk.num_rows();
        }
        assert_eq!(rows, 2);
        drop(exp);
        assert_eq!(mgr.used_bytes(), 0);
    }
}
