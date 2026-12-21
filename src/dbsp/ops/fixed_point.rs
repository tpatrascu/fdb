//! Spine-backed incremental nested DBSP fixed-point operator ([`FixedPointOp`]) for
//! `WITH RECURSIVE` materialized views (`UNION` and `UNION ALL`).
//!
//! # Mathematical Model
//!
//! For an outer commit `t` and inner recursion rounds `i = 0, 1, 2, ...`:
//! - `C_0 = B` (anchor relation)
//! - `C_{i+1} = T(F_i, E)` (step relation, strictly linear in the frontier `F_i`)
//! - Under `UNION ALL`: `F_i = C_i`
//! - Under `UNION`: `F_i[x] = 1` iff `C_i[x] > 0` and `x ∉ ⋃_{j < i} F_j`, else `0`
//! - Visible output relation: `R = Σ_i F_i`
//!
//! # Fixed Spillable Spine Set (Independent of Recursion Depth)
//!
//! 1. `candidates` ([`SlotRole::FixedPointCandidates`]):
//!    Schema `(__fdb_round: Int64, <rec_cols...>)`, `SpineKeySpec::FullRow`.
//!    Stores `(i, x) -> support count` for every round `i`, including suppressed `UNION`
//!    candidates at round `k + 1` so shrinkage retractions and depth movements stay exact.
//! 2. `discovered` ([`SlotRole::FixedPointDiscovered`], `UNION` only):
//!    Schema `(<rec_cols...>, __fdb_round: Int64)`, `SpineKeySpec::External` with key
//!    `full_row(x) || ordered(round)` and `SortPrefix` Bloom filter on `rec_cols`.
//!    Because frontiers `F_0, F_1, ...` are pairwise disjoint, each live `x` has at most one
//!    discovery round `r_old`, yielding both `F_i(old)[x] = (r_old == i)` and
//!    `P_i(old)[x] = (r_old < i)` in a single O(log B) prefix probe.
//! 3. Per inner join `j`:
//!    - `side_spine[j]` ([`SlotRole::FixedPointSide`], `agg = Some(j)`): integrated captured
//!      input `E_j`, keyed by join `j`'s `JoinKeySpec`, updated once per outer commit.
//!    - `self_round_spine[j]` ([`SlotRole::FixedPointJoinInput`], `agg = Some(j)`):
//!      Schema `(__fdb_round: Int64, <self_in_cols...>)`, keyed by
//!      `ordered(round) || join_prefix(self_row) || full_row(self_row)`, supporting
//!      `ΔX_k(i) ⋈ E_new + X_k(i, old) ⋈ ΔE` without integrating `E` per round.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::circuit::{
    eval_align_snapshot, eval_filter_snapshot, eval_project_snapshot, filter_into,
};
use crate::dbsp::ops::join::{
    JoinKeySpec, admit_candidate_capacity, emit_inner_join_probe, encode_join_side_keys,
    flush_join_tile,
};
use crate::dbsp::ops::{DeltaConsolidator, SlotRole, SpineFactory, StateSlots, take_rows_compact};
use crate::dbsp::retire::RetireSlots;
use crate::error::{Error, Result};
use crate::exec::batch::{
    ExecBatch, arrow_type_to_fdb, compact_owned_byte_view_record_batch, zero_col_record_batch,
};
use crate::exec::join_core::conjuncts;

use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, JOIN_NULL_SENTINEL, MemoryManager, OwnedEncodedKeys,
    PreparedSpineUpdate, ReservationKind, RetiredSpineResources, SortKeyDir, SpineKeySpec,
    SpinePrefixCursor, SpineRunStager, SpineScanIter, SpineSnapshot, SpineStats, SpineWeightProbe,
    logical_record_batch_bytes,
};
use crate::exec::vec_expr::VecExpr;
use crate::index::key::{TAG_NON_NULL, prefix_successor};
use crate::sql::binder::JoinKind;
use crate::types::DataType;

/// Internal non-null integer column storing the recursion round inside fixed-point spines.
pub(crate) const FIXED_POINT_ROUND_COL: &str = "__fdb_round";

#[inline]
fn encode_round_key_prefix(round: i64) -> [u8; 9] {
    let mut buf = [0u8; 9];
    buf[0] = TAG_NON_NULL;
    let ordered = (round as u64) ^ 0x8000_0000_0000_0000;
    buf[1..9].copy_from_slice(&ordered.to_be_bytes());
    buf
}

fn prepend_round_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields = Vec::with_capacity(schema.fields().len() + 1);
    fields.push(Field::new(
        FIXED_POINT_ROUND_COL,
        ArrowDataType::Int64,
        false,
    ));
    for f in schema.fields() {
        fields.push(f.as_ref().clone());
    }
    Arc::new(Schema::new(fields))
}

fn append_round_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields = Vec::with_capacity(schema.fields().len() + 1);
    for f in schema.fields() {
        fields.push(f.as_ref().clone());
    }
    fields.push(Field::new(
        FIXED_POINT_ROUND_COL,
        ArrowDataType::Int64,
        false,
    ));
    Arc::new(Schema::new(fields))
}

fn prepend_round_batch(
    batch: &ExecBatch,
    round: i64,
    round_schema: &SchemaRef,
) -> Result<ExecBatch> {
    let n = batch.num_rows();
    let round_arr: ArrayRef = Arc::new(Int64Array::from_value(round, n));
    let mut cols = Vec::with_capacity(batch.batch.num_columns() + 1);
    cols.push(round_arr);
    cols.extend(batch.batch.columns().iter().cloned());
    let rb = RecordBatch::try_new(Arc::clone(round_schema), cols)?;
    Ok(batch.clone().into_projected(rb))
}

fn append_round_batch(
    rb: &RecordBatch,
    weights: Vec<i64>,
    round: i64,
    disc_schema: &SchemaRef,
) -> Result<ExecBatch> {
    let n = rb.num_rows();
    let round_arr: ArrayRef = Arc::new(Int64Array::from_value(round, n));
    let mut cols = Vec::with_capacity(rb.num_columns() + 1);
    cols.extend(rb.columns().iter().cloned());
    cols.push(round_arr);
    let out_rb = RecordBatch::try_new(Arc::clone(disc_schema), cols)?;
    ExecBatch::with_weights(out_rb, Int64Array::from(weights))
}

fn strip_round_column(round_rb: &RecordBatch, payload_schema: &SchemaRef) -> Result<RecordBatch> {
    let n = round_rb.num_rows();
    if payload_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(payload_schema), n);
    }
    let cols: Vec<ArrayRef> = round_rb.columns()[1..].to_vec();
    RecordBatch::try_new(Arc::clone(payload_schema), cols).map_err(Into::into)
}

fn prepend_round_to_keys(round: i64, keys: &OwnedEncodedKeys) -> Result<EncodedKeys> {
    let prefix = encode_round_key_prefix(round);
    let n = keys.len();
    let mut out = Vec::with_capacity(n);
    for r in 0..n {
        let k = keys.key_at(r);
        let mut buf = Vec::with_capacity(9 + k.len());
        buf.extend_from_slice(&prefix);
        buf.extend_from_slice(k);
        out.push(buf);
    }
    EncodedKeys::from_row_keys(&out)
}

fn prepend_round_to_key_slices(round: i64, keys: &[Vec<u8>]) -> Result<EncodedKeys> {
    let prefix = encode_round_key_prefix(round);
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        let mut buf = Vec::with_capacity(9 + k.len());
        buf.extend_from_slice(&prefix);
        buf.extend_from_slice(k);
        out.push(buf);
    }
    EncodedKeys::from_row_keys(&out)
}

fn append_round_to_key_slices(round: i64, keys: &[Vec<u8>]) -> Result<EncodedKeys> {
    let suffix = encode_round_key_prefix(round);
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        let mut buf = Vec::with_capacity(k.len() + 9);
        buf.extend_from_slice(k);
        buf.extend_from_slice(&suffix);
        out.push(buf);
    }
    EncodedKeys::from_row_keys(&out)
}

/// Find the maximum live positive round stored in a round-prefixed spine (`candidates` or
/// `self_round_spine`), using an O(log B) reverse seek.
fn max_live_round(snap: &SpineSnapshot, cancelled: &AtomicBool) -> Result<Option<i64>> {
    if snap.is_physically_empty() {
        return Ok(None);
    }
    let Some(hit) = snap.seek_le(&[], None, None, cancelled)? else {
        return Ok(None);
    };
    let arr = hit
        .batch
        .batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| Error::InvalidSchema("expected Int64 round column at slot 0".into()))?;
    Ok(Some(arr.value(0)))
}

/// Probe `discovered_old` for the unique discovery round `r_old` of row key `k_x`.
fn probe_discovered_round(
    cursor: &mut SpinePrefixCursor,
    k_x: &[u8],
    round_col_idx: usize,
    cancelled: &AtomicBool,
) -> Result<Option<i64>> {
    let (hit, _) = cursor.first_positive_under_prefix(k_x, cancelled)?;
    match hit {
        Some((eb, row_idx, _)) => {
            let arr = eb
                .batch
                .column(round_col_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    Error::InvalidSchema("expected Int64 round column in discovered spine".into())
                })?;
            Ok(Some(arr.value(row_idx)))
        }
        None => Ok(None),
    }
}

/// Linear step operator along the self-dependent feedback chain of a `WITH RECURSIVE` CTE.
pub(crate) enum InnerStepOp {
    Filter {
        predicate: VecExpr,
        output_schema: SchemaRef,
    },
    Project {
        exprs: Vec<VecExpr>,
        output_types: Vec<DataType>,
        output_schema: SchemaRef,
    },
    Join {
        join_idx: usize,
    },
}

/// Layout descriptor for one step inside [`FixedPointOp`], used by `describe_layout`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InnerStepLayout {
    Filter,
    Project,
    Join {
        join_idx: u32,
        captured_idx: u32,
        self_is_left: bool,
        kind: JoinKind,
    },
}

/// Builder specification for one inner `Inner`/`Cross` join inside a recursive step.
pub(crate) struct InnerJoinSpec {
    pub captured_idx: usize,
    pub self_is_left: bool,
    pub kind: JoinKind,
    pub keys: JoinKeySpec,
    pub residual: Vec<VecExpr>,
    pub self_in_schema: SchemaRef,
    pub side_schema: SchemaRef,
    pub joined_schema: SchemaRef,
}

struct InnerJoinState {
    captured_idx: usize,
    self_is_left: bool,
    kind: JoinKind,
    keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    self_in_schema: SchemaRef,
    side_schema: SchemaRef,
    joined_schema: SchemaRef,
    self_round_schema: SchemaRef,
    /// Integrated captured input `E` keyed by `keys.spine_key_spec()`.
    side_spine: ColumnarSpine,
    /// Integrated round-tagged self-side join inputs `(__fdb_round, <self_in_cols...>)` keyed by
    /// `encode_round_key_prefix(round) || join_prefix(self_row) || full_row(self_row)`.
    self_round_spine: ColumnarSpine,
}

impl InnerJoinState {
    fn new(spec: InnerJoinSpec, factory: &SpineFactory) -> Result<Self> {
        if !matches!(spec.kind, JoinKind::Inner | JoinKind::Cross) {
            return Err(Error::ViewNotIncremental(format!(
                "recursive step join only supports Inner/Cross, got {:?}",
                spec.kind
            )));
        }
        let side_key_spec = spec.keys.spine_key_spec();
        let side_spine = factory.create_spine(Arc::clone(&spec.side_schema), side_key_spec)?;

        let self_round_schema = prepend_round_schema(&spec.self_in_schema);
        let asc_nl = SortKeyDir {
            asc: true,
            nulls_first: false,
        };
        let self_round_dirs = vec![asc_nl; 1 + spec.keys.left_exprs.len()];
        let self_round_key_spec = SpineKeySpec::External {
            sort_dirs: self_round_dirs,
            bloom_extractor: BloomKeyExtractor::FullKey,
        };
        let mut self_round_spine =
            factory.create_spine(Arc::clone(&self_round_schema), self_round_key_spec)?;
        // Probed via `(round, join_prefix)` range seeks rather than full-key point probes.
        self_round_spine.set_enable_bloom(false);

        Ok(Self {
            captured_idx: spec.captured_idx,
            self_is_left: spec.self_is_left,
            kind: spec.kind,
            keys: spec.keys,
            residual: spec.residual,
            self_in_schema: spec.self_in_schema,
            side_schema: spec.side_schema,
            joined_schema: spec.joined_schema,
            self_round_schema,
            side_spine,
            self_round_spine,
        })
    }

    #[inline]
    fn self_key_exprs(&self) -> &[VecExpr] {
        if self.self_is_left {
            &self.keys.left_exprs
        } else {
            &self.keys.right_exprs
        }
    }

    #[inline]
    fn side_key_exprs(&self) -> &[VecExpr] {
        if self.self_is_left {
            &self.keys.right_exprs
        } else {
            &self.keys.left_exprs
        }
    }
}

/// Pre-admitted update for one [`FixedPointOp`] step, applied infallibly at Stage 3.
pub struct PreparedFixedPointStep {
    candidates_update: PreparedSpineUpdate,
    discovered_update: Option<PreparedSpineUpdate>,
    side_updates: Vec<PreparedSpineUpdate>,
    self_round_updates: Vec<PreparedSpineUpdate>,
    out_delta: SpineSnapshot,
}

impl PreparedFixedPointStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn retired_spine_count(&self) -> usize {
        1 + usize::from(self.discovered_update.is_some())
            + self.side_updates.len()
            + self.self_round_updates.len()
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        let mut total = self.candidates_update.added_compactions();
        if let Some(ref d) = self.discovered_update {
            total = total.saturating_add(d.added_compactions());
        }
        for u in &self.side_updates {
            total = total.saturating_add(u.added_compactions());
        }
        for u in &self.self_round_updates {
            total = total.saturating_add(u.added_compactions());
        }
        total
    }
}

/// Nested incremental DBSP fixed-point operator for `WITH RECURSIVE`.
pub struct FixedPointOp {
    cte_name: String,
    distinct: bool,
    always_empty_step: bool,
    rec_schema: SchemaRef,
    self_schema: SchemaRef,
    candidates_schema: SchemaRef,
    discovered_schema: SchemaRef,
    inner_chain: Vec<InnerStepOp>,
    joins: Vec<InnerJoinState>,
    candidates: ColumnarSpine,
    discovered: Option<ColumnarSpine>,
}

impl StateSlots for FixedPointOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        let mut out = Vec::with_capacity(self.spine_count());
        out.push((SlotRole::FixedPointCandidates, None, &self.candidates));
        if let Some(ref disc) = self.discovered {
            out.push((SlotRole::FixedPointDiscovered, None, disc));
        }
        for (idx, j) in self.joins.iter().enumerate() {
            out.push((SlotRole::FixedPointSide, Some(idx as u32), &j.side_spine));
        }
        for (idx, j) in self.joins.iter().enumerate() {
            out.push((
                SlotRole::FixedPointJoinInput,
                Some(idx as u32),
                &j.self_round_spine,
            ));
        }
        out
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        let mut out = Vec::with_capacity(self.spine_count());
        out.push((SlotRole::FixedPointCandidates, None, &mut self.candidates));
        if let Some(ref mut disc) = self.discovered {
            out.push((SlotRole::FixedPointDiscovered, None, disc));
        }
        let mut join_inputs = Vec::with_capacity(self.joins.len());
        for (idx, j) in self.joins.iter_mut().enumerate() {
            let ord = Some(idx as u32);
            out.push((SlotRole::FixedPointSide, ord, &mut j.side_spine));
            join_inputs.push((SlotRole::FixedPointJoinInput, ord, &mut j.self_round_spine));
        }
        out.extend(join_inputs);
        out
    }
}

impl FixedPointOp {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        cte_name: String,
        distinct: bool,
        always_empty_step: bool,
        rec_schema: SchemaRef,
        self_schema: SchemaRef,
        inner_chain: Vec<InnerStepOp>,
        join_specs: Vec<InnerJoinSpec>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        let candidates_schema = prepend_round_schema(&rec_schema);
        let discovered_schema = append_round_schema(&rec_schema);
        let candidates =
            factory.create_spine(Arc::clone(&candidates_schema), SpineKeySpec::FullRow)?;

        let discovered = if distinct {
            let asc_nl = SortKeyDir {
                asc: true,
                nulls_first: false,
            };
            let rec_types: Vec<DataType> = rec_schema
                .fields()
                .iter()
                .map(|f| arrow_type_to_fdb(f.data_type()))
                .collect::<Result<Vec<_>>>()?;
            let bloom_extractor = if rec_types.is_empty() {
                BloomKeyExtractor::FullKey
            } else {
                BloomKeyExtractor::SortPrefix(rec_types.into_iter().map(|t| (t, asc_nl)).collect())
            };
            let disc_key_spec = SpineKeySpec::External {
                sort_dirs: vec![asc_nl; rec_schema.fields().len() + 1],
                bloom_extractor,
            };
            Some(factory.create_spine(Arc::clone(&discovered_schema), disc_key_spec)?)
        } else {
            None
        };

        let mut joins = Vec::with_capacity(join_specs.len());
        for spec in join_specs {
            joins.push(InnerJoinState::new(spec, factory)?);
        }

        Ok(Self {
            cte_name,
            distinct,
            always_empty_step,
            rec_schema,
            self_schema,
            candidates_schema,
            discovered_schema,
            inner_chain,
            joins,
            candidates,
            discovered,
        })
    }

    #[inline]
    pub fn distinct(&self) -> bool {
        self.distinct
    }

    #[inline]
    pub fn cte_name(&self) -> &str {
        &self.cte_name
    }

    #[inline]
    pub fn always_empty_step(&self) -> bool {
        self.always_empty_step
    }

    #[inline]
    pub fn spine_count(&self) -> usize {
        1 + usize::from(self.discovered.is_some()) + self.joins.len() * 2
    }

    pub(crate) fn inner_chain_layout(&self) -> Vec<InnerStepLayout> {
        self.inner_chain
            .iter()
            .map(|op| match op {
                InnerStepOp::Filter { .. } => InnerStepLayout::Filter,
                InnerStepOp::Project { .. } => InnerStepLayout::Project,
                InnerStepOp::Join { join_idx } => {
                    let j = &self.joins[*join_idx];
                    InnerStepLayout::Join {
                        join_idx: *join_idx as u32,
                        captured_idx: j.captured_idx as u32,
                        self_is_left: j.self_is_left,
                        kind: j.kind,
                    }
                }
            })
            .collect()
    }

    pub fn stats(&self) -> Vec<SpineStats> {
        let mut out = Vec::with_capacity(self.spine_count());
        out.push(self.candidates.stats());
        if let Some(ref d) = self.discovered {
            out.push(d.stats());
        }
        for j in &self.joins {
            out.push(j.side_spine.stats());
        }
        for j in &self.joins {
            out.push(j.self_round_spine.stats());
        }
        out
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.candidates.flush_all_to_disk(sync_data)?;
        if let Some(ref mut d) = self.discovered {
            let _ = d.flush_all_to_disk(sync_data)?;
        }
        for j in &mut self.joins {
            let _ = j.side_spine.flush_all_to_disk(sync_data)?;
            let _ = j.self_round_spine.flush_all_to_disk(sync_data)?;
        }
        Ok(())
    }

    /// Prepare one incremental outer step without mutating any live spine.
    pub fn prepare_step(
        &self,
        d_base: &SpineSnapshot,
        d_captured: &[&SpineSnapshot],
        factory: &SpineFactory,
    ) -> Result<PreparedFixedPointStep> {
        let cancelled = factory.cancelled();
        factory.check_cancelled()?;

        let all_captured_empty = d_captured.iter().all(|s| s.is_physically_empty());
        if d_base.is_physically_empty() && all_captured_empty {
            return Ok(PreparedFixedPointStep {
                candidates_update: self.candidates.noop_update(),
                discovered_update: self.discovered.as_ref().map(ColumnarSpine::noop_update),
                side_updates: self
                    .joins
                    .iter()
                    .map(|j| j.side_spine.noop_update())
                    .collect(),
                self_round_updates: self
                    .joins
                    .iter()
                    .map(|j| j.self_round_spine.noop_update())
                    .collect(),
                out_delta: factory.empty_snapshot(Arc::clone(&self.rec_schema)),
            });
        }

        // 1. Stage integrated side inputs E once per outer step.
        let mut side_updates: Vec<PreparedSpineUpdate> = Vec::with_capacity(self.joins.len());
        let mut side_deltas: Vec<SpineSnapshot> = Vec::with_capacity(self.joins.len());
        let mut side_new_snaps: Vec<SpineSnapshot> = Vec::with_capacity(self.joins.len());
        let mut self_round_olds: Vec<SpineSnapshot> = Vec::with_capacity(self.joins.len());
        let mut max_old_self_rounds: Vec<Option<i64>> = Vec::with_capacity(self.joins.len());
        let mut any_side_delta = false;

        for j in &self.joins {
            factory.check_cancelled()?;
            let raw_side_delta = d_captured[j.captured_idx];
            if raw_side_delta.is_physically_empty() {
                let upd = j.side_spine.noop_update();
                let new_snap = upd.snapshot();
                side_updates.push(upd);
                side_deltas.push(factory.empty_snapshot(Arc::clone(&j.side_schema)));
                side_new_snaps.push(new_snap);
            } else {
                let expected = j.keys.bloom_types.as_deref();
                let side_exprs = j.side_key_exprs();
                let (staged_runs, staged_snap) = j
                    .side_spine
                    .stage_snapshot_with_keys(raw_side_delta, |eb| {
                        encode_join_side_keys(eb, side_exprs, &j.keys.null_safe, expected, false)
                    })?;
                if !staged_snap.is_physically_empty() {
                    any_side_delta = true;
                }
                let upd = j
                    .side_spine
                    .prepare_from_staged_runs_inner(staged_runs, true)?;
                let new_snap = upd.snapshot();
                side_updates.push(upd);
                side_deltas.push(staged_snap);
                side_new_snaps.push(new_snap);
            }
            let sr_old = j.self_round_spine.snapshot();
            let sr_max = max_live_round(&sr_old, cancelled)?;
            self_round_olds.push(sr_old);
            max_old_self_rounds.push(sr_max);
        }

        // 2. Capture immutable old snapshots and exact maximum old round across stored state.
        let candidates_old = self.candidates.snapshot();
        let max_old_cand_round = max_live_round(&candidates_old, cancelled)?;
        let mut max_old_round = max_old_cand_round;
        for &m in &max_old_self_rounds {
            max_old_round = match (max_old_round, m) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
        }

        let mut cand_probe = candidates_old.weight_probe();
        let discovered_old = self.discovered.as_ref().map(ColumnarSpine::snapshot);
        let mut disc_cursor = match discovered_old.as_ref() {
            Some(snap) => Some(snap.reusable_prefix_cursor(16)?),
            None => None,
        };

        // 3. Stage per-spine updates across all inner rounds without touching live spines.
        let mut cand_stager = self.candidates.run_stager();
        let mut disc_stager = self.discovered.as_ref().map(ColumnarSpine::run_stager);
        let mut self_round_stagers: Vec<SpineRunStager<'_>> = self
            .joins
            .iter()
            .map(|j| j.self_round_spine.run_stager())
            .collect();

        // For UNION: temporary spillable spine holding `Σ_{j < i} ΔF_j` (`excl_live_count` exact).
        let mut excl_spine: Option<ColumnarSpine> = if self.distinct {
            Some(factory.create_temp_spine(Arc::clone(&self.rec_schema), SpineKeySpec::FullRow)?)
        } else {
            None
        };
        let mut excl_live_count: usize = 0;

        // For UNION ALL: direct checked-wide accumulation of `Σ_i ΔF_i`.
        let mut bag_out_cons: Option<DeltaConsolidator> = if !self.distinct {
            Some(factory.create_temp_consolidator(Arc::clone(&self.rec_schema)))
        } else {
            None
        };

        // Align anchor delta `ΔC_0 = ΔB` to `self.rec_schema`.
        let mut dc_i = if d_base.is_physically_empty() {
            factory.empty_snapshot(Arc::clone(&self.rec_schema))
        } else {
            eval_align_snapshot(d_base, &self.rec_schema, factory, cancelled)?
        };

        let max_rounds = factory.max_recursion_rounds;
        let mut round: i64 = 0;

        loop {
            factory.check_cancelled()?;

            let past_old_state = max_old_round.is_none_or(|m| round > m);
            let dc_empty = dc_i.is_physically_empty();

            if past_old_state && dc_empty {
                break;
            }
            if !past_old_state
                && dc_empty
                && (!self.distinct || excl_live_count == 0)
                && !any_side_delta
            {
                // Proof of unchanged suffix: `ΔC_i = ∅`, `excl = ∅`, and all `ΔE = ∅`.
                break;
            }

            let i_has_old_cand = max_old_cand_round.is_some_and(|m| round <= m);

            let (df_i, any_new_f_positive) = if self.distinct {
                self.advance_distinct_round(
                    round,
                    &dc_i,
                    i_has_old_cand,
                    &mut cand_probe,
                    discovered_old.as_ref().expect("UNION has discovered spine"),
                    disc_cursor.as_mut().expect("UNION has discovered cursor"),
                    excl_spine.as_mut().expect("UNION has excl_spine"),
                    &mut excl_live_count,
                    &mut cand_stager,
                    disc_stager.as_mut().expect("UNION has disc_stager"),
                    factory,
                )?
            } else {
                self.advance_bag_round(
                    round,
                    &dc_i,
                    i_has_old_cand,
                    &mut cand_probe,
                    &mut cand_stager,
                    bag_out_cons.as_mut().expect("UNION ALL has bag_out_cons"),
                    factory,
                )?
            };

            #[cfg(test)]
            crate::exec::profile::count(
                "fixed_point_delta_rows",
                df_i.runs().iter().map(|r| r.row_count() as usize).sum(),
            );
            // Enforce recursion round budget on the NEW fixed point: `max_rounds` nonempty
            // frontiers (0..max_rounds) are permitted; round `max_rounds` must be empty.
            let round_usize = usize::try_from(round).unwrap_or(usize::MAX);
            if round_usize >= max_rounds {
                let exceeds = if any_new_f_positive {
                    true
                } else if i_has_old_cand {
                    self.round_has_untouched_live_frontier(
                        round,
                        &candidates_old,
                        discovered_old.as_ref(),
                        &df_i,
                        cancelled,
                    )?
                } else {
                    false
                };
                if exceeds {
                    return Err(Error::RecursionLimitExceeded {
                        cte: self.cte_name.clone(),
                        kind: crate::RecursionLimitKind::Rounds,
                        count: round_usize.saturating_add(1) as u64,
                        limit: max_rounds as u64,
                    });
                }
            }

            // Compute `ΔC_{i+1} = ΔT(F_i, E)` through the inner linear step chain.
            dc_i = if self.always_empty_step {
                factory.empty_snapshot(Arc::clone(&self.rec_schema))
            } else {
                self.eval_inner_chain(
                    round,
                    &df_i,
                    &side_deltas,
                    &side_new_snaps,
                    &self_round_olds,
                    &max_old_self_rounds,
                    &mut self_round_stagers,
                    factory,
                )?
            };
            drop(df_i);

            round = round
                .checked_add(1)
                .ok_or_else(|| Error::SqlExec("recursive round counter overflow".into()))?;
        }

        drop(dc_i);
        drop(cand_probe);
        drop(disc_cursor);
        drop(candidates_old);
        drop(discovered_old);
        drop(side_deltas);
        drop(side_new_snaps);
        drop(self_round_olds);

        // 4. Consolidate outer output delta `Σ_i ΔF_i`.
        let out_delta = if let Some(excl) = excl_spine {
            if excl_live_count == 0 {
                factory.empty_snapshot(Arc::clone(&self.rec_schema))
            } else {
                let excl_snap = excl.snapshot();
                let mut out_cons = factory.create_temp_consolidator(Arc::clone(&self.rec_schema));
                let mut iter = excl_snap.scan_all(cancelled)?;
                while let Some(eb) = iter.next_payload_batch()? {
                    out_cons.push_batch(&eb)?;
                }
                drop(iter);
                drop(excl_snap);
                drop(excl);
                out_cons.finish()?
            }
        } else {
            bag_out_cons.expect("UNION ALL has bag_out_cons").finish()?
        };

        // 5. Finalize staged spine updates (still without mutating live spines).
        let cand_runs = cand_stager.finish()?;
        let candidates_update = self
            .candidates
            .prepare_from_staged_runs_inner(cand_runs, true)?;

        let discovered_update = match (self.discovered.as_ref(), disc_stager) {
            (Some(disc), Some(stager)) => {
                let runs = stager.finish()?;
                Some(disc.prepare_from_staged_runs_inner(runs, true)?)
            }
            _ => None,
        };

        let mut self_round_updates = Vec::with_capacity(self.joins.len());
        for (j, stager) in self.joins.iter().zip(self_round_stagers) {
            let runs = stager.finish()?;
            self_round_updates.push(
                j.self_round_spine
                    .prepare_from_staged_runs_inner(runs, true)?,
            );
        }

        Ok(PreparedFixedPointStep {
            candidates_update,
            discovered_update,
            side_updates,
            self_round_updates,
            out_delta,
        })
    }

    /// Infallibly install a [`PreparedFixedPointStep`] at Stage 3 without allocating.
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedFixedPointStep,
        retired: &mut RetireSlots<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.candidates.apply_prepared(step.candidates_update));
        if let (Some(disc), Some(upd)) = (self.discovered.as_mut(), step.discovered_update) {
            retired.push(disc.apply_prepared(upd));
        }
        for (j, upd) in self.joins.iter_mut().zip(step.side_updates) {
            retired.push(j.side_spine.apply_prepared(upd));
        }
        for (j, upd) in self.joins.iter_mut().zip(step.self_round_updates) {
            retired.push(j.self_round_spine.apply_prepared(upd));
        }
        step.out_delta
    }

    #[allow(clippy::too_many_arguments)]
    fn advance_bag_round(
        &self,
        round: i64,
        dc_i: &SpineSnapshot,
        i_has_old_cand: bool,
        cand_probe: &mut SpineWeightProbe,
        cand_stager: &mut SpineRunStager<'_>,
        bag_out_cons: &mut DeltaConsolidator,
        factory: &SpineFactory,
    ) -> Result<(SpineSnapshot, bool)> {
        let cancelled = factory.cancelled();
        if dc_i.is_physically_empty() {
            return Ok((factory.empty_snapshot(Arc::clone(&self.rec_schema)), false));
        }
        let mut any_new_f_positive = false;
        let round_prefix = encode_round_key_prefix(round);
        let mut key_buf = Vec::new();
        let mut iter = dc_i.scan_all(cancelled)?;
        while let Some((eb, keys)) = iter.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            let ws = eb.weights_slice();
            if !any_new_f_positive {
                if !i_has_old_cand {
                    if (0..eb.num_rows()).any(|r| ws.map_or(1, |s| s[r]) > 0) {
                        any_new_f_positive = true;
                    }
                } else {
                    for r in 0..eb.num_rows() {
                        let dc_w = i128::from(ws.map_or(1, |s| s[r]));
                        let kx = keys.key_at(r);
                        key_buf.clear();
                        key_buf.extend_from_slice(&round_prefix);
                        key_buf.extend_from_slice(kx);
                        let old_c = cand_probe.get_weight(&key_buf)?;
                        let new_c = old_c.checked_add(dc_w).ok_or_else(|| {
                            Error::SqlExec("recursive candidate weight overflow".into())
                        })?;
                        if new_c > 0 {
                            any_new_f_positive = true;
                            break;
                        }
                    }
                }
            }
            let round_eb = prepend_round_batch(&eb, round, &self.candidates_schema)?;
            let round_keys = prepend_round_to_keys(round, &keys)?;
            cand_stager.push(&round_eb, &round_keys)?;
            bag_out_cons.push_batch(&eb)?;
        }
        Ok((dc_i.clone(), any_new_f_positive))
    }

    #[allow(clippy::too_many_arguments)]
    fn advance_distinct_round(
        &self,
        round: i64,
        dc_i: &SpineSnapshot,
        i_has_old_cand: bool,
        cand_probe: &mut SpineWeightProbe,
        discovered_old: &SpineSnapshot,
        disc_cursor: &mut SpinePrefixCursor,
        excl_spine: &mut ColumnarSpine,
        excl_live_count: &mut usize,
        cand_stager: &mut SpineRunStager<'_>,
        disc_stager: &mut SpineRunStager<'_>,
        factory: &SpineFactory,
    ) -> Result<(SpineSnapshot, bool)> {
        let cancelled = factory.cancelled();
        let disc_empty = discovered_old.is_physically_empty();
        let round_col_idx = self.rec_schema.fields().len();
        let mut any_new_f_positive = false;

        // Fast path: `i > max_old_cand_round` -> `C_old(i) = ∅`, `F_old(i) = ∅`.
        // Only keys present in `dc_i` can change!
        if !i_has_old_cand {
            if dc_i.is_physically_empty() {
                return Ok((factory.empty_snapshot(Arc::clone(&self.rec_schema)), false));
            }
            let excl_snap = (*excl_live_count > 0).then(|| excl_spine.snapshot());
            let mut excl_probe = excl_snap.as_ref().map(SpineSnapshot::weight_probe);
            let mut df_cons = factory.create_temp_consolidator(Arc::clone(&self.rec_schema));
            let mut iter = dc_i.scan_all(cancelled)?;

            while let Some((eb, keys)) = iter.next_batch()? {
                factory.check_cancelled()?;
                let n = eb.num_rows();
                if n == 0 {
                    continue;
                }
                // Stage the entire candidate delta batch for round `round` in one vectorized shot.
                let round_eb = prepend_round_batch(&eb, round, &self.candidates_schema)?;
                let round_keys = prepend_round_to_keys(round, &keys)?;
                cand_stager.push(&round_eb, &round_keys)?;

                let ws = eb.weights_slice();
                let mut df_indices: Vec<u32> = Vec::new();
                let mut df_weights: Vec<i64> = Vec::new();
                let mut disc_keys: Vec<Vec<u8>> = Vec::new();

                for r in 0..n {
                    let dc_w = ws.map_or(1i64, |s| s[r]);
                    let new_c = i128::from(dc_w);
                    let kx = keys.key_at(r);
                    let r_old = if disc_empty {
                        None
                    } else {
                        probe_discovered_round(disc_cursor, kx, round_col_idx, cancelled)?
                    };
                    let p_old = i64::from(r_old.is_some_and(|ro| ro < round));
                    let old_excl = match excl_probe.as_mut() {
                        Some(p) => i64::try_from(p.get_weight(kx)?).map_err(|_| {
                            Error::SqlExec("recursive exclusion weight overflow".into())
                        })?,
                        None => 0,
                    };
                    let p_new = p_old + old_excl;
                    let new_f = i64::from(new_c > 0 && p_new == 0);
                    if new_f > 0 {
                        any_new_f_positive = true;
                        // `old_f == 0` because `round > max_old_cand_round`.
                        let df = new_f;
                        df_indices.push(r as u32);
                        df_weights.push(df);
                        disc_keys.push(kx.to_vec());
                        update_excl_live_count(excl_live_count, old_excl, old_excl + df);
                    }
                }

                if !df_indices.is_empty() {
                    let df_rb = take_rows_compact(&self.rec_schema, &eb.batch, &df_indices)?;
                    let disc_eb = append_round_batch(
                        &df_rb,
                        df_weights.clone(),
                        round,
                        &self.discovered_schema,
                    )?;
                    let enc_disc = append_round_to_key_slices(round, &disc_keys)?;
                    disc_stager.push(&disc_eb, &enc_disc)?;

                    let df_eb = ExecBatch::with_weights(df_rb, Int64Array::from(df_weights))?;
                    df_cons.push_batch(&df_eb)?;
                }
            }
            drop(iter);
            drop(excl_probe);
            drop(excl_snap);

            let df_i = df_cons.finish()?;
            apply_df_to_excl_spine(
                &df_i,
                excl_spine,
                *excl_live_count,
                &self.rec_schema,
                factory,
            )?;
            return Ok((df_i, any_new_f_positive));
        }

        // General path: `round <= max_old_cand_round`.
        // Revisit the sorted union `keys(dc_i) ∪ keys(excl_spine)` so changed exclusions admit or
        // suppress unchanged candidates at `round`.
        if dc_i.is_physically_empty() && *excl_live_count == 0 {
            return Ok((factory.empty_snapshot(Arc::clone(&self.rec_schema)), false));
        }

        let excl_snap = (*excl_live_count > 0).then(|| excl_spine.snapshot());
        let mut dc_stream = KeyedScanStream::new(dc_i.scan_all(cancelled)?)?;
        let mut excl_stream = match excl_snap.as_ref() {
            Some(s) => KeyedScanStream::new(s.scan_all(cancelled)?)?,
            None => KeyedScanStream::empty(),
        };

        let mut df_cons = factory.create_temp_consolidator(Arc::clone(&self.rec_schema));
        let mut cand_acc = RowBatchAcc::new(Arc::clone(&self.rec_schema), factory);
        let mut disc_acc = RowBatchAcc::new(Arc::clone(&self.rec_schema), factory);
        let round_prefix = encode_round_key_prefix(round);
        let mut cand_key_buf = Vec::new();

        loop {
            factory.check_cancelled()?;
            let step = match (dc_stream.current_key(), excl_stream.current_key()) {
                (None, None) => break,
                (Some(_), None) => MergePick::LeftOnly,
                (None, Some(_)) => MergePick::RightOnly,
                (Some(lk), Some(rk)) => match lk.cmp(rk) {
                    Ordering::Less => MergePick::LeftOnly,
                    Ordering::Greater => MergePick::RightOnly,
                    Ordering::Equal => MergePick::Both,
                },
            };

            let (row_slice, kx, dc_w, old_excl) = match step {
                MergePick::LeftOnly => {
                    let slice = dc_stream.slice_current_row(&self.rec_schema)?;
                    let k = dc_stream.current_key().unwrap().to_vec();
                    let w = dc_stream.current_weight();
                    dc_stream.advance()?;
                    (slice, k, w, 0i64)
                }
                MergePick::RightOnly => {
                    let slice = excl_stream.slice_current_row(&self.rec_schema)?;
                    let k = excl_stream.current_key().unwrap().to_vec();
                    let ex = excl_stream.current_weight();
                    excl_stream.advance()?;
                    (slice, k, 0i64, ex)
                }
                MergePick::Both => {
                    let slice = dc_stream.slice_current_row(&self.rec_schema)?;
                    let k = dc_stream.current_key().unwrap().to_vec();
                    let w = dc_stream.current_weight();
                    let ex = excl_stream.current_weight();
                    dc_stream.advance()?;
                    excl_stream.advance()?;
                    (slice, k, w, ex)
                }
            };

            cand_key_buf.clear();
            cand_key_buf.extend_from_slice(&round_prefix);
            cand_key_buf.extend_from_slice(&kx);
            let old_c = cand_probe.get_weight(&cand_key_buf)?;
            let new_c = old_c
                .checked_add(i128::from(dc_w))
                .ok_or_else(|| Error::SqlExec("recursive candidate weight overflow".into()))?;

            if dc_w != 0 {
                cand_acc.push_row(row_slice.clone(), dc_w, kx.clone(), |rb, ws, keys| {
                    let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
                    let round_eb = prepend_round_batch(&eb, round, &self.candidates_schema)?;
                    let round_keys = prepend_round_to_key_slices(round, &keys)?;
                    cand_stager.push(&round_eb, &round_keys)
                })?;
            }

            let r_old = if disc_empty {
                None
            } else {
                probe_discovered_round(disc_cursor, &kx, round_col_idx, cancelled)?
            };
            let old_f = i64::from(r_old == Some(round));
            let p_old = i64::from(r_old.is_some_and(|ro| ro < round));
            let p_new = p_old + old_excl;
            let new_f = i64::from(new_c > 0 && p_new == 0);
            if new_f > 0 {
                any_new_f_positive = true;
            }
            let df = new_f - old_f;
            if df != 0 {
                update_excl_live_count(excl_live_count, old_excl, old_excl + df);
                disc_acc.push_row(row_slice, df, kx, |rb, ws, keys| {
                    let disc_eb =
                        append_round_batch(&rb, ws.clone(), round, &self.discovered_schema)?;
                    let enc_disc = append_round_to_key_slices(round, &keys)?;
                    disc_stager.push(&disc_eb, &enc_disc)?;
                    let df_eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
                    df_cons.push_batch(&df_eb)
                })?;
            }
        }

        cand_acc.flush(|rb, ws, keys| {
            let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
            let round_eb = prepend_round_batch(&eb, round, &self.candidates_schema)?;
            let round_keys = prepend_round_to_key_slices(round, &keys)?;
            cand_stager.push(&round_eb, &round_keys)
        })?;
        disc_acc.flush(|rb, ws, keys| {
            let disc_eb = append_round_batch(&rb, ws.clone(), round, &self.discovered_schema)?;
            let enc_disc = append_round_to_key_slices(round, &keys)?;
            disc_stager.push(&disc_eb, &enc_disc)?;
            let df_eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
            df_cons.push_batch(&df_eb)
        })?;

        drop(dc_stream);
        drop(excl_stream);
        drop(excl_snap);

        let df_i = df_cons.finish()?;
        apply_df_to_excl_spine(
            &df_i,
            excl_spine,
            *excl_live_count,
            &self.rec_schema,
            factory,
        )?;
        Ok((df_i, any_new_f_positive))
    }

    /// Fallback check run ONLY when `round >= max_rounds` and no touched key produced `new_f > 0`,
    /// to detect whether an untouched old frontier row still survives at `round` (for example if a
    /// test lowers the recursion limit between commits).
    fn round_has_untouched_live_frontier(
        &self,
        round: i64,
        candidates_old: &SpineSnapshot,
        discovered_old: Option<&SpineSnapshot>,
        df_i: &SpineSnapshot,
        cancelled: &AtomicBool,
    ) -> Result<bool> {
        let lo = encode_round_key_prefix(round);
        let hi = prefix_successor(&lo);
        let mut df_probe = df_i.weight_probe();
        let mut disc_cursor = match discovered_old {
            Some(d) => Some(d.reusable_prefix_cursor(16)?),
            None => None,
        };
        let round_col_idx = self.rec_schema.fields().len();
        let mut iter = candidates_old.seek_range_iter(&lo, hi.as_deref(), cancelled)?;
        while let Some((eb, keys)) = iter.next_batch()? {
            let ws = eb.weights_slice();
            for r in 0..eb.num_rows() {
                let old_c = i128::from(ws.map_or(1i64, |s| s[r]));
                if old_c <= 0 {
                    continue;
                }
                let kx = &keys.key_at(r)[9..];
                let df_w = df_probe.get_weight(kx)?;
                if let Some(cursor) = disc_cursor.as_mut() {
                    let r_old = probe_discovered_round(cursor, kx, round_col_idx, cancelled)?;
                    let old_f = i128::from(r_old == Some(round));
                    if old_f + df_w > 0 {
                        return Ok(true);
                    }
                } else if old_c + df_w > 0 {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Evaluate the linear inner step chain `ΔT(F_i, E)` at `round`, updating `self_round_stagers`
    /// for every inner join along the chain.
    #[allow(clippy::too_many_arguments)]
    fn eval_inner_chain(
        &self,
        round: i64,
        df_i: &SpineSnapshot,
        side_deltas: &[SpineSnapshot],
        side_new_snaps: &[SpineSnapshot],
        self_round_olds: &[SpineSnapshot],
        max_old_self_rounds: &[Option<i64>],
        self_round_stagers: &mut [SpineRunStager<'_>],
        factory: &SpineFactory,
    ) -> Result<SpineSnapshot> {
        let cancelled = factory.cancelled();
        let mut cur = if df_i.is_physically_empty() {
            factory.empty_snapshot(Arc::clone(&self.self_schema))
        } else {
            eval_align_snapshot(df_i, &self.self_schema, factory, cancelled)?
        };

        for step_op in &self.inner_chain {
            factory.check_cancelled()?;
            cur = match step_op {
                InnerStepOp::Filter {
                    predicate,
                    output_schema,
                } => eval_filter_snapshot(&cur, predicate, output_schema, factory, cancelled)?,
                InnerStepOp::Project {
                    exprs,
                    output_types,
                    output_schema,
                } => eval_project_snapshot(
                    &cur,
                    exprs,
                    output_types,
                    output_schema,
                    factory,
                    cancelled,
                )?,
                InnerStepOp::Join { join_idx } => {
                    let j = &self.joins[*join_idx];
                    eval_inner_join_round(
                        j,
                        round,
                        &cur,
                        &side_deltas[*join_idx],
                        &side_new_snaps[*join_idx],
                        &self_round_olds[*join_idx],
                        max_old_self_rounds[*join_idx].is_some_and(|m| round <= m),
                        &mut self_round_stagers[*join_idx],
                        factory,
                    )?
                }
            };
        }

        if cur.is_physically_empty() {
            Ok(factory.empty_snapshot(Arc::clone(&self.rec_schema)))
        } else {
            eval_align_snapshot(&cur, &self.rec_schema, factory, cancelled)
        }
    }
}

#[inline]
fn update_excl_live_count(live_count: &mut usize, old_val: i64, new_val: i64) {
    if old_val == 0 && new_val != 0 {
        *live_count += 1;
    } else if old_val != 0 && new_val == 0 {
        *live_count -= 1;
    }
}

fn apply_df_to_excl_spine(
    df_i: &SpineSnapshot,
    excl_spine: &mut ColumnarSpine,
    excl_live_count: usize,
    rec_schema: &SchemaRef,
    factory: &SpineFactory,
) -> Result<()> {
    if df_i.is_physically_empty() {
        return Ok(());
    }
    if excl_live_count == 0 {
        // Every non-zero entry cancelled back to 0: release all runs in O(1).
        *excl_spine = factory.create_temp_spine(Arc::clone(rec_schema), SpineKeySpec::FullRow)?;
        return Ok(());
    }
    let upd = excl_spine.prepare_delta_snapshot(df_i, false)?;
    let _retired = excl_spine.apply_prepared(upd);
    if factory.memory.should_spill() {
        let _ = excl_spine.flush_all_to_disk(false)?;
    }
    Ok(())
}

/// Evaluate one inner join step `j` at `round`:
/// `ΔX_{k+1}(i) = ΔX_k(i) ⋈ E_new + X_k(i, old) ⋈ ΔE`
/// while recording `(round, ΔX_k(i))` into `self_round_stager`.
#[allow(clippy::too_many_arguments)]
fn eval_inner_join_round(
    j: &InnerJoinState,
    round: i64,
    dx_in: &SpineSnapshot,
    side_delta: &SpineSnapshot,
    side_new: &SpineSnapshot,
    self_round_old: &SpineSnapshot,
    i_has_old_self: bool,
    self_round_stager: &mut SpineRunStager<'_>,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    let cancelled = factory.cancelled();
    let dx_empty = dx_in.is_physically_empty();
    let has_term2 = i_has_old_self && !side_delta.is_physically_empty();
    if dx_empty && !has_term2 {
        return Ok(factory.empty_snapshot(Arc::clone(&j.joined_schema)));
    }

    // Encode `ΔX_k(i)` by `self_key_exprs` (dropping non-null-safe NULL keys) into a sorted
    // temporary snapshot, and simultaneously stage `(round, ΔX_k(i))` into `self_round_stager`.
    let staged_dx_snap = if dx_empty {
        factory.empty_snapshot(Arc::clone(&j.self_in_schema))
    } else {
        let temp_dx_spine =
            factory.create_temp_spine(Arc::clone(&j.self_in_schema), j.keys.spine_key_spec())?;
        let expected = j.keys.bloom_types.as_deref();
        let self_exprs = j.self_key_exprs();
        let (_, staged_snap) = temp_dx_spine.stage_snapshot_with_keys(dx_in, |eb| {
            encode_join_side_keys(eb, self_exprs, &j.keys.null_safe, expected, false)
        })?;
        if !staged_snap.is_physically_empty() {
            let mut iter = staged_snap.scan_all(cancelled)?;
            while let Some((eb, keys)) = iter.next_batch()? {
                if eb.is_empty() {
                    continue;
                }
                let round_eb = prepend_round_batch(&eb, round, &j.self_round_schema)?;
                let round_keys = prepend_round_to_keys(round, &keys)?;
                self_round_stager.push(&round_eb, &round_keys)?;
            }
        }
        staged_snap
    };

    let has_term1 = !staged_dx_snap.is_physically_empty() && !side_new.is_physically_empty();
    if !has_term1 && !has_term2 {
        return Ok(factory.empty_snapshot(Arc::clone(&j.joined_schema)));
    }

    // Consolidate cancelling raw pairs BEFORE evaluating fallible residual predicates when both
    // terms are active (matches `SpineBilinearJoinOp::emit_bilinear`).
    let defer = has_term1 && has_term2 && !j.residual.is_empty();
    let mut out_cons = factory.create_temp_consolidator(Arc::clone(&j.joined_schema));
    let mut pending = defer.then(|| factory.create_temp_consolidator(Arc::clone(&j.joined_schema)));
    let target = pending.as_mut().unwrap_or(&mut out_cons);
    let early = if defer { &[][..] } else { &j.residual[..] };

    if has_term1 {
        emit_inner_join_probe(
            &staged_dx_snap,
            side_new,
            j.self_is_left,
            &j.keys,
            None,
            early,
            &j.joined_schema,
            factory.target_batch_size,
            &factory.memory,
            target,
            cancelled,
        )?;
    }
    if has_term2 {
        emit_side_delta_probe_round_spine(
            side_delta,
            self_round_old,
            round,
            j.self_is_left,
            &j.self_in_schema,
            &j.keys,
            early,
            &j.joined_schema,
            factory.target_batch_size,
            &factory.memory,
            target,
            cancelled,
        )?;
    }

    if let Some(pending) = pending {
        let pred = conjuncts(j.residual.clone()).unwrap();
        let snap = pending.finish_candidates(&pred)?;
        let mut iter = snap.scan_all(cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            filter_into(&eb, &pred, &factory.op_context(cancelled), &mut out_cons)?;
        }
    }

    out_cons.finish()
}

/// Probe `side_delta` (`ΔE`, keyed by `join_prefix || full_row`) against `self_round_old`
/// (`X_k(i, old)`, keyed by `round_prefix(round) || join_prefix || full_row`).
#[allow(clippy::too_many_arguments)]
fn emit_side_delta_probe_round_spine(
    side_delta: &SpineSnapshot,
    self_round_old: &SpineSnapshot,
    round: i64,
    self_is_left: bool,
    self_in_schema: &SchemaRef,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    output_schema: &SchemaRef,
    target_batch_size: usize,
    memory: &Arc<MemoryManager>,
    consolidator: &mut DeltaConsolidator,
    cancelled: &AtomicBool,
) -> Result<()> {
    if side_delta.is_physically_empty() || self_round_old.is_physically_empty() {
        return Ok(());
    }
    let round_prefix = encode_round_key_prefix(round);
    let mut seek_prefix = Vec::with_capacity(64);
    let mut probe_iter = side_delta.scan_all(cancelled)?;
    let tile_limit = target_batch_size.max(1);
    let tile_byte_cap = (memory.limit_bytes() / 16)
        .clamp(16 * 1024, 256 * 1024)
        .min((memory.limit_bytes() / 4).max(1));

    let (_cand_res, cand_cap) = admit_candidate_capacity(
        memory,
        2 * size_of::<u32>() + size_of::<i128>(),
        tile_limit.min(4096),
    )?;
    let tile_limit = tile_limit.min(cand_cap.max(1));
    let mut left_idx_buf: Vec<u32> = Vec::with_capacity(cand_cap);
    let mut right_idx_buf: Vec<u32> = Vec::with_capacity(cand_cap);
    let mut weight_buf: Vec<i128> = Vec::with_capacity(cand_cap);
    let mut tile_est_bytes = 0usize;

    // `probe` is `side_delta` (`E`), `build` is `self_round_old` (`X_k`).
    let probe_is_left = !self_is_left;

    while let Some((pb, pkeys)) = probe_iter.next_batch()? {
        let pn = pb.num_rows();
        if pn == 0 {
            continue;
        }
        let pws = pb.weights_slice();
        let probe_row_bytes: Vec<usize> = (0..pn)
            .map(|r| spill_gather_row_bytes(&pb.batch, r).max(8))
            .collect();
        let mut group_start = 0usize;
        while group_start < pn {
            let prefix = keys.extract_prefix(pkeys.key_at(group_start))?;
            let mut group_end = group_start + 1;
            while group_end < pn {
                let next_prefix = keys.extract_prefix(pkeys.key_at(group_end))?;
                if next_prefix != prefix {
                    break;
                }
                group_end += 1;
            }
            if !keys.is_empty() && prefix == [JOIN_NULL_SENTINEL] {
                group_start = group_end;
                continue;
            }

            seek_prefix.clear();
            seek_prefix.extend_from_slice(&round_prefix);
            if !keys.is_empty() {
                seek_prefix.extend_from_slice(prefix);
            }
            let hi = prefix_successor(&seek_prefix);
            let mut build_iter =
                self_round_old.seek_range_iter(&seek_prefix, hi.as_deref(), cancelled)?;
            while let Some(bb) = build_iter.next_payload_batch()? {
                let bn = bb.num_rows();
                if bn == 0 {
                    continue;
                }
                let self_rb = strip_round_column(&bb.batch, self_in_schema)?;
                let bws = bb.weights_slice();
                let build_row_bytes: Vec<usize> = (0..bn)
                    .map(|r| spill_gather_row_bytes(&self_rb, r).max(8))
                    .collect();
                let (left_rb, right_rb) = if probe_is_left {
                    (&pb.batch, &self_rb)
                } else {
                    (&self_rb, &pb.batch)
                };

                for p_row in group_start..group_end {
                    let pw = i128::from(pws.map_or(1i64, |s| s[p_row]));
                    if pw == 0 {
                        continue;
                    }
                    let prb = probe_row_bytes[p_row];
                    for b_row in 0..bn {
                        let bw = i128::from(bws.map_or(1i64, |s| s[b_row]));
                        if bw == 0 {
                            continue;
                        }
                        let prod = pw
                            .checked_mul(bw)
                            .ok_or_else(|| Error::SqlExec("JOIN weight overflow".into()))?;
                        let pair_bytes = prb
                            .saturating_add(build_row_bytes[b_row])
                            .saturating_add(24);
                        if !weight_buf.is_empty()
                            && tile_est_bytes.saturating_add(pair_bytes) > tile_byte_cap
                        {
                            flush_join_tile(
                                output_schema,
                                left_rb,
                                right_rb,
                                &left_idx_buf,
                                &right_idx_buf,
                                &weight_buf,
                                tile_est_bytes,
                                residual,
                                memory,
                                consolidator,
                            )?;
                            left_idx_buf.clear();
                            right_idx_buf.clear();
                            weight_buf.clear();
                            tile_est_bytes = 0;
                        }
                        if probe_is_left {
                            left_idx_buf.push(p_row as u32);
                            right_idx_buf.push(b_row as u32);
                        } else {
                            left_idx_buf.push(b_row as u32);
                            right_idx_buf.push(p_row as u32);
                        }
                        weight_buf.push(prod);
                        tile_est_bytes = tile_est_bytes.saturating_add(pair_bytes);

                        if weight_buf.len() >= tile_limit || tile_est_bytes >= tile_byte_cap {
                            flush_join_tile(
                                output_schema,
                                left_rb,
                                right_rb,
                                &left_idx_buf,
                                &right_idx_buf,
                                &weight_buf,
                                tile_est_bytes,
                                residual,
                                memory,
                                consolidator,
                            )?;
                            left_idx_buf.clear();
                            right_idx_buf.clear();
                            weight_buf.clear();
                            tile_est_bytes = 0;
                        }
                    }
                }
                if !weight_buf.is_empty() {
                    flush_join_tile(
                        output_schema,
                        left_rb,
                        right_rb,
                        &left_idx_buf,
                        &right_idx_buf,
                        &weight_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        consolidator,
                    )?;
                    left_idx_buf.clear();
                    right_idx_buf.clear();
                    weight_buf.clear();
                    tile_est_bytes = 0;
                }
            }
            group_start = group_end;
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MergePick {
    LeftOnly,
    RightOnly,
    Both,
}

/// Row-by-row sorted cursor over a [`SpineScanIter`] for 2-way `dc_i ∪ excl` merges.
struct KeyedScanStream<'a> {
    iter: Option<SpineScanIter<'a>>,
    batch: Option<ExecBatch>,
    keys: Option<OwnedEncodedKeys>,
    row: usize,
}

impl<'a> KeyedScanStream<'a> {
    fn empty() -> Self {
        Self {
            iter: None,
            batch: None,
            keys: None,
            row: 0,
        }
    }

    fn new(iter: SpineScanIter<'a>) -> Result<Self> {
        let mut s = Self {
            iter: Some(iter),
            batch: None,
            keys: None,
            row: 0,
        };
        s.refill()?;
        Ok(s)
    }

    fn refill(&mut self) -> Result<()> {
        self.batch = None;
        self.keys = None;
        self.row = 0;
        let Some(iter) = self.iter.as_mut() else {
            return Ok(());
        };
        while let Some((eb, keys)) = iter.next_batch()? {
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
    fn current_weight(&self) -> i64 {
        self.batch
            .as_ref()
            .and_then(|eb| eb.weights_slice())
            .map_or(1, |ws| ws[self.row])
    }

    fn slice_current_row(&self, schema: &SchemaRef) -> Result<RecordBatch> {
        if schema.fields().is_empty() {
            return zero_col_record_batch(Arc::clone(schema), 1);
        }
        let rb = &self.batch.as_ref().unwrap().batch;
        let cols: Vec<ArrayRef> = rb.columns().iter().map(|c| c.slice(self.row, 1)).collect();
        RecordBatch::try_new(Arc::clone(schema), cols).map_err(Into::into)
    }

    fn advance(&mut self) -> Result<()> {
        let n = self.batch.as_ref().map_or(0, ExecBatch::num_rows);
        self.row += 1;
        if self.row >= n {
            self.refill()?;
        }
        Ok(())
    }
}

/// Bounded accumulator converting merged 1-row slices into compact batches before staging.
struct RowBatchAcc {
    schema: SchemaRef,
    memory: Arc<MemoryManager>,
    row_limit: usize,
    byte_cap: usize,
    slices: Vec<RecordBatch>,
    weights: Vec<i64>,
    keys: Vec<Vec<u8>>,
    est_bytes: usize,
}

impl RowBatchAcc {
    fn new(schema: SchemaRef, factory: &SpineFactory) -> Self {
        let byte_cap = (factory.memory.limit_bytes() / 16)
            .clamp(16 * 1024, 256 * 1024)
            .min((factory.memory.limit_bytes() / 4).max(1));
        Self {
            schema,
            memory: Arc::clone(&factory.memory),
            row_limit: factory.target_batch_size.max(1),
            byte_cap,
            slices: Vec::new(),
            weights: Vec::new(),
            keys: Vec::new(),
            est_bytes: 0,
        }
    }

    fn push_row(
        &mut self,
        row: RecordBatch,
        weight: i64,
        key: Vec<u8>,
        flush_fn: impl FnMut(RecordBatch, Vec<i64>, Vec<Vec<u8>>) -> Result<()>,
    ) -> Result<()> {
        let row_bytes = logical_record_batch_bytes(&row)
            .saturating_add(key.len())
            .saturating_add(size_of::<i64>() + 32);
        self.slices.push(row);
        self.weights.push(weight);
        self.keys.push(key);
        self.est_bytes = self.est_bytes.saturating_add(row_bytes);
        if self.weights.len() >= self.row_limit || self.est_bytes >= self.byte_cap {
            self.flush(flush_fn)?;
        }
        Ok(())
    }

    fn flush(
        &mut self,
        mut flush_fn: impl FnMut(RecordBatch, Vec<i64>, Vec<Vec<u8>>) -> Result<()>,
    ) -> Result<()> {
        if self.weights.is_empty() {
            return Ok(());
        }
        let slices = std::mem::take(&mut self.slices);
        let weights = std::mem::take(&mut self.weights);
        let keys = std::mem::take(&mut self.keys);
        let est = std::mem::take(&mut self.est_bytes);
        self.flush_slices(slices, weights, keys, est, &mut flush_fn)
    }

    fn flush_slices(
        &self,
        mut slices: Vec<RecordBatch>,
        mut weights: Vec<i64>,
        mut keys: Vec<Vec<u8>>,
        est: usize,
        flush_fn: &mut impl FnMut(RecordBatch, Vec<i64>, Vec<Vec<u8>>) -> Result<()>,
    ) -> Result<()> {
        let n = weights.len();
        if n == 0 {
            return Ok(());
        }
        let mut res =
            self.memory
                .reserve_with_kind("dbsp_fixed_point_batch", ReservationKind::Spine, None);
        match res.try_grow(est.max(64)) {
            Ok(_) => {}
            Err(Error::MemoryLimitExceeded { .. }) if n > 1 => {
                drop(res);
                let mid = n / 2;
                let right_slices = slices.split_off(mid);
                let right_weights = weights.split_off(mid);
                let right_keys = keys.split_off(mid);
                let est_half = (est / 2).max(64);
                self.flush_slices(slices, weights, keys, est_half, flush_fn)?;
                return self.flush_slices(
                    right_slices,
                    right_weights,
                    right_keys,
                    est_half,
                    flush_fn,
                );
            }
            Err(err) => return Err(err),
        }
        let rb = if self.schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.schema), n)?
        } else if slices.len() == 1 {
            compact_owned_byte_view_record_batch(slices.into_iter().next().unwrap())?
        } else {
            let c = concat_batches(&self.schema, &slices)?;
            compact_owned_byte_view_record_batch(c)?
        };
        drop(res);
        flush_fn(rb, weights, keys)
    }
}
