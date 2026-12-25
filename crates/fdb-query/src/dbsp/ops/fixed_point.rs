//! Spine-backed incremental nested DBSP fixed-point operator ([`FixedPointOp`]) for
//! `WITH RECURSIVE` materialized views (`UNION` and `UNION ALL`).
//!
//! # Mathematical Model
//!
//! For an outer commit `t` and inner recursion rounds `i = 0, 1, 2, ...`:
//! - `C_0 = B` (anchor relation)
//! - Each member sums its branches into C_{i+1}. A k-leaf branch runs k
//!   variants, using the inclusive prefix before the pivot leaf, the frontier
//!   at the pivot, and the exclusive prefix after it. Inputs to the inner DAG
//!   are changes across commits of those three relations.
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
use crate::exec::block::EncodedKeys;
use crate::exec::join_core::conjuncts;

use super::join::{emit_feedback_matches, prepare_right_count_update, right_count_schema};
use crate::exec::pipeline::table_func::TableFuncOp;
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
use crate::sql::ir::RecursiveSelfRole;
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

/// One topologically ordered instruction. Inputs index earlier instructions.
pub(crate) enum InnerStepOp {
    Read {
        member: usize,
        role: RecursiveSelfRole,
        schema: SchemaRef,
    },
    Filter {
        input: usize,
        predicate: VecExpr,
        output_schema: SchemaRef,
    },
    Project {
        input: usize,
        exprs: Vec<VecExpr>,
        output_types: Vec<DataType>,
        output_schema: SchemaRef,
    },
    TableFunc {
        input: usize,
        op: TableFuncOp,
        output_schema: SchemaRef,
    },
    Join {
        input: usize,
        other: Option<usize>,
        join_idx: usize,
    },
    Union {
        inputs: Vec<usize>,
        schema: SchemaRef,
    },
}

pub(crate) struct InnerJoinSpec {
    /// None denotes a second feedback subtree, also indexed by round.
    pub captured_idx: Option<usize>,
    pub self_is_left: bool,
    pub kind: JoinKind,
    pub keys: JoinKeySpec,
    pub residual: Vec<VecExpr>,
    pub self_in_schema: SchemaRef,
    pub side_schema: SchemaRef,
    pub joined_schema: SchemaRef,
}

struct InnerJoinState {
    captured_idx: Option<usize>,
    side_count_spine: Option<ColumnarSpine>,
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
        let lifted = matches!(spec.kind, JoinKind::Left | JoinKind::Semi | JoinKind::Anti);
        if lifted && (!spec.self_is_left || spec.captured_idx.is_none()) {
            return Err(Error::ViewNotIncremental(
                "recursive outer/semi/anti join must preserve the feedback side".into(),
            ));
        }
        let side_count_spine = if lifted && spec.residual.is_empty() {
            Some(factory.create_spine(right_count_schema(), SpineKeySpec::FullRow)?)
        } else {
            None
        };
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
        let side_spine = if spec.captured_idx.is_none() {
            let mut s = factory.create_spine(
                prepend_round_schema(&spec.side_schema),
                self_round_key_spec.clone(),
            )?;
            s.set_enable_bloom(false);
            s
        } else {
            factory.create_spine(Arc::clone(&spec.side_schema), spec.keys.spine_key_spec())?
        };
        let mut self_round_spine =
            factory.create_spine(Arc::clone(&self_round_schema), self_round_key_spec)?;
        // Probed via `(round, join_prefix)` range seeks rather than full-key point probes.
        self_round_spine.set_enable_bloom(false);

        Ok(Self {
            captured_idx: spec.captured_idx,
            side_count_spine,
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

pub(crate) struct RecMemberSpec {
    pub name: String,
    pub distinct: bool,
    pub schema: SchemaRef,
    pub step_branches: Vec<Vec<InnerStepOp>>,
}

struct RecMemberState {
    cte_name: String,
    rec_schema: SchemaRef,
    candidates_schema: SchemaRef,
    discovered_schema: SchemaRef,
    step_branches: Vec<Vec<InnerStepOp>>,
    candidates: ColumnarSpine,
    discovered: Option<ColumnarSpine>,
}

impl RecMemberState {
    fn new(spec: RecMemberSpec, factory: &SpineFactory) -> Result<Self> {
        let RecMemberSpec {
            name: cte_name,
            distinct,
            schema: rec_schema,
            step_branches,
        } = spec;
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

        Ok(Self {
            cte_name,
            rec_schema,
            candidates_schema,
            discovered_schema,
            step_branches,
            candidates,
            discovered,
        })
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
}

struct MemberStep<'a> {
    candidates: SpineSnapshot,
    max_round: Option<i64>,
    probe: SpineWeightProbe,
    discovered: Option<SpineSnapshot>,
    cursor: Option<SpinePrefixCursor>,
    cand: SpineRunStager<'a>,
    disc: Option<SpineRunStager<'a>>,
    excl: Option<ColumnarSpine>,
    live: usize,
    bag: Option<DeltaConsolidator>,
    dc: SpineSnapshot,
}

struct RoundInputs {
    frontier: SpineSnapshot,
    before: Option<SpineSnapshot>,
    through: Option<SpineSnapshot>,
}

impl RecMemberState {
    fn begin<'a>(
        &'a self,
        base: Option<&SpineSnapshot>,
        factory: &SpineFactory,
    ) -> Result<MemberStep<'a>> {
        let candidates = self.candidates.snapshot();
        let discovered = self.discovered.as_ref().map(ColumnarSpine::snapshot);
        let schema = Arc::clone(&self.rec_schema);
        Ok(MemberStep {
            max_round: max_live_round(&candidates, factory.cancelled())?,
            probe: candidates.weight_probe(),
            candidates,
            cursor: discovered
                .as_ref()
                .map(|s| s.reusable_prefix_cursor(16))
                .transpose()?,
            discovered,
            cand: self.candidates.run_stager(),
            disc: self.discovered.as_ref().map(ColumnarSpine::run_stager),
            excl: if self.discovered.is_some() {
                Some(factory.create_temp_spine(schema.clone(), SpineKeySpec::FullRow)?)
            } else {
                None
            },
            live: 0,
            bag: self
                .discovered
                .is_none()
                .then(|| factory.create_temp_consolidator(schema.clone())),
            dc: match base {
                Some(base) => eval_align_snapshot(base, &schema, factory, factory.cancelled())?,
                None => factory.empty_snapshot(schema),
            },
        })
    }

    fn advance(
        &self,
        state: &mut MemberStep<'_>,
        round: i64,
        prefixes: bool,
        past_old: bool,
        factory: &SpineFactory,
    ) -> Result<RoundInputs> {
        let old = state.max_round.is_some_and(|m| round <= m);
        let before = if prefixes {
            state.excl.as_ref().map(ColumnarSpine::snapshot)
        } else {
            None
        };
        let (frontier, positive) = if let Some(excl) = &mut state.excl {
            self.advance_distinct_round(
                round,
                &state.dc,
                old,
                &mut state.probe,
                state.discovered.as_ref().unwrap(),
                state.cursor.as_mut().unwrap(),
                excl,
                &mut state.live,
                &mut state.cand,
                state.disc.as_mut().unwrap(),
                factory,
            )?
        } else {
            self.advance_bag_round(
                round,
                &state.dc,
                old,
                &mut state.probe,
                &mut state.cand,
                state.bag.as_mut().unwrap(),
                factory,
            )?
        };
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count(
            "fixed_point_delta_rows",
            frontier.runs().iter().map(|r| r.row_count() as usize).sum(),
        );
        let limit = factory.max_recursion_rounds;
        if round as usize >= limit
            && (positive
                || (old
                    && self.round_has_untouched_live_frontier(
                        round,
                        &state.candidates,
                        state.discovered.as_ref(),
                        &frontier,
                        factory.cancelled(),
                    )?))
        {
            return Err(Error::RecursionLimitExceeded {
                cte: self.cte_name.clone(),
                kind: crate::error::RecursionLimitKind::Rounds,
                count: round as u64 + 1,
                limit: limit as u64,
            });
        }
        let through = if prefixes {
            state.excl.as_ref().map(ColumnarSpine::snapshot)
        } else {
            None
        };
        // Prefix traces continue through the previous high-water round even
        // after a shrink. A newly reached round has no prior join inputs:
        // initialize it with the entire prefix, including unchanged old rows.
        let prefix = |delta: SpineSnapshot| -> Result<SpineSnapshot> {
            if !past_old {
                return Ok(delta);
            }
            let old = state.discovered.as_ref().unwrap();
            if old.is_physically_empty() {
                return Ok(delta);
            }
            let mut cons = factory.create_temp_consolidator(self.rec_schema.clone());
            let mut iter = old.scan_all(factory.cancelled())?;
            while let Some(eb) = iter.next_payload_batch()? {
                let rb = eb
                    .batch
                    .project(&(0..self.rec_schema.fields().len()).collect::<Vec<_>>())?;
                cons.push_batch(&eb.into_projected(rb))?;
            }
            append_snapshot(&mut cons, &delta, factory)?;
            cons.finish()
        };
        Ok(RoundInputs {
            frontier,
            before: before.map(prefix).transpose()?,
            through: through.map(prefix).transpose()?,
        })
    }
}

fn append_snapshot(
    cons: &mut DeltaConsolidator,
    snap: &SpineSnapshot,
    factory: &SpineFactory,
) -> Result<()> {
    let mut iter = snap.scan_all(factory.cancelled())?;
    while let Some(eb) = iter.next_payload_batch()? {
        cons.push_batch(&eb)?;
    }
    Ok(())
}

fn union(
    snapshots: Vec<SpineSnapshot>,
    schema: &SchemaRef,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    let mut inputs = snapshots
        .into_iter()
        .filter(|s| !s.is_physically_empty())
        .peekable();
    let Some(first) = inputs.next() else {
        return Ok(factory.empty_snapshot(schema.clone()));
    };
    if inputs.peek().is_none() {
        return eval_align_snapshot(&first, schema, factory, factory.cancelled());
    }
    let mut cons = factory.create_temp_consolidator(schema.clone());
    for input in std::iter::once(first).chain(inputs) {
        append_snapshot(
            &mut cons,
            &eval_align_snapshot(&input, schema, factory, factory.cancelled())?,
            factory,
        )?;
    }
    cons.finish()
}

struct JoinStep<'a> {
    self_stager: SpineRunStager<'a>,
    self_old: SpineSnapshot,
    max_round: Option<i64>,
    side_stager: Option<SpineRunStager<'a>>,
    side_update: Option<PreparedSpineUpdate>,
    side_delta: SpineSnapshot,
    side_new: SpineSnapshot,
    count_update: Option<PreparedSpineUpdate>,
}

impl InnerJoinState {
    fn begin<'a>(
        &'a self,
        captured: &[&SpineSnapshot],
        factory: &SpineFactory,
    ) -> Result<JoinStep<'a>> {
        let self_old = self.self_round_spine.snapshot();
        let mut max_round = max_live_round(&self_old, factory.cancelled())?;
        let mut side_stager = None;
        let mut side_update = None;
        let mut side_delta = factory.empty_snapshot(self.side_schema.clone());
        let side_new = if let Some(idx) = self.captured_idx {
            let (runs, delta) = self
                .side_spine
                .stage_snapshot_with_keys(captured[idx], |eb| {
                    encode_join_side_keys(
                        eb,
                        self.side_key_exprs(),
                        &self.keys.null_safe,
                        self.keys.bloom_types.as_deref(),
                        false,
                    )
                })?;
            side_delta = delta;
            let update = self.side_spine.prepare_from_staged_runs_inner(runs, true)?;
            let snap = update.snapshot();
            side_update = Some(update);
            snap
        } else {
            side_stager = Some(self.side_spine.run_stager());
            let old = self.side_spine.snapshot();
            max_round = max_round.max(max_live_round(&old, factory.cancelled())?);
            old
        };
        let count_update = self
            .side_count_spine
            .as_ref()
            .map(|s| {
                prepare_right_count_update(
                    s,
                    &side_delta,
                    &self.keys,
                    factory.target_batch_size,
                    factory.cancelled(),
                )
            })
            .transpose()?;
        Ok(JoinStep {
            self_stager: self.self_round_spine.run_stager(),
            self_old,
            max_round,
            side_stager,
            side_update,
            side_delta,
            side_new,
            count_update,
        })
    }
}

/// Updates are in the same fixed order as apply_prepared_into. No allocation
/// or fallible work remains when the containing commit is published.
pub struct PreparedFixedPointStep {
    updates: Vec<PreparedSpineUpdate>,
    outputs: Vec<SpineSnapshot>,
}

impl PreparedFixedPointStep {
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.outputs[0]
    }
    pub(crate) fn outputs(&self) -> &[SpineSnapshot] {
        &self.outputs
    }
    pub fn retired_spine_count(&self) -> usize {
        self.updates.len()
    }
    pub fn added_compactions(&self) -> u64 {
        self.updates
            .iter()
            .map(PreparedSpineUpdate::added_compactions)
            .fold(0, u64::saturating_add)
    }
}

pub struct FixedPointOp {
    members: Vec<RecMemberState>,
    joins: Vec<InnerJoinState>,
    prefixes: bool,
}

impl StateSlots for FixedPointOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        let mut out = Vec::new();
        for (i, m) in (0u32..).zip(&self.members) {
            out.push((SlotRole::FixedPointCandidates, Some(i), &m.candidates));
            if let Some(s) = &m.discovered {
                out.push((SlotRole::FixedPointDiscovered, Some(i), s));
            }
        }
        for (i, j) in (0u32..).zip(&self.joins) {
            out.push((SlotRole::FixedPointSide, Some(i), &j.side_spine));
            out.push((SlotRole::FixedPointJoinInput, Some(i), &j.self_round_spine));
            if let Some(s) = &j.side_count_spine {
                out.push((SlotRole::FixedPointSideCount, Some(i), s));
            }
        }
        out.sort_by_key(|(role, i, _)| (*role, *i));
        out
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        let mut out = Vec::new();
        for (i, m) in (0u32..).zip(&mut self.members) {
            out.push((SlotRole::FixedPointCandidates, Some(i), &mut m.candidates));
            if let Some(s) = &mut m.discovered {
                out.push((SlotRole::FixedPointDiscovered, Some(i), s));
            }
        }
        for (i, j) in (0u32..).zip(&mut self.joins) {
            out.push((SlotRole::FixedPointSide, Some(i), &mut j.side_spine));
            out.push((
                SlotRole::FixedPointJoinInput,
                Some(i),
                &mut j.self_round_spine,
            ));
            if let Some(s) = &mut j.side_count_spine {
                out.push((SlotRole::FixedPointSideCount, Some(i), s));
            }
        }
        out.sort_by_key(|(role, i, _)| (*role, *i));
        out
    }
}

impl FixedPointOp {
    pub(crate) fn new(
        members: Vec<RecMemberSpec>,
        joins: Vec<InnerJoinSpec>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        let prefixes = members
            .iter()
            .flat_map(|m| &m.step_branches)
            .flatten()
            .any(|op| {
                matches!(
                    op,
                    InnerStepOp::Read {
                        role: RecursiveSelfRole::Old | RecursiveSelfRole::New,
                        ..
                    }
                )
            });
        Ok(Self {
            members: members
                .into_iter()
                .map(|m| RecMemberState::new(m, factory))
                .collect::<Result<_>>()?,
            joins: joins
                .into_iter()
                .map(|j| InnerJoinState::new(j, factory))
                .collect::<Result<_>>()?,
            prefixes,
        })
    }

    pub(crate) fn feedback_layout(&self) -> Vec<u32> {
        let mut out = Vec::new();
        for m in &self.members {
            out.push(m.step_branches.len() as u32);
            for branch in &m.step_branches {
                out.push(branch.len() as u32);
                for step in branch {
                    match step {
                        InnerStepOp::Read { member, role, .. } => out.extend([
                            0,
                            *member as u32,
                            match role {
                                RecursiveSelfRole::Delta => 0,
                                RecursiveSelfRole::Old => 1,
                                RecursiveSelfRole::New => 2,
                                _ => unreachable!(),
                            },
                        ]),
                        InnerStepOp::Filter { input, .. } => out.extend([1, *input as u32]),
                        InnerStepOp::Project { input, .. } => out.extend([2, *input as u32]),
                        InnerStepOp::TableFunc { input, .. } => out.extend([3, *input as u32]),
                        InnerStepOp::Join {
                            input,
                            other,
                            join_idx,
                        } => {
                            let j = &self.joins[*join_idx];
                            out.extend([
                                4,
                                *input as u32,
                                *join_idx as u32,
                                j.self_is_left as u32,
                                other.is_some() as u32,
                                other.or(j.captured_idx).unwrap() as u32,
                            ]);
                        }
                        InnerStepOp::Union { inputs, .. } => {
                            out.extend([5, inputs.len() as u32]);
                            out.extend(inputs.iter().map(|&i| i as u32));
                        }
                    }
                }
            }
        }
        out
    }

    pub fn distinct(&self) -> bool {
        self.members[0].discovered.is_some()
    }
    pub fn cte_name(&self) -> &str {
        &self.members[0].cte_name
    }
    pub fn always_empty_step(&self) -> bool {
        self.members.iter().all(|m| m.step_branches.is_empty())
    }
    pub fn spine_count(&self) -> usize {
        self.slots().len()
    }
    pub fn stats(&self) -> Vec<SpineStats> {
        self.slots().iter().map(|(_, _, s)| s.stats()).collect()
    }
    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        for (_, _, s) in self.slots_mut() {
            s.flush_all_to_disk(sync_data)?;
        }
        Ok(())
    }

    pub fn prepare_step(
        &self,
        bases: &[Option<&SpineSnapshot>],
        captured: &[&SpineSnapshot],
        factory: &SpineFactory,
    ) -> Result<PreparedFixedPointStep> {
        factory.check_cancelled()?;
        let mut members = self
            .members
            .iter()
            .zip(bases)
            .map(|(m, b)| m.begin(*b, factory))
            .collect::<Result<Vec<_>>>()?;
        let mut joins = self
            .joins
            .iter()
            .map(|j| j.begin(captured, factory))
            .collect::<Result<Vec<_>>>()?;
        let max_old = members
            .iter()
            .map(|m| m.max_round)
            .chain(joins.iter().map(|j| j.max_round))
            .max()
            .flatten();
        let sides_changed = joins.iter().any(|j| !j.side_delta.is_physically_empty());
        let mut round = 0i64;
        loop {
            factory.check_cancelled()?;
            let past_old = max_old.is_none_or(|m| round > m);
            if members.iter().all(|m| m.dc.is_physically_empty())
                && (past_old || (!sides_changed && members.iter().all(|m| m.live == 0)))
            {
                break;
            }
            // Barrier: all members see the same cut, including members without anchors.
            let inputs = self
                .members
                .iter()
                .zip(&mut members)
                .map(|(m, state)| m.advance(state, round, self.prefixes, past_old, factory))
                .collect::<Result<Vec<_>>>()?;
            for (m, state) in self.members.iter().zip(&mut members) {
                let branches = m
                    .step_branches
                    .iter()
                    .map(|branch| self.eval_branch(branch, round, &inputs, &mut joins, factory))
                    .collect::<Result<_>>()?;
                state.dc = union(branches, &m.rec_schema, factory)?;
            }
            round = round
                .checked_add(1)
                .ok_or_else(|| Error::SqlExec("recursive round counter overflow".into()))?;
        }

        let mut updates = Vec::new();
        let mut outputs = Vec::new();
        for (m, state) in self.members.iter().zip(members) {
            let mut cons = state
                .bag
                .unwrap_or_else(|| factory.create_temp_consolidator(m.rec_schema.clone()));
            if let Some(excl) = state.excl
                && state.live != 0
            {
                append_snapshot(&mut cons, &excl.snapshot(), factory)?;
            }
            outputs.push(cons.finish()?);
            updates.push(
                m.candidates
                    .prepare_from_staged_runs_inner(state.cand.finish()?, true)?,
            );
            if let (Some(s), Some(stager)) = (&m.discovered, state.disc) {
                updates.push(s.prepare_from_staged_runs_inner(stager.finish()?, true)?);
            }
        }
        for (j, state) in self.joins.iter().zip(joins) {
            updates.push(match state.side_update {
                Some(update) => update,
                None => j
                    .side_spine
                    .prepare_from_staged_runs_inner(state.side_stager.unwrap().finish()?, true)?,
            });
            updates.push(
                j.self_round_spine
                    .prepare_from_staged_runs_inner(state.self_stager.finish()?, true)?,
            );
            updates.extend(state.count_update);
        }
        Ok(PreparedFixedPointStep { updates, outputs })
    }

    pub fn apply_prepared_into(
        &mut self,
        step: PreparedFixedPointStep,
        retired: &mut RetireSlots<RetiredSpineResources>,
    ) -> SpineSnapshot {
        let mut updates = step.updates.into_iter();
        let mut apply =
            |s: &mut ColumnarSpine| retired.push(s.apply_prepared(updates.next().unwrap()));
        for m in &mut self.members {
            apply(&mut m.candidates);
            if let Some(s) = &mut m.discovered {
                apply(s);
            }
        }
        for j in &mut self.joins {
            apply(&mut j.side_spine);
            apply(&mut j.self_round_spine);
            if let Some(s) = &mut j.side_count_spine {
                apply(s);
            }
        }
        debug_assert!(updates.next().is_none());
        step.outputs.into_iter().next().unwrap()
    }

    fn eval_branch(
        &self,
        branch: &[InnerStepOp],
        round: i64,
        inputs: &[RoundInputs],
        joins: &mut [JoinStep<'_>],
        factory: &SpineFactory,
    ) -> Result<SpineSnapshot> {
        let mut streams: Vec<SpineSnapshot> = Vec::with_capacity(branch.len());
        let cancelled = factory.cancelled();
        for op in branch {
            factory.check_cancelled()?;
            let snap = match op {
                InnerStepOp::Read {
                    member,
                    role,
                    schema,
                } => {
                    let input = &inputs[*member];
                    let snap = match role {
                        RecursiveSelfRole::Old => input.before.as_ref().unwrap(),
                        RecursiveSelfRole::New => input.through.as_ref().unwrap(),
                        _ => &input.frontier,
                    };
                    eval_align_snapshot(snap, schema, factory, cancelled)?
                }
                InnerStepOp::Filter {
                    input,
                    predicate,
                    output_schema,
                } => eval_filter_snapshot(
                    &streams[*input],
                    predicate,
                    output_schema,
                    factory,
                    cancelled,
                )?,
                InnerStepOp::Project {
                    input,
                    exprs,
                    output_types,
                    output_schema,
                } => eval_project_snapshot(
                    &streams[*input],
                    exprs,
                    output_types,
                    output_schema,
                    factory,
                    cancelled,
                )?,
                InnerStepOp::TableFunc {
                    input,
                    op,
                    output_schema,
                } => crate::dbsp::circuit::eval_table_func_snapshot(
                    op,
                    &streams[*input],
                    output_schema,
                    factory,
                )?,
                InnerStepOp::Union { inputs, schema } => union(
                    inputs.iter().map(|&i| streams[i].clone()).collect(),
                    schema,
                    factory,
                )?,
                InnerStepOp::Join {
                    input,
                    other,
                    join_idx,
                } => eval_inner_join_round(
                    &self.joins[*join_idx],
                    round,
                    &streams[*input],
                    other.map(|i| &streams[i]),
                    &mut joins[*join_idx],
                    factory,
                )?,
            };
            streams.push(snap);
        }
        Ok(streams.pop().unwrap())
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

/// Sort a round delta once and retain the same keys under the round prefix.
#[allow(clippy::too_many_arguments)]
fn stage_round(
    input: &SpineSnapshot,
    schema: &SchemaRef,
    round_schema: &SchemaRef,
    round: i64,
    keys: &JoinKeySpec,
    exprs: &[VecExpr],
    keep_null: bool,
    stager: &mut SpineRunStager<'_>,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    if input.is_physically_empty() {
        return Ok(factory.empty_snapshot(schema.clone()));
    }
    let temp = factory.create_temp_spine(schema.clone(), keys.spine_key_spec())?;
    let (_, snap) = temp.stage_snapshot_with_keys(input, |eb| {
        encode_join_side_keys(
            eb,
            exprs,
            &keys.null_safe,
            keys.bloom_types.as_deref(),
            keep_null,
        )
    })?;
    let mut iter = snap.scan_all(factory.cancelled())?;
    while let Some((eb, k)) = iter.next_batch()? {
        stager.push(
            &prepend_round_batch(&eb, round, round_schema)?,
            &prepend_round_to_keys(round, &k)?,
        )?;
    }
    drop(iter);
    Ok(snap)
}

/// For a captured input use ΔX ⋈ E_new + X_old ⋈ ΔE. When both sides
/// depend on feedback, E also has a round trace. Probe both old traces
/// and include ΔX ⋈ ΔE exactly once.
fn eval_inner_join_round(
    j: &InnerJoinState,
    round: i64,
    dx_in: &SpineSnapshot,
    other: Option<&SpineSnapshot>,
    state: &mut JoinStep<'_>,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    let cancelled = factory.cancelled();
    let lifted = matches!(j.kind, JoinKind::Left | JoinKind::Semi | JoinKind::Anti);
    let output = if matches!(j.kind, JoinKind::Semi | JoinKind::Anti) {
        &j.self_in_schema
    } else {
        &j.joined_schema
    };
    let staged_dx_snap = stage_round(
        dx_in,
        &j.self_in_schema,
        &j.self_round_schema,
        round,
        &j.keys,
        j.self_key_exprs(),
        lifted,
        &mut state.self_stager,
        factory,
    )?;
    let dynamic;
    let (side_delta, build) = if let Some(other) = other {
        dynamic = stage_round(
            other,
            &j.side_schema,
            j.side_spine.schema(),
            round,
            &j.keys,
            j.side_key_exprs(),
            false,
            state.side_stager.as_mut().unwrap(),
            factory,
        )?;
        (&dynamic, &dynamic)
    } else {
        (&state.side_delta, &state.side_new)
    };
    let old = state.max_round.is_some_and(|r| round <= r);
    let self_round_old = &state.self_old;
    let has_term1 = !staged_dx_snap.is_physically_empty() && !build.is_physically_empty();
    let has_term2 = old && !side_delta.is_physically_empty();
    let has_term3 = other.is_some() && old && !staged_dx_snap.is_physically_empty();
    let mut out_cons = factory.create_temp_consolidator(output.clone());
    if lifted {
        let old_counts = j.side_count_spine.as_ref().map(ColumnarSpine::snapshot);
        let new_counts = state
            .count_update
            .as_ref()
            .map(PreparedSpineUpdate::snapshot);
        let new = (build, new_counts.as_ref());
        let mut iter = staged_dx_snap.scan_all(cancelled)?;
        while let Some((eb, keys)) = iter.next_batch()? {
            emit_feedback_matches(
                j.kind,
                &j.keys,
                &j.residual,
                &j.joined_schema,
                &eb,
                &keys,
                0,
                None,
                new,
                factory,
                &mut out_cons,
            )?;
        }
        if has_term2 {
            let old_side = j.side_spine.snapshot();
            let prefix = encode_round_key_prefix(round);
            let mut iter = self_round_old.seek_prefix_iter(&prefix, cancelled)?;
            while let Some((eb, keys)) = iter.next_batch()? {
                let rb = strip_round_column(&eb.batch, &j.self_in_schema)?;
                emit_feedback_matches(
                    j.kind,
                    &j.keys,
                    &j.residual,
                    &j.joined_schema,
                    &eb.into_projected(rb),
                    &keys,
                    prefix.len(),
                    Some((&old_side, old_counts.as_ref())),
                    new,
                    factory,
                    &mut out_cons,
                )?;
            }
        }
        if j.kind != JoinKind::Left {
            return out_cons.finish();
        }
    }
    let defer = (has_term1 as u8 + has_term2 as u8 + has_term3 as u8) > 1 && !j.residual.is_empty();
    let mut pending = defer.then(|| factory.create_temp_consolidator(j.joined_schema.clone()));
    let target = pending.as_mut().unwrap_or(&mut out_cons);
    let early = if defer { &[][..] } else { &j.residual[..] };
    if has_term1 {
        emit_inner_join_probe(
            &staged_dx_snap,
            build,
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
    if has_term3 {
        emit_side_delta_probe_round_spine(
            &staged_dx_snap,
            &state.side_new,
            round,
            !j.self_is_left,
            &j.side_schema,
            &j.keys,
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
