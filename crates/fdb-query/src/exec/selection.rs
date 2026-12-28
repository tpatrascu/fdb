//! Active rows are local to a synchronous call. The input owns its Arrow
//! buffers for the entire borrow. Only a dense ExecBatch can escape.
use super::spill::ReservationKind;
use super::{ExecBatch, MemoryReservation, OpContext, VecExpr, zero_col_record_batch};
use crate::error::{Error, Result};
use crate::types::{DataType, Value};
use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::{filter::FilterBuilder, take};
use std::sync::Arc;

#[derive(Debug)]
enum Selection {
    // Includes identity and empty. No allocation, even for large inputs.
    Range { start: usize, len: usize },
    Mask(BooleanArray, usize),
    Indices(UInt32Array),
}

impl Selection {
    fn mask(mask: BooleanArray, n: usize) -> Result<Self> {
        if mask.len() != n || mask.null_count() != 0 {
            return Err(Error::InvalidSchema("invalid active row mask".into()));
        }
        let len = mask.true_count();
        if len == 0 || len == n {
            return Ok(Self::Range { start: 0, len });
        }
        let start = mask.values().set_indices().next().unwrap();
        if mask.values().slice(start, len).count_set_bits() == len {
            return Ok(Self::Range { start, len });
        }
        Ok(Self::Mask(mask, len))
    }

    fn indices(idx: UInt32Array, n: usize) -> Result<Self> {
        let v = idx.values();
        if idx.null_count() != 0
            || v.last().is_some_and(|&i| i as usize >= n)
            || v.windows(2).any(|p| p[0] >= p[1])
        {
            return Err(Error::InvalidSchema("invalid active row indices".into()));
        }
        let start = v.first().copied().unwrap_or(0) as usize;
        if v.is_empty() || v[v.len() - 1] as usize - start == v.len() - 1 {
            return Ok(Self::Range {
                start,
                len: v.len(),
            });
        }
        Ok(Self::Indices(idx))
    }

    fn len(&self) -> usize {
        match self {
            Self::Range { len, .. } | Self::Mask(_, len) => *len,
            Self::Indices(i) => i.len(),
        }
    }

    // Map a mask on a compact expression result back to physical positions.
    fn compose(&self, mask: BooleanArray, n: usize) -> Result<Self> {
        if mask.len() != self.len() || mask.null_count() != 0 {
            return Err(Error::InvalidSchema("invalid logical row mask".into()));
        }
        if self.len() == n {
            return Self::mask(mask, n);
        }
        let mut positions = Vec::with_capacity(mask.true_count());
        let mut keep = |row: usize| -> Result<()> {
            positions.push(
                u32::try_from(row)
                    .map_err(|_| Error::InvalidSchema("active row exceeds u32".into()))?,
            );
            Ok(())
        };
        match self {
            Self::Range { start, .. } => {
                for i in mask.values().set_indices() {
                    keep(start + i)?;
                }
            }
            Self::Mask(prev, _) => {
                for (i, row) in prev.values().set_indices().enumerate() {
                    if mask.value(i) {
                        keep(row)?;
                    }
                }
            }
            Self::Indices(prev) => {
                for i in mask.values().set_indices() {
                    keep(prev.value(i) as usize)?;
                }
            }
        }
        Self::indices(positions.into(), n)
    }
}

/// Who pays for the new buffers of a dense output built from an uncharged
/// input. Charged and pinned inputs always charge their outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FreshOutput {
    /// DBSP charges every derived delta, as its filter always has.
    Charged,
    /// A fresh SQL source batch is bounded by its source and is charged
    /// when a sink stages it. Its filtered output stays uncharged, as
    /// `FilterOp` and scan residuals always left it. Charging it here as
    /// well would count the same rows twice under a tight limit.
    Uncharged,
}

pub(crate) struct BatchView<'a> {
    input: &'a ExecBatch,
    active: Selection,
    // Both the current selection and its replacement can coexist during composition.
    scratch: MemoryReservation,
    fresh: FreshOutput,
}

impl<'a> BatchView<'a> {
    pub(crate) fn new(input: &'a ExecBatch, scratch: MemoryReservation) -> Self {
        Self {
            input,
            active: Selection::Range {
                start: 0,
                len: input.num_rows(),
            },
            scratch,
            fresh: FreshOutput::Charged,
        }
    }

    pub(crate) fn with_fresh_output(mut self, fresh: FreshOutput) -> Self {
        self.fresh = fresh;
        self
    }

    // Whether the output's new buffers must be admitted and attached.
    fn charges_output(&self) -> bool {
        self.fresh == FreshOutput::Charged || self.input.is_charged_or_pinned()
    }

    pub(crate) fn len(&self) -> usize {
        self.active.len()
    }

    pub(crate) fn restrict(&mut self, mask: BooleanArray) -> Result<()> {
        let n = self.input.num_rows();
        if self.len() != n && mask.len() == self.len() && mask.null_count() == 0 {
            let count = mask.true_count();
            if count == self.len() {
                return Ok(());
            }
            if count == 0 {
                self.active = Selection::Range { start: 0, len: 0 };
                return Ok(());
            }
            if let Selection::Range { start, .. } = self.active {
                let first = mask.values().set_indices().next().unwrap();
                if mask.values().slice(first, count).count_set_bits() == count {
                    self.active = Selection::Range {
                        start: start + first,
                        len: count,
                    };
                    return Ok(());
                }
            }
            let prior = if matches!(self.active, Selection::Indices(_)) {
                self.len()
            } else {
                0
            };
            let masks = (n.div_ceil(8).saturating_add(63) & !63).saturating_mul(5);
            self.scratch
                .resize(masks.saturating_add(count.saturating_add(prior).saturating_mul(4)))?;
        }
        self.active = self.active.compose(mask, n)?;
        Ok(())
    }

    // A total predicate may run directly on the original physical arrays.
    pub(crate) fn intersect(&mut self, mask: BooleanArray) -> Result<()> {
        let n = self.input.num_rows();
        if self.len() == n {
            return self.restrict(mask);
        }
        if mask.len() != n || mask.null_count() != 0 {
            return Err(Error::InvalidSchema("invalid physical row mask".into()));
        }
        self.active = match &self.active {
            Selection::Mask(prev, _) => {
                Selection::mask(BooleanArray::new(prev.values() & mask.values(), None), n)?
            }
            Selection::Range { start, len } => return self.restrict(mask.slice(*start, *len)),
            Selection::Indices(i) => {
                let logical =
                    BooleanArray::from(arrow_buffer::BooleanBuffer::collect_bool(i.len(), |r| {
                        mask.value(i.value(r) as usize)
                    }));
                return self.restrict(logical);
            }
        };
        Ok(())
    }

    /// The projection describes output slots in the physical input. Gather
    /// after pruning, once per distinct projected column and once for weights.
    pub(crate) fn dense(&self, projection: Option<(&[usize], &SchemaRef)>) -> Result<ExecBatch> {
        let input = self.input;
        let projected = if let Some((cols, schema)) = projection {
            if cols.is_empty() {
                zero_col_record_batch(schema.clone(), input.num_rows())?
            } else {
                let arrays =
                    cols.iter()
                        .map(|&i| {
                            input.batch.columns().get(i).cloned().ok_or_else(|| {
                                Error::InvalidSchema("projection out of bounds".into())
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                RecordBatch::try_new(schema.clone(), arrays)?
            }
        } else {
            input.batch.clone()
        };
        if let Selection::Range { start, len } = self.active {
            let b = if projection.is_none() {
                input.clone()
            } else {
                input.clone().into_projected(projected.clone())
            };
            let mut sliced = b.slice_owned(start, len);
            // Slicing makes a new array per column. Restore repeated
            // projections so compaction copies each payload only once.
            if sliced.num_columns() == projected.num_columns() {
                let mut cols = sliced.batch.columns().to_vec();
                let mut aliased = false;
                for i in 0..cols.len() {
                    if let Some(j) = projected.columns()[..i]
                        .iter()
                        .position(|a| Arc::ptr_eq(a, &projected.columns()[i]))
                    {
                        cols[i] = Arc::clone(&cols[j]);
                        aliased = true;
                    }
                }
                if aliased {
                    sliced.batch = RecordBatch::try_new(sliced.batch.schema(), cols)?;
                }
            }
            if len == 0
                || len == input.num_rows()
                || !super::batch::has_byte_view_columns(&sliced.batch)
            {
                return Ok(sliced);
            }
            // Only a sparse view may need a new backing at a dense boundary.
            // Keep the original groups live while the replacement is made.
            let charge = self.charges_output();
            let mut work = self.scratch.sibling("selection_view");
            if charge {
                work.try_grow(sliced.exact_detached_peak_bytes(0, len))?;
            }
            let compacted =
                super::batch::compact_sparse_byte_view_record_batch(sliced.batch.clone())?;
            if compacted
                .columns()
                .iter()
                .zip(sliced.batch.columns())
                .all(|(a, b)| Arc::ptr_eq(a, b))
            {
                return Ok(sliced);
            }
            if !charge {
                return Ok(sliced.into_projected(compacted));
            }
            work.resize(sliced.uncovered_output_bytes(&compacted, sliced.weights.as_ref()))?;
            return Ok(sliced.into_projected_with_reservation(compacted, Some(work)));
        }

        // Arrow filter and take share out-of-line byte-view data. Cover any
        // fresh payload as well as output buffers and validity alignment.
        let charge = self.charges_output();
        let mut res = self.scratch.sibling("selection_output");
        let mut bound = self
            .len()
            .saturating_mul(usize::from(input.weights.is_some()) * 8)
            .saturating_add(64);
        for col in projected.columns() {
            use arrow_schema::DataType;
            let width = match col.data_type() {
                DataType::Boolean | DataType::Null => 1,
                DataType::Int32 | DataType::Float32 => 4,
                DataType::Utf8View | DataType::BinaryView => 16,
                _ => 8,
            };
            bound = bound
                .saturating_add(
                    self.len()
                        .saturating_mul(width + usize::from(col.nulls().is_some())),
                )
                .saturating_add(128);
        }
        let views = super::batch::has_byte_view_columns(&projected);
        if views && charge {
            // Selected descriptors can coexist with compacted descriptors and
            // payload. Size the actual selected lanes, including skewed strings.
            let payload = |row| super::spill::run_file::spill_gather_row_bytes(&projected, row);
            let extra = match &self.active {
                Selection::Indices(i) => i
                    .values()
                    .iter()
                    .map(|&r| payload(r as usize))
                    .fold(0usize, usize::saturating_add),
                Selection::Mask(m, _) => m
                    .values()
                    .set_indices()
                    .map(payload)
                    .fold(0usize, usize::saturating_add),
                _ => unreachable!(),
            };
            bound = bound.saturating_add(extra);
        }
        if charge {
            res.try_grow(bound)?;
        }
        let filter = match &self.active {
            Selection::Mask(mask, _) => Some(FilterBuilder::new(mask).build()),
            _ => None,
        };
        let gather = |a: &dyn Array| match &self.active {
            Selection::Indices(i) => take::take(a, i, None),
            Selection::Mask(..) => filter.as_ref().unwrap().filter(a),
            Selection::Range { .. } => unreachable!(),
        };
        let batch = if projected.num_columns() == 0 {
            zero_col_record_batch(projected.schema(), self.len())?
        } else {
            let mut arrays = Vec::with_capacity(projected.num_columns());
            for (i, col) in projected.columns().iter().enumerate() {
                let arr = if let Some(j) = projected.columns()[..i]
                    .iter()
                    .position(|a| Arc::ptr_eq(a, col))
                {
                    Arc::clone(&arrays[j])
                } else {
                    gather(col.as_ref())?
                };
                arrays.push(arr);
            }
            RecordBatch::try_new(projected.schema(), arrays)?
        };
        let weights = input
            .weights
            .as_ref()
            .map(|w| gather(w))
            .transpose()?
            .map(|a| a.as_any().downcast_ref::<Int64Array>().unwrap().clone());
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::transfer(
            "selected_output",
            &input.batch,
            input.weights.as_ref(),
            &batch,
            weights.as_ref(),
        );
        let batch = if views {
            super::batch::compact_sparse_byte_view_record_batch(batch)?
        } else {
            batch
        };
        if !charge {
            return Ok(ExecBatch::from_derived(batch, weights, &[input], None));
        }
        res.resize(input.uncovered_output_bytes(&batch, weights.as_ref()))?;
        Ok(ExecBatch::from_derived(batch, weights, &[input], Some(res)))
    }
}

/// Resolve a pure reference projection. Widening and computed columns
/// keep their own evaluation boundary.
pub(crate) fn passthrough(exprs: &[VecExpr], types: &[DataType]) -> Option<Vec<usize>> {
    if exprs.len() != types.len() {
        return None;
    }
    exprs
        .iter()
        .zip(types)
        .map(|(e, ty)| match e {
            VecExpr::Column {
                index, data_type, ..
            } if data_type == ty => Some(*index),
            _ => None,
        })
        .collect()
}

/// Retry only while the input is still borrowed. No output has escaped
/// and all scratch from the previous attempt has already been released.
#[doc(hidden)]
pub fn sql_filter_project(
    input: &ExecBatch,
    predicates: &[VecExpr],
    projection: Option<(&[usize], &SchemaRef)>,
    ctx: &super::ExecContext<'_>,
) -> Result<ExecBatch> {
    sql_scan_filter_project(input, None, predicates, projection, ctx)
}

/// [`sql_filter_project`] after a predicate pushed to the scan. Its mask seeds the selection, so
/// only rows that pass every predicate are gathered, once, and only the projected columns.
#[doc(hidden)]
pub fn sql_scan_filter_project(
    input: &ExecBatch,
    pushed: Option<&super::ColumnPredicate>,
    predicates: &[VecExpr],
    projection: Option<(&[usize], &SchemaRef)>,
    ctx: &super::ExecContext<'_>,
) -> Result<ExecBatch> {
    let evaluate = || {
        let ops = ctx.op_context();
        filter_view(
            input,
            pushed,
            predicates,
            ctx.params,
            &ops,
            ReservationKind::Olap,
            FreshOutput::Uncharged,
        )?
        .dense(projection)
    };
    // Pressure relief can retry the entire closure after a late allocation failure.
    if predicates.iter().any(VecExpr::has_udf) {
        evaluate()
    } else {
        super::pipeline::pressure::admit_with_relief(
            ctx,
            "selection",
            input.num_rows().div_ceil(8),
            evaluate,
        )
    }
}

pub(crate) fn filter_project(
    input: &ExecBatch,
    predicates: &[VecExpr],
    projection: Option<(&[usize], &SchemaRef)>,
    params: &[Value],
    ctx: &OpContext<'_>,
    kind: ReservationKind,
    fresh: FreshOutput,
) -> Result<ExecBatch> {
    filter_view(input, None, predicates, params, ctx, kind, fresh)?.dense(projection)
}

/// Evaluate `pushed`, then `predicates` in order, over the borrowed input.
pub(crate) fn filter_view<'a>(
    input: &'a ExecBatch,
    pushed: Option<&super::ColumnPredicate>,
    predicates: &[VecExpr],
    params: &[Value],
    ctx: &OpContext<'_>,
    kind: ReservationKind,
    fresh: FreshOutput,
) -> Result<BatchView<'a>> {
    let n = input.num_rows();
    let mut scratch = ctx.reserve_memory("selection_mask", kind);
    // Current predicate and its validity, normalized mask, previous and
    // intersected masks, each with a possible Arrow alignment tail.
    let mask_bytes = n.div_ceil(8).saturating_add(63) & !63;
    scratch.try_grow(mask_bytes.saturating_mul(5))?;
    let mut view = BatchView::new(input, scratch).with_fresh_output(fresh);
    if let Some(pred) = pushed {
        let mask = pred.eval(&input.batch)?;
        view.restrict(if mask.null_count() == 0 {
            mask
        } else {
            arrow_select::filter::prep_null_mask_filter(&mask)
        })?;
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::observe(|p| {
            p.input += n;
            p.active += view.len();
        });
    }
    for pred in predicates {
        ctx.check_cancelled()?;
        if view.len() == 0 {
            break;
        }
        let logical = view.len();
        if let Selection::Range { start, len } = view.active {
            let mask = if len == n {
                pred.eval_bool_mask(&input.batch, params)?
            } else {
                pred.eval_bool_mask(&input.batch.slice(start, len), params)
                    .map_err(|e| super::udf::map_row(e, |i| i + start))?
            };
            view.restrict(mask)?;
        } else if pred.requires_active_rows() {
            // Restrict checked arithmetic and other fallible expressions
            // before running their Arrow kernels. No inactive operand is read.
            let mut work = view.scratch.sibling("selection_operands");
            work.try_grow(pred.operand_bytes(&input.batch, logical))?;
            let indices = match &view.active {
                Selection::Indices(i) => i.clone(),
                Selection::Mask(m, _) => {
                    if u32::try_from(n).is_err() {
                        return Err(Error::InvalidSchema("selection exceeds u32".into()));
                    }
                    UInt32Array::from_iter_values(m.values().set_indices_u32())
                }
                _ => unreachable!(),
            };
            let mask = if pred.has_udf() {
                pred.eval_selected(&input.batch, params, indices.values())?
                    .into_bool_mask(logical)?
            } else {
                let sub = pred.active_operands(&input.batch, &indices)?;
                pred.eval_bool_mask(&sub, params)?
            };
            view.restrict(mask)?;
        } else {
            view.intersect(pred.eval_bool_mask(&input.batch, params)?)?;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        super::profile::observe(|p| {
            p.input += logical;
            p.active += view.len();
            *p.calls.entry("selection").or_default() += 1;
            *p.bytes.entry("selection").or_default() += match &view.active {
                Selection::Range { .. } => 0,
                Selection::Mask(m, _) => m.len().div_ceil(8),
                Selection::Indices(i) => 4 * i.len(),
            };
        });
    }
    Ok(view)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::spill::{MemoryManager, exec_batch_memory_bytes};
    use arrow_array::{ArrayRef, StringViewArray};

    fn input(n: usize) -> ExecBatch {
        let values = Int64Array::from_iter((0..n).map(|i| (i % 5 != 0).then_some(i as i64)));
        let rb = RecordBatch::try_from_iter([("v", Arc::new(values) as ArrayRef)]).unwrap();
        ExecBatch::with_weights(
            rb,
            Int64Array::from_iter_values((0..n).map(|i| i as i64 - 3)),
        )
        .unwrap()
    }

    #[test]
    fn composed_rows_keep_logical_order_weights_and_duplicate_projection() {
        let mgr = Arc::new(MemoryManager::new(4 << 20, 1.0));
        let b = input(70001);
        let mut v = BatchView::new(&b, mgr.reserve("test", None));
        v.restrict(BooleanArray::from_iter(
            (0..b.num_rows()).map(|i| Some(i % 2 == 1)),
        ))
        .unwrap();
        v.restrict(BooleanArray::from_iter(
            (0..v.len()).map(|i| Some(i % 3 == 0)),
        ))
        .unwrap();
        v.intersect(BooleanArray::from_iter(
            (0..b.num_rows()).map(|i| Some(i % 7 != 2)),
        ))
        .unwrap();
        let indices: Vec<_> = (0..70001).filter(|i| i % 6 == 1 && i % 7 != 2).collect();
        assert_eq!(v.len(), indices.len());
        let schema = b.batch.project(&[0, 0]).unwrap().schema();
        let out = v.dense(Some((&[0, 0], &schema))).unwrap();
        assert!(Arc::ptr_eq(out.batch.column(0), out.batch.column(1)));
        let vals = out
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for (i, &r) in indices.iter().enumerate() {
            assert_eq!(vals.is_null(i), r % 5 == 0);
            if r % 5 != 0 {
                assert_eq!(vals.value(i), r);
            }
            assert_eq!(out.weights.as_ref().unwrap().value(i), r - 3);
        }
        let no_cols = v
            .dense(Some((&[], &arrow_schema::Schema::empty().into())))
            .unwrap();
        assert_eq!(no_cols.num_rows(), indices.len());
        assert_eq!(no_cols.weights, out.weights);
        drop((v, out, no_cols));
        assert_eq!(mgr.used_bytes(), 0);
    }

    #[test]
    fn ranges_alias_unaligned_validity_and_empty_releases_owner() {
        let mgr = Arc::new(MemoryManager::new(64 << 10, 1.0));
        let b = input(20);
        let mut owner = mgr.reserve("owner", None);
        owner.try_grow(exec_batch_memory_bytes(&b)).unwrap();
        let b = b.attach_reservation(owner);
        let mut v = BatchView::new(&b, mgr.reserve("test", None));
        v.restrict(BooleanArray::from_iter(
            (0..20).map(|i| Some((3..14).contains(&i))),
        ))
        .unwrap();
        let out = v.dense(None).unwrap();
        assert_eq!(out.batch.column(0).nulls().unwrap().offset(), 3);
        assert_eq!(
            out.weights.as_ref().unwrap().values().as_ptr(),
            b.weights.as_ref().unwrap().values()[3..].as_ptr()
        );
        v.restrict(BooleanArray::from(vec![false; 11])).unwrap();
        let empty = v.dense(None).unwrap();
        drop(v);
        drop(b);
        assert!(mgr.used_bytes() > 0);
        drop(out);
        assert_eq!(mgr.used_bytes(), 0);
        assert_eq!(empty.num_rows(), 0);
    }

    /// A bounded chunk of a wide delta shares the delta's whole view payload.
    /// Admission must size only the selected lanes, or a 2 MiB database
    /// refuses every update whose delta exceeds the limit.
    #[test]
    fn chunk_of_wide_delta_admits_only_selected_lanes() {
        let dir = std::env::temp_dir().join(format!("fdb_selection_wide_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let spill = Arc::new(crate::exec::spill::SpillManager::open(dir.clone(), false).unwrap());
        let width = 16 << 10;
        let rows: Vec<String> = (0..64)
            .map(|i| format!("{i:07}_{}", "W".repeat(width)))
            .collect();
        let keep = BooleanArray::from_iter((0..64).map(|i| Some(matches!(i % 8, 0 | 2 | 5))));
        let run = BooleanArray::from_iter((0..64).map(|i| Some(matches!(i % 8, 1..=3))));
        let rb = RecordBatch::try_from_iter([
            ("keep", Arc::new(keep) as ArrayRef),
            ("run", Arc::new(run) as ArrayRef),
            (
                "s",
                Arc::new(StringViewArray::from_iter_values(&rows)) as ArrayRef,
            ),
        ])
        .unwrap();
        let delta = ExecBatch::with_weights(rb, Int64Array::from_iter_values(0..64)).unwrap();
        assert!(exec_batch_memory_bytes(&delta) > 1 << 20);
        let mgr = Arc::new(MemoryManager::new(256 << 10, 1.0));
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let ctx = OpContext::from_engine(&mgr, &spill, None, &cancelled, 8, 1 << 20, 0);
        let pred = |index, name: &str| VecExpr::Column {
            index,
            name: name.into(),
            data_type: DataType::Bool,
        };
        // Sparse rows take the gather branch and contiguous rows the range branch.
        for (pred, expect) in [
            (pred(0, "keep"), [8, 10, 13]),
            (pred(1, "run"), [9, 10, 11]),
        ] {
            let chunk = delta.slice(8, 8);
            let out = filter_project(
                &chunk,
                std::slice::from_ref(&pred),
                None,
                &[],
                &ctx,
                ReservationKind::Spine,
                FreshOutput::Charged,
            )
            .unwrap();
            let s = out.batch.column(2).as_any();
            let s = s.downcast_ref::<StringViewArray>().unwrap();
            assert_eq!(
                s.iter().flatten().collect::<Vec<_>>(),
                expect.map(|i| &rows[i])
            );
            assert_eq!(
                out.weights.as_ref().unwrap().values(),
                &expect.map(|i| i as i64)
            );
            assert!(exec_batch_memory_bytes(&out) < 4 * width);
            drop((chunk, out));
            assert_eq!(mgr.used_bytes(), 0);
        }
        drop(spill);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// V5 ownership matrix: every input ownership, selection shape and
    /// fresh-output policy is refused one byte short without changing the input or leaking a
    /// charge, succeeds with exactly the measured bytes and returns to the
    /// baseline once the input and the output are released.
    #[test]
    fn ownership_matrix_refuses_one_byte_short_and_cleans_up() {
        let dir = std::env::temp_dir().join(format!("fdb_selection_own_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let spill = Arc::new(crate::exec::spill::SpillManager::open(dir.clone(), false).unwrap());
        let n = 48usize;
        let text = |i: usize| {
            (i % 7 != 3).then(|| {
                if i.is_multiple_of(3) {
                    format!("s{i}")
                } else {
                    format!("{i:04}_{}", "p".repeat(200 + 37 * i))
                }
            })
        };
        // A predicate column per selection shape. Row 0 is false in every
        // shape except identity, so no shape is an accidental identity.
        type Shape = (&'static str, fn(usize) -> bool);
        let shapes: [Shape; 4] = [
            ("sparse", |i| i % 5 == 1 || i % 5 == 3),
            ("range", |i| (9..30).contains(&i)),
            ("identity", |_| true),
            ("empty", |_| false),
        ];
        let make = |mgr: &Arc<MemoryManager>, own: &str| -> (ExecBatch, Vec<ExecBatch>) {
            // A partial input is the head of an owner that repeats every row.
            let rows = if own == "partial" { 2 * n } else { n };
            let mut cols: Vec<(String, ArrayRef)> = shapes
                .iter()
                .map(|(name, f)| {
                    let a = BooleanArray::from_iter((0..rows).map(|i| Some(f(i % n))));
                    (name.to_string(), Arc::new(a) as ArrayRef)
                })
                .collect();
            cols.push((
                "v".into(),
                Arc::new(Int64Array::from_iter(
                    (0..rows).map(|i| (i % 4 != 0).then_some((i % n) as i64)),
                )),
            ));
            cols.push((
                "s".into(),
                Arc::new(StringViewArray::from_iter((0..rows).map(|i| text(i % n)))),
            ));
            let rb = RecordBatch::try_from_iter(cols).unwrap();
            let fresh = ExecBatch::with_weights(
                rb,
                Int64Array::from_iter_values((0..rows).map(|i| 2 * (i % n) as i64 - 41)),
            )
            .unwrap();
            let charge = |b: &ExecBatch| {
                let mut r = mgr.reserve("owner", None);
                r.try_grow(exec_batch_memory_bytes(b)).unwrap();
                r
            };
            match own {
                "fresh" => (fresh, vec![]),
                "charged" => {
                    let r = charge(&fresh);
                    (fresh.attach_reservation(r), vec![])
                }
                "pinned" => {
                    let r = Arc::new(charge(&fresh));
                    (fresh.into_pinned_external(r), vec![])
                }
                "shared" => {
                    let r = charge(&fresh);
                    let b = fresh.attach_reservation(r);
                    (b.clone(), vec![b])
                }
                "partial" => {
                    let r = charge(&fresh);
                    let b = fresh.attach_reservation(r);
                    (b.slice(0, n), vec![b])
                }
                "foreign" => {
                    // A charged parent provides the predicates and payload.
                    // The Int64 column and the weights are uncovered.
                    let r = charge(&fresh);
                    let parent = fresh.attach_reservation(r);
                    let mut cols = parent.batch.columns().to_vec();
                    cols[shapes.len()] = Arc::new(Int64Array::from_iter(
                        (0..n).map(|i| (i % 4 != 0).then_some(i as i64)),
                    ));
                    let rb = RecordBatch::try_new(parent.schema(), cols).unwrap();
                    let w = Int64Array::from_iter_values((0..n as i64).map(|i| 2 * i - 41));
                    (
                        ExecBatch::from_derived(rb, Some(w), &[&parent], None),
                        vec![parent],
                    )
                }
                _ => unreachable!(),
            }
        };
        let limit = 1 << 20;
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        for (own, fresh) in ["fresh", "charged", "pinned", "shared", "partial", "foreign"]
            .into_iter()
            .flat_map(|own| [(own, FreshOutput::Charged), (own, FreshOutput::Uncharged)])
        {
            for (p, (shape, f)) in shapes.iter().enumerate() {
                let pred = VecExpr::Column {
                    index: p,
                    name: shape.to_string(),
                    data_type: DataType::Bool,
                };
                let rows: Vec<usize> = (0..n).filter(|&i| f(i)).collect();
                // Project the payload twice and the Int64 column once.
                let cols = [shapes.len() + 1, shapes.len(), shapes.len() + 1];
                let check = |out: &ExecBatch| {
                    assert_eq!(out.num_rows(), rows.len(), "{own}/{shape}/{fresh:?}");
                    let s = out
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringViewArray>()
                        .unwrap();
                    let v = out
                        .batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    for (o, &i) in rows.iter().enumerate() {
                        assert_eq!(s.is_valid(o).then(|| s.value(o).to_string()), text(i));
                        assert_eq!(
                            v.is_valid(o).then(|| v.value(o)),
                            (i % 4 != 0).then_some(i as i64)
                        );
                        assert_eq!(out.weights.as_ref().unwrap().value(o), 2 * i as i64 - 41);
                    }
                    if !rows.is_empty() {
                        assert!(
                            Arc::ptr_eq(out.batch.column(0), out.batch.column(2)),
                            "{own}/{shape}/{fresh:?} lost the repeated projection alias"
                        );
                    }
                };
                // Measure the exact admission this shape needs.
                let mgr = Arc::new(MemoryManager::new(limit, 1.0));
                let ctx = OpContext::from_engine(&mgr, &spill, None, &cancelled, 64, 1 << 20, 0);
                let (input, keep) = make(&mgr, own);
                let schema = input.batch.project(&cols).unwrap().schema();
                let baseline = mgr.used_bytes();
                let out = filter_project(
                    &input,
                    std::slice::from_ref(&pred),
                    Some((&cols, &schema)),
                    &[],
                    &ctx,
                    ReservationKind::Olap,
                    fresh,
                )
                .unwrap();
                check(&out);
                // A fresh input under the SQL policy never charges its
                // output. A gather charges every other output.
                if own == "fresh" && fresh == FreshOutput::Uncharged {
                    assert!(!out.is_charged_or_pinned(), "{shape} charged fresh SQL");
                }
                if *shape == "sparse" {
                    assert_eq!(
                        out.is_charged_or_pinned(),
                        own != "fresh" || fresh == FreshOutput::Charged,
                        "{own}/{fresh:?} gather ownership"
                    );
                }
                let need = mgr.peak_bytes() - baseline;
                drop((out, input, keep));
                assert_eq!(mgr.used_bytes(), 0, "{own}/{shape}/{fresh:?} leaked");

                // One byte short: refused, input intact, no residual charge.
                let mgr = Arc::new(MemoryManager::new(limit, 1.0));
                let ctx = OpContext::from_engine(&mgr, &spill, None, &cancelled, 64, 1 << 20, 0);
                let (input, keep) = make(&mgr, own);
                let before = (input.num_rows(), exec_batch_memory_bytes(&input));
                let mut competitor = mgr.reserve("competitor", None);
                competitor
                    .try_grow(mgr.available_bytes() - need + 1)
                    .unwrap();
                let held = mgr.used_bytes();
                let short = filter_project(
                    &input,
                    std::slice::from_ref(&pred),
                    Some((&cols, &schema)),
                    &[],
                    &ctx,
                    ReservationKind::Olap,
                    fresh,
                );
                assert!(
                    matches!(short, Err(Error::MemoryLimitExceeded { .. })),
                    "{own}/{shape}/{fresh:?} admitted one byte short of {need}"
                );
                assert_eq!(mgr.used_bytes(), held);
                assert_eq!(before, (input.num_rows(), exec_batch_memory_bytes(&input)));
                // Exactly enough succeeds with the same result.
                competitor.resize(competitor.reserved() - 1).unwrap();
                let out = filter_project(
                    &input,
                    std::slice::from_ref(&pred),
                    Some((&cols, &schema)),
                    &[],
                    &ctx,
                    ReservationKind::Olap,
                    fresh,
                )
                .unwrap();
                check(&out);
                assert!(mgr.used_bytes() <= limit);
                drop((out, input, keep, competitor));
                assert_eq!(
                    mgr.used_bytes(),
                    0,
                    "{own}/{shape}/{fresh:?} leaked after retry"
                );
            }
        }
        drop(spill);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalid_selection_and_refusal_do_not_change_rows_or_owners() {
        for idx in [
            vec![Some(1), None],
            vec![Some(2), Some(2)],
            vec![Some(2), Some(1)],
            vec![Some(3)],
        ] {
            assert!(Selection::indices(idx.into(), 3).is_err());
        }
        let mgr = Arc::new(MemoryManager::new(128 << 10, 1.0));
        let b = input(16);
        let views = StringViewArray::from(vec!["out of line payload"; 16]);
        let rb = RecordBatch::try_from_iter([
            ("v", b.batch.column(0).clone()),
            ("s", Arc::new(views) as ArrayRef),
        ])
        .unwrap();
        let b = ExecBatch::with_weights(rb, b.weights.unwrap()).unwrap();
        let mut v = BatchView::new(&b, mgr.reserve("test", None));
        assert!(v.restrict(BooleanArray::from(vec![None; 16])).is_err());
        assert!(v.restrict(BooleanArray::from(vec![true; 15])).is_err());
        v.restrict(BooleanArray::from_iter(
            (0..16).map(|i| Some(i == 1 || i == 15)),
        ))
        .unwrap();
        let mut competitor = mgr.reserve("competitor", None);
        competitor.try_grow(mgr.available_bytes()).unwrap();
        assert!(matches!(
            v.dense(None),
            Err(Error::MemoryLimitExceeded { .. })
        ));
        drop(competitor);
        let out = v.dense(None).unwrap();
        assert_eq!(out.weights.as_ref().unwrap().values(), &[-2, 12]);
        assert!(out.is_charged_or_pinned());
        drop((v, out));
        assert_eq!(mgr.used_bytes(), 0);
    }
}
