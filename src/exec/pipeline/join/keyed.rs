use super::*;
use crate::exec::pipeline::{
    OpDesc,
    keyed_state::{SharedMultiRowState, SharedState},
};

pub(in crate::exec::pipeline) enum KeyedLookupBacking {
    Unique(SharedState),
    MultiOld(SharedMultiRowState),
    /// Disjoint union `R_old ⊔ Δ`: probes `old` first and then `delta`.
    MultiNew {
        old: SharedMultiRowState,
        delta: SharedMultiRowState,
    },
}

pub(in crate::exec::pipeline) struct KeyedLookup {
    pub backing: KeyedLookupBacking,
    pub desc: OpDesc,
}

impl KeyedLookup {
    fn key_types(&self) -> Vec<DataType> {
        match &self.backing {
            KeyedLookupBacking::Unique(s) => s.read().unwrap().types.clone(),
            KeyedLookupBacking::MultiOld(s) => s.read().unwrap().types.clone(),
            KeyedLookupBacking::MultiNew { old, .. } => old.read().unwrap().types.clone(),
        }
    }

    fn probe_batch(
        &self,
        keys: &RecordBatch,
        ctx: &ExecContext<'_>,
        mut hit: impl FnMut(usize, &ExecBatch, usize) -> Result<bool>,
    ) -> Result<bool> {
        match &self.backing {
            KeyedLookupBacking::Unique(s) => s.read().unwrap().lookup_batch(keys, ctx, hit),
            KeyedLookupBacking::MultiOld(s) => s.read().unwrap().lookup_all_batch(keys, ctx, hit),
            KeyedLookupBacking::MultiNew { old, delta } => {
                if !old.read().unwrap().lookup_all_batch(keys, ctx, &mut hit)? {
                    return Ok(false);
                }
                delta.read().unwrap().lookup_all_batch(keys, ctx, hit)
            }
        }
    }
}

impl VectorizedOp for KeyedLookup {
    type LocalState = ();
    fn init_local(&self, _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
    fn supports_parallel(&self) -> bool {
        true
    }
    fn process(
        &self,
        left: ExecBatch,
        _: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let OpDesc::KeyedStateLookupJoin {
            kind,
            left_keys,
            null_safe,
            right_schema,
            combined_schema,
            output_schema,
            residual_on,
            projection,
            filters,
            ..
        } = &self.desc
        else {
            unreachable!()
        };
        let n = checked_row_count_u32(left.num_rows(), "keyed lookup")?;
        let mut charge = ctx.reserve_memory("recursive_lookup");
        charge.try_grow(left.num_rows() * (16 + left_keys.len() * 16))?;
        let key_types = self.key_types();
        let arrays = left_keys
            .iter()
            .zip(&key_types)
            .map(|(e, &ty)| e.eval_array(&left.batch, ctx.params, ty))
            .collect::<Result<Vec<_>>>()?;
        let fields = arrays
            .iter()
            .enumerate()
            .map(|(i, a)| arrow_schema::Field::new(i.to_string(), a.data_type().clone(), true))
            .collect::<Vec<_>>();
        let keys = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays)?;
        let rejects_null = |i| {
            keys.columns()
                .iter()
                .zip(null_safe)
                .any(|(a, &safe)| !safe && a.is_null(i))
        };
        // Existence alone decides these probes. Avoid constructing joined
        // candidates and gathering a second copy of the frontier on a miss.
        if matches!(kind, JoinKind::Semi | JoinKind::Anti)
            && residual_on.is_none()
            && filters.is_empty()
        {
            let anti = *kind == JoinKind::Anti;
            let mut keep = vec![anti; left.num_rows()];
            self.probe_batch(&keys, ctx, |i, _, _| {
                if !rejects_null(i) {
                    keep[i] = !anti;
                }
                Ok(true)
            })?;
            if !keep.iter().any(|&v| v) {
                return Ok(true);
            }
            let out = if keep.iter().all(|&v| v) {
                left
            } else {
                left.into_filtered(&arrow_array::BooleanArray::from(keep))?
            };
            let aligned = crate::dbsp::ops::align_batch_schema(out.batch, output_schema)?;
            return emit(ExecBatch::from_parts(aligned, out.weights, out.ownership));
        }
        let mut acc = JoinAccumulator::new(*kind, left.num_rows());
        // Reuse normal join residual evaluation and null extension, retaining
        // the match mask across all matching storage batches (single or multi-row).
        let complete = self.probe_batch(&keys, ctx, |i, b, row| {
            if rejects_null(i) {
                return Ok(true);
            }
            for (cols, pred) in filters {
                let input = b.batch.slice(row, 1).project(cols)?;
                if !pred.eval_bool_mask(&input, ctx.params)?.value(0) {
                    return Ok(true);
                }
            }
            let projected = b.batch.project(projection)?;
            let right = ExecBatch::from_parts(projected, None, b.ownership.clone());
            let mut eval = JoinStreamEvaluator::resume(
                &left,
                &right,
                *kind,
                residual_on.as_ref(),
                combined_schema,
                output_schema,
                ctx,
                n,
                std::mem::take(&mut acc),
            );
            if eval.push_candidate(i as u32, row as u32, emit)? == ProbeAction::StopPipeline
                || !eval.flush_candidates(emit)?
            {
                return Ok(false);
            }
            acc = eval.acc;
            Ok(true)
        })?;
        if !complete {
            return Ok(false);
        }
        let empty = ExecBatch::empty(right_schema.clone());
        JoinStreamEvaluator::resume(
            &left,
            &empty,
            *kind,
            residual_on.as_ref(),
            combined_schema,
            output_schema,
            ctx,
            n,
            acc,
        )
        .finish(emit)
    }
}
