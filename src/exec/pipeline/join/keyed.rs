use super::*;
use crate::exec::pipeline::{
    OpDesc,
    keyed_state::{SharedMultiRowState, SharedState},
};
use std::collections::HashMap;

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
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("keyed_lookup_probe_batches", 1);
        #[cfg(any(test, feature = "test-hooks"))]
        let emit = &mut |b: ExecBatch| {
            crate::exec::profile::count("keyed_lookup_output_batches", 1);
            emit(b)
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
        // A key can match many stored rows of `R_old` or `Δ`. Gather the matches of this
        // probe batch into one right-hand batch per chunk, so the join emits a batch per chunk
        // rather than one per match.
        let chunk_rows = ctx.target_batch_size().max(1);
        charge.try_grow(chunk_rows.saturating_mul(GatheredHits::BYTES_PER_HIT))?;
        let join = GatherJoin {
            left: &left,
            n,
            kind: *kind,
            residual_on: residual_on.as_ref(),
            projection,
            filters,
            combined_schema,
            output_schema,
            ctx,
        };
        let byte_budget = join_byte_budget(ctx);
        let mut hits = GatheredHits::default();
        let mut acc = JoinAccumulator::new(*kind, left.num_rows());
        let complete = self.probe_batch(&keys, ctx, |i, b, row| {
            if rejects_null(i) {
                return Ok(true);
            }
            hits.push(i as u32, b, row);
            if hits.picks.len() >= chunk_rows || hits.source_bytes >= byte_budget {
                return join.flush(&mut hits, &mut acc, emit);
            }
            Ok(true)
        })?;
        if !complete || !join.flush(&mut hits, &mut acc, emit)? {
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

/// Matched stored rows of one probe batch, waiting to be joined as one right-hand batch.
#[derive(Default)]
struct GatheredHits {
    /// Distinct stored batches the picks read, held until the next flush.
    sources: Vec<ExecBatch>,
    /// Index into `sources` by the address of a source's first column. Valid while the source
    /// is held, since its columns cannot be freed and reused before then.
    by_column: HashMap<usize, usize>,
    /// `(source, row)` of each match, in probe order.
    picks: Vec<(usize, usize)>,
    /// The probe row of each match.
    left: Vec<u32>,
    /// Memory of the held sources.
    source_bytes: usize,
}

impl GatheredHits {
    /// Bookkeeping for one match at most: its pick and probe row, and a source slot with its
    /// map entry when the match reads a new stored batch.
    const BYTES_PER_HIT: usize = size_of::<(usize, usize)>()
        + size_of::<u32>()
        + size_of::<ExecBatch>()
        + 2 * size_of::<(usize, usize)>();

    fn push(&mut self, left: u32, batch: &ExecBatch, row: usize) {
        let source = match batch.batch.columns().first() {
            Some(first) => {
                let key = Arc::as_ptr(first) as *const () as usize;
                match self.by_column.get(&key) {
                    Some(&idx) if same_columns(&self.sources[idx], batch) => idx,
                    _ => {
                        let idx = self.add_source(batch);
                        self.by_column.insert(key, idx);
                        idx
                    }
                }
            }
            None => self.add_source(batch),
        };
        self.picks.push((source, row));
        self.left.push(left);
    }

    fn add_source(&mut self, batch: &ExecBatch) -> usize {
        self.source_bytes = self
            .source_bytes
            .saturating_add(batch.batch.get_array_memory_size());
        self.sources.push(batch.clone());
        self.sources.len() - 1
    }

    fn clear(&mut self) {
        self.sources.clear();
        self.by_column.clear();
        self.picks.clear();
        self.left.clear();
        self.source_bytes = 0;
    }
}

fn same_columns(a: &ExecBatch, b: &ExecBatch) -> bool {
    a.num_rows() == b.num_rows()
        && a.batch.num_columns() == b.batch.num_columns()
        && a.batch
            .columns()
            .iter()
            .zip(b.batch.columns())
            .all(|(x, y)| Arc::ptr_eq(x, y))
}

/// The parts of a keyed lookup join that stay fixed while one probe batch is processed.
struct GatherJoin<'a, 'c> {
    left: &'a ExecBatch,
    n: u32,
    kind: JoinKind,
    residual_on: Option<&'a VecExpr>,
    projection: &'a [usize],
    filters: &'a [(Vec<usize>, VecExpr)],
    combined_schema: &'a SchemaRef,
    output_schema: &'a SchemaRef,
    ctx: &'a ExecContext<'c>,
}

impl GatherJoin<'_, '_> {
    /// Join the gathered matches and clear them. Returns `false` once downstream stops.
    fn flush(
        &self,
        hits: &mut GatheredHits,
        acc: &mut JoinAccumulator,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if hits.picks.is_empty() {
            return Ok(true);
        }
        if self.ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let stored = hits.sources[0].batch.schema();
        let mut columns: Vec<Option<ArrayRef>> = vec![None; stored.fields().len()];
        let mut column = |c: usize| -> Result<ArrayRef> {
            if let Some(array) = &columns[c] {
                return Ok(Arc::clone(array));
            }
            let parts: Vec<&dyn Array> = hits
                .sources
                .iter()
                .map(|b| b.batch.column(c).as_ref())
                .collect();
            let array = arrow_select::interleave::interleave(&parts, &hits.picks)?;
            columns[c] = Some(Arc::clone(&array));
            Ok(array)
        };
        let rows = hits.picks.len();
        let gather = |cols: &[usize], column: &mut dyn FnMut(usize) -> Result<ArrayRef>| {
            let arrays = cols
                .iter()
                .map(|&c| column(c))
                .collect::<Result<Vec<_>>>()?;
            Ok::<_, Error>(RecordBatch::try_new_with_options(
                Arc::new(stored.project(cols)?),
                arrays,
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
            )?)
        };
        let mut keep: Option<BooleanArray> = None;
        for (cols, pred) in self.filters {
            let mask = pred.eval_bool_mask(&gather(cols, &mut column)?, self.ctx.params)?;
            keep = Some(match keep {
                Some(k) => arrow_arith::boolean::and(&k, &mask)?,
                None => mask,
            });
        }
        let mut right = gather(self.projection, &mut column)?;
        let mut left_rows = std::mem::take(&mut hits.left);
        if let Some(keep) = &keep {
            right = arrow_select::filter::filter_record_batch(&right, keep)?;
            let mut i = 0;
            left_rows.retain(|_| {
                i += 1;
                keep.value(i - 1)
            });
        }
        let parents: Vec<&ExecBatch> = hits.sources.iter().collect();
        let right =
            finalize_derived_join_batch(right, &parents, self.ctx, "recursive_lookup_gather")?;
        hits.clear();
        let mut eval = JoinStreamEvaluator::resume(
            self.left,
            &right,
            self.kind,
            self.residual_on,
            self.combined_schema,
            self.output_schema,
            self.ctx,
            self.n,
            std::mem::take(acc),
        );
        for (r, &l) in left_rows.iter().enumerate() {
            if eval.push_candidate(l, r as u32, emit)? == ProbeAction::StopPipeline {
                return Ok(false);
            }
        }
        let more = eval.flush_candidates(emit)?;
        *acc = eval.acc;
        Ok(more)
    }
}
