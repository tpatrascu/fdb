//! Recursive state. A single writer installs batches between rounds. During
//! execution the step gets only shared handles, including for lookup joins.
use super::ExecContext;
use super::spool::SpoolBuffer;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb};
use crate::exec::spill::{
    ColumnarSpine, MemoryPressure, MemoryReservation, SortKeyDir, SpineBacking, SpineKeySpec,
    record_batch_memory_bytes,
};
use crate::types::DataType;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use std::collections::HashMap;
use std::sync::Arc;

// Cached lookup operators keep a stable handle. Only the coordinator writes,
// between completed rounds, so nested probes never contend with a writer.
pub(super) type SharedState = Arc<std::sync::RwLock<KeyedStateStore>>;

struct StoredRow {
    batch: Arc<ExecBatch>,
    row: usize,
    batch_bytes: usize,
}

pub(super) struct KeyedStateStore {
    schema: SchemaRef,
    columns: Vec<usize>,
    pub types: Vec<DataType>,
    hot: HashMap<Vec<u8>, StoredRow>,
    charge: MemoryReservation,
    spine: Option<ColumnarSpine>,
}

impl KeyedStateStore {
    pub fn new(schema: SchemaRef, columns: Vec<usize>, ctx: &ExecContext<'_>) -> Result<Self> {
        let types = columns
            .iter()
            .map(|&i| arrow_type_to_fdb(schema.field(i).data_type()))
            .collect::<Result<_>>()?;
        Ok(Self {
            schema,
            columns,
            types,
            hot: HashMap::new(),
            charge: ctx.reserve_memory("recursive_state"),
            spine: None,
        })
    }

    pub fn keys(&self, batch: &ExecBatch) -> Result<RecordBatch> {
        Ok(batch.batch.project(&self.columns)?)
    }

    // Sort only disk probes. The same canonical ascending NULLS LAST encoding
    // is used by FullRow on the projection and SortPrefix on the stored row.
    pub fn lookup_batch(
        &self,
        keys: &RecordBatch,
        ctx: &ExecContext<'_>,
        hit: impl FnMut(usize, &ExecBatch, usize) -> Result<bool>,
    ) -> Result<bool> {
        let n = keys.num_rows();
        let mut res = ctx.reserve_memory("recursive_probe_keys");
        res.try_grow(
            SpineKeySpec::FullRow
                .estimate_encoded_keys_bytes(keys, 0, n)?
                .peak_encode_bytes
                + n * size_of::<usize>(),
        )?;
        let encoded = SpineKeySpec::FullRow.encode_keys(keys)?;
        self.lookup_encoded(&encoded, n, ctx, hit)
    }

    fn lookup_encoded(
        &self,
        encoded: &crate::cdc::codec::EncodedKeys,
        n: usize,
        ctx: &ExecContext<'_>,
        mut hit: impl FnMut(usize, &ExecBatch, usize) -> Result<bool>,
    ) -> Result<bool> {
        if let Some(spine) = &self.spine {
            let mut cursor = spine.snapshot().reusable_prefix_cursor_with_account(
                1,
                Some(ctx.stats.query_memory_account().clone()),
            )?;
            let mut order: Vec<_> = (0..n).collect();
            order.sort_unstable_by(|&a, &b| encoded.key_at(a).cmp(encoded.key_at(b)));
            for i in order {
                if let (Some((batch, row, _)), _) =
                    cursor.first_positive_under_prefix(encoded.key_at(i), ctx.cancelled)?
                    && !hit(i, &batch, row)?
                {
                    return Ok(false);
                }
            }
        } else {
            for i in 0..n {
                if i % 256 == 0 && ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if let Some(old) = self.hot.get(encoded.key_at(i))
                    && !hit(i, &old.batch, old.row)?
                {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    // Visit live rows in bounded Arrow chunks. Slicing keeps ownership until
    // concat has detached the chunk. A replaced batch dies with its last row.
    fn scan_hot(
        &self,
        ctx: &ExecContext<'_>,
        mut emit: impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let mut rows = Vec::new();
        let mut res = ctx.reserve_memory("recursive_scan");
        let budget = ctx.op_context().chunk_budget_bytes(16);
        for old in self.hot.values() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let item = old.batch.slice(old.row, 1);
            let bytes = 192
                + item.num_columns() * 32
                + crate::exec::spill::logical_exec_batch_bytes(&item) * 2;
            if !rows.is_empty()
                && (rows.len() >= ctx.target_batch_size() || res.reserved() + bytes > budget)
            {
                emit(ExecBatch::concat(&self.schema, &rows)?)?;
                rows.clear();
                res.resize(0)?;
            }
            res.try_grow(bytes)?;
            rows.push(item);
        }
        if !rows.is_empty() {
            emit(ExecBatch::concat(&self.schema, &rows)?)?;
        }
        Ok(())
    }

    pub fn scan_all(&self, out: &SpoolBuffer, ctx: &ExecContext<'_>) -> Result<()> {
        if let Some(spine) = &self.spine {
            let snap = spine.snapshot();
            let mut it = snap.scan_all_with_account(
                ctx.cancelled,
                Some(ctx.stats.query_memory_account().clone()),
            )?;
            while let Some(b) = it.next_payload_batch()? {
                out.push_batch_checked(ExecBatch::from_parts(b.batch, None, b.ownership), ctx)?;
            }
            Ok(())
        } else {
            self.scan_hot(ctx, |b| out.push_batch_checked(b, ctx))
        }
    }

    fn spill(&mut self, ctx: &ExecContext<'_>) -> Result<()> {
        let spec = SpineKeySpec::SortPrefix {
            prefix_cols: self
                .columns
                .iter()
                .map(|&c| (c, SortKeyDir::asc()))
                .collect(),
            prefix_types: self.types.clone(),
            append_row_tiebreaker: true,
        };
        let mut spine = ColumnarSpine::new(
            self.schema.clone(),
            spec,
            (ctx.memory_manager().spill_trigger_bytes() / 8).max(1024),
            ctx.memory_manager().clone(),
            SpineBacking::ephemeral(ctx.spill_manager().clone()),
            ctx.target_batch_size(),
            None,
        )?;
        spine.set_query_account(Some(ctx.stats.query_memory_account().clone()));
        spine.set_enable_bloom(true);
        self.scan_hot(ctx, |b| spine.insert_delta(&b))?;
        self.hot = HashMap::new();
        self.charge.resize(0)?;
        spine.flush_all_to_disk(false)?;
        self.spine = Some(spine);
        Ok(())
    }

    /// Called only after all readers have gone away (or directly by the
    /// UNION sink, whose step cannot read seen). Returns changed rows.
    pub fn upsert(
        &mut self,
        batch: ExecBatch,
        duplicate: Option<(&str, usize)>,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let projected = self.keys(&batch)?;
        let mut scratch = ctx.reserve_memory("recursive_diff");
        let spec = SpineKeySpec::FullRow;
        scratch.try_grow(
            spec.estimate_encoded_keys_bytes(&projected, 0, n)?
                .peak_encode_bytes
                + n * 16,
        )?;
        let keys = spec.encode_keys(&projected)?;
        let mut keep = vec![true; n];
        if n > 1 {
            let mut order: Vec<_> = (0..n).collect();
            order.sort_unstable_by(|&a, &b| keys.key_at(a).cmp(keys.key_at(b)));
            for w in order.windows(2) {
                if keys.key_at(w[0]) == keys.key_at(w[1]) {
                    if let Some((cte, round)) = duplicate {
                        return Err(Error::DuplicateRecursiveKey {
                            cte: cte.into(),
                            round,
                        });
                    }
                    keep[w[1]] = false;
                }
            }
        }
        // Include hash buckets, allocator slack and the Arc batch descriptor.
        // Payload is charged once per arena batch and released on the final
        // replacement, independent of how often the same key is updated.
        const SLOT: usize = 144;
        let batch_bytes = record_batch_memory_bytes(&batch.batch) + 256 + 32 * batch.num_columns();
        let bytes = batch_bytes + keys.memory_bytes() + n * SLOT;
        if self.spine.is_none() {
            let before = self.charge.reserved();
            if before + bytes > ctx.memory_manager().spill_trigger_bytes() / 4
                || !matches!(self.charge.try_grow_optional(bytes), Ok(MemoryPressure::Ok))
            {
                self.charge.resize(before)?;
                self.spill(ctx)?;
            }
        }
        let mut retract = Vec::new();
        let compare_payload = self.columns.len() != batch.num_columns();
        let mut full = None;
        let mut old_scratch = ctx.reserve_memory("recursive_old_rows");
        self.lookup_encoded(&keys, n, ctx, |i, old, row| {
            if !keep[i] {
                return Ok(true);
            }
            if compare_payload {
                // A pure insert never needs a second encoding of the payload.
                if full.is_none() {
                    scratch.try_grow(
                        spec.estimate_encoded_keys_bytes(&batch.batch, 0, n)?
                            .peak_encode_bytes,
                    )?;
                    full = Some(spec.encode_keys(&batch.batch)?);
                }
                let full = full.as_ref().unwrap();
                let mut temp = ctx.reserve_memory("recursive_row_compare");
                temp.try_grow(
                    spec.estimate_encoded_keys_bytes(&old.batch, row, 1)?
                        .peak_encode_bytes,
                )?;
                if spec.encode_keys_range(&old.batch, row, 1)?.key_at(0) != full.key_at(i) {
                    if self.spine.is_some() {
                        let item = old.slice(row, 1);
                        old_scratch.try_grow(
                            192 + item.num_columns() * 32
                                + crate::exec::spill::logical_exec_batch_bytes(&item) * 2,
                        )?;
                        retract.push(ExecBatch::from_parts(item.batch, None, item.ownership));
                    }
                    return Ok(true);
                }
            }
            keep[i] = false;
            Ok(true)
        })?;
        if !keep.iter().any(|&x| x) {
            if self.spine.is_none() {
                self.charge.shrink(bytes);
            }
            return Ok(None);
        }
        let changed = if keep.iter().all(|&x| x) {
            batch
        } else {
            batch.into_filtered(&BooleanArray::from(keep.clone()))?
        };
        if let Some(spine) = &mut self.spine {
            if !retract.is_empty() {
                let old = ExecBatch::concat(&self.schema, &retract)?;
                spine.insert_delta(&old.negate()?)?;
            }
            spine.insert_delta(&changed)?;
        } else {
            let stored = Arc::new(changed.clone());
            let mut row = 0;
            let mut growth = batch_bytes;
            for (i, &accepted) in keep.iter().enumerate() {
                if accepted {
                    if let Some(prev) = self.hot.insert(
                        keys.key_at(i).to_vec(),
                        StoredRow {
                            batch: stored.clone(),
                            row,
                            batch_bytes,
                        },
                    ) {
                        if Arc::strong_count(&prev.batch) == 1 {
                            self.charge.shrink(prev.batch_bytes);
                        }
                    } else {
                        growth += keys.key_at(i).len() + SLOT;
                    }
                    row += 1;
                }
            }
            self.charge.shrink(bytes - growth);
        }
        Ok(Some(changed))
    }
}
