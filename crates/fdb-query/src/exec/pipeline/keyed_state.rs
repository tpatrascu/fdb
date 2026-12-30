//! Recursive state. A single writer installs batches between rounds. During
//! execution the step gets only shared handles, including for lookup joins.
use super::ExecContext;
use super::join::sip::FrontierKeys;
use super::spool::SpoolBuffer;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb};
use crate::exec::pipeline::join::checked_row_count_u32;
use crate::exec::spill::{
    ColumnarSpine, MemoryPressure, MemoryReservation, SortKeyDir, SpineBacking, SpineKeySpec,
    record_batch_memory_bytes,
};
use crate::exec::stop;
use crate::types::DataType;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use std::collections::HashMap;
use std::sync::Arc;

// Cached lookup operators keep a stable handle. Only the coordinator writes,
// between completed rounds, so nested probes never contend with a writer.
pub(super) type SharedState = Arc<std::sync::RwLock<KeyedStateStore>>;
pub(super) type SharedMultiRowState = Arc<std::sync::RwLock<MultiRowKeyedStore>>;

struct StoredRow {
    batch: Arc<ExecBatch>,
    row: usize,
    batch_bytes: usize,
}

pub(super) struct KeyedStateStore {
    schema: SchemaRef,
    columns: Vec<usize>,
    pub types: Vec<DataType>,
    pub sip: Option<FrontierKeys>,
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
            sip: None,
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
                // The order of the rows, and a copy to sort it.
                + 2 * n * size_of::<u32>(),
        )?;
        let encoded = SpineKeySpec::FullRow.encode_keys(keys)?;
        self.lookup_encoded(&encoded, n, ctx, hit)
    }

    fn lookup_encoded(
        &self,
        encoded: &crate::exec::block::EncodedKeys,
        n: usize,
        ctx: &ExecContext<'_>,
        mut hit: impl FnMut(usize, &ExecBatch, usize) -> Result<bool>,
    ) -> Result<bool> {
        if let Some(spine) = &self.spine {
            let mut cursor = spine.snapshot().reusable_prefix_cursor_with_account(
                1,
                Some(ctx.stats.query_memory_account().clone()),
            )?;
            let mut order: Vec<_> = (0..checked_row_count_u32(n, "keyed state")?).collect();
            stop::sort(&mut order, encoded.bytes.len(), |&a, &b| {
                encoded.key_at(a as usize).cmp(encoded.key_at(b as usize))
            })?;
            for i in order.into_iter().map(|row| row as usize) {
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

    /// Add different rows that the store does not have yet, when memory is short. They go to the part
    /// that can spill, and not into the hash map first.
    pub fn insert_new(&mut self, batch: &ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if self.spine.is_none() {
            self.spill(ctx)?;
        }
        self.spine.as_mut().unwrap().insert_delta(batch)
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
            let mut order: Vec<_> = (0..checked_row_count_u32(n, "keyed state")?).collect();
            stop::sort(&mut order, keys.bytes.len(), |&a, &b| {
                keys.key_at(a as usize).cmp(keys.key_at(b as usize))
            })?;
            for w in order.windows(2) {
                let (row, next) = (w[0] as usize, w[1] as usize);
                if keys.key_at(row) == keys.key_at(next) {
                    if let Some((cte, round)) = duplicate {
                        return Err(Error::DuplicateRecursiveKey {
                            cte: cte.into(),
                            round,
                        });
                    }
                    keep[next] = false;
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
        if let Some(keys) = &self.sip {
            keys.extend(changed.batch.column(self.columns[0]).as_ref())?;
        }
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

/// Spillable multi-row key index for Mode F semi-naive `R_old` / `Δ` equi-joins (`ENG-5`).
///
/// Unlike [`KeyedStateStore`], multiple distinct rows may share the same join key. Rows are
/// append-only (or cleared wholesale between rounds for `Δ` indexes) and already deduplicated
/// by the member's full-row `seen` store.
pub(super) struct MultiRowKeyedStore {
    schema: SchemaRef,
    columns: Vec<usize>,
    pub types: Vec<DataType>,
    pub sip: Option<FrontierKeys>,
    hot: HashMap<Vec<u8>, Vec<StoredRow>>,
    charge: MemoryReservation,
    spine: Option<ColumnarSpine>,
    row_count: u64,
}

impl MultiRowKeyedStore {
    pub fn new(schema: SchemaRef, columns: Vec<usize>, ctx: &ExecContext<'_>) -> Result<Self> {
        let types = columns
            .iter()
            .map(|&i| arrow_type_to_fdb(schema.field(i).data_type()))
            .collect::<Result<_>>()?;
        Ok(Self {
            schema,
            columns,
            types,
            sip: None,
            hot: HashMap::new(),
            charge: ctx.reserve_memory("recursive_multi_state"),
            spine: None,
            row_count: 0,
        })
    }

    pub fn clear(&mut self) {
        // The delta index backs R_new lookups together with R_old. Its scan filter
        // represents their union, so it must retain the keys of earlier deltas.
        self.hot.clear();
        self.spine = None;
        self.row_count = 0;
        let _ = self.charge.resize(0);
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
        let mut rows = Vec::new();
        let mut res = ctx.reserve_memory("recursive_multi_spill_scan");
        let budget = ctx.op_context().chunk_budget_bytes(16);
        for bucket in self.hot.values() {
            for old in bucket {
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
                    let combined = ExecBatch::concat(&self.schema, &rows)?;
                    spine.insert_delta(&combined)?;
                    rows.clear();
                    res.resize(0)?;
                }
                res.try_grow(bytes)?;
                rows.push(item);
            }
        }
        if !rows.is_empty() {
            let combined = ExecBatch::concat(&self.schema, &rows)?;
            spine.insert_delta(&combined)?;
        }
        self.hot = HashMap::new();
        self.charge.resize(0)?;
        spine.flush_all_to_disk(false)?;
        self.spine = Some(spine);
        Ok(())
    }

    pub fn append_batch(&mut self, batch: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let projected = batch.batch.project(&self.columns)?;
        let mut scratch = ctx.reserve_memory("recursive_multi_keys");
        let spec = SpineKeySpec::FullRow;
        scratch.try_grow(
            spec.estimate_encoded_keys_bytes(&projected, 0, n)?
                .peak_encode_bytes,
        )?;
        let keys = spec.encode_keys(&projected)?;
        if let Some(summary) = &self.sip {
            summary.extend(projected.column(0).as_ref())?;
        }

        const SLOT: usize = 160;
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

        if let Some(spine) = &mut self.spine {
            spine.insert_delta(&batch)?;
        } else {
            let stored = Arc::new(batch);
            for i in 0..n {
                self.hot
                    .entry(keys.key_at(i).to_vec())
                    .or_default()
                    .push(StoredRow {
                        batch: stored.clone(),
                        row: i,
                        batch_bytes,
                    });
            }
        }
        self.row_count += n as u64;
        Ok(())
    }

    pub fn append_spool(&mut self, spool: &Arc<SpoolBuffer>, ctx: &ExecContext<'_>) -> Result<()> {
        if spool.is_empty() {
            return Ok(());
        }
        if !spool.is_spilled() {
            for b in spool.batches() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                self.append_batch(b.clone(), ctx)?;
            }
            return Ok(());
        }
        use super::PipelineSource;
        let source = super::spool::SpoolSource::new_ordered(Arc::clone(spool));
        let mut local = source.init_local(ctx)?;
        while let Some(b) = source.next_batch(&mut local, ctx)? {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            self.append_batch(b, ctx)?;
        }
        Ok(())
    }

    pub fn lookup_all_batch(
        &self,
        keys: &RecordBatch,
        ctx: &ExecContext<'_>,
        mut hit: impl FnMut(usize, &ExecBatch, usize) -> Result<bool>,
    ) -> Result<bool> {
        let n = keys.num_rows();
        if n == 0 || self.row_count == 0 {
            return Ok(true);
        }
        let mut res = ctx.reserve_memory("recursive_multi_probe");
        res.try_grow(
            SpineKeySpec::FullRow
                .estimate_encoded_keys_bytes(keys, 0, n)?
                .peak_encode_bytes
                // The order of the rows, and a copy to sort it.
                + 2 * n * size_of::<u32>(),
        )?;
        let encoded = SpineKeySpec::FullRow.encode_keys(keys)?;
        if let Some(spine) = &self.spine {
            let mut cursor = spine.snapshot().reusable_range_cursor_with_account(
                ctx.target_batch_size(),
                Some(ctx.stats.query_memory_account().clone()),
            )?;
            let mut order: Vec<_> = (0..checked_row_count_u32(n, "keyed state")?).collect();
            stop::sort(&mut order, encoded.bytes.len(), |&a, &b| {
                encoded.key_at(a as usize).cmp(encoded.key_at(b as usize))
            })?;
            for i in order.into_iter().map(|row| row as usize) {
                let prefix = encoded.key_at(i);
                let upper = crate::index::key::prefix_successor(prefix);
                cursor.seek_range(prefix, upper.as_deref(), Some(prefix), ctx.cancelled)?;
                while let Some(eb) = cursor.next_payload_batch(ctx.cancelled)? {
                    let ws = eb.weights_slice();
                    for row in 0..eb.num_rows() {
                        if ws.is_none_or(|s| s[row] > 0) && !hit(i, &eb, row)? {
                            return Ok(false);
                        }
                    }
                }
            }
        } else {
            for i in 0..n {
                if i % 256 == 0 && ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                if let Some(bucket) = self.hot.get(encoded.key_at(i)) {
                    for s in bucket {
                        if !hit(i, &s.batch, s.row)? {
                            return Ok(false);
                        }
                    }
                }
            }
        }
        Ok(true)
    }
}
