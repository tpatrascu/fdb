//! Vectorized join operators supporting all 7 `JoinKind`s (`Inner`, `Left`, `Semi`, `Anti`,
//! `Cross`, `Single`, `Mark { is_in }`):
//! - `HashJoinBuildSink` + `HashJoinProbeOp` (flat-chain hash table, canonical numeric & `null_safe` keys)
//! - `NestedLoopJoinBuildSink` + `NestedLoopJoinProbeOp` (tiled vectorized non-equi / cross joins)
//! - `IndexNestedLoopJoinOp` (streaming secondary-index probe fast path)

use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, PrimitiveArray, RecordBatch, UInt32Array,
    new_null_array,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;
use arrow_select::{concat, take};

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, compact_sparse_byte_view_record_batch,
    rows_to_record_batch, uncovered_batch_bytes, zero_col_record_batch,
};
use crate::exec::group_index::{FixedKey, KeyHash};
use crate::exec::keys::{JoinKeys, direct_fixed};
use crate::exec::pipeline::pressure::read_block_with_relief;
use crate::exec::pipeline::scan::coerce_index_eq_value;
use crate::exec::pipeline::sort::{cloned_value_heap_bytes, owned_column_bytes};
use crate::exec::pipeline::spool::SequentialSpillRuns;
use crate::exec::pipeline::{ExecContext, FlushStatus, PipelineSink, VectorizedOp};
use crate::exec::spill::run_file::{
    spill_gather_max_row_bytes, spill_gather_row_bytes, spill_schema_bytes,
    spill_write_row_headroom, spool_max_row_bytes,
};
use crate::exec::spill::workspace::{SpillWorkspace, admission_scope};
use crate::exec::spill::{
    BlockIndexEntry, MemoryPressure, MemoryReservation, PartitionHasher, RadixPartitionWriter,
    RunFileReader, RunFileWriter, RunWriteOptions, choose_partition_count,
    record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::encode_scan_bounds;
use crate::sql::binder::JoinKind;

use crate::types::{DataType, IndexId, RowId, TableId, Value};

const EMPTY_SLOT: u32 = u32::MAX;
const MAX_GRACE_DEPTH: u32 = 4;

/// Acquire a join staging mutex, returning a structured error if poisoned.
#[inline]
fn lock_staged<'a, T>(m: &'a Mutex<T>, label: &str) -> Result<MutexGuard<'a, T>> {
    m.lock()
        .map_err(|_| Error::SqlExec(format!("{label} mutex poisoned")))
}

/// Validate that a batch row count fits in `u32` (so all `0..n` indices fit in `u32` without truncation).
#[inline]
pub(crate) fn checked_row_count_u32(n: usize, ctx: &str) -> Result<u32> {
    u32::try_from(n).map_err(|_| {
        Error::SqlExec(format!(
            "{ctx}: row count {n} exceeds maximum u32 index ({})",
            u32::MAX
        ))
    })
}

use crate::exec::join_core::{JoinRowEncoder, KeyFamily, encode_join_row_key, fallback_keys_equal};
#[cfg(test)]
fn encode_join_key_value(v: &Value, null_safe: bool, out: &mut Vec<u8>) -> bool {
    crate::exec::join_core::encode_join_key_value(v, null_safe, out, false)
}

/// Run `$body` with `$array` downcast to its fixed-width key type.
macro_rules! with_fixed_keys {
    ($array:expr, |$values:ident| $body:expr) => {
        match $array.data_type() {
            arrow_schema::DataType::Int32 => {
                let $values = $array.as_primitive::<Int32Type>();
                $body
            }
            arrow_schema::DataType::Int64 => {
                let $values = $array.as_primitive::<Int64Type>();
                $body
            }
            arrow_schema::DataType::UInt64 => {
                let $values = $array.as_primitive::<UInt64Type>();
                $body
            }
            other => Err(Error::InvalidSchema(format!(
                "typed join key cannot read a {other} column"
            ))),
        }
    };
}

/// Concatenated build-side batch + flat-chain hash table (lock-free & `Sync` during probe).
pub struct HashJoinTable {
    strategy: JoinKeys,
    right_batch: RecordBatch,
    /// `right_batch` with its memory owner, so every escaping output aliasing build-side buffers
    /// (e.g., `Utf8View` data buffers shared by `take`) keeps that charge alive after the table's
    /// buckets and keys drop (`F-003`).
    right_exec: ExecBatch,
    /// Per-table randomized hasher defending against deterministic hash-collision flooding.
    hash_builder: KeyHash,
    /// Open-addressed hash table: slot -> head build row index (`EMPTY_SLOT` if empty).
    buckets: Vec<u32>,
    mask: usize,
    /// Singly linked chain per build row: `next[row] = next build row with same key` or `EMPTY_SLOT`.
    next: Vec<u32>,
    /// Contiguous encoded canonical key bytes for distinct inserted build keys.
    key_bytes: Vec<u8>,
    /// Byte offset range `(start, len)` per build row (reused across duplicate keys; `(usize::MAX, 0)` if not inserted).
    key_spans: Vec<(usize, usize)>,
    key_hashes: Vec<u64>,
    /// Observed key families per equi-key column on the build side (detects cross-family fallback).
    right_families: Vec<Option<KeyFamily>>,
    mixed_families: bool,
    /// Cached evaluated right key columns for exact `sql_compare` fallback on cross-family keys
    /// (e.g., `Timestamp` vs `VarChar` or incompatible-type error checking).
    right_key_cols: Vec<ColumnarValue>,
}

impl HashJoinTable {
    #[cfg(test)]
    fn build(
        right_schema: &SchemaRef,
        staged: Vec<RecordBatch>,
        right_keys: &[VecExpr],
        null_safe: &[bool],
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        Self::build_with_workspace(
            right_schema,
            staged,
            right_keys,
            null_safe,
            ctx,
            None,
            JoinKeys::Encoded,
        )
    }

    fn build_with_workspace(
        right_schema: &SchemaRef,
        staged: Vec<RecordBatch>,
        right_keys: &[VecExpr],
        null_safe: &[bool],
        ctx: &ExecContext<'_>,
        mut workspace: Option<&mut MemoryReservation>,
        strategy: JoinKeys,
    ) -> Result<Self> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if right_keys.len() != null_safe.len() {
            return Err(Error::InvalidSchema(format!(
                "hash join right_keys length ({}) does not match null_safe length ({})",
                right_keys.len(),
                null_safe.len()
            )));
        }
        let right_batch = concat_record_batches(right_schema, &staged)?;
        #[cfg(test)]
        if staged.len() > 1 {
            crate::exec::profile::event("build_concat", record_batch_memory_bytes(&right_batch));
        }
        drop(staged);
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let n = right_batch.num_rows();
        if n >= EMPTY_SLOT as usize {
            return Err(Error::SqlExec(format!(
                "hash join build side has {n} rows, exceeding maximum {}",
                EMPTY_SLOT - 1
            )));
        }
        let n_u32 = u32::try_from(n).expect("checked n < EMPTY_SLOT");

        let bucket_cap = n
            .checked_mul(2)
            .map(|v| v.max(16))
            .and_then(usize::checked_next_power_of_two)
            .ok_or_else(|| {
                Error::SqlExec(format!("hash join bucket capacity overflow for {n} rows"))
            })?;

        if let JoinKeys::Fixed { build } = strategy {
            let values = fixed_keys(&right_batch, build)?;
            if let Some(res) = workspace.as_deref_mut() {
                res.try_grow_protected((bucket_cap * 2 + n) * size_of::<u32>())?;
            }
            let hash_builder = KeyHash::random();
            let mask = bucket_cap - 1;
            let (buckets, next) = with_fixed_keys!(values, |values| {
                build_fixed_chains(values, hash_builder, bucket_cap, ctx)
            })?;
            if let Some(res) = workspace {
                res.shrink(bucket_cap * size_of::<u32>());
            }
            #[cfg(test)]
            {
                crate::exec::profile::event("typed_build", 0);
                crate::exec::profile::observe(|p| p.typed_rows += n);
            }
            return Ok(Self {
                strategy,
                right_exec: ExecBatch::new(right_batch.clone()),
                right_batch,
                hash_builder,
                buckets,
                mask,
                next,
                key_bytes: Vec::new(),
                key_spans: Vec::new(),
                key_hashes: Vec::new(),
                right_families: Vec::new(),
                mixed_families: false,
                right_key_cols: Vec::new(),
            });
        }
        let right_columns_bytes = right_keys
            .len()
            .saturating_mul(size_of::<ColumnarValue>() + 2 * size_of::<Option<KeyFamily>>());
        if let Some(memory) = workspace.as_deref_mut() {
            memory.try_grow_protected(right_columns_bytes)?;
        }
        let mut right_key_cols = Vec::with_capacity(right_keys.len());
        if n > 0 {
            for k in right_keys {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let column = k.eval(&right_batch, ctx.params)?;
                if let Some(memory) = workspace.as_deref_mut() {
                    memory.try_grow_protected(owned_column_bytes(&column, &right_batch))?;
                }
                right_key_cols.push(column);
            }
        }

        let hash_builder = KeyHash::random();
        let mask = bucket_cap - 1;
        let bucket_bytes = bucket_cap.saturating_mul(size_of::<u32>());
        let key_bytes_cap = n.min(1 << 20).saturating_mul(16);
        if let Some(memory) = workspace.as_deref_mut() {
            memory.try_grow_protected(
                bucket_bytes
                    .saturating_mul(2)
                    .saturating_add(n.saturating_mul(
                        size_of::<u32>() + size_of::<(usize, usize)>() + size_of::<u64>(),
                    ))
                    .saturating_add(key_bytes_cap),
            )?;
        }
        let mut buckets = vec![EMPTY_SLOT; bucket_cap];
        let mut tails = vec![EMPTY_SLOT; bucket_cap];
        let mut next = vec![EMPTY_SLOT; n];
        let mut key_bytes = Vec::with_capacity(key_bytes_cap);
        let mut key_spans = vec![(usize::MAX, 0usize); n];
        let mut key_hashes = vec![0u64; n];
        let mut right_families: Vec<Option<KeyFamily>> = vec![None; right_keys.len()];
        let mut mixed_families = false;

        let mut tmp_key = Vec::new();
        let mut row_fams = Vec::with_capacity(right_keys.len());

        for r_idx_u32 in 0..n_u32 {
            let r_idx = r_idx_u32 as usize;
            if r_idx & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            row_fams.clear();
            if let Some(memory) = workspace.as_deref_mut() {
                let (bound, clone_bytes) = join_key_row_bound(&right_key_cols, r_idx);
                grow_join_key_buffer(&mut tmp_key, bound, memory)?;
                memory.try_grow_protected(clone_bytes)?;
                let encoded = encode_join_row_key(
                    &right_key_cols,
                    null_safe,
                    r_idx,
                    &mut tmp_key,
                    Some(&mut row_fams),
                )?;
                memory.shrink(clone_bytes);
                if !encoded {
                    continue;
                }
            } else if !encode_join_row_key(
                &right_key_cols,
                null_safe,
                r_idx,
                &mut tmp_key,
                Some(&mut row_fams),
            )? {
                continue;
            }
            for (slot, fam_opt) in row_fams.iter().enumerate() {
                if let Some(fam) = *fam_opt {
                    match right_families[slot] {
                        None => right_families[slot] = Some(fam),
                        Some(prev) if prev != fam => mixed_families = true,
                        _ => {}
                    }
                }
            }

            let h = hash_builder.hash_one(tmp_key.as_slice());
            key_hashes[r_idx] = h;

            // Open-addressed linear probing into `buckets` by exact key bytes.
            let mut slot = (h as usize) & mask;
            loop {
                let head = buckets[slot];
                if head == EMPTY_SLOT {
                    let start = key_bytes.len();
                    let len = tmp_key.len();
                    if let Some(memory) = workspace.as_deref_mut() {
                        grow_join_key_buffer(&mut key_bytes, start.saturating_add(len), memory)?;
                    }
                    key_bytes.extend_from_slice(&tmp_key);
                    key_spans[r_idx] = (start, len);
                    buckets[slot] = r_idx_u32;
                    tails[slot] = r_idx_u32;
                    break;
                }
                let head_idx = head as usize;
                if key_hashes[head_idx] == h {
                    let (hs, hl) = key_spans[head_idx];
                    let existing = &key_bytes[hs..hs + hl];
                    if existing == tmp_key.as_slice() {
                        // Reuse the existing distinct key span and append to the tail so chain
                        // traversal streams matches in original build order without reversing.
                        key_spans[r_idx] = (hs, hl);
                        let tail = tails[slot];
                        next[tail as usize] = r_idx_u32;
                        tails[slot] = r_idx_u32;
                        break;
                    }
                }
                slot = (slot + 1) & mask;
            }
        }

        if let Some(memory) = workspace {
            let scratch = bucket_bytes
                .saturating_add(tmp_key.capacity())
                .saturating_add(
                    row_fams
                        .capacity()
                        .saturating_mul(size_of::<Option<KeyFamily>>()),
                );
            drop(tails);
            drop(tmp_key);
            drop(row_fams);
            memory.shrink(scratch);
        }
        Ok(Self {
            strategy,
            right_exec: ExecBatch::new(right_batch.clone()),
            right_batch,
            hash_builder,
            buckets,
            mask,
            next,
            key_bytes,
            key_spans,
            key_hashes,
            right_families,
            mixed_families,
            right_key_cols,
        })
    }

    /// Move the build batch's live bytes out of `table_res` onto [`Self::right_exec`], so the
    /// table's remaining charge covers only buckets/keys and drops with the table while outputs
    /// aliasing `right_batch` keep its charge until they drop.
    fn attach_right_reservation(&mut self, table_res: &mut MemoryReservation) {
        let bytes = record_batch_memory_bytes(&self.right_batch);
        let part = table_res.try_split_off(bytes, "hash_join_right_batch");
        self.right_exec = ExecBatch::new(self.right_batch.clone()).attach_reservation(part);
    }

    #[inline]
    fn has_compatible_families(&self, probe_fams: &[Option<KeyFamily>]) -> bool {
        probe_fams
            .iter()
            .zip(self.right_families.iter())
            .all(|(pf, rf)| match (pf, rf) {
                (Some(a), Some(b)) => a == b,
                _ => true,
            })
    }

    /// Return the first matching build-row index in the forward chain for `probe_key`,
    /// or `EMPTY_SLOT` if not found.
    fn probe_exact_head(&self, probe_key: &[u8]) -> u32 {
        if self.right_batch.num_rows() == 0 {
            return EMPTY_SLOT;
        }
        let h = self.hash_builder.hash_one(probe_key);
        let mut slot = (h as usize) & self.mask;
        loop {
            let head = self.buckets[slot];
            if head == EMPTY_SLOT {
                return EMPTY_SLOT;
            }
            let head_idx = head as usize;
            if self.key_hashes[head_idx] == h {
                let (hs, hl) = self.key_spans[head_idx];
                if &self.key_bytes[hs..hs + hl] == probe_key {
                    return head;
                }
            }
            slot = (slot + 1) & self.mask;
        }
    }

    /// Stream matching build-row indices for `probe_key` in build order with O(1) memory.
    #[inline]
    fn probe_exact_iter(&self, probe_key: &[u8]) -> HashJoinMatchIter<'_> {
        HashJoinMatchIter {
            next: &self.next,
            cur: self.probe_exact_head(probe_key),
        }
    }

    /// Look up all matching build-row indices for `probe_key` into `out` (in build order).
    #[cfg(test)]
    fn probe_exact(&self, probe_key: &[u8], out: &mut Vec<u32>) {
        out.clear();
        out.extend(self.probe_exact_iter(probe_key));
    }

    /// Fallback exact comparison when probe & build families differ (e.g., `Timestamp` vs `VarChar`
    /// or type error validation), streaming matches directly to `on_match` with early-stop.
    fn probe_fallback_each(
        &self,
        probe_cols: &[ColumnarValue],
        probe_row: usize,
        null_safe: &[bool],
        ctx: &ExecContext<'_>,
        mut on_match: impl FnMut(u32) -> Result<ProbeAction>,
    ) -> Result<ProbeAction> {
        let expected_keys = self.right_families.len();
        if probe_cols.len() != expected_keys || null_safe.len() != expected_keys {
            return Err(Error::InvalidSchema(format!(
                "hash join fallback key mismatch: probe_cols={}, null_safe={}, expected={expected_keys}",
                probe_cols.len(),
                null_safe.len(),
            )));
        }
        let n_right_u32 =
            checked_row_count_u32(self.right_batch.num_rows(), "hash join probe_fallback")?;
        let mut p_vals = Vec::with_capacity(probe_cols.len());
        for col in probe_cols {
            p_vals.push(col.value_at(probe_row)?);
        }
        for r_idx_u32 in 0..n_right_u32 {
            let r_idx = r_idx_u32 as usize;
            if r_idx & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if fallback_keys_equal(&p_vals, &self.right_key_cols, r_idx, null_safe)? {
                match on_match(r_idx_u32)? {
                    ProbeAction::Continue => {}
                    action @ (ProbeAction::SkipLeftRow | ProbeAction::StopPipeline) => {
                        return Ok(action);
                    }
                }
            }
        }
        Ok(ProbeAction::Continue)
    }
}

fn join_key_row_bound(columns: &[ColumnarValue], row: usize) -> (usize, usize) {
    columns
        .iter()
        .fold((0usize, 0usize), |(encoded, clone), column| {
            let payload = cloned_value_heap_bytes(column, row);
            (
                encoded.saturating_add(payload.saturating_mul(2).saturating_add(10)),
                clone.max(payload),
            )
        })
}

fn grow_join_key_buffer(
    buffer: &mut Vec<u8>,
    needed: usize,
    memory: &mut MemoryReservation,
) -> Result<()> {
    let old_cap = buffer.capacity();
    if needed > old_cap {
        let geometric = needed.max(old_cap.saturating_mul(2));
        let capacity = if geometric > needed && memory.try_grow_optional(geometric).is_ok() {
            geometric
        } else {
            memory.try_grow_protected(needed)?;
            needed
        };
        buffer.reserve_exact(capacity - buffer.len());
        memory.shrink(old_cap);
    }
    Ok(())
}

struct HashJoinMatchIter<'a> {
    next: &'a [u32],
    cur: u32,
}

impl Iterator for HashJoinMatchIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.cur == EMPTY_SLOT {
            None
        } else {
            let r = self.cur;
            self.cur = self.next[r as usize];
            Some(r)
        }
    }
}

/// Rows between cancellation checks, and the batch of slots a typed probe resolves at once.
const FIXED_PROBE_ROWS: usize = 1024;

fn fixed_keys(batch: &RecordBatch, index: usize) -> Result<&dyn Array> {
    batch
        .columns()
        .get(index)
        .map(|a| a.as_ref())
        .ok_or_else(|| Error::InvalidSchema("join key does not match its planned slot".into()))
}

/// Link equal non-null build keys in row order. Returns the bucket heads and the chains.
fn build_fixed_chains<T: FixedKey>(
    values: &PrimitiveArray<T>,
    hash: KeyHash,
    bucket_cap: usize,
    ctx: &ExecContext<'_>,
) -> Result<(Vec<u32>, Vec<u32>)> {
    let mut buckets = vec![EMPTY_SLOT; bucket_cap];
    let mut tails = vec![EMPTY_SLOT; bucket_cap];
    let mut next = vec![EMPTY_SLOT; values.len()];
    for (row, key) in values.iter().enumerate() {
        if row % FIXED_PROBE_ROWS == 0 && ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let Some(key) = key else {
            continue;
        };
        let slot = fixed_slot(hash, &buckets, values, T::widen(key));
        if buckets[slot] == EMPTY_SLOT {
            buckets[slot] = row as u32;
        } else {
            next[tails[slot] as usize] = row as u32;
        }
        tails[slot] = row as u32;
    }
    Ok((buckets, next))
}

// The table has at least twice as many slots as rows. Empty slots terminate
// probing. Only non-null build rows can become a chain head.
#[inline]
fn fixed_slot<T: FixedKey>(
    hash: KeyHash,
    buckets: &[u32],
    values: &PrimitiveArray<T>,
    key: u64,
) -> usize {
    let mask = buckets.len() - 1;
    let mut slot = hash.fixed(key) as usize & mask;
    while buckets[slot] != EMPTY_SLOT && T::widen(values.value(buckets[slot] as usize)) != key {
        slot = (slot + 1) & mask;
    }
    slot
}

/// The first matching build row of probe rows `start..start + heads.len()`, or `EMPTY_SLOT`.
fn fixed_heads<P: FixedKey, B: FixedKey>(
    table: &HashJoinTable,
    probe: &PrimitiveArray<P>,
    build: &PrimitiveArray<B>,
    start: usize,
    heads: &mut [u32],
) {
    for (i, head) in heads.iter_mut().enumerate() {
        let row = start + i;
        *head = if probe.is_valid(row) {
            let key = P::widen(probe.value(row));
            table.buckets[fixed_slot(table.hash_builder, &table.buckets, build, key)]
        } else {
            EMPTY_SLOT
        };
    }
}

#[inline]
fn estimate_hash_table_bytes(raw_bytes: usize, rows: usize, num_keys: usize) -> usize {
    let bucket_cap = rows
        .saturating_mul(2)
        .max(16)
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX / 8);
    // Account for right_batch + buckets + tails + next + key_bytes + key_spans + key_hashes + key cols.
    raw_bytes
        .saturating_add(bucket_cap.saturating_mul(8))
        .saturating_add(rows.saturating_mul(40 + num_keys.saturating_mul(16)))
}

#[inline]
fn families_compatible(probe_fams: &[Option<KeyFamily>], right_fams: &[Option<KeyFamily>]) -> bool {
    probe_fams
        .iter()
        .zip(right_fams.iter())
        .all(|(pf, rf)| match (pf, rf) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        })
}

struct HashJoinBuildSpill {
    partitioner: Option<RadixPartitionWriter>,
    right_families: Vec<Option<KeyFamily>>,
    mixed_families: bool,
    fallback_all_writer: Option<RunFileWriter>,
}

#[derive(Clone, Default)]
struct GraceBuildReaders {
    partitions: Vec<Option<Arc<RunFileReader>>>,
    fallback_all_rows: Option<Arc<RunFileReader>>,
}

enum GraceBuildReaderStorage {
    Reusable(GraceBuildReaders),
    Planned(Mutex<PlannedGraceBuildReaders>),
}

struct PlannedGraceBuildReaders {
    pending_probes: usize,
    readers: GraceBuildReaders,
}

impl GraceBuildReaderStorage {
    fn new(readers: GraceBuildReaders, planned_probes: Option<usize>) -> Self {
        match planned_probes {
            Some(pending_probes) => Self::Planned(Mutex::new(PlannedGraceBuildReaders {
                pending_probes,
                readers,
            })),
            None => Self::Reusable(readers),
        }
    }

    fn acquire(&self) -> Result<GraceBuildReaders> {
        match self {
            Self::Reusable(readers) => Ok(readers.clone()),
            Self::Planned(build) => {
                let mut build = lock_staged(build, "Grace build readers")?;
                let Some(remaining) = build.pending_probes.checked_sub(1) else {
                    return Err(Error::SqlExec("Grace build readers already claimed".into()));
                };
                build.pending_probes = remaining;
                if remaining == 0 {
                    Ok(std::mem::take(&mut build.readers))
                } else {
                    Ok(build.readers.clone())
                }
            }
        }
    }
}

enum HashJoinMode {
    InMemory {
        table: Box<HashJoinTable>,
        probe: SpillWorkspace,
        parallel: bool,
        _reservation: MemoryReservation,
    },
    Spilled {
        hasher: PartitionHasher,
        readers: GraceBuildReaderStorage,
        right_families: Vec<Option<KeyFamily>>,
        mixed_families: bool,
    },
}

/// A grace scatter needs routing scratch, one compacted row, its encoder, and the first
/// index entry per partition. The ordered fallback writes its row in the same drain.
pub(super) fn grace_write_bytes(batch: &RecordBatch, keys: usize, partitions: usize) -> usize {
    let row = spill_gather_max_row_bytes(batch);
    spill_write_row_headroom(batch.num_columns(), row)
        .saturating_add(row.saturating_mul(2))
        .saturating_add(keys.saturating_mul(96))
        .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(384))
        .saturating_add(spill_schema_bytes(batch.schema_ref()))
        .saturating_add(partitions.saturating_mul(size_of::<BlockIndexEntry>()))
        .saturating_add(1024)
}

/// Points in a recursive probe repartition where a test can change memory pressure.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeRepartitionPoint {
    /// The probe block is read and its routing and write workspace is not yet funded.
    BeforeFunding,
    /// The workspace is funded and the block is routed; output and scatter follow.
    Funded,
    /// The routed block was written to the child probe partitions.
    Scattered,
}

#[cfg(test)]
type ProbeRepartitionHook = Box<dyn FnMut(ProbeRepartitionPoint)>;

#[cfg(test)]
thread_local! {
    static PROBE_REPARTITION_HOOK: std::cell::RefCell<Option<ProbeRepartitionHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Report a probe repartition point to the test hook. Compiles to nothing outside tests.
macro_rules! probe_repartition_point {
    ($point:expr) => {
        #[cfg(test)]
        PROBE_REPARTITION_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook($point);
            }
        });
    };
}

fn grace_workspace_refusal(bytes: usize, ctx: &ExecContext<'_>) -> Error {
    let mem = ctx.memory_manager();
    Error::MemoryLimitExceeded {
        requested: mem.used_bytes().saturating_add(bytes),
        limit: mem.limit_bytes(),
    }
}

/// Shared state connecting `HashJoinBuildSink` (build pipeline) and `HashJoinProbeOp` (probe pipeline).
pub struct HashJoinState {
    pub(super) strategy: JoinKeys,
    right_schema: SchemaRef,
    right_keys: Vec<VecExpr>,
    null_safe: Vec<bool>,
    hasher: PartitionHasher,
    /// Build batches staged by every worker, each holding its exact admitted reservation
    /// (`F-005`). They are shared so whichever worker starts spilling can release them all.
    staged: Mutex<StagedBuild>,
    spilled_flag: AtomicBool,
    build_spill: Mutex<Option<HashJoinBuildSpill>>,
    mode: OnceLock<HashJoinMode>,
}

/// Staged build batches with their running totals.
#[derive(Default)]
struct StagedBuild {
    batches: Vec<StagedBatch>,
    workspace: Option<SpillWorkspace>,
    bytes: usize,
    rows: usize,
}

impl StagedBuild {
    fn push(&mut self, staged: StagedBatch) {
        self.bytes = self.bytes.saturating_add(staged.reserved_bytes());
        self.rows = self.rows.saturating_add(staged.num_rows());
        self.batches.push(staged);
    }

    fn take(&mut self) -> Vec<StagedBatch> {
        self.bytes = 0;
        self.rows = 0;
        std::mem::take(&mut self.batches)
    }

    fn clear(&mut self) {
        drop(self.take());
    }
}

impl HashJoinState {
    /// Only mandatory operations can draw on the handoff. Optional staging
    /// and unrelated queries cannot consume the grant. Loans follow outputs.
    pub(super) fn with_probe_credit<T>(&self, f: impl FnOnce() -> T) -> T {
        if let Some(HashJoinMode::InMemory { probe, .. }) = self.mode.get() {
            probe.drain_for(
                &[
                    "spool_read_block",
                    "selection_mask",
                    "selection",
                    "project_output",
                    "join_output",
                    "join_mark_output",
                    "join_single_output",
                    "join_left_padded_output",
                    "result_buffer",
                    "stage_stepper_queue",
                    "stage_stepper_pending_input",
                ],
                f,
            )
        } else {
            f()
        }
    }

    /// Hand one consumer its share of the probe grant. A lazy sorted merge keeps its heads, and
    /// a stage queue its write workspace, for the whole probe, so they own these bytes instead
    /// of borrowing them pull by pull.
    pub(super) fn split_probe_grant(
        &self,
        bytes: usize,
        label: &'static str,
    ) -> Option<SpillWorkspace> {
        match self.mode.get() {
            Some(HashJoinMode::InMemory { probe, .. }) => probe.split_off(bytes, label),
            _ => None,
        }
    }

    fn ram_bytes(&self, raw: usize, rows: usize, batches: usize) -> usize {
        match self.strategy {
            JoinKeys::Encoded => estimate_hash_table_bytes(raw, rows, self.right_keys.len()),
            JoinKeys::Fixed { .. } => {
                let cap = rows
                    .saturating_mul(2)
                    .max(16)
                    .checked_next_power_of_two()
                    .unwrap_or(usize::MAX);
                raw.saturating_add(cap.saturating_mul(8))
                    .saturating_add(rows.saturating_mul(4))
                    .saturating_add(batches.saturating_mul(size_of::<RecordBatch>()))
            }
        }
    }
    pub fn new(right_schema: SchemaRef, right_keys: Vec<VecExpr>, null_safe: Vec<bool>) -> Self {
        Self {
            strategy: JoinKeys::Encoded,
            right_schema,
            right_keys,
            null_safe,
            hasher: PartitionHasher::random(),
            staged: Mutex::new(StagedBuild::default()),
            spilled_flag: AtomicBool::new(false),
            build_spill: Mutex::new(None),
            mode: OnceLock::new(),
        }
    }

    #[inline]
    pub fn is_spilled(&self) -> bool {
        matches!(self.mode.get(), Some(HashJoinMode::Spilled { .. }))
    }

    #[inline]
    fn validate_build_keys(&self) -> Result<()> {
        if self.right_keys.len() != self.null_safe.len() {
            return Err(Error::InvalidSchema(format!(
                "hash join right_keys length ({}) does not match null_safe length ({})",
                self.right_keys.len(),
                self.null_safe.len()
            )));
        }
        Ok(())
    }

    #[inline]
    fn mode(&self) -> Result<&HashJoinMode> {
        self.mode.get().ok_or_else(|| {
            Error::SqlExec("HashJoinBuildSink::finalize must run before HashJoinProbeOp".into())
        })
    }

    #[cfg(test)]
    #[inline]
    fn table(&self) -> Result<&HashJoinTable> {
        match self.mode()? {
            HashJoinMode::InMemory { table, .. } => Ok(table),
            HashJoinMode::Spilled { .. } => Err(Error::SqlExec(
                "HashJoinState spilled to Grace Hash Join partitions".into(),
            )),
        }
    }

    pub(super) fn has_fixed_compatible_keys(&self, left_keys: &[VecExpr]) -> bool {
        left_keys.len() == self.right_keys.len()
            && left_keys
                .iter()
                .zip(&self.right_keys)
                .all(|(left, right)| left.has_same_fixed_family(right))
    }

    #[cfg(test)]
    pub(super) fn has_ordered_build_run(&self) -> bool {
        match self.mode().unwrap() {
            HashJoinMode::Spilled { readers, .. } => match readers {
                GraceBuildReaderStorage::Reusable(build) => build.fallback_all_rows.is_some(),
                GraceBuildReaderStorage::Planned(build) => {
                    build.lock().unwrap().readers.fallback_all_rows.is_some()
                }
            },
            HashJoinMode::InMemory { .. } => false,
        }
    }

    fn spill_build_batches(
        &self,
        batches: &[RecordBatch],
        keep_build_order: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let mut guard = lock_staged(&self.build_spill, "HashJoinState::build_spill")?;
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let sp = guard.get_or_insert_with(|| HashJoinBuildSpill {
            partitioner: Some(RadixPartitionWriter::new(
                Arc::clone(&self.right_schema),
                false,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_join_build_part"),
                budget / 2,
            )),
            right_families: vec![None; self.right_keys.len()],
            mixed_families: false,
            fallback_all_writer: None,
        });
        let mut key_cols = Vec::with_capacity(self.right_keys.len());
        let mut tmp_key = Vec::with_capacity(self.right_keys.len().saturating_mul(10));
        let mut row_fams = Vec::with_capacity(self.right_keys.len());

        for rb in batches {
            let mut start = 0;
            let mut route = ctx.reserve_memory("hash_join_build_route");
            let mut route_rows = 4096.min(rb.num_rows()).max(1);
            let max_row = spill_gather_max_row_bytes(rb);
            while start < rb.num_rows() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let n = route_rows.min(rb.num_rows() - start);
                let bytes = max_row
                    .saturating_mul(2)
                    .saturating_add(self.right_keys.len().saturating_mul(96))
                    .saturating_add(n.saturating_mul(size_of::<u16>()));
                let additional = bytes.saturating_sub(route.reserved());
                let admission = if n > 1 {
                    route.try_grow_optional(additional)
                } else {
                    route.try_grow(additional)
                };
                if let Err(error) = admission {
                    if n > 1 && matches!(error, Error::MemoryLimitExceeded { .. }) {
                        route_rows = n.div_ceil(2);
                        continue;
                    }
                    return Err(error);
                }
                let rb = rb.slice(start, n);
                key_cols.clear();
                for k in &self.right_keys {
                    key_cols.push(k.eval(&rb, ctx.params)?);
                }
                let mut part_ids = if sp.mixed_families {
                    Vec::new()
                } else {
                    vec![u16::MAX; n]
                };
                let mut encoder = JoinRowEncoder::new(&key_cols, &self.null_safe, &mut tmp_key);
                for (r_idx, pid) in part_ids.iter_mut().enumerate().take(n) {
                    row_fams.clear();
                    let Some(key) = encoder.encode(r_idx, Some(&mut row_fams))? else {
                        continue;
                    };
                    for (slot, fam_opt) in row_fams.iter().enumerate() {
                        if let Some(fam) = *fam_opt {
                            match sp.right_families[slot] {
                                None => sp.right_families[slot] = Some(fam),
                                Some(prev) if prev != fam => sp.mixed_families = true,
                                _ => {}
                            }
                        }
                    }
                    if sp.mixed_families {
                        break;
                    }
                    *pid = self.hasher.partition_of(key, num_parts) as u16;
                }
                let eb = ExecBatch::new(rb);
                if sp.mixed_families {
                    // Every eligible probe row now uses comparison in build input order.
                    sp.partitioner = None;
                }
                if keep_build_order {
                    if sp.fallback_all_writer.is_none() {
                        sp.fallback_all_writer = Some(RunFileWriter::create_budgeted_spill(
                            ctx.spill_manager(),
                            ctx.query_id(),
                            Arc::clone(&self.right_schema),
                            RunWriteOptions::unsorted(false),
                            ctx.stats,
                            ctx.reserve_memory("hash_join_build_fallback_run"),
                        )?);
                    }
                    sp.fallback_all_writer
                        .as_mut()
                        .unwrap()
                        .append_spool_batch(&eb, ctx.stats)?;
                } else if sp.mixed_families {
                    return Err(Error::InvalidSchema(
                        "hash join build key evaluated outside its fixed family".into(),
                    ));
                }
                if let Some(partitioner) = &mut sp.partitioner {
                    partitioner.write_batch_by_partitions(&eb, &part_ids, ctx.stats)?;
                }
                start += n;
            }
        }
        self.spilled_flag.store(true, AtomicOrdering::Release);
        Ok(())
    }
}

pub struct HashJoinBuildLocal {
    /// Destination manager/label template for [`StagedBatch::prepare`].
    template: MemoryReservation,
}

/// Build-side breaker sink for `HashJoin` with automatic spill to Grace radix partitions.
pub struct HashJoinBuildSink {
    state: Arc<HashJoinState>,
    planned_probes: Option<usize>,
    keep_build_order: bool,
    probe_bytes: usize,
    /// No probe source can feed more than one worker, so one grant is enough.
    serial_probe: bool,
}

impl HashJoinBuildSink {
    pub fn new(state: Arc<HashJoinState>) -> Self {
        Self {
            state,
            planned_probes: None,
            probe_bytes: 0,
            serial_probe: false,
            keep_build_order: true,
        }
    }

    pub(super) fn new_for_plan(
        state: Arc<HashJoinState>,
        probe_count: usize,
        keep_build_order: bool,
    ) -> Self {
        Self {
            state,
            planned_probes: Some(probe_count),
            probe_bytes: 0,
            serial_probe: false,
            keep_build_order,
        }
    }

    pub(super) fn with_probe_bytes(mut self, bytes: usize, serial: bool) -> Self {
        self.probe_bytes = bytes;
        self.serial_probe = serial;
        self
    }

    fn spill_build_batches(&self, batches: &[RecordBatch], ctx: &ExecContext<'_>) -> Result<()> {
        self.state
            .spill_build_batches(batches, self.keep_build_order, ctx)
    }

    /// Spill staged batches one at a time, dropping each (and its exact reservation) only after
    /// it has been written, so no live build buffer is ever uncharged.
    fn spill_staged(
        &self,
        shared: &mut StagedBuild,
        incoming: Option<&RecordBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let staged = shared.take();
        if staged.is_empty() && incoming.is_none() {
            return Ok(());
        }
        let workspace = shared.workspace.as_mut().expect("build workspace funded");
        let result = workspace.drain(|| {
            for existing in staged {
                self.spill_build_batches(std::slice::from_ref(&existing.batch().batch), ctx)?;
                drop(existing);
            }
            if let Some(incoming) = incoming {
                self.spill_build_batches(std::slice::from_ref(incoming), ctx)?;
            }
            Ok(())
        });
        let _ = workspace.restore()?;
        result
    }

    fn fund_build(
        &self,
        shared: &mut StagedBuild,
        batch: &RecordBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let required = grace_write_bytes(
            batch,
            self.state.right_keys.len(),
            choose_partition_count(ctx.memory_manager().spill_trigger_bytes()),
        );
        let workspace = shared.workspace.get_or_insert_with(|| {
            SpillWorkspace::new(
                &ctx.reserve_memory("hash_join_build_workspace"),
                "hash_join_build_workspace",
            )
        });
        let target = required.max(workspace.required_bytes());
        if workspace.ensure(target)? {
            return Ok(());
        }
        self.spill_staged(shared, None, ctx)?;
        let workspace = shared.workspace.as_mut().unwrap();
        if workspace.ensure(target)? {
            Ok(())
        } else {
            Err(grace_workspace_refusal(workspace.shortfall(target), ctx))
        }
    }
}

impl PipelineSink for HashJoinBuildSink {
    type LocalState = HashJoinBuildLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.state.validate_build_keys()?;
        // Staging stops at the spill trigger, atomically across workers: the radix partition
        // writers that spill the build need the headroom above it.
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        Ok(HashJoinBuildLocal {
            template: ctx
                .reserve_memory("hash_join_build_local")
                .with_admission_ceiling(trigger),
        })
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashJoinBuildSink does not support weighted Z-set batches".into(),
            ));
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let _scope = admission_scope("hash_join", "build");
        let mut shared = lock_staged(&self.state.staged, "HashJoinState::staged")?;
        self.fund_build(&mut shared, &batch.batch, ctx)?;
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.spill_staged(&mut shared, Some(&batch.batch), ctx)?;
            return Ok(true);
        }
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        let incoming = record_batch_memory_bytes(&batch.batch);
        if ctx.memory_manager().used_bytes().saturating_add(incoming) > trigger {
            self.spill_staged(&mut shared, Some(&batch.batch), ctx)?;
            return Ok(true);
        }
        let pending_batch =
            match StagedBatch::prepare(batch, &local.template, shared.bytes, Some(trigger))? {
                PrepareStage::Ready { staged, pressure } => {
                    let next_bytes = shared.bytes.saturating_add(staged.reserved_bytes());
                    let next_rows = shared.rows.saturating_add(staged.num_rows());
                    let est_ht =
                        self.state
                            .ram_bytes(next_bytes, next_rows, shared.batches.len() + 1);
                    if pressure == MemoryPressure::Ok
                        && est_ht.saturating_sub(next_bytes) <= local.template.available_bytes()
                    {
                        shared.push(staged);
                        return Ok(true);
                    }
                    staged.into_charged_batch()
                }
                PrepareStage::NeedCapacity { batch, .. } => batch,
            };
        self.spill_staged(&mut shared, Some(&pending_batch.batch), ctx)?;
        Ok(true)
    }

    fn combine(&self, _local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "HashJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        // Workers stage straight into the shared state, so there is nothing to merge; this
        // still reports a poisoned staging lock.
        drop(lock_staged(&self.state.staged, "HashJoinState::staged")?);
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "HashJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        self.state.validate_build_keys()?;
        if self.state.mode.get().is_some() {
            return Err(Error::SqlExec("HashJoinState already finalized".into()));
        }

        let _scope = admission_scope("hash_join", "build_finalize");
        let mut shared = lock_staged(&self.state.staged, "HashJoinState::staged")?;
        let staged = &shared.batches;

        let total_rows: usize = staged.iter().map(StagedBatch::num_rows).sum();
        let raw_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
        let est_ht = self.state.ram_bytes(raw_bytes, total_rows, staged.len());
        let already_spilled = self.state.spilled_flag.load(AtomicOrdering::Acquire);
        // A concatenation and its input can coexist. Keep the originals and the build
        // drain funded until the accounted table construction succeeds.
        let concat_bytes = if staged.len() > 1 { raw_bytes } else { 0 };
        let additional = est_ht
            .saturating_sub(raw_bytes)
            .saturating_add(concat_bytes);
        let protected = shared
            .workspace
            .as_ref()
            .map_or(0, SpillWorkspace::protected_bytes);
        let manager = ctx.memory_manager();
        if !already_spilled
            && total_rows < EMPTY_SLOT as usize
            && (total_rows == 0
                || manager
                    .used_bytes()
                    .saturating_sub(protected)
                    .saturating_add(additional)
                    <= manager.spill_trigger_bytes())
        {
            let mut table_res = ctx.reserve_memory("hash_join_table");
            let mut grant = SpillWorkspace::new(&table_res, "hash_join_table_workspace");
            if grant.ensure(additional)? {
                let mut concat_res = table_res.sibling("hash_join_build_concat");
                let table = grant.drain_for(&["hash_join_table", "hash_join_build_concat"], || {
                    concat_res.try_grow_protected(concat_bytes)?;
                    let mut batch_list = table_res.sibling("hash_join_table");
                    batch_list.try_grow_protected(
                        staged.len().saturating_mul(size_of::<RecordBatch>()),
                    )?;
                    let batches = staged.iter().map(|s| s.batch().batch.clone()).collect();
                    let table = HashJoinTable::build_with_workspace(
                        &self.state.right_schema,
                        batches,
                        &self.state.right_keys,
                        &self.state.null_safe,
                        ctx,
                        Some(&mut table_res),
                        self.state.strategy,
                    )?;
                    if concat_bytes > 0 {
                        concat_res.resize(record_batch_memory_bytes(&table.right_batch))?;
                    }
                    Ok::<_, Error>(table)
                });
                drop(grant);
                // Grow the existing drain in place after actual table growth. A
                // refused grow leaves the staged input and drain intact for Grace.
                let mut parallel = false;
                let table = table.and_then(|table| {
                    let probe = shared.workspace.get_or_insert_with(|| {
                        SpillWorkspace::new(&table_res, "hash_join_probe_handoff")
                    });
                    parallel = !self.serial_probe
                        && probe.ensure(self.probe_bytes.saturating_mul(ctx.worker_threads()))?;
                    if !parallel && !probe.ensure(self.probe_bytes)? {
                        return Err(grace_workspace_refusal(self.probe_bytes, ctx));
                    }
                    Ok(table)
                });
                match table {
                    Ok(mut table) => {
                        let staged = shared.take();
                        let probe = shared.workspace.take().unwrap();
                        if concat_bytes == 0 {
                            for batch in staged {
                                batch.absorb_into(&mut table_res);
                            }
                        } else {
                            drop(staged);
                            table_res.absorb(&mut concat_res);
                        }
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        table.attach_right_reservation(&mut table_res);
                        self.state
                            .mode
                            .set(HashJoinMode::InMemory {
                                table: Box::new(table),
                                parallel,
                                probe,
                                _reservation: table_res,
                            })
                            .map_err(|_| {
                                Error::SqlExec("HashJoinState already finalized".into())
                            })?;
                        ctx.stats.record_hash_build(false);
                        return Ok(());
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
        }

        // Grace Hash Join spilled build path: keep each batch charged until written & dropped.
        self.spill_staged(&mut shared, None, ctx)?;
        let workspace = shared.workspace.take();
        let sp = lock_staged(&self.state.build_spill, "HashJoinState::build_spill")?.take();
        let finish = || -> Result<HashJoinMode> {
            Ok(match sp {
                Some(s) => {
                    let fallback_all_rows = match s.fallback_all_writer {
                        Some(w) => Some(w.finish(Some(ctx.stats))?),
                        None => None,
                    };
                    let partitions = s
                        .partitioner
                        .map(|writer| writer.finish(ctx.stats))
                        .transpose()?
                        .unwrap_or_default();
                    HashJoinMode::Spilled {
                        hasher: self.state.hasher,
                        readers: GraceBuildReaderStorage::new(
                            GraceBuildReaders {
                                partitions,
                                fallback_all_rows,
                            },
                            self.planned_probes,
                        ),
                        right_families: s.right_families,
                        mixed_families: s.mixed_families,
                    }
                }
                None => HashJoinMode::Spilled {
                    hasher: self.state.hasher,
                    readers: GraceBuildReaderStorage::new(
                        GraceBuildReaders {
                            partitions: vec![None, None],
                            fallback_all_rows: None,
                        },
                        self.planned_probes,
                    ),
                    right_families: vec![None; self.state.right_keys.len()],
                    mixed_families: false,
                },
            })
        };
        let mode = match workspace {
            Some(workspace) => workspace.drain(finish)?,
            None => finish()?,
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        self.state
            .mode
            .set(mode)
            .map_err(|_| Error::SqlExec("HashJoinState already finalized".into()))?;
        ctx.stats.record_hash_build(true);
        Ok(())
    }
}

/// Emit unmatched left rows for NULL join keys or empty build partitions without writing them to disk.
#[allow(clippy::too_many_arguments)]
fn emit_unmatched_left_rows(
    left_batch: &ExecBatch,
    indices: &[u32],
    kind: JoinKind,
    right_num_cols: usize,
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    if indices.is_empty() {
        return Ok(true);
    }
    let rows = indices.iter().copied();
    match kind {
        JoinKind::Inner | JoinKind::Cross | JoinKind::Semi => Ok(true),
        JoinKind::Anti => for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
            let out = if left_batch.num_columns() == 0 {
                ExecBatch::new(zero_col_record_batch(
                    Arc::clone(output_schema),
                    slice.len(),
                )?)
            } else {
                left_batch
                    .take(&UInt32Array::from(slice.to_vec()))?
                    .compact_sparse_views()?
            };
            emit(out)
        }),
        JoinKind::Left | JoinKind::Single => {
            for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
                let out =
                    build_null_padded_left(left_batch, slice, right_num_cols, output_schema, ctx)?
                        .compact_sparse_views()?;
                emit(out)
            })
        }
        JoinKind::Mark { .. } => {
            for_each_left_index_chunk(left_batch, rows, chunk_size, ctx, |slice| {
                let n = slice.len();
                let mut cols = Vec::with_capacity(output_schema.fields().len());
                if left_batch.num_columns() > 0 {
                    let idx_arr = UInt32Array::from(slice.to_vec());
                    let taken_l = take::take_record_batch(&left_batch.batch, &idx_arr)?;
                    cols.extend_from_slice(taken_l.columns());
                }
                cols.push(Arc::new(BooleanArray::new(
                    BooleanBuffer::new_unset(n),
                    None,
                )));
                let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
                let out = finalize_derived_join_batch(out, &[left_batch], ctx, "join_mark_output")?
                    .compact_sparse_views()?;
                emit(out)
            })
        }
    }
}

struct GracePartitionTask {
    depth: u32,
    hasher: PartitionHasher,
    build_reader: Arc<RunFileReader>,
    probe_reader: Arc<RunFileReader>,
}

fn grace_probe_headroom(
    reader: &RunFileReader,
    build: &RecordBatch,
    ctx: &ExecContext<'_>,
) -> Result<usize> {
    let columns = reader
        .schema()
        .fields()
        .len()
        .saturating_add(build.num_columns());
    // A downstream radix writer may need one gathered row while this table, the
    // probe block, and the join's Arrow output descriptors are all still live,
    // plus sparse block index entries appended across the probe of this table.
    let array_metadata = columns.saturating_add(1).saturating_mul(384);
    let num_partitions = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
    let routing = num_partitions
        .saturating_mul(size_of::<Vec<u32>>() + 16)
        .saturating_add(8);
    let schema_bytes =
        spill_schema_bytes(reader.schema()).saturating_add(spill_schema_bytes(&build.schema()));
    let index_growth = reader
        .block_count()
        .max(1)
        .saturating_mul(num_partitions)
        .saturating_mul(size_of::<BlockIndexEntry>())
        .min(ctx.memory_manager().limit_bytes() / 8);
    let build_row = (0..build.num_rows())
        .map(|row| spill_gather_row_bytes(build, row))
        .max()
        .unwrap_or_default();
    let mut per_block = 0usize;
    for b_idx in 0..reader.block_count() {
        let joined_row =
            build_row.saturating_add(reader.block_gather_row_bound_at(b_idx)?.unwrap_or_default());
        let write_row = spill_write_row_headroom(columns, joined_row).max(schema_bytes);
        let scatter = routing
            .saturating_add(array_metadata.saturating_mul(2))
            .saturating_add(joined_row)
            .saturating_add(write_row);
        per_block = per_block.max(
            reader
                .retained_block_headroom_at(b_idx, scatter)?
                .unwrap_or_default(),
        );
    }
    Ok(per_block.saturating_add(index_growth))
}

/// Reads at most one slice at a time, retaining a partially consumed physical block and its
/// `ExecBatch` memory reservation.
#[derive(Default)]
struct GraceProbeInput {
    next_block: usize,
    current: Option<(ExecBatch, usize)>,
    row_offset: usize,
}

impl GraceProbeInput {
    fn next(
        &mut self,
        reader: &RunFileReader,
        max_rows: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<(ExecBatch, usize)>> {
        self.next_with(reader, max_rows, |index| {
            read_block_with_relief(reader, index, "grace_probe_read", ctx)
        })
    }

    fn next_with(
        &mut self,
        reader: &RunFileReader,
        max_rows: usize,
        read: impl FnOnce(usize) -> Result<ExecBatch>,
    ) -> Result<Option<(ExecBatch, usize)>> {
        if self.current.is_none() {
            if self.next_block == reader.block_count() {
                return Ok(None);
            }
            let batch = read(self.next_block)?;
            self.next_block += 1;
            self.current = Some((batch, 0));
        }
        let (batch, offset) = self.current.take().expect("probe block loaded");
        let rows = (batch.num_rows() - offset).min(max_rows);
        let global_offset = self.row_offset;
        self.row_offset += rows;
        if offset == 0 && rows == batch.num_rows() {
            return Ok(Some((batch, global_offset)));
        }
        let tile = if offset + rows < batch.num_rows() {
            let tile = batch.slice(offset, rows);
            self.current = Some((batch, offset + rows));
            tile
        } else {
            batch.slice_owned(offset, rows)
        };
        Ok(Some((tile, global_offset)))
    }
}

#[derive(Clone, Copy)]
enum GraceLookup {
    DetectFamily,
    Exact,
}

enum GraceMatchCursor {
    Chain(u32),
    Compare {
        next_row: u32,
        probe_keys: Vec<Value>,
    },
}

/// One probe tile against one build table. Retains the exact next candidate and the
/// residual/row state, so a flush can yield even in the middle of one duplicate chain.
struct GraceProbeTile {
    batch: ExecBatch,
    row_offset: usize,
    rows: GraceProbeRows,
    acc: JoinAccumulator,
}

struct GraceProbeRows {
    keys: Arc<[ColumnarValue]>,
    row: u32,
    num_rows: u32,
    matches: Option<GraceMatchCursor>,
    key_bytes: Vec<u8>,
    key_families: Vec<Option<KeyFamily>>,
}

enum GraceProbeEvent {
    StartRow(u32),
    Match(u32, u32),
}

impl GraceProbeRows {
    fn new(keys: Arc<[ColumnarValue]>, num_rows: u32) -> Self {
        let num_keys = keys.len();
        Self {
            keys,
            row: 0,
            num_rows,
            matches: None,
            key_bytes: Vec::with_capacity(num_keys.saturating_mul(10)),
            key_families: Vec::with_capacity(num_keys),
        }
    }

    fn step(
        &mut self,
        table: &HashJoinTable,
        null_safe: &[bool],
        lookup: GraceLookup,
        steps: usize,
        mut visit: impl FnMut(GraceProbeEvent) -> Result<ProbeAction>,
    ) -> Result<bool> {
        for _ in 0..steps {
            if self.row == self.num_rows {
                break;
            }
            let row = self.row as usize;
            let matched = match &mut self.matches {
                None => {
                    if matches!(
                        visit(GraceProbeEvent::StartRow(self.row))?,
                        ProbeAction::SkipLeftRow
                    ) {
                        self.row += 1;
                        continue;
                    }
                    self.key_families.clear();
                    if !encode_join_row_key(
                        &self.keys,
                        null_safe,
                        row,
                        &mut self.key_bytes,
                        Some(&mut self.key_families),
                    )? {
                        self.row += 1;
                        continue;
                    }
                    self.matches = Some(match lookup {
                        GraceLookup::DetectFamily
                            if table.mixed_families
                                || !table.has_compatible_families(&self.key_families) =>
                        {
                            self.compare_cursor(row)?
                        }
                        _ => GraceMatchCursor::Chain(table.probe_exact_head(&self.key_bytes)),
                    });
                    continue;
                }
                Some(GraceMatchCursor::Chain(next)) if *next != EMPTY_SLOT => {
                    let r = *next;
                    *next = table.next[r as usize];
                    Some(r)
                }
                Some(GraceMatchCursor::Compare {
                    next_row,
                    probe_keys,
                }) if (*next_row as usize) < table.right_batch.num_rows() => {
                    let r = *next_row;
                    *next_row += 1;
                    fallback_keys_equal(probe_keys, &table.right_key_cols, r as usize, null_safe)?
                        .then_some(r)
                }
                _ => {
                    self.next_row();
                    continue;
                }
            };
            if let Some(r) = matched {
                match visit(GraceProbeEvent::Match(self.row, r))? {
                    ProbeAction::Continue => {}
                    ProbeAction::SkipLeftRow => self.next_row(),
                    ProbeAction::StopPipeline => return Ok(false),
                }
            }
        }
        Ok(true)
    }

    fn compare_cursor(&self, row: usize) -> Result<GraceMatchCursor> {
        let probe_keys = self
            .keys
            .iter()
            .map(|col| col.value_at(row))
            .collect::<Result<_>>()?;
        Ok(GraceMatchCursor::Compare {
            next_row: 0,
            probe_keys,
        })
    }

    fn next_row(&mut self) {
        self.row += 1;
        self.matches = None;
    }

    fn done(&self) -> bool {
        self.row == self.num_rows
    }
}

#[derive(Default)]
struct GraceTableProbe {
    input: GraceProbeInput,
    tile: Option<GraceProbeTile>,
}

struct GraceRepartition {
    depth: u32,
    hasher: PartitionHasher,
    child_builds: Vec<Option<Arc<RunFileReader>>>,
    probe_reader: Arc<RunFileReader>,
    probe_writer: RadixPartitionWriter,
    next_probe_block: usize,
    block: Option<GraceRepartitionBlock>,
}

struct GraceRepartitionBlock {
    batch: ExecBatch,
    workspace: SpillWorkspace,
    _routing: MemoryReservation,
    partitions: Vec<u16>,
    unmatched: Vec<u32>,
    next_unmatched: usize,
}

struct GraceFallback {
    workspace: Option<SpillWorkspace>,
    build_reader: Arc<RunFileReader>,
    probe_reader: Arc<RunFileReader>,
    input: GraceProbeInput,
    tile: Option<Box<GraceFallbackTile>>,
}

#[derive(Clone, Copy)]
struct GraceFallbackMatch {
    block: usize,
    row: u32,
}

struct GraceFallbackTile {
    left: ExecBatch,
    left_keys: Arc<[ColumnarValue]>,
    left_row: u32,
    probe_values: Vec<Value>,
    build_block: usize,
    build_row: u32,
    build: Option<GraceFallbackBuildBlock>,
    candidates: Vec<(u32, GraceFallbackMatch)>,
    acc: JoinAccumulator,
    /// For Single, the physical block corresponding to each matched accumulator row.
    single_match_blocks: Vec<Option<usize>>,
    final_row: usize,
    _reservation: MemoryReservation,
}

struct GraceFallbackBuildBlock {
    index: usize,
    batch: ExecBatch,
    keys: Vec<ColumnarValue>,
}

impl GraceFallbackTile {
    fn advance_left(&mut self) {
        self.left_row += 1;
        self.probe_values.clear();
        self.build_block = 0;
        self.build_row = 0;
    }
}

enum SkewPhase {
    /// Probing the current build chunk against the probe run.
    ProbingChunk(Box<GraceSkewChunk>),
    /// Loading next memory-bounded chunk of `build_reader` starting at `next_build_block`.
    LoadNextBuildChunk,
    /// Emitting finalized per-probe-row outputs after all build chunks finished.
    EmitFinal(GraceProbeInput),
}

struct GraceSkewChunk {
    table: HashJoinTable,
    _table_res: MemoryReservation,
    probe: GraceTableProbe,
}

struct GraceSkewSingle {
    build_reader: Arc<RunFileReader>,
    probe_reader: Arc<RunFileReader>,
    input: GraceProbeInput,
    tile: Option<Box<GraceSkewSingleTile>>,
}

struct GraceSkewSingleTile {
    left: ExecBatch,
    rows: GraceProbeRows,
    matches: SpilledSingleMatches,
    next_build: GraceBuildPosition,
    chunk: Option<GraceSkewSingleChunk>,
}

struct GraceSkewSingleChunk {
    table: HashJoinTable,
    _table_res: MemoryReservation,
    first: GraceBuildPosition,
}

#[derive(Clone, Copy, Default)]
struct GraceBuildPosition {
    block: usize,
    row: usize,
}

impl GraceSkewSingleChunk {
    fn locate(&self, row: u32, reader: &RunFileReader) -> Result<SpilledSingleMatch> {
        // The hash table preserves run order. Only first qualifying matches need a lookup.
        let mut row = row + self.first.row as u32;
        for block in self.first.block..reader.block_count() {
            let rows = reader.block_row_count(block)?.unwrap_or_default();
            if row < rows {
                return Ok(SpilledSingleMatch { block, row });
            }
            row -= rows;
        }
        unreachable!("hash row index must refer to a block in its build chunk");
    }
}

enum ActiveGraceTask {
    /// Build partition fits in memory: probe its table incrementally.
    InMemoryBuild {
        table: HashJoinTable,
        _table_res: MemoryReservation,
        probe_reader: Arc<RunFileReader>,
        probe: GraceTableProbe,
    },
    /// Extreme key skew: chunk `build_reader` into memory-bounded hash tables and track compact
    /// per-probe-row bitsets across chunks.
    ChunkedSkew {
        build_reader: Arc<RunFileReader>,
        probe_reader: Arc<RunFileReader>,
        next_build: GraceBuildPosition,
        /// 1 bit per probe row (`ceil(probe_rows / 8)` bytes).
        matched_bits: Vec<u8>,
        /// For `Mark { is_in: true }`: 1 bit per probe row recording NULL residual evaluation.
        saw_null_bits: Vec<u8>,
        _bits_res: MemoryReservation,
        phase: SkewPhase,
    },
    SkewSingle(GraceSkewSingle),
    Repartition(GraceRepartition),
    CrossFamilyFallback(GraceFallback),
}

#[inline]
fn bit_get(bits: &[u8], idx: usize) -> bool {
    (bits[idx >> 3] & (1u8 << (idx & 7))) != 0
}

#[inline]
fn bit_set(bits: &mut [u8], idx: usize) {
    bits[idx >> 3] |= 1u8 << (idx & 7);
}

struct GraceProbeState {
    write_workspace: Option<SpillWorkspace>,
    fallback_workspace: Option<SpillWorkspace>,
    build_readers: Option<GraceBuildReaders>,
    probe_partitioner: Option<RadixPartitionWriter>,
    fallback_probe_writer: Option<RunFileWriter>,
    pending_tasks: Vec<GracePartitionTask>,
    active_task: Option<ActiveGraceTask>,
    fallback_task: Option<ActiveGraceTask>,
}

impl GraceProbeState {
    fn new(build_readers: GraceBuildReaders) -> Self {
        Self {
            write_workspace: None,
            fallback_workspace: None,
            build_readers: Some(build_readers),
            probe_partitioner: None,
            fallback_probe_writer: None,
            pending_tasks: Vec::new(),
            active_task: None,
            fallback_task: None,
        }
    }

    fn clear_all(&mut self) {
        self.write_workspace = None;
        self.fallback_workspace = None;
        self.build_readers = None;
        self.probe_partitioner = None;
        self.fallback_probe_writer = None;
        self.pending_tasks.clear();
        self.active_task = None;
        self.fallback_task = None;
    }
}

enum HashJoinProbeLocalInner {
    InMemory,
    Grace(Box<GraceProbeState>),
}

/// Per-worker local state for [`HashJoinProbeOp`].
pub struct HashJoinProbeLocal(HashJoinProbeLocalInner);

impl HashJoinProbeLocal {
    #[cfg(test)]
    fn in_memory() -> Self {
        Self(HashJoinProbeLocalInner::InMemory)
    }
}

/// Probe-side vectorized streaming operator for `HashJoin` (in-memory parallel fast path +
/// incremental out-of-core Grace Hash Join with recursive re-partitioning and skew fallback).
pub struct HashJoinProbeOp {
    state: Arc<HashJoinState>,
    kind: JoinKind,
    left_keys: Vec<VecExpr>,
    residual_on: Option<VecExpr>,
    /// Combined `[left_cols..., right_cols...]` schema (used for residual evaluation and
    /// `Inner`/`Cross`/`Left`/`Single` output).
    combined_schema: SchemaRef,
    /// Output schema of this join (differs from `combined_schema` for `Semi`/`Anti`/`Mark`).
    output_schema: SchemaRef,
}

impl HashJoinProbeOp {
    pub fn new(
        state: Arc<HashJoinState>,
        kind: JoinKind,
        left_keys: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            left_keys,
            residual_on,
            combined_schema,
            output_schema,
        }
    }

    #[inline]
    fn validate_keys(&self) -> Result<()> {
        self.state.validate_build_keys()?;
        if self.left_keys.len() != self.state.right_keys.len() {
            return Err(Error::InvalidSchema(format!(
                "hash join left_keys length ({}) does not match right_keys length ({})",
                self.left_keys.len(),
                self.state.right_keys.len()
            )));
        }
        Ok(())
    }

    /// Probe one `left_batch` against the in-memory join table.
    fn probe_batch_against_table(
        &self,
        left_batch: &ExecBatch,
        tbl: &HashJoinTable,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = left_batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "hash join probe")?;
        let right_batch = &tbl.right_exec;
        let chunk_size = ctx.target_batch_size().max(1);

        if let JoinKeys::Fixed { build } = tbl.strategy {
            let probe = direct_fixed(&self.left_keys)
                .ok_or_else(|| Error::InvalidSchema("missing typed probe slot".into()))?;
            let keys = fixed_keys(&left_batch.batch, probe)?;
            let right = fixed_keys(&right_batch.batch, build)?;
            let mut heads = [EMPTY_SLOT; FIXED_PROBE_ROWS];
            for offset in (0..n_left).step_by(chunk_size) {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let len = (n_left - offset).min(chunk_size);
                let sub = left_batch.slice(offset, len);
                let mut eval = JoinStreamEvaluator::new(
                    &sub,
                    right_batch,
                    self.kind,
                    self.residual_on.as_ref(),
                    &self.combined_schema,
                    &self.output_schema,
                    ctx,
                )?;
                #[cfg(test)]
                {
                    crate::exec::profile::event("typed_probe", 0);
                    crate::exec::profile::observe(|p| p.typed_rows += len);
                }
                for start in (0..len).step_by(FIXED_PROBE_ROWS) {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let heads = &mut heads[..(len - start).min(FIXED_PROBE_ROWS)];
                    with_fixed_keys!(keys, |keys| with_fixed_keys!(right, |right| {
                        fixed_heads(tbl, keys, right, offset + start, heads);
                        Ok(())
                    }))?;
                    for (i, &head) in heads.iter().enumerate() {
                        let matches = HashJoinMatchIter {
                            next: &tbl.next,
                            cur: head,
                        };
                        for r in matches {
                            match eval.push_candidate((start + i) as u32, r, emit)? {
                                ProbeAction::Continue => {}
                                ProbeAction::SkipLeftRow => break,
                                ProbeAction::StopPipeline => return Ok(false),
                            }
                        }
                    }
                }
                if !eval.finish(emit)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }

        let mut probe_cols = Vec::with_capacity(self.left_keys.len());
        let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
        let mut probe_fams = Vec::with_capacity(self.left_keys.len());

        let mut offset = 0usize;
        while offset < n_left {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let take_l = (n_left - offset).min(chunk_size);
            let take_l_u32 = checked_row_count_u32(take_l, "hash join probe tile")?;
            let sub_left = left_batch.slice(offset, take_l);
            offset += take_l;

            probe_cols.clear();
            for k in &self.left_keys {
                probe_cols.push(k.eval(&sub_left.batch, ctx.params)?);
            }

            let mut eval = JoinStreamEvaluator::new(
                &sub_left,
                right_batch,
                self.kind,
                self.residual_on.as_ref(),
                &self.combined_schema,
                &self.output_schema,
                ctx,
            )?;

            for l_idx_u32 in 0..take_l_u32 {
                let l_idx = l_idx_u32 as usize;
                probe_fams.clear();
                if !encode_join_row_key(
                    &probe_cols,
                    &self.state.null_safe,
                    l_idx,
                    &mut tmp_key,
                    Some(&mut probe_fams),
                )? {
                    continue;
                }
                if tbl.mixed_families || !tbl.has_compatible_families(&probe_fams) {
                    match tbl.probe_fallback_each(
                        &probe_cols,
                        l_idx,
                        &self.state.null_safe,
                        ctx,
                        |r_idx| eval.push_candidate(l_idx_u32, r_idx, emit),
                    )? {
                        ProbeAction::Continue | ProbeAction::SkipLeftRow => {}
                        ProbeAction::StopPipeline => return Ok(false),
                    }
                } else {
                    for r_idx in tbl.probe_exact_iter(&tmp_key) {
                        match eval.push_candidate(l_idx_u32, r_idx, emit)? {
                            ProbeAction::Continue => {}
                            ProbeAction::SkipLeftRow => break,
                            ProbeAction::StopPipeline => return Ok(false),
                        }
                    }
                }
            }

            if !eval.finish(emit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn new_grace_tile(
        &self,
        batch: ExecBatch,
        row_offset: usize,
        kind: JoinKind,
        ctx: &ExecContext<'_>,
    ) -> Result<GraceProbeTile> {
        let num_rows = checked_row_count_u32(batch.num_rows(), "Grace hash join probe")?;
        let keys = self.eval_grace_probe_keys(&batch.batch, ctx)?;
        Ok(GraceProbeTile {
            batch,
            row_offset,
            rows: GraceProbeRows::new(keys, num_rows),
            acc: JoinAccumulator::new(kind, num_rows as usize),
        })
    }

    fn eval_grace_probe_keys(
        &self,
        batch: &RecordBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<Arc<[ColumnarValue]>> {
        self.left_keys
            .iter()
            .map(|key| key.eval(batch, ctx.params))
            .collect()
    }

    /// The candidate loop and final output are separate steps. Each loop step
    /// advances at most one batch worth of candidates, so at most one candidate
    /// batch can be emitted even if a single key matches an entire build table.
    fn step_grace_tile(
        &self,
        tile: &mut GraceProbeTile,
        table: &HashJoinTable,
        lookup: GraceLookup,
        kind: JoinKind,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let mut eval = JoinStreamEvaluator::resume(
            &tile.batch,
            &table.right_exec,
            kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            tile.rows.num_rows,
            std::mem::take(&mut tile.acc),
        );
        let keep = if !tile.rows.done() {
            tile.rows.step(
                table,
                &self.state.null_safe,
                lookup,
                eval.chunk_size,
                |event| match event {
                    GraceProbeEvent::Match(l, r) => eval.push_candidate(l, r, emit),
                    GraceProbeEvent::StartRow(_) => Ok(ProbeAction::Continue),
                },
            )?
        } else if !eval.acc.cand_l.is_empty() {
            eval.flush_candidates(emit)?
        } else {
            // Normal and inner-skew tiles are at most one output batch wide.
            return Ok(if eval.finish(emit)? {
                FlushStatus::Done
            } else {
                FlushStatus::Stopped
            });
        };
        tile.acc = eval.acc;
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    fn step_skew_single(
        &self,
        task: &mut GraceSkewSingle,
        part_budget: usize,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        if task.tile.is_none() {
            let Some((left, _)) =
                task.input
                    .next_with(&task.probe_reader, chunk_size, |index| {
                        read_block_with_relief(
                            &task.probe_reader,
                            index,
                            "grace_skew_single_probe_block",
                            ctx,
                        )
                    })?
            else {
                return Ok(FlushStatus::Done);
            };
            let n_left = checked_row_count_u32(left.num_rows(), "Grace skew Single probe tile")?;
            let rows = GraceProbeRows::new(self.eval_grace_probe_keys(&left.batch, ctx)?, n_left);
            task.tile = Some(Box::new(GraceSkewSingleTile {
                left,
                rows,
                matches: SpilledSingleMatches::new(n_left as usize, ctx)?,
                next_build: GraceBuildPosition::default(),
                chunk: None,
            }));
        }
        let tile = task.tile.as_mut().expect("skew Single probe tile loaded");
        let reader = &task.build_reader;
        let Some(chunk) = &tile.chunk else {
            let first = tile.next_build;
            if first.block == reader.block_count() {
                let keep =
                    tile.matches
                        .emit_next(&tile.left, reader, &self.output_schema, ctx, emit)?;
                if tile.matches.done() {
                    task.tile = None;
                }
                return Ok(if keep {
                    FlushStatus::More
                } else {
                    FlushStatus::Stopped
                });
            }
            let (table, table_res) =
                self.load_skew_chunk(reader, &mut tile.next_build, part_budget, None, ctx)?;
            tile.chunk = Some(GraceSkewSingleChunk {
                table,
                _table_res: table_res,
                first,
            });
            return Ok(FlushStatus::More);
        };

        let flush = |matches: &mut SpilledSingleMatches| {
            matches.flush(
                &tile.left.batch,
                &chunk.table.right_batch,
                self.residual_on.as_ref(),
                &self.combined_schema,
                ctx,
                |row| chunk.locate(row, reader),
            )
        };
        if tile.rows.done() {
            flush(&mut tile.matches)?;
            tile.chunk = None;
            tile.rows.row = 0;
        } else {
            tile.rows.step(
                &chunk.table,
                &self.state.null_safe,
                GraceLookup::Exact,
                chunk_size,
                |event| {
                    if let GraceProbeEvent::Match(l, r) = event {
                        tile.matches.push(l, r, chunk_size, flush)?;
                    }
                    Ok(ProbeAction::Continue)
                },
            )?;
        }
        Ok(FlushStatus::More)
    }

    #[allow(clippy::too_many_arguments)]
    fn step_skew_tile(
        &self,
        tile: &mut GraceProbeTile,
        table: &HashJoinTable,
        matched_bits: &mut [u8],
        saw_null_bits: &mut [u8],
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        let row_offset = tile.row_offset;
        let left_batch = &tile.batch;
        let left_sizer = BatchRowSizer::from_exec_batch(left_batch);
        let right_sizer = BatchRowSizer::from_exec_batch(&table.right_exec);
        let byte_budget = join_byte_budget(ctx);
        let cand_l = &mut tile.acc.cand_l;
        let cand_r = &mut tile.acc.cand_r;
        // Candidates parked between steps count toward the byte budget (`F-014`).
        let mut cand_bytes = cand_l
            .iter()
            .zip(cand_r.iter())
            .fold(0usize, |total, (&l, &r)| {
                total
                    .saturating_add(left_sizer.row_bytes(l as usize))
                    .saturating_add(right_sizer.row_bytes(r as usize))
            });
        let tracks_existence = matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
        );
        let mut flush = |cand_l: &mut Vec<u32>, cand_r: &mut Vec<u32>, matched_bits: &mut [u8]| {
            self.flush_skew_candidates(
                left_batch,
                row_offset,
                table,
                cand_l,
                cand_r,
                matched_bits,
                saw_null_bits,
                ctx,
                emit,
            )
        };
        if tile.rows.done() {
            return Ok(if flush(cand_l, cand_r, matched_bits)? {
                FlushStatus::Done
            } else {
                FlushStatus::Stopped
            });
        }
        let keep = tile.rows.step(
            table,
            &self.state.null_safe,
            GraceLookup::Exact,
            chunk_size,
            |event| {
                match event {
                    GraceProbeEvent::StartRow(l) => {
                        if tracks_existence && bit_get(matched_bits, row_offset + l as usize) {
                            return Ok(ProbeAction::SkipLeftRow);
                        }
                    }
                    GraceProbeEvent::Match(l, r) => {
                        let global = row_offset + l as usize;
                        if tracks_existence && self.residual_on.is_none() {
                            bit_set(matched_bits, global);
                            return Ok(ProbeAction::SkipLeftRow);
                        }
                        cand_l.push(l);
                        cand_r.push(r);
                        cand_bytes = cand_bytes
                            .saturating_add(left_sizer.row_bytes(l as usize))
                            .saturating_add(right_sizer.row_bytes(r as usize));
                        if cand_l.len() >= chunk_size || cand_bytes >= byte_budget {
                            cand_bytes = 0;
                            if !flush(cand_l, cand_r, matched_bits)? {
                                return Ok(ProbeAction::StopPipeline);
                            }
                            if tracks_existence && bit_get(matched_bits, global) {
                                return Ok(ProbeAction::SkipLeftRow);
                            }
                        }
                    }
                }
                Ok(ProbeAction::Continue)
            },
        )?;
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_skew_candidates(
        &self,
        left_batch: &ExecBatch,
        global_row_offset: usize,
        tbl: &HashJoinTable,
        cand_l: &mut Vec<u32>,
        cand_r: &mut Vec<u32>,
        matched_bits: &mut [u8],
        saw_null_bits: &mut [u8],
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if cand_l.is_empty() {
            return Ok(true);
        }
        let res = match self.kind {
            JoinKind::Left => {
                let combined = build_combined_batch(
                    left_batch,
                    &tbl.right_exec,
                    cand_l,
                    cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match self.residual_on.as_ref() {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        for (pos, &l) in cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                bit_set(matched_bits, global_row_offset + l as usize);
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for &l in cand_l.iter() {
                            bit_set(matched_bits, global_row_offset + l as usize);
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { is_in: false } => {
                let pred = self.residual_on.as_ref().expect("residual_on required");
                let combined = build_combined_batch_raw(
                    &left_batch.batch,
                    &tbl.right_batch,
                    cand_l,
                    cand_r,
                    &self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                for (pos, &l) in cand_l.iter().enumerate() {
                    if mask.value(pos) {
                        bit_set(matched_bits, global_row_offset + l as usize);
                    }
                }
                Ok(true)
            }
            JoinKind::Mark { is_in: true } => {
                let pred = self.residual_on.as_ref().expect("residual_on required");
                let combined = build_combined_batch_raw(
                    &left_batch.batch,
                    &tbl.right_batch,
                    cand_l,
                    cand_r,
                    &self.combined_schema,
                )?;
                let b3 = pred.eval_bool_3vl(&combined, ctx.params)?;
                for (pos, &l) in cand_l.iter().enumerate() {
                    let g = global_row_offset + l as usize;
                    if b3.is_null(pos) {
                        bit_set(saw_null_bits, g);
                    } else if b3.value(pos) {
                        bit_set(matched_bits, g);
                    }
                }
                Ok(true)
            }
            JoinKind::Inner | JoinKind::Cross | JoinKind::Single => unreachable!(),
        };
        cand_l.clear();
        cand_r.clear();
        res
    }

    fn emit_skew_final_block(
        &self,
        left_batch: &ExecBatch,
        global_row_offset: usize,
        matched_bits: &[u8],
        saw_null_bits: &[u8],
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let n_left = left_batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        let n_left_u32 = checked_row_count_u32(n_left, "skew final")?;
        let chunk_size = ctx.target_batch_size().max(1);
        match self.kind {
            JoinKind::Inner | JoinKind::Cross => Ok(true),
            JoinKind::Single => unreachable!(),
            JoinKind::Left => {
                let mut unmatched = Vec::new();
                for i in 0..n_left_u32 {
                    if !bit_get(matched_bits, global_row_offset + i as usize) {
                        unmatched.push(i);
                    }
                }
                emit_unmatched_left_rows(
                    left_batch,
                    &unmatched,
                    self.kind,
                    self.state.right_schema.fields().len(),
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Semi | JoinKind::Anti => {
                let matched: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                emit_semi_anti_chunks(
                    left_batch,
                    n_left_u32,
                    &matched,
                    self.kind == JoinKind::Semi,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Mark { is_in: false } => {
                let matched: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                emit_mark_exists_chunks(
                    left_batch,
                    &matched,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            JoinKind::Mark { is_in: true } => {
                let saw_true: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(matched_bits, global_row_offset + i))
                    .collect();
                let saw_null: Vec<bool> = (0..n_left)
                    .map(|i| bit_get(saw_null_bits, global_row_offset + i))
                    .collect();
                emit_mark_in_chunks(
                    left_batch,
                    &saw_true,
                    &saw_null,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
        }
    }

    /// Repartition the build side first. Skewed build partitions skip probe repartitioning.
    fn start_grace_repartition(
        &self,
        task: &GracePartitionTask,
        repart_budget: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<GraceRepartition>> {
        let sub_hasher = task.hasher.next_depth(task.depth + 1);
        let sub_p = choose_partition_count(repart_budget);
        let mut build_pw = RadixPartitionWriter::new(
            Arc::clone(&self.state.right_schema),
            false,
            sub_p,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("grace_repart_build"),
            repart_budget / 2,
        );
        let p_count = build_pw.num_partitions();
        let mut key_cols = Vec::with_capacity(self.state.right_keys.len());
        let mut tmp_key = Vec::with_capacity(self.state.right_keys.len().saturating_mul(10));

        for b_idx in 0..task.build_reader.block_count() {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let eb = match task
                .build_reader
                .read_batch_retained(b_idx, ctx.reserve_memory("grace_repartition_build_read"))
            {
                Ok(eb) => eb,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    build_pw.flush_all_staged(ctx.stats)?;
                    read_block_with_relief(
                        &task.build_reader,
                        b_idx,
                        "grace_repartition_build_read",
                        ctx,
                    )?
                }
                Err(error) => return Err(error),
            };
            let _scope = admission_scope("hash_join", "repartition_build");
            let template = ctx.reserve_memory("grace_repartition_build_workspace");
            let mut workspace = SpillWorkspace::new(&template, template.label());
            let route = eb.num_rows().saturating_mul(size_of::<u16>());
            let required = grace_write_bytes(&eb.batch, self.state.right_keys.len(), p_count)
                .saturating_add(route);
            if !workspace.ensure(required)? {
                return Ok(None);
            }
            workspace.drain(|| {
                let mut routing = ctx.reserve_memory("grace_repartition_build_route");
                routing.try_grow(route)?;
                let n = eb.num_rows();
                key_cols.clear();
                for k in &self.state.right_keys {
                    key_cols.push(k.eval(&eb.batch, ctx.params)?);
                }
                let mut pids = vec![u16::MAX; n];
                let mut encoder =
                    JoinRowEncoder::new(&key_cols, &self.state.null_safe, &mut tmp_key);
                for (r, pid) in pids.iter_mut().enumerate().take(n) {
                    if let Some(key) = encoder.encode(r, None)? {
                        *pid = sub_hasher.partition_of(key, p_count) as u16;
                    }
                }
                build_pw.write_batch_by_partitions(&eb, &pids, ctx.stats)?;
                Ok::<_, Error>(())
            })?;
        }
        let child_builds = build_pw.finish(ctx.stats)?;
        let max_child_rows = child_builds
            .iter()
            .flatten()
            .map(|r| r.row_count())
            .max()
            .unwrap_or(0);
        // Require at least 10% reduction in largest child partition; otherwise it's single-key skew.
        if max_child_rows.saturating_mul(10) >= task.build_reader.row_count().saturating_mul(9) {
            return Ok(None);
        }

        // Partition probe side with the exact same hasher and partition count.
        let probe_writer = RadixPartitionWriter::new(
            Arc::clone(task.probe_reader.schema()),
            false,
            p_count,
            ctx.query_id(),
            Arc::clone(ctx.spill_manager()),
            ctx.reserve_memory("grace_repart_probe"),
            repart_budget / 2,
        );
        Ok(Some(GraceRepartition {
            depth: task.depth + 1,
            hasher: sub_hasher,
            child_builds,
            probe_reader: Arc::clone(&task.probe_reader),
            probe_writer,
            next_probe_block: 0,
            block: None,
        }))
    }

    fn repartition_probe_block(
        &self,
        task: &GraceRepartition,
        batch: ExecBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<GraceRepartitionBlock> {
        checked_row_count_u32(batch.num_rows(), "Grace repartition probe")?;
        probe_repartition_point!(ProbeRepartitionPoint::BeforeFunding);
        let _scope = admission_scope("hash_join", "repartition_probe_route");
        let template = ctx.reserve_memory("grace_repartition_probe_workspace");
        let mut workspace = SpillWorkspace::new(&template, template.label());
        let route = batch
            .num_rows()
            .saturating_mul(size_of::<u16>() + 2 * size_of::<u32>());
        let required =
            grace_write_bytes(&batch.batch, self.left_keys.len(), task.child_builds.len())
                .saturating_add(route);
        if !workspace.ensure(required)? {
            return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
        }
        let (partitions, unmatched, routing) = workspace.drain(|| {
            let mut routing = ctx.reserve_memory("grace_repartition_probe_route");
            routing.try_grow(route)?;
            let key_cols = self
                .left_keys
                .iter()
                .map(|key| key.eval(&batch.batch, ctx.params))
                .collect::<Result<Vec<_>>>()?;
            let mut partitions = vec![u16::MAX; batch.num_rows()];
            let mut unmatched = Vec::new();
            let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
            let mut encoder = JoinRowEncoder::new(&key_cols, &self.state.null_safe, &mut tmp_key);
            for (row, pid) in partitions.iter_mut().enumerate() {
                if let Some(key) = encoder.encode(row, None)? {
                    let p = task.hasher.partition_of(key, task.child_builds.len());
                    if task.child_builds[p].is_some() {
                        *pid = p as u16;
                        continue;
                    }
                }
                if !matches!(
                    self.kind,
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Semi
                ) {
                    unmatched.push(row as u32);
                }
            }
            Ok::<_, Error>((partitions, unmatched, routing))
        })?;
        probe_repartition_point!(ProbeRepartitionPoint::Funded);
        Ok(GraceRepartitionBlock {
            batch,
            workspace,
            _routing: routing,
            partitions,
            unmatched,
            next_unmatched: 0,
        })
    }

    fn step_grace_repartition(
        &self,
        task: &mut GraceRepartition,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if task.block.is_none() {
            if task.next_probe_block == task.probe_reader.block_count() {
                return Ok(FlushStatus::Done);
            }
            let batch = match task.probe_reader.read_batch_retained(
                task.next_probe_block,
                ctx.reserve_memory("grace_repartition_probe_read"),
            ) {
                Ok(batch) => batch,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    task.probe_writer.flush_all_staged(ctx.stats)?;
                    read_block_with_relief(
                        &task.probe_reader,
                        task.next_probe_block,
                        "grace_repartition_probe_read",
                        ctx,
                    )?
                }
                Err(error) => return Err(error),
            };
            task.next_probe_block += 1;
            task.block = Some(self.repartition_probe_block(task, batch, ctx)?);
        }
        let block = task.block.as_mut().expect("repartition probe block loaded");
        let chunk_size = ctx.target_batch_size().max(1);
        let end = block
            .next_unmatched
            .saturating_add(chunk_size)
            .min(block.unmatched.len());
        if !emit_unmatched_left_rows(
            &block.batch,
            &block.unmatched[block.next_unmatched..end],
            self.kind,
            self.state.right_schema.fields().len(),
            &self.output_schema,
            chunk_size,
            ctx,
            emit,
        )? {
            return Ok(FlushStatus::Stopped);
        }
        block.next_unmatched = end;
        if end == block.unmatched.len() {
            let block = task.block.take().expect("repartition probe block loaded");
            let _scope = admission_scope("hash_join", "repartition_probe_scatter");
            block.workspace.drain(|| {
                task.probe_writer.write_batch_by_partitions(
                    &block.batch,
                    &block.partitions,
                    ctx.stats,
                )
            })?;
            probe_repartition_point!(ProbeRepartitionPoint::Scattered);
        }
        Ok(FlushStatus::More)
    }

    fn step_grace_fallback(
        &self,
        task: &mut GraceFallback,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let _scope = admission_scope("hash_join", "fallback");
        let workspace = task
            .workspace
            .take()
            .expect("fallback read workspace funded at seal");
        let result = workspace.drain_for(
            &[
                "hash_join_fallback_probe_block",
                "hash_join_fallback_build_block",
                "hash_join_fallback_tile",
                "hash_join_fallback_candidates",
            ],
            || self.step_grace_fallback_funded(task, ctx, emit),
        );
        task.workspace = Some(workspace);
        result
    }

    fn step_grace_fallback_funded(
        &self,
        task: &mut GraceFallback,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let chunk_size = ctx.target_batch_size().max(1);
        if task.tile.is_none() {
            let Some((left, _)) =
                task.input
                    .next_with(&task.probe_reader, chunk_size, |index| {
                        read_block_with_relief(
                            &task.probe_reader,
                            index,
                            "hash_join_fallback_probe_block",
                            ctx,
                        )
                    })?
            else {
                return Ok(FlushStatus::Done);
            };
            checked_row_count_u32(left.num_rows(), "Grace fallback probe tile")?;
            let n_left = left.num_rows();
            let mut reservation = ctx.reserve_memory("hash_join_fallback_tile");
            let row_state_bytes = match self.kind {
                JoinKind::Inner | JoinKind::Cross => 0,
                JoinKind::Single => size_of::<Option<u32>>() + size_of::<Option<usize>>(),
                JoinKind::Mark { is_in: true } => 2 * size_of::<bool>(),
                _ => size_of::<bool>(),
            };
            reservation.try_grow(n_left.saturating_mul(row_state_bytes))?;
            let single_match_blocks = if self.kind == JoinKind::Single {
                vec![None; n_left]
            } else {
                Vec::new()
            };
            task.tile = Some(Box::new(GraceFallbackTile {
                left_keys: self.eval_grace_probe_keys(&left.batch, ctx)?,
                left,
                left_row: 0,
                probe_values: Vec::new(),
                build_block: 0,
                build_row: 0,
                build: None,
                candidates: Vec::new(),
                acc: JoinAccumulator::new(self.kind, n_left),
                single_match_blocks,
                final_row: 0,
                _reservation: reservation,
            }));
        }
        let tile = task.tile.as_mut().expect("fallback probe tile loaded");
        let reader = &task.build_reader;
        if tile.left_row as usize == tile.left.num_rows() {
            if !tile.candidates.is_empty() {
                return self.flush_fallback_candidates(tile, reader, ctx, emit);
            }
            if self.kind == JoinKind::Single {
                let keep = self.emit_fallback_single(tile, reader, ctx, emit)?;
                if tile.final_row == tile.left.num_rows() {
                    task.tile = None;
                }
                return Ok(if keep {
                    FlushStatus::More
                } else {
                    FlushStatus::Stopped
                });
            }
            let right = ExecBatch::empty(Arc::clone(&self.state.right_schema));
            let keep = self
                .fallback_evaluator(&tile.left, &right, std::mem::take(&mut tile.acc), ctx)
                .finish(emit)?;
            task.tile = None;
            return Ok(if keep {
                FlushStatus::More
            } else {
                FlushStatus::Stopped
            });
        }

        // The build cursor advances inside each probe row. Keep partial candidate
        // batches across build blocks so key comparison errors and residual evaluation
        // reach the same early-stop points as the in-memory evaluator.
        for _ in 0..chunk_size {
            let l = tile.left_row;
            if l as usize == tile.left.num_rows() {
                break;
            }
            if tile.acc.is_left_row_decided(l as usize) || tile.build_block == reader.block_count()
            {
                tile.advance_left();
                continue;
            }
            if tile.probe_values.is_empty() {
                tile.probe_values = tile
                    .left_keys
                    .iter()
                    .map(|column| column.value_at(l as usize))
                    .collect::<Result<_>>()?;
            }
            let index = tile.build_block;
            if tile.build.as_ref().is_none_or(|build| build.index != index) {
                tile.build = None;
                let batch = Self::read_fallback_build(reader, index, ctx)?;
                checked_row_count_u32(batch.num_rows(), "Grace fallback build block")?;
                let keys = self
                    .state
                    .right_keys
                    .iter()
                    .map(|key| key.eval(&batch.batch, ctx.params))
                    .collect::<Result<_>>()?;
                tile.build = Some(GraceFallbackBuildBlock { index, batch, keys });
                return Ok(FlushStatus::More);
            }
            let build = tile.build.as_ref().unwrap();
            let r = tile.build_row;
            if r as usize == build.batch.num_rows() {
                tile.build_block += 1;
                tile.build_row = 0;
                continue;
            }
            tile.build_row += 1;
            if !fallback_keys_equal(
                &tile.probe_values,
                &build.keys,
                r as usize,
                &self.state.null_safe,
            )? {
                continue;
            }

            if self.residual_on.is_none()
                && matches!(
                    self.kind,
                    JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. } | JoinKind::Single
                )
            {
                let mut eval = self.fallback_evaluator(
                    &tile.left,
                    &build.batch,
                    std::mem::take(&mut tile.acc),
                    ctx,
                );
                let action = eval.push_candidate(l, r, emit)?;
                tile.acc = eval.acc;
                if self.kind == JoinKind::Single {
                    tile.single_match_blocks[l as usize] = Some(index);
                }
                if action == ProbeAction::SkipLeftRow {
                    tile.advance_left();
                }
                continue;
            }

            if tile.candidates.len() == tile.candidates.capacity() {
                let extra = tile
                    .candidates
                    .len()
                    .max(1)
                    .min(chunk_size - tile.candidates.len());
                tile._reservation.try_grow(extra.saturating_mul(
                    size_of::<(u32, GraceFallbackMatch)>() + 2 * size_of::<u32>(),
                ))?;
                tile.candidates.reserve_exact(extra);
            }
            tile.candidates.push((
                l,
                GraceFallbackMatch {
                    block: index,
                    row: r,
                },
            ));
            if tile.candidates.len() == chunk_size {
                return self.flush_fallback_candidates(tile, reader, ctx, emit);
            }
        }
        Ok(FlushStatus::More)
    }

    fn read_fallback_build(
        reader: &RunFileReader,
        index: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<ExecBatch> {
        read_block_with_relief(reader, index, "hash_join_fallback_build_block", ctx)
    }

    fn fallback_evaluator<'a, 'c>(
        &'a self,
        left: &'a ExecBatch,
        right: &'a ExecBatch,
        acc: JoinAccumulator,
        ctx: &'a ExecContext<'c>,
    ) -> JoinStreamEvaluator<'a, 'c> {
        JoinStreamEvaluator::resume(
            left,
            right,
            self.kind,
            self.residual_on.as_ref(),
            &self.combined_schema,
            &self.output_schema,
            ctx,
            left.num_rows() as u32,
            acc,
        )
    }

    fn flush_fallback_candidates(
        &self,
        tile: &mut GraceFallbackTile,
        reader: &RunFileReader,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let candidates = &tile.candidates;
        let load = |index| match tile.build.as_ref() {
            Some(build) if build.index == index => Ok(build.batch.clone()),
            _ => Self::read_fallback_build(reader, index, ctx),
        };
        let first = candidates[0].1.block;
        let same_block = candidates.iter().all(|(_, hit)| hit.block == first);
        let mut gathered_memory = ctx.reserve_memory("hash_join_fallback_candidates");
        let right = if same_block {
            load(first)?
        } else {
            let mut gathered = Vec::new();
            for group in candidates.chunk_by(|a, b| a.1.block == b.1.block) {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let indices = UInt32Array::from_iter_values(group.iter().map(|(_, hit)| hit.row));
                let loaded = load(group[0].1.block)?;
                let right = loaded.take(&indices)?.compact_views()?;
                gathered_memory.try_grow(record_batch_memory_bytes(&right.batch))?;
                gathered.push(right.batch);
            }
            let right = concat_record_batches(&self.state.right_schema, &gathered)?;
            drop(gathered);
            gathered_memory.resize(record_batch_memory_bytes(&right))?;
            // Outputs aliasing the gathered build rows keep their charge (`F-003`).
            ExecBatch::new(right).attach_reservation(gathered_memory)
        };
        let mut eval =
            self.fallback_evaluator(&tile.left, &right, std::mem::take(&mut tile.acc), ctx);
        let mut keep = true;
        for (index, &(left, hit)) in candidates.iter().enumerate() {
            let r = if same_block { hit.row } else { index as u32 };
            // Flush at the row or byte budget (`F-014`).
            if eval.push_pair(left, r) {
                keep = eval.flush_candidates(emit)?;
                if !keep {
                    break;
                }
            }
        }
        if keep {
            keep = eval.flush_candidates(emit)?;
        }
        if let JoinAccState::Single { first_match } = &mut eval.acc.state {
            for (index, &(left, hit)) in candidates.iter().enumerate() {
                let slot = &mut first_match[left as usize];
                let block_slot = &mut tile.single_match_blocks[left as usize];
                let candidate_row = if same_block { hit.row } else { index as u32 };
                if block_slot.is_none() && *slot == Some(candidate_row) {
                    *block_slot = Some(hit.block);
                    *slot = Some(hit.row);
                }
            }
        }
        tile.acc = eval.acc;
        tile.candidates.clear();
        Ok(if keep {
            FlushStatus::More
        } else {
            FlushStatus::Stopped
        })
    }

    fn emit_fallback_single(
        &self,
        tile: &mut GraceFallbackTile,
        reader: &RunFileReader,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let JoinAccState::Single { first_match } = &tile.acc.state else {
            unreachable!()
        };
        let start = tile.final_row;
        let blocks = &tile.single_match_blocks[start..];
        let index = blocks[0];
        let (max_rows, _) = BatchRowSizer::from_exec_batch(&tile.left).next_chunk(
            start,
            ctx.target_batch_size().max(1),
            join_byte_budget(ctx),
        );
        let rows = blocks
            .iter()
            .take(max_rows)
            .take_while(|block| **block == index)
            .count();
        let right = match index {
            Some(index) => match tile.build.as_ref() {
                Some(build) if build.index == index => build.batch.clone(),
                _ => Self::read_fallback_build(reader, index, ctx)?,
            },
            None => ExecBatch::empty(Arc::clone(&self.state.right_schema)),
        };
        let left = tile.left.slice(start, rows);
        let out = build_single_join_batch(
            &left,
            &right,
            &first_match[start..start + rows],
            &self.output_schema,
            ctx,
        )?;
        tile.final_row += rows;
        emit(out)
    }
}

impl VectorizedOp for HashJoinProbeOp {
    type LocalState = HashJoinProbeLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_keys()?;
        if let Some(HashJoinMode::Spilled { readers, .. }) = self.state.mode.get() {
            Ok(HashJoinProbeLocal(HashJoinProbeLocalInner::Grace(
                Box::new(GraceProbeState::new(readers.acquire()?)),
            )))
        } else {
            Ok(HashJoinProbeLocal(HashJoinProbeLocalInner::InMemory))
        }
    }

    fn supports_parallel(&self) -> bool {
        matches!(
            self.state.mode.get(),
            None | Some(HashJoinMode::InMemory { parallel: true, .. })
        )
    }

    fn process(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashJoinProbeOp does not support weighted Z-set batches".into(),
            ));
        }
        self.validate_keys()?;
        let mode = self.state.mode()?;
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }

        match mode {
            HashJoinMode::InMemory { table, .. } => self
                .state
                .with_probe_credit(|| self.probe_batch_against_table(&batch, table, ctx, emit)),
            HashJoinMode::Spilled {
                hasher,
                readers,
                right_families,
                mixed_families,
            } => {
                checked_row_count_u32(n_left, "grace hash join probe")?;
                if matches!(local.0, HashJoinProbeLocalInner::InMemory) {
                    local.0 = HashJoinProbeLocalInner::Grace(Box::new(GraceProbeState::new(
                        readers.acquire()?,
                    )));
                }
                let HashJoinProbeLocalInner::Grace(grace) = &mut local.0 else {
                    unreachable!()
                };
                let build_readers = grace.build_readers.as_ref().ok_or_else(|| {
                    Error::SqlExec("Grace hash join cannot accept input after flushing".into())
                })?;
                let num_partitions = build_readers.partitions.len();

                let _scope = admission_scope("hash_join", "probe_route");
                let template = ctx.reserve_memory("hash_join_probe_workspace");
                let mut workspace = grace
                    .write_workspace
                    .take()
                    .unwrap_or_else(|| SpillWorkspace::new(&template, template.label()));
                let route = n_left.saturating_mul(size_of::<u16>() + 4 * size_of::<u32>());
                let required =
                    grace_write_bytes(&batch.batch, self.left_keys.len(), num_partitions)
                        .saturating_add(route)
                        .max(workspace.required_bytes());
                if !workspace.ensure(required)? {
                    if let Some(writer) = grace.probe_partitioner.as_mut() {
                        writer.flush_all_staged(ctx.stats)?;
                    }
                    if !workspace.ensure(required)? {
                        return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
                    }
                }
                let result = workspace.drain(|| {
                    let mut routing = ctx.reserve_memory("hash_join_probe_route");
                    routing.try_grow(route)?;
                    let mut probe_cols = Vec::with_capacity(self.left_keys.len());
                    for k in &self.left_keys {
                        probe_cols.push(k.eval(&batch.batch, ctx.params)?);
                    }
                    let mut tmp_key = Vec::with_capacity(self.left_keys.len().saturating_mul(10));
                    let mut probe_fams = Vec::with_capacity(self.left_keys.len());
                    let mut part_ids = vec![u16::MAX; n_left];
                    let mut unmatched_indices: Vec<u32> = Vec::new();
                    let mut fallback_indices: Vec<u32> = Vec::new();

                    let mut encoder =
                        JoinRowEncoder::new(&probe_cols, &self.state.null_safe, &mut tmp_key);
                    for (l_idx, pid) in part_ids.iter_mut().enumerate().take(n_left) {
                        probe_fams.clear();
                        let Some(key) = encoder.encode(l_idx, Some(&mut probe_fams))? else {
                            unmatched_indices.push(l_idx as u32);
                            continue;
                        };
                        if *mixed_families || !families_compatible(&probe_fams, right_families) {
                            fallback_indices.push(l_idx as u32);
                            continue;
                        }
                        let p = hasher.partition_of(key, num_partitions);
                        if build_readers.partitions[p].is_none() {
                            unmatched_indices.push(l_idx as u32);
                        } else {
                            *pid = p as u16;
                        }
                    }

                    if !fallback_indices.is_empty() {
                        let build = build_readers.fallback_all_rows.as_ref().ok_or_else(|| {
                            Error::InvalidSchema(
                                "hash join probe key evaluated outside its fixed family".into(),
                            )
                        })?;
                        // Reserve the fallback read working set before writing any probe row.
                        // A block is bounded by the spool target, except for one wider row.
                        let _phase = crate::exec::spill::workspace::phase_scope("fund_fallback");
                        let block =
                            (ctx.memory_manager().limit_bytes() / 32).clamp(1024, 64 * 1024);
                        let row = spool_max_row_bytes(&batch);
                        let probe_read = block
                            .min(row.saturating_mul(fallback_indices.len()))
                            .max(row)
                            .saturating_mul(3)
                            .saturating_add(batch.num_columns().saturating_mul(384));
                        let required = build
                            .max_retained_block_read_bytes()
                            .saturating_add(probe_read)
                            .saturating_add(4096);
                        let work = grace.fallback_workspace.get_or_insert_with(|| {
                            let template = ctx.reserve_memory("hash_join_fallback_workspace");
                            SpillWorkspace::new(&template, template.label())
                        });
                        if !work.ensure(required.max(work.required_bytes()))? {
                            return Err(grace_workspace_refusal(work.shortfall(required), ctx));
                        }
                    }

                    if !unmatched_indices.is_empty()
                        && !emit_unmatched_left_rows(
                            &batch,
                            &unmatched_indices,
                            self.kind,
                            self.state.right_schema.fields().len(),
                            &self.output_schema,
                            ctx.target_batch_size().max(1),
                            ctx,
                            emit,
                        )?
                    {
                        return Ok(false);
                    }

                    if !fallback_indices.is_empty() {
                        if grace.fallback_probe_writer.is_none() {
                            grace.fallback_probe_writer =
                                Some(RunFileWriter::create_budgeted_spill(
                                    ctx.spill_manager(),
                                    ctx.query_id(),
                                    batch.schema(),
                                    RunWriteOptions::unsorted(false),
                                    ctx.stats,
                                    ctx.reserve_memory("hash_join_probe_fallback_run"),
                                )?);
                        }
                        let writer = grace.fallback_probe_writer.as_mut().unwrap();
                        if fallback_indices.len() == n_left {
                            writer.append_spool_batch(&batch, ctx.stats)?;
                        } else {
                            let mut write = ctx.reserve_memory("hash_join_probe_fallback_row");
                            for row in fallback_indices {
                                if ctx.is_cancelled() {
                                    return Err(Error::Cancelled);
                                }
                                writer.append_borrowed_row(
                                    &batch,
                                    row as usize,
                                    ctx.stats,
                                    &mut write,
                                )?;
                            }
                        }
                    }

                    if part_ids.iter().any(|&pid| pid != u16::MAX) {
                        let budget = ctx.memory_manager().spill_trigger_bytes();
                        let pw = grace.probe_partitioner.get_or_insert_with(|| {
                            RadixPartitionWriter::new(
                                batch.schema(),
                                false,
                                num_partitions,
                                ctx.query_id(),
                                Arc::clone(ctx.spill_manager()),
                                ctx.reserve_memory("hash_join_probe_part"),
                                budget / 2,
                            )
                        });
                        pw.write_batch_by_partitions(&batch, &part_ids, ctx.stats)?;
                    }
                    Ok(true)
                });
                let _ = workspace.restore()?;
                grace.write_workspace = Some(workspace);
                if matches!(result, Ok(false)) {
                    grace.clear_all();
                }
                result
            }
        }
    }

    fn flush_next(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        let HashJoinProbeLocalInner::Grace(grace) = &mut local.0 else {
            return Ok(FlushStatus::Done);
        };
        let result = self.step_grace(grace, ctx, emit);
        if matches!(result, Err(_) | Ok(FlushStatus::Stopped)) {
            grace.clear_all();
        }
        result
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

impl HashJoinProbeOp {
    #[allow(clippy::too_many_arguments)]
    fn load_grace_table(
        &self,
        reader: &RunFileReader,
        first: usize,
        count: usize,
        max_table_bytes: Option<usize>,
        probe: Option<&RunFileReader>,
        ctx: &ExecContext<'_>,
    ) -> Result<(HashJoinTable, MemoryReservation)> {
        let mut table_res = ctx.reserve_memory("grace_build_table");
        table_res.try_grow(count.saturating_mul(size_of::<RecordBatch>()))?;
        let mut batches = Vec::with_capacity(count);
        let mut read_charges = Vec::with_capacity(count);
        let mut raw_bytes = 0usize;
        for index in first..first + count {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let mut eb =
                reader.read_batch_retained(index, ctx.reserve_memory("grace_build_read"))?;
            raw_bytes = raw_bytes.saturating_add(record_batch_memory_bytes(&eb.batch));
            if let Some(res) = eb.take_exclusive_reservation() {
                read_charges.push(res);
            }
            batches.push(eb.batch);
        }
        // Single batch: absorb its read reservation directly into `table_res` so `table.right_batch`
        // stays accounted in `table_res` without leaking custom-allocated buffers onto probe output.
        // Multiple batches: hold `read_charges` alive until `build_with_workspace` concatenates
        // and drops the input blocks, then drop `read_charges`.
        if count == 1 {
            for mut res in read_charges.drain(..) {
                table_res.absorb(&mut res);
            }
        } else {
            table_res.try_grow(raw_bytes)?;
        }
        let mut table = HashJoinTable::build_with_workspace(
            &self.state.right_schema,
            batches,
            &self.state.right_keys,
            &self.state.null_safe,
            ctx,
            Some(&mut table_res),
            JoinKeys::Encoded,
        )?;
        drop(read_charges);
        table_res.shrink(count.saturating_mul(size_of::<RecordBatch>()));
        if let Some(max_bytes) = max_table_bytes {
            let live_table_bytes = table_res.reserved();
            if live_table_bytes > max_bytes {
                return Err(Error::MemoryLimitExceeded {
                    requested: live_table_bytes,
                    limit: max_bytes,
                });
            }
        }
        if let Some(probe) = probe {
            table_res
                .sibling("grace_probe_headroom")
                .try_grow(grace_probe_headroom(probe, &table.right_batch, ctx)?)?;
        }
        table.attach_right_reservation(&mut table_res);
        Ok((table, table_res))
    }

    fn load_grace_block_slice(
        &self,
        reader: &RunFileReader,
        position: &mut GraceBuildPosition,
        max_table_bytes: Option<usize>,
        probe: Option<&RunFileReader>,
        ctx: &ExecContext<'_>,
    ) -> Result<(HashJoinTable, MemoryReservation)> {
        let rows = reader.block_row_count(position.block)?.unwrap_or_default() as usize;
        let mut len = rows - position.row;
        loop {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let result = (|| {
                let decoded = reader.read_block_reserved(
                    position.block,
                    ctx.reserve_memory("grace_build_slice_read"),
                )?;
                let start = position.row;
                let mut memory = ctx.reserve_memory("grace_build_slice");
                let estimated = (start..start + len).fold(
                    decoded.batch.num_columns().saturating_mul(384),
                    |total, row| {
                        total.saturating_add(spill_gather_row_bytes(&decoded.batch.batch, row))
                    },
                );
                memory.try_grow(estimated.saturating_add(len.saturating_mul(size_of::<u32>())))?;
                let indices =
                    UInt32Array::from((start as u32..(start + len) as u32).collect::<Vec<_>>());
                let batch = decoded.batch.take(&indices)?.compact_views()?.batch;
                drop(indices);
                drop(decoded);
                memory.resize(record_batch_memory_bytes(&batch))?;
                let mut table = HashJoinTable::build_with_workspace(
                    &self.state.right_schema,
                    vec![batch],
                    &self.state.right_keys,
                    &self.state.null_safe,
                    ctx,
                    Some(&mut memory),
                    JoinKeys::Encoded,
                )?;
                if len > 1
                    && let Some(max_bytes) = max_table_bytes
                    && memory.reserved() > max_bytes
                {
                    return Err(Error::MemoryLimitExceeded {
                        requested: memory.reserved(),
                        limit: max_bytes,
                    });
                }
                if let Some(probe) = probe {
                    memory
                        .sibling("grace_probe_headroom")
                        .try_grow(grace_probe_headroom(probe, &table.right_batch, ctx)?)?;
                }
                table.attach_right_reservation(&mut memory);
                Ok((table, memory))
            })();
            match result {
                Ok(loaded) => {
                    position.row += len;
                    if position.row == rows {
                        position.block += 1;
                        position.row = 0;
                    }
                    return Ok(loaded);
                }
                Err(Error::MemoryLimitExceeded { .. }) if len > 1 => len = len.div_ceil(2),
                Err(error) => return Err(error),
            }
        }
    }

    fn load_skew_chunk(
        &self,
        build_reader: &RunFileReader,
        position: &mut GraceBuildPosition,
        part_budget: usize,
        probe: Option<&RunFileReader>,
        ctx: &ExecContext<'_>,
    ) -> Result<(HashJoinTable, MemoryReservation)> {
        if position.row != 0 {
            return self.load_grace_block_slice(
                build_reader,
                position,
                Some(part_budget),
                probe,
                ctx,
            );
        }
        let mut chunk_bytes = 0usize;
        let mut chunk_rows = 0usize;
        let mut count = 0;
        for index in position.block..build_reader.block_count() {
            let row_count = build_reader.block_row_count(index)?.unwrap_or_default();
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            chunk_bytes = chunk_bytes.saturating_add(
                build_reader
                    .retained_block_read_bytes(index)?
                    .unwrap_or_default(),
            );
            chunk_rows = chunk_rows.saturating_add(row_count as usize);
            if count > 0
                && estimate_hash_table_bytes(chunk_bytes, chunk_rows, self.state.right_keys.len())
                    > part_budget
            {
                break;
            }
            count += 1;
        }
        loop {
            match self.load_grace_table(
                build_reader,
                position.block,
                count,
                Some(part_budget),
                probe,
                ctx,
            ) {
                Ok(loaded) => {
                    position.block += count;
                    return Ok(loaded);
                }
                Err(Error::MemoryLimitExceeded { .. }) if count > 1 => count = count.div_ceil(2),
                Err(Error::MemoryLimitExceeded { .. }) => {
                    return self.load_grace_block_slice(
                        build_reader,
                        position,
                        Some(part_budget),
                        probe,
                        ctx,
                    );
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn step_grace(
        &self,
        grace: &mut GraceProbeState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let HashJoinMode::Spilled { hasher, .. } = self.state.mode()? else {
            return Ok(FlushStatus::Done);
        };

        // 1. One-time finalization of probe partitioner & fallback writer at EOF.
        if let Some(build_readers) = grace.build_readers.take() {
            let mut finish = || -> Result<_> {
                let probe_parts = grace
                    .probe_partitioner
                    .take()
                    .map(|writer| writer.finish(ctx.stats))
                    .transpose()?;
                let probe_reader = grace
                    .fallback_probe_writer
                    .take()
                    .map(|writer| writer.finish(Some(ctx.stats)))
                    .transpose()?;
                Ok((probe_parts, probe_reader))
            };
            let (probe_parts, probe_reader) = match grace.write_workspace.take() {
                Some(workspace) => workspace.drain(finish)?,
                None => finish()?,
            };
            if let Some(probe_reader) = probe_reader
                && probe_reader.row_count() > 0
            {
                let build_reader = build_readers
                    .fallback_all_rows
                    .expect("fallback routes require an ordered build run");
                let template = ctx.reserve_memory("hash_join_fallback_workspace");
                let mut workspace = grace
                    .fallback_workspace
                    .take()
                    .unwrap_or_else(|| SpillWorkspace::new(&template, template.label()));
                let required = build_reader
                    .max_retained_block_read_bytes()
                    .saturating_add(probe_reader.max_retained_block_read_bytes())
                    .saturating_add(4096);
                if workspace.required_bytes() < required && !workspace.ensure(required)? {
                    return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
                }
                grace.fallback_task = Some(ActiveGraceTask::CrossFamilyFallback(GraceFallback {
                    workspace: Some(workspace),
                    build_reader,
                    probe_reader,
                    input: GraceProbeInput::default(),
                    tile: None,
                }));
            }
            if let Some(probe_parts) = probe_parts {
                for (b_opt, p_opt) in build_readers.partitions.into_iter().zip(probe_parts).rev() {
                    if let (Some(build_reader), Some(probe_reader)) = (b_opt, p_opt) {
                        grace.pending_tasks.push(GracePartitionTask {
                            depth: 0,
                            hasher: *hasher,
                            build_reader,
                            probe_reader,
                        });
                    }
                }
            }
        }

        let repart_budget = ctx.memory_manager().spill_trigger_bytes();
        let part_budget = (ctx.memory_manager().available_bytes() / 3).min(repart_budget / 2);

        // 2. If no active task, pop the next partition task or cross-family fallback.
        if grace.active_task.is_none() {
            if let Some(task) = grace.pending_tasks.pop() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let b_rows = task.build_reader.row_count() as usize;
                let est_mem = estimate_hash_table_bytes(
                    task.build_reader.file_bytes() as usize,
                    b_rows,
                    self.state.right_keys.len(),
                );

                // Case A: partition build table fits comfortably in RAM.
                let mut loaded_in_mem = false;
                if est_mem <= part_budget && b_rows < EMPTY_SLOT as usize {
                    match self.load_grace_table(
                        &task.build_reader,
                        0,
                        task.build_reader.block_count(),
                        Some(part_budget),
                        Some(&task.probe_reader),
                        ctx,
                    ) {
                        Ok((table, table_res)) => {
                            grace.active_task = Some(ActiveGraceTask::InMemoryBuild {
                                table,
                                _table_res: table_res,
                                probe_reader: Arc::clone(&task.probe_reader),
                                probe: GraceTableProbe::default(),
                            });
                            loaded_in_mem = true;
                        }
                        Err(Error::MemoryLimitExceeded { .. }) => {}
                        Err(error) => return Err(error),
                    }
                }

                if !loaded_in_mem {
                    grace.active_task = Some(
                        if task.depth < MAX_GRACE_DEPTH
                            && let Some(repartition) =
                                self.start_grace_repartition(&task, repart_budget, ctx)?
                        {
                            ActiveGraceTask::Repartition(repartition)
                        } else if self.kind == JoinKind::Single {
                            // Validate one probe tile across all build chunks before exposing
                            // its rows to a downstream early stop.
                            ActiveGraceTask::SkewSingle(GraceSkewSingle {
                                build_reader: task.build_reader,
                                probe_reader: task.probe_reader,
                                input: GraceProbeInput::default(),
                                tile: None,
                            })
                        } else {
                            // Pure key skew: retain compact per-probe-row state across build chunks.
                            let probe_rows = task.probe_reader.row_count() as usize;
                            let needs_bits =
                                !matches!(self.kind, JoinKind::Inner | JoinKind::Cross);
                            let bit_len = if needs_bits {
                                probe_rows.div_ceil(8)
                            } else {
                                0
                            };
                            let saw_null_len =
                                if matches!(self.kind, JoinKind::Mark { is_in: true }) {
                                    bit_len
                                } else {
                                    0
                                };
                            let mut bits_res = ctx.reserve_memory("grace_skew_bits");
                            bits_res.try_grow(bit_len.saturating_add(saw_null_len))?;
                            ActiveGraceTask::ChunkedSkew {
                                build_reader: task.build_reader,
                                probe_reader: task.probe_reader,
                                next_build: GraceBuildPosition::default(),
                                matched_bits: vec![0u8; bit_len],
                                saw_null_bits: vec![0u8; saw_null_len],
                                _bits_res: bits_res,
                                phase: SkewPhase::LoadNextBuildChunk,
                            }
                        },
                    );
                }
            }

            if grace.active_task.is_none() {
                grace.active_task = grace.fallback_task.take();
            }
        }

        // Each task advances one output quantum. More also covers steps that do
        // work without emitting a batch, such as loading a build chunk.
        let chunk_size = ctx.target_batch_size().max(1);
        let Some(active) = grace.active_task.as_mut() else {
            return Ok(FlushStatus::Done);
        };

        match active {
            ActiveGraceTask::InMemoryBuild {
                table,
                probe_reader,
                probe,
                ..
            } => {
                if probe.tile.is_none() {
                    let Some((batch, offset)) = probe.input.next(probe_reader, chunk_size, ctx)?
                    else {
                        grace.active_task = None;
                        return Ok(FlushStatus::More);
                    };
                    probe.tile = Some(self.new_grace_tile(batch, offset, self.kind, ctx)?);
                }
                let tile = probe.tile.as_mut().expect("probe tile loaded");
                match self.step_grace_tile(
                    tile,
                    table,
                    GraceLookup::DetectFamily,
                    self.kind,
                    ctx,
                    emit,
                )? {
                    FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                    FlushStatus::Done => probe.tile = None,
                    FlushStatus::More => {}
                }
                Ok(FlushStatus::More)
            }
            ActiveGraceTask::ChunkedSkew {
                build_reader,
                probe_reader,
                next_build,
                matched_bits,
                saw_null_bits,
                phase,
                ..
            } => match phase {
                SkewPhase::LoadNextBuildChunk => {
                    if next_build.block == build_reader.block_count() {
                        if matches!(self.kind, JoinKind::Inner | JoinKind::Cross) {
                            grace.active_task = None;
                        } else {
                            *phase = SkewPhase::EmitFinal(GraceProbeInput::default());
                        }
                        return Ok(FlushStatus::More);
                    }
                    let (table, table_res) = self.load_skew_chunk(
                        build_reader,
                        next_build,
                        part_budget,
                        Some(probe_reader),
                        ctx,
                    )?;
                    *phase = SkewPhase::ProbingChunk(Box::new(GraceSkewChunk {
                        table,
                        _table_res: table_res,
                        probe: GraceTableProbe::default(),
                    }));
                    Ok(FlushStatus::More)
                }
                SkewPhase::ProbingChunk(chunk) => {
                    let GraceSkewChunk { table, probe, .. } = chunk.as_mut();
                    let emits_only_matches = matches!(self.kind, JoinKind::Inner | JoinKind::Cross);
                    if probe.tile.is_none() {
                        let max_rows = if emits_only_matches {
                            chunk_size
                        } else {
                            usize::MAX
                        };
                        let Some((batch, offset)) =
                            probe.input.next(probe_reader, max_rows, ctx)?
                        else {
                            *phase = SkewPhase::LoadNextBuildChunk;
                            return Ok(FlushStatus::More);
                        };
                        probe.tile =
                            Some(self.new_grace_tile(batch, offset, JoinKind::Inner, ctx)?);
                    }
                    let tile = probe.tile.as_mut().expect("skew probe tile loaded");
                    let status = if emits_only_matches {
                        self.step_grace_tile(
                            tile,
                            table,
                            GraceLookup::DetectFamily,
                            self.kind,
                            ctx,
                            emit,
                        )?
                    } else {
                        self.step_skew_tile(tile, table, matched_bits, saw_null_bits, ctx, emit)?
                    };
                    match status {
                        FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                        FlushStatus::Done => probe.tile = None,
                        FlushStatus::More => {}
                    }
                    Ok(FlushStatus::More)
                }
                SkewPhase::EmitFinal(input) => {
                    let Some((batch, offset)) = input.next(probe_reader, chunk_size, ctx)? else {
                        grace.active_task = None;
                        return Ok(FlushStatus::More);
                    };
                    if !self.emit_skew_final_block(
                        &batch,
                        offset,
                        matched_bits,
                        saw_null_bits,
                        ctx,
                        emit,
                    )? {
                        return Ok(FlushStatus::Stopped);
                    }
                    Ok(FlushStatus::More)
                }
            },
            ActiveGraceTask::SkewSingle(task) => {
                match self.step_skew_single(task, part_budget, ctx, emit)? {
                    FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                    FlushStatus::Done => grace.active_task = None,
                    FlushStatus::More => {}
                }
                Ok(FlushStatus::More)
            }
            ActiveGraceTask::Repartition(task) => {
                match self.step_grace_repartition(task, ctx, emit)? {
                    FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                    FlushStatus::More => return Ok(FlushStatus::More),
                    FlushStatus::Done => {}
                }
                let Some(ActiveGraceTask::Repartition(task)) = grace.active_task.take() else {
                    unreachable!("active repartition task");
                };
                let child_probes = task.probe_writer.finish(ctx.stats)?;
                for (build, probe) in task.child_builds.into_iter().zip(child_probes).rev() {
                    if let (Some(build_reader), Some(probe_reader)) = (build, probe) {
                        grace.pending_tasks.push(GracePartitionTask {
                            depth: task.depth,
                            hasher: task.hasher,
                            build_reader,
                            probe_reader,
                        });
                    }
                }
                Ok(FlushStatus::More)
            }
            ActiveGraceTask::CrossFamilyFallback(task) => {
                match self.step_grace_fallback(task, ctx, emit)? {
                    FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                    FlushStatus::Done => grace.active_task = None,
                    FlushStatus::More => {}
                }
                Ok(FlushStatus::More)
            }
        }
    }
}

// =========================================================================
// NestedLoopJoin (Non-Equi & Cross Joins with Spill-to-Disk Support)
// =========================================================================

enum NestedLoopJoinMode {
    /// Materialized build side carrying its own reservation, so escaping probe outputs that
    /// alias its buffers keep the charge alive (`F-003`).
    InMemory {
        batch: ExecBatch,
    },
    Spilled(Arc<RunFileReader>),
}

/// Shared materialized right-side batch (or spilled `.run` file) for `NestedLoopJoin`.
pub struct NestedLoopJoinState {
    right_schema: SchemaRef,
    /// Batches combined from workers, each holding its exact admitted reservation.
    staged: Mutex<Vec<StagedBatch>>,
    spilled_flag: AtomicBool,
    spill_runs: Mutex<SequentialSpillRuns>,
    mode: OnceLock<NestedLoopJoinMode>,
}

impl NestedLoopJoinState {
    pub fn new(right_schema: SchemaRef) -> Self {
        Self {
            right_schema,
            staged: Mutex::new(Vec::new()),
            spilled_flag: AtomicBool::new(false),
            spill_runs: Mutex::new(SequentialSpillRuns::default()),
            mode: OnceLock::new(),
        }
    }

    #[inline]
    fn mode(&self) -> Result<&NestedLoopJoinMode> {
        self.mode.get().ok_or_else(|| {
            Error::SqlExec(
                "NestedLoopJoinBuildSink::finalize must run before NestedLoopJoinProbeOp".into(),
            )
        })
    }

    fn spill_batches(&self, batches: &[RecordBatch], ctx: &ExecContext<'_>) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let mut runs = lock_staged(&self.spill_runs, "NestedLoopJoinState::spill_runs")?;
        for rb in batches {
            if rb.num_rows() > 0 {
                runs.append(&ExecBatch::new(rb.clone()), "nlj_build_index", ctx)?;
            }
        }
        self.spilled_flag.store(true, AtomicOrdering::Release);
        Ok(())
    }

    /// Spill staged batches one at a time, dropping each with its reservation after writing.
    fn spill_staged(&self, staged: Vec<StagedBatch>, ctx: &ExecContext<'_>) -> Result<()> {
        for existing in staged {
            self.spill_batches(std::slice::from_ref(&existing.batch().batch), ctx)?;
            drop(existing);
        }
        Ok(())
    }

    fn finish_spilled(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let runs = std::mem::take(&mut *lock_staged(
            &self.spill_runs,
            "NestedLoopJoinState::spill_runs",
        )?);
        let mut readers = runs.finish(ctx)?;
        debug_assert_eq!(readers.len(), 1);
        let reader = readers
            .pop()
            .ok_or_else(|| Error::SqlExec("nested loop join spill run missing".into()))?;
        self.mode
            .set(NestedLoopJoinMode::Spilled(reader))
            .map_err(|_| Error::SqlExec("NestedLoopJoinState already finalized".into()))
    }
}

pub struct NestedLoopJoinBuildLocal {
    /// Retained build batches, each with its exact admitted reservation (`F-005`).
    staged: Vec<StagedBatch>,
    staged_bytes: usize,
    template: MemoryReservation,
}

pub struct NestedLoopJoinBuildSink {
    state: Arc<NestedLoopJoinState>,
}

impl NestedLoopJoinBuildSink {
    pub fn new(state: Arc<NestedLoopJoinState>) -> Self {
        Self { state }
    }
}

impl PipelineSink for NestedLoopJoinBuildSink {
    type LocalState = NestedLoopJoinBuildLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(NestedLoopJoinBuildLocal {
            staged: Vec::new(),
            staged_bytes: 0,
            template: ctx.reserve_memory("nlj_build_local"),
        })
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "NestedLoopJoinBuildSink does not support weighted Z-set batches".into(),
            ));
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let _scope = admission_scope("nested_loop_join", "build");
        let fund = || -> Result<bool> {
            lock_staged(&self.state.spill_runs, "NestedLoopJoinState::spill_runs")?
                .ensure_for(&batch, ctx)
        };
        if !fund()? {
            self.relieve_pressure(local, ctx)?;
            if !fund()? {
                return Err(lock_staged(
                    &self.state.spill_runs,
                    "NestedLoopJoinState::spill_runs",
                )?
                .refusal(&batch, ctx));
            }
        }
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.state
                .spill_staged(std::mem::take(&mut local.staged), ctx)?;
            local.staged_bytes = 0;
            self.state
                .spill_batches(std::slice::from_ref(&batch.batch), ctx)?;
            return Ok(true);
        }
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        let incoming = record_batch_memory_bytes(&batch.batch);
        if ctx.memory_manager().used_bytes().saturating_add(incoming) > trigger {
            // Release the staged batches before this one is admitted: it stays with its
            // upstream owner meanwhile, so the spill never starts above the trigger.
            self.state
                .spill_staged(std::mem::take(&mut local.staged), ctx)?;
            local.staged_bytes = 0;
            self.state
                .spill_batches(std::slice::from_ref(&batch.batch), ctx)?;
            return Ok(true);
        }
        let half_trigger = trigger / 2;
        let pending_batch = match StagedBatch::prepare(
            batch,
            &local.template,
            local.staged_bytes,
            Some(half_trigger.saturating_sub(1)),
        )? {
            PrepareStage::Ready { staged, pressure } => {
                let next_bytes = local.staged_bytes.saturating_add(staged.reserved_bytes());
                if pressure == MemoryPressure::Ok && next_bytes < half_trigger {
                    local.staged_bytes = next_bytes;
                    local.staged.push(staged);
                    return Ok(true);
                }
                // Keep the admitted charge on the pending batch while earlier batches spill.
                staged.into_charged_batch()
            }
            PrepareStage::NeedCapacity {
                batch: returned, ..
            } => returned,
        };
        self.state
            .spill_staged(std::mem::take(&mut local.staged), ctx)?;
        local.staged_bytes = 0;
        self.state
            .spill_batches(std::slice::from_ref(&pending_batch.batch), ctx)?;
        drop(pending_batch);
        Ok(true)
    }

    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        local.staged_bytes
    }

    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        let released = std::mem::take(&mut local.staged_bytes);
        self.state
            .spill_staged(std::mem::take(&mut local.staged), ctx)?;
        Ok(released)
    }

    fn combine(&self, local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        if local.staged.is_empty() {
            return Ok(());
        }
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            return self.state.spill_staged(local.staged, ctx);
        }
        let mut staged = lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?;
        staged.extend(local.staged);
        let total_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
        if total_bytes >= ctx.memory_manager().spill_trigger_bytes() / 2
            || ctx.memory_manager().should_spill()
        {
            let to_spill = std::mem::take(&mut *staged);
            drop(staged);
            self.state.spill_staged(to_spill, ctx)?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "NestedLoopJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        if self.state.mode.get().is_some() {
            return Err(Error::SqlExec(
                "NestedLoopJoinState already finalized".into(),
            ));
        }
        let mut staged = std::mem::take(&mut *lock_staged(
            &self.state.staged,
            "NestedLoopJoinState::staged",
        )?);

        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.state.spill_staged(staged, ctx)?;
            return self.state.finish_spilled(ctx);
        }

        let mut res = ctx.reserve_memory("nlj_build_final");
        let batch = if staged.len() <= 1 {
            match staged.pop() {
                Some(single) => {
                    let (eb, _) = single.absorb_into(&mut res);
                    eb
                }
                None => ExecBatch::empty(Arc::clone(&self.state.right_schema)),
            }
        } else {
            // Pre-admit the concatenation copy so it never spikes uncharged above the cap.
            let raw_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
            if res.try_admit(raw_bytes).is_none() {
                drop(res);
                self.state.spill_staged(staged, ctx)?;
                return self.state.finish_spilled(ctx);
            }
            let batches: Vec<RecordBatch> =
                staged.iter().map(|s| s.batch().batch.clone()).collect();
            let rb = concat_record_batches(&self.state.right_schema, &batches)?;
            drop(batches);
            // The originals (and their reservations) retire; `res` keeps the concatenation.
            drop(staged);
            res.resize(record_batch_memory_bytes(&rb))?;
            ExecBatch::new(rb)
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        *lock_staged(&self.state.spill_runs, "NestedLoopJoinState::spill_runs")? =
            SequentialSpillRuns::default();
        checked_row_count_u32(batch.num_rows(), "nested loop join build")?;
        self.state
            .mode
            .set(NestedLoopJoinMode::InMemory {
                batch: batch.attach_reservation(res),
            })
            .map_err(|_| Error::SqlExec("NestedLoopJoinState already finalized".into()))?;
        Ok(())
    }
}

/// Tiled vectorized probe operator for `NestedLoopJoin` (all 7 `JoinKind`s, in-memory & spilled).
pub struct NestedLoopJoinProbeOp {
    state: Arc<NestedLoopJoinState>,
    kind: JoinKind,
    on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
}

impl NestedLoopJoinProbeOp {
    pub fn new(
        state: Arc<NestedLoopJoinState>,
        kind: JoinKind,
        on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            state,
            kind,
            on,
            combined_schema,
            output_schema,
        }
    }

    fn probe_spilled_single(
        &self,
        left: &ExecBatch,
        reader: &RunFileReader,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let chunk_size = ctx.target_batch_size().max(1);
        for offset in (0..left.num_rows()).step_by(chunk_size) {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let n_left = (left.num_rows() - offset).min(chunk_size);
            let n_left_u32 = checked_row_count_u32(n_left, "spilled nlj probe tile")?;
            let sub_left = left.slice(offset, n_left);
            let mut matches = SpilledSingleMatches::new(n_left, ctx)?;
            for block in 0..reader.block_count() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let right = read_spilled_single_build(reader, block, ctx)?;
                let n_right = checked_row_count_u32(right.num_rows(), "spilled nlj right block")?;
                let flush = |matches: &mut SpilledSingleMatches| {
                    matches.flush(
                        &sub_left.batch,
                        &right.batch,
                        self.on.as_ref(),
                        &self.combined_schema,
                        ctx,
                        |row| Ok(SpilledSingleMatch { block, row }),
                    )
                };
                for l in 0..n_left_u32 {
                    for r in 0..n_right {
                        matches.push(l, r, chunk_size, flush)?;
                    }
                }
                flush(&mut matches)?;
            }
            while !matches.done() {
                if !matches.emit_next(&sub_left, reader, &self.output_schema, ctx, emit)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }
}

impl VectorizedOp for NestedLoopJoinProbeOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "NestedLoopJoinProbeOp does not support weighted Z-set batches".into(),
            ));
        }
        let mode = self.state.mode()?;
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "nested loop join probe left")?;
        let chunk_size = ctx.target_batch_size().max(1);

        match mode {
            NestedLoopJoinMode::InMemory {
                batch: right_batch, ..
            } => {
                let n_right = right_batch.num_rows();
                let n_right_u32 = checked_row_count_u32(n_right, "nested loop join probe right")?;
                let mut offset = 0usize;
                while offset < n_left {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let take_l = (n_left - offset).min(chunk_size);
                    let take_l_u32 = checked_row_count_u32(take_l, "nested loop join tile")?;
                    let sub_left = batch.slice(offset, take_l);
                    offset += take_l;

                    let mut eval = JoinStreamEvaluator::new(
                        &sub_left,
                        right_batch,
                        self.kind,
                        self.on.as_ref(),
                        &self.combined_schema,
                        &self.output_schema,
                        ctx,
                    )?;
                    if n_right > 0 {
                        for l_idx_u32 in 0..take_l_u32 {
                            for r_idx_u32 in 0..n_right_u32 {
                                match eval.push_candidate(l_idx_u32, r_idx_u32, emit)? {
                                    ProbeAction::Continue => {}
                                    ProbeAction::SkipLeftRow => break,
                                    ProbeAction::StopPipeline => return Ok(false),
                                }
                            }
                        }
                    }
                    if !eval.finish(emit)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            NestedLoopJoinMode::Spilled(right_reader) if self.kind == JoinKind::Single => {
                self.probe_spilled_single(&batch, right_reader, ctx, emit)
            }
            NestedLoopJoinMode::Spilled(right_reader) => {
                let mut offset = 0usize;
                while offset < n_left {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let take_l = (n_left - offset).min(chunk_size);
                    let take_l_u32 = checked_row_count_u32(take_l, "nested loop join tile")?;
                    let sub_left = batch.slice(offset, take_l);
                    offset += take_l;

                    let mut matched = vec![false; take_l];
                    let mut saw_null = vec![false; take_l];

                    for b_idx in 0..right_reader.block_count() {
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        let r_eb =
                            read_block_with_relief(right_reader, b_idx, "nlj_build_block", ctx)?;
                        let right_batch = &r_eb.batch;
                        let left_sizer = BatchRowSizer::from_exec_batch(&sub_left);
                        let right_sizer = BatchRowSizer::from_exec_batch(&r_eb);
                        let byte_budget = join_byte_budget(ctx);
                        let mut cand_bytes = 0usize;
                        let n_right_u32 = checked_row_count_u32(
                            right_batch.num_rows(),
                            "spilled nlj right block",
                        )?;
                        if n_right_u32 == 0 {
                            continue;
                        }
                        let mut cand_l = Vec::new();
                        let mut cand_r = Vec::new();
                        let flush_nlj = |cand_l: &mut Vec<u32>,
                                         cand_r: &mut Vec<u32>,
                                         matched: &mut [bool],
                                         saw_null: &mut [bool],
                                         emit: &mut dyn FnMut(ExecBatch) -> Result<bool>|
                         -> Result<bool> {
                            if cand_l.is_empty() {
                                return Ok(true);
                            }
                            let res = match self.kind {
                                JoinKind::Inner | JoinKind::Cross => {
                                    let combined = build_combined_batch(
                                        &sub_left,
                                        &r_eb,
                                        cand_l,
                                        cand_r,
                                        &self.output_schema,
                                        ctx,
                                    )?;
                                    let out = match self.on.as_ref() {
                                        Some(pred) => {
                                            let mask =
                                                pred.eval_bool_mask(&combined.batch, ctx.params)?;
                                            combined.into_filtered(&mask)?
                                        }
                                        None => combined,
                                    };
                                    if !out.is_empty() { emit(out) } else { Ok(true) }
                                }
                                JoinKind::Left => {
                                    let combined = build_combined_batch(
                                        &sub_left,
                                        &r_eb,
                                        cand_l,
                                        cand_r,
                                        &self.output_schema,
                                        ctx,
                                    )?;
                                    let out = match self.on.as_ref() {
                                        Some(pred) => {
                                            let mask =
                                                pred.eval_bool_mask(&combined.batch, ctx.params)?;
                                            for (pos, &l) in cand_l.iter().enumerate() {
                                                if mask.value(pos) {
                                                    matched[l as usize] = true;
                                                }
                                            }
                                            combined.into_filtered(&mask)?
                                        }
                                        None => {
                                            for &l in cand_l.iter() {
                                                matched[l as usize] = true;
                                            }
                                            combined
                                        }
                                    };
                                    if !out.is_empty() { emit(out) } else { Ok(true) }
                                }
                                JoinKind::Semi
                                | JoinKind::Anti
                                | JoinKind::Mark { is_in: false } => {
                                    match self.on.as_ref() {
                                        Some(pred) => {
                                            let combined = build_combined_batch_raw(
                                                &sub_left.batch,
                                                right_batch,
                                                cand_l,
                                                cand_r,
                                                &self.combined_schema,
                                            )?;
                                            let mask =
                                                pred.eval_bool_mask(&combined, ctx.params)?;
                                            for (pos, &l) in cand_l.iter().enumerate() {
                                                if mask.value(pos) {
                                                    matched[l as usize] = true;
                                                }
                                            }
                                        }
                                        None => {
                                            for &l in cand_l.iter() {
                                                matched[l as usize] = true;
                                            }
                                        }
                                    }
                                    Ok(true)
                                }
                                JoinKind::Mark { is_in: true } => {
                                    match self.on.as_ref() {
                                        Some(pred) => {
                                            let combined = build_combined_batch_raw(
                                                &sub_left.batch,
                                                right_batch,
                                                cand_l,
                                                cand_r,
                                                &self.combined_schema,
                                            )?;
                                            let b3 = pred.eval_bool_3vl(&combined, ctx.params)?;
                                            for (pos, &l) in cand_l.iter().enumerate() {
                                                if b3.is_null(pos) {
                                                    saw_null[l as usize] = true;
                                                } else if b3.value(pos) {
                                                    matched[l as usize] = true;
                                                }
                                            }
                                        }
                                        None => {
                                            for &l in cand_l.iter() {
                                                matched[l as usize] = true;
                                            }
                                        }
                                    }
                                    Ok(true)
                                }
                                JoinKind::Single => unreachable!(),
                            };
                            cand_l.clear();
                            cand_r.clear();
                            res
                        };

                        for l_idx_u32 in 0..take_l_u32 {
                            if matches!(
                                self.kind,
                                JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                            ) && matched[l_idx_u32 as usize]
                            {
                                continue;
                            }
                            for r_idx_u32 in 0..n_right_u32 {
                                cand_l.push(l_idx_u32);
                                cand_r.push(r_idx_u32);
                                cand_bytes = cand_bytes
                                    .saturating_add(left_sizer.row_bytes(l_idx_u32 as usize))
                                    .saturating_add(right_sizer.row_bytes(r_idx_u32 as usize));
                                if cand_l.len() >= chunk_size || cand_bytes >= byte_budget {
                                    cand_bytes = 0;
                                    if !flush_nlj(
                                        &mut cand_l,
                                        &mut cand_r,
                                        &mut matched,
                                        &mut saw_null,
                                        emit,
                                    )? {
                                        return Ok(false);
                                    }
                                    if matches!(
                                        self.kind,
                                        JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { .. }
                                    ) && matched[l_idx_u32 as usize]
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                        if !flush_nlj(&mut cand_l, &mut cand_r, &mut matched, &mut saw_null, emit)?
                        {
                            return Ok(false);
                        }
                    }

                    // Finalize unmatched/mark rows for this left tile.
                    match self.kind {
                        JoinKind::Inner | JoinKind::Cross => {}
                        JoinKind::Single => unreachable!(),
                        JoinKind::Left => {
                            if !emit_left_unmatched_chunks(
                                &sub_left,
                                take_l_u32,
                                &matched,
                                self.state.right_schema.fields().len(),
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Semi | JoinKind::Anti => {
                            if !emit_semi_anti_chunks(
                                &sub_left,
                                take_l_u32,
                                &matched,
                                self.kind == JoinKind::Semi,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Mark { is_in: false } => {
                            if !emit_mark_exists_chunks(
                                &sub_left,
                                &matched,
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                        JoinKind::Mark { is_in: true } => {
                            if !emit_mark_in_chunks(
                                &sub_left,
                                &matched,
                                &saw_null,
                                &self.output_schema,
                                chunk_size,
                                ctx,
                                emit,
                            )? {
                                return Ok(false);
                            }
                        }
                    }
                }
                Ok(true)
            }
        }
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

// =========================================================================
// Shared Streaming Vectorized Join Candidate Evaluator (All 7 JoinKinds)
// =========================================================================

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeAction {
    /// Keep probing additional right rows for the current left row.
    Continue,
    /// Current left row is already decided (`Semi`/`Anti`/`Mark` matched); advance to next left row.
    SkipLeftRow,
    /// Downstream `emit` returned `Ok(false)`; stop the probe pipeline immediately.
    StopPipeline,
}

#[derive(Clone, Copy)]
struct SpilledSingleMatch {
    block: usize,
    row: u32,
}

/// Candidate indices and first qualifying matches for one bounded probe tile.
/// Only run coordinates survive a build chunk, so output cannot retain earlier chunks.
struct SpilledSingleMatches {
    cand_l: Vec<u32>,
    cand_r: Vec<u32>,
    matches: Vec<Option<SpilledSingleMatch>>,
    next_output: usize,
    reservation: MemoryReservation,
}

impl SpilledSingleMatches {
    const CANDIDATE_BYTES: usize = 2 * size_of::<u32>();

    fn new(rows: usize, ctx: &ExecContext<'_>) -> Result<Self> {
        let mut reservation = ctx.reserve_memory("spilled_single_matches");
        // Keep room for at least one pair before a build block or table reserves memory.
        reservation.try_grow(Self::match_bytes(rows).saturating_add(Self::CANDIDATE_BYTES))?;
        Ok(Self {
            cand_l: Vec::with_capacity(1),
            cand_r: Vec::with_capacity(1),
            matches: vec![None; rows],
            next_output: 0,
            reservation,
        })
    }

    fn match_bytes(rows: usize) -> usize {
        rows.saturating_mul(size_of::<Option<SpilledSingleMatch>>())
    }

    fn push(
        &mut self,
        l: u32,
        r: u32,
        chunk_size: usize,
        flush: impl Fn(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let len = self.cand_l.len();
        if len == self.cand_l.capacity() {
            let available = self.reservation.available_bytes() / Self::CANDIDATE_BYTES;
            let extra = len.min(chunk_size - len).min(available);
            let growth =
                (extra != 0).then(|| self.reservation.try_grow(extra * Self::CANDIDATE_BYTES));
            match growth {
                Some(Ok(_)) => {
                    self.cand_l.reserve_exact(extra);
                    self.cand_r.reserve_exact(extra);
                }
                // Another worker can claim the headroom before try_grow. The existing
                // reservation can still process a smaller residual batch.
                None | Some(Err(Error::MemoryLimitExceeded { .. })) => flush(self)?,
                Some(Err(error)) => return Err(error),
            }
        }
        self.cand_l.push(l);
        self.cand_r.push(r);
        if self.cand_l.len() == chunk_size {
            flush(self)?;
        }
        Ok(())
    }

    fn flush(
        &mut self,
        left: &RecordBatch,
        right: &RecordBatch,
        on: Option<&VecExpr>,
        combined_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
        locate: impl Fn(u32) -> Result<SpilledSingleMatch>,
    ) -> Result<()> {
        if self.cand_l.is_empty() {
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mask = if let Some(pred) = on {
            let combined =
                build_combined_batch_raw(left, right, &self.cand_l, &self.cand_r, combined_schema)?;
            Some(pred.eval_bool_mask(&combined, ctx.params)?)
        } else {
            None
        };
        for (i, (&l, &r)) in self.cand_l.iter().zip(&self.cand_r).enumerate() {
            if mask.as_ref().is_none_or(|mask| mask.value(i)) {
                let slot = &mut self.matches[l as usize];
                if slot.is_some() {
                    return Err(Error::SqlExec(
                        "scalar subquery produced more than one row".into(),
                    ));
                }
                *slot = Some(locate(r)?);
            }
        }
        self.cand_l.clear();
        self.cand_r.clear();
        Ok(())
    }

    fn done(&self) -> bool {
        self.next_output == self.matches.len()
    }

    fn emit_next(
        &mut self,
        left: &ExecBatch,
        reader: &RunFileReader,
        output_schema: &SchemaRef,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.next_output == 0 {
            self.cand_l = Vec::new();
            self.cand_r = Vec::new();
            self.reservation
                .resize(Self::match_bytes(self.matches.len()))?;
        }
        let remaining = &self.matches[self.next_output..];
        let Some(first) = remaining.first() else {
            return Ok(true);
        };
        // Keep probe order, load at most one right block for each output batch, and bound the
        // left slice by actual row widths (`F-014`).
        let (max_rows, _) = BatchRowSizer::from_exec_batch(left).next_chunk(
            self.next_output,
            ctx.target_batch_size().max(1),
            join_byte_budget(ctx),
        );
        let block = first.map(|hit| hit.block);
        let rows: Vec<_> = remaining
            .iter()
            .take(max_rows)
            .take_while(|hit| hit.map(|hit| hit.block) == block)
            .map(|hit| hit.map(|hit| hit.row))
            .collect();
        let right = match block {
            Some(block) => read_spilled_single_build(reader, block, ctx)?,
            None => ExecBatch::empty(Arc::clone(reader.schema())),
        };
        // The output keeps the right block's owner while it aliases its buffers (`F-003`).
        let out = build_single_join_batch(
            &left.slice(self.next_output, rows.len()),
            &right,
            &rows,
            output_schema,
            ctx,
        )?;
        drop(right);
        self.next_output += rows.len();
        emit(out)
    }
}

fn read_spilled_single_build(
    reader: &RunFileReader,
    block: usize,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    read_block_with_relief(reader, block, "spilled_single_build_block", ctx)
}

enum JoinAccState {
    InnerOrCross,
    Left {
        matched: Vec<bool>,
    },
    SemiOrAnti {
        matched: Vec<bool>,
    },
    Single {
        first_match: Vec<Option<u32>>,
    },
    MarkExists {
        matched: Vec<bool>,
    },
    MarkIn {
        saw_true: Vec<bool>,
        saw_null: Vec<bool>,
    },
}

struct JoinAccumulator {
    cand_l: Vec<u32>,
    cand_r: Vec<u32>,
    state: JoinAccState,
}

impl Default for JoinAccumulator {
    fn default() -> Self {
        Self::new(JoinKind::Inner, 0)
    }
}

impl JoinAccumulator {
    fn new(kind: JoinKind, n_left: usize) -> Self {
        let state = match kind {
            JoinKind::Inner | JoinKind::Cross => JoinAccState::InnerOrCross,
            JoinKind::Left => JoinAccState::Left {
                matched: vec![false; n_left],
            },
            JoinKind::Semi | JoinKind::Anti => JoinAccState::SemiOrAnti {
                matched: vec![false; n_left],
            },
            JoinKind::Single => JoinAccState::Single {
                first_match: vec![None; n_left],
            },
            JoinKind::Mark { is_in: false } => JoinAccState::MarkExists {
                matched: vec![false; n_left],
            },
            JoinKind::Mark { is_in: true } => JoinAccState::MarkIn {
                saw_true: vec![false; n_left],
                saw_null: vec![false; n_left],
            },
        };

        Self {
            cand_l: Vec::new(),
            cand_r: Vec::new(),
            state,
        }
    }

    fn is_left_row_decided(&self, l_idx: usize) -> bool {
        match &self.state {
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                matched[l_idx]
            }
            JoinAccState::MarkIn { saw_true, .. } => saw_true[l_idx],
            _ => false,
        }
    }
}

/// Incremental bounded-chunk join evaluator shared by `HashJoinProbeOp` and
/// `NestedLoopJoinProbeOp`. Buffers at most `chunk_size` candidate `(l_idx, r_idx)` pairs before
/// evaluating `residual_on` and emitting, keeping working memory strictly `O(chunk_size + n_left)`
/// and honoring downstream early-stop immediately.
struct JoinStreamEvaluator<'a, 'c> {
    left_batch: &'a ExecBatch,
    right_batch: &'a ExecBatch,
    left_sizer: BatchRowSizer<'a>,
    right_sizer: BatchRowSizer<'a>,
    /// Flush buffered candidates once their output bytes reach this budget (`F-014`).
    byte_budget: usize,
    cand_bytes: usize,
    kind: JoinKind,
    residual_on: Option<&'a VecExpr>,
    combined_schema: &'a SchemaRef,
    output_schema: &'a SchemaRef,
    ctx: &'a ExecContext<'c>,
    chunk_size: usize,
    n_left_u32: u32,
    acc: JoinAccumulator,
}

impl<'a, 'c> JoinStreamEvaluator<'a, 'c> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        left_batch: &'a ExecBatch,
        right_batch: &'a ExecBatch,
        kind: JoinKind,
        residual_on: Option<&'a VecExpr>,
        combined_schema: &'a SchemaRef,
        output_schema: &'a SchemaRef,
        ctx: &'a ExecContext<'c>,
    ) -> Result<Self> {
        let n_left = left_batch.num_rows();
        let n_left_u32 = checked_row_count_u32(n_left, "join output left")?;
        checked_row_count_u32(right_batch.num_rows(), "join output right")?;
        let chunk_size = ctx.target_batch_size().max(1);

        let acc = JoinAccumulator::new(kind, n_left);

        Ok(Self {
            left_sizer: BatchRowSizer::from_exec_batch(left_batch),
            right_sizer: BatchRowSizer::from_exec_batch(right_batch),
            byte_budget: join_byte_budget(ctx),
            cand_bytes: 0,
            left_batch,
            right_batch,
            kind,
            residual_on,
            combined_schema,
            output_schema,
            ctx,
            chunk_size,
            n_left_u32,
            acc,
        })
    }

    /// Continue a tile whose candidate accumulator was parked between pipeline steps,
    /// recomputing the buffered candidates' byte total.
    #[allow(clippy::too_many_arguments)]
    fn resume(
        left_batch: &'a ExecBatch,
        right_batch: &'a ExecBatch,
        kind: JoinKind,
        residual_on: Option<&'a VecExpr>,
        combined_schema: &'a SchemaRef,
        output_schema: &'a SchemaRef,
        ctx: &'a ExecContext<'c>,
        n_left_u32: u32,
        acc: JoinAccumulator,
    ) -> Self {
        let left_sizer = BatchRowSizer::from_exec_batch(left_batch);
        let right_sizer = BatchRowSizer::from_exec_batch(right_batch);
        let cand_bytes = acc
            .cand_l
            .iter()
            .zip(&acc.cand_r)
            .fold(0usize, |total, (&l, &r)| {
                total
                    .saturating_add(left_sizer.row_bytes(l as usize))
                    .saturating_add(right_sizer.row_bytes(r as usize))
            });
        Self {
            left_batch,
            right_batch,
            left_sizer,
            right_sizer,
            byte_budget: join_byte_budget(ctx),
            cand_bytes,
            kind,
            residual_on,
            combined_schema,
            output_schema,
            ctx,
            chunk_size: ctx.target_batch_size().max(1),
            n_left_u32,
            acc,
        }
    }

    /// Buffer one candidate pair; returns `true` once the buffer reaches the row or byte budget.
    #[inline]
    fn push_pair(&mut self, l_idx: u32, r_idx: u32) -> bool {
        self.acc.cand_l.push(l_idx);
        self.acc.cand_r.push(r_idx);
        self.cand_bytes = self
            .cand_bytes
            .saturating_add(self.left_sizer.row_bytes(l_idx as usize))
            .saturating_add(self.right_sizer.row_bytes(r_idx as usize));
        self.acc.cand_l.len() >= self.chunk_size || self.cand_bytes >= self.byte_budget
    }

    fn push_candidate(
        &mut self,
        l_idx: u32,
        r_idx: u32,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<ProbeAction> {
        match &mut self.acc.state {
            JoinAccState::InnerOrCross | JoinAccState::Left { .. } => {
                if self.push_pair(l_idx, r_idx) && !self.flush_candidates(emit)? {
                    return Ok(ProbeAction::StopPipeline);
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                if matched[l_idx as usize] {
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.residual_on.is_none() {
                    matched[l_idx as usize] = true;
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                    if self.acc.is_left_row_decided(l_idx as usize) {
                        return Ok(ProbeAction::SkipLeftRow);
                    }
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::MarkIn { saw_true, .. } => {
                if saw_true[l_idx as usize] {
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.residual_on.is_none() {
                    saw_true[l_idx as usize] = true;
                    return Ok(ProbeAction::SkipLeftRow);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                    if self.acc.is_left_row_decided(l_idx as usize) {
                        return Ok(ProbeAction::SkipLeftRow);
                    }
                }
                Ok(ProbeAction::Continue)
            }
            JoinAccState::Single { first_match } => {
                if self.residual_on.is_none() {
                    let slot = &mut first_match[l_idx as usize];
                    if slot.is_some() {
                        return Err(Error::SqlExec(
                            "scalar subquery produced more than one row".into(),
                        ));
                    }
                    *slot = Some(r_idx);
                    return Ok(ProbeAction::Continue);
                }
                if self.push_pair(l_idx, r_idx) {
                    self.flush_candidates(emit)?;
                }
                Ok(ProbeAction::Continue)
            }
        }
    }

    fn flush_candidates(
        &mut self,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if self.acc.cand_l.is_empty() {
            return Ok(true);
        }
        if self.ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let res = match &mut self.acc.state {
            JoinAccState::InnerOrCross => {
                let combined = build_combined_batch(
                    self.left_batch,
                    self.right_batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.output_schema,
                    self.ctx,
                )?;
                let out = match self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, self.ctx.params)?;
                        combined.into_filtered(&mask)?
                    }
                    None => combined,
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinAccState::Left { matched } => {
                let combined = build_combined_batch(
                    self.left_batch,
                    self.right_batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.output_schema,
                    self.ctx,
                )?;
                let out = match self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, self.ctx.params)?;
                        for (pos, &l_idx) in self.acc.cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for &l_idx in &self.acc.cand_l {
                            matched[l_idx as usize] = true;
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            JoinAccState::SemiOrAnti { matched } | JoinAccState::MarkExists { matched } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, self.ctx.params)?;
                for (pos, &l_idx) in self.acc.cand_l.iter().enumerate() {
                    if mask.value(pos) {
                        matched[l_idx as usize] = true;
                    }
                }
                Ok(true)
            }
            JoinAccState::MarkIn { saw_true, saw_null } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let b3 = pred.eval_bool_3vl(&combined, self.ctx.params)?;
                for (pos, &l_idx) in self.acc.cand_l.iter().enumerate() {
                    if b3.is_null(pos) {
                        saw_null[l_idx as usize] = true;
                    } else if b3.value(pos) {
                        saw_true[l_idx as usize] = true;
                    }
                }
                Ok(true)
            }
            JoinAccState::Single { first_match } => {
                let pred = self
                    .residual_on
                    .expect("candidates are buffered only when residual_on is Some");
                let combined = build_combined_batch_raw(
                    &self.left_batch.batch,
                    &self.right_batch.batch,
                    &self.acc.cand_l,
                    &self.acc.cand_r,
                    self.combined_schema,
                )?;
                let mask = pred.eval_bool_mask(&combined, self.ctx.params)?;
                for (pos, (&l, &r)) in self
                    .acc
                    .cand_l
                    .iter()
                    .zip(self.acc.cand_r.iter())
                    .enumerate()
                {
                    if mask.value(pos) {
                        let slot = &mut first_match[l as usize];
                        if slot.is_some() {
                            self.acc.cand_l.clear();
                            self.acc.cand_r.clear();
                            self.cand_bytes = 0;
                            return Err(Error::SqlExec(
                                "scalar subquery produced more than one row".into(),
                            ));
                        }
                        *slot = Some(r);
                    }
                }
                Ok(true)
            }
        };

        self.acc.cand_l.clear();
        self.acc.cand_r.clear();
        self.cand_bytes = 0;
        res
    }

    fn finish(mut self, emit: &mut dyn FnMut(ExecBatch) -> Result<bool>) -> Result<bool> {
        if !self.flush_candidates(emit)? {
            return Ok(false);
        }
        match self.acc.state {
            JoinAccState::InnerOrCross => Ok(true),
            JoinAccState::Left { matched } => emit_left_unmatched_chunks(
                self.left_batch,
                self.n_left_u32,
                &matched,
                self.right_batch.num_columns(),
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::SemiOrAnti { matched } => emit_semi_anti_chunks(
                self.left_batch,
                self.n_left_u32,
                &matched,
                self.kind == JoinKind::Semi,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::Single { first_match } => emit_single_chunks(
                self.left_batch,
                self.right_batch,
                &first_match,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::MarkExists { matched } => emit_mark_exists_chunks(
                self.left_batch,
                &matched,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
            JoinAccState::MarkIn { saw_true, saw_null } => emit_mark_in_chunks(
                self.left_batch,
                &saw_true,
                &saw_null,
                self.output_schema,
                self.chunk_size,
                self.ctx,
                emit,
            ),
        }
    }
}

/// Per-chunk byte budget for join outputs (`F-014`): bounded by both `target_batch_bytes` and
/// a quarter of the hard memory cap.
#[inline]
fn join_byte_budget(ctx: &ExecContext<'_>) -> usize {
    ctx.op_context().chunk_budget_bytes(4)
}

/// Drive `flush` over `rows` (left row indices) in chunks bounded by `chunk_size` rows and the
/// join byte budget measured from the actual left row widths.
fn for_each_left_index_chunk(
    left_batch: &ExecBatch,
    rows: impl Iterator<Item = u32>,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    mut flush: impl FnMut(&[u32]) -> Result<bool>,
) -> Result<bool> {
    let sizer = BatchRowSizer::from_exec_batch(left_batch);
    let budget = join_byte_budget(ctx);
    let mut chunk = Vec::with_capacity(chunk_size.min(left_batch.num_rows()));
    let mut bytes = 0usize;
    for row in rows {
        chunk.push(row);
        bytes = bytes.saturating_add(sizer.row_bytes(row as usize));
        if chunk.len() >= chunk_size || bytes >= budget {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if !flush(&chunk)? {
                return Ok(false);
            }
            chunk.clear();
            bytes = 0;
        }
    }
    if !chunk.is_empty() {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        return flush(&chunk);
    }
    Ok(true)
}

/// Drive `emit_slice(start, len)` over contiguous left row ranges bounded by `chunk_size` rows
/// and the join byte budget measured from actual left row widths.
fn for_each_left_slice(
    left_batch: &ExecBatch,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    mut emit_slice: impl FnMut(usize, usize) -> Result<bool>,
) -> Result<bool> {
    let sizer = BatchRowSizer::from_exec_batch(left_batch);
    let budget = join_byte_budget(ctx);
    let n_left = left_batch.num_rows();
    let mut start = 0usize;
    while start < n_left {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let (len, _) = sizer.next_chunk(start, chunk_size, budget);
        if !emit_slice(start, len)? {
            return Ok(false);
        }
        start += len;
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn emit_left_unmatched_chunks(
    left_batch: &ExecBatch,
    n_left_u32: u32,
    matched: &[bool],
    right_width: usize,
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    let unmatched = (0..n_left_u32).filter(|&l| !matched[l as usize]);
    for_each_left_index_chunk(left_batch, unmatched, chunk_size, ctx, |chunk| {
        let padded = build_null_padded_left(left_batch, chunk, right_width, output_schema, ctx)?;
        emit(padded)
    })
}

fn emit_semi_anti_chunks(
    left_batch: &ExecBatch,
    n_left_u32: u32,
    matched: &[bool],
    keep_matched: bool,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    let kept = (0..n_left_u32).filter(|&l| matched[l as usize] == keep_matched);
    for_each_left_index_chunk(left_batch, kept, chunk_size, ctx, |chunk| {
        let idx = UInt32Array::from(chunk.to_vec());
        // `ExecBatch::take` keeps only the left owner groups the output still aliases.
        emit(left_batch.take(&idx)?)
    })
}

fn emit_single_chunks(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    first_match: &[Option<u32>],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let out = build_single_join_batch(
            &left_batch.slice(start, len),
            right_batch,
            &first_match[start..start + len],
            output_schema,
            ctx,
        )?;
        emit(out)
    })
}

/// Escaping `left[start..start + len] ++ mark` output keeping the left owner.
fn build_mark_batch(
    left_batch: &ExecBatch,
    start: usize,
    len: usize,
    mark_col: ArrayRef,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let left_slice = left_batch.slice(start, len);
    let mut cols = left_slice.batch.columns().to_vec();
    cols.push(mark_col);
    let out = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
    finalize_derived_join_batch(out, &[&left_slice], ctx, "join_mark_output")
}

fn emit_mark_exists_chunks(
    left_batch: &ExecBatch,
    matched: &[bool],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let mark_col: ArrayRef = Arc::new(BooleanArray::new(
            BooleanBuffer::collect_bool(len, |i| matched[start + i]),
            None,
        ));
        emit(build_mark_batch(
            left_batch,
            start,
            len,
            mark_col,
            output_schema,
            ctx,
        )?)
    })
}

fn emit_mark_in_chunks(
    left_batch: &ExecBatch,
    saw_true: &[bool],
    saw_null: &[bool],
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<bool> {
    for_each_left_slice(left_batch, chunk_size, ctx, |start, len| {
        let marks: Vec<Option<bool>> = (start..start + len)
            .map(|i| {
                if saw_true[i] {
                    Some(true)
                } else if saw_null[i] {
                    None
                } else {
                    Some(false)
                }
            })
            .collect();
        let mark_col: ArrayRef = Arc::new(BooleanArray::from(marks));
        emit(build_mark_batch(
            left_batch,
            start,
            len,
            mark_col,
            output_schema,
            ctx,
        )?)
    })
}

// =========================================================================
// IndexNestedLoopJoinOp (Streaming Secondary-Index Probe Fast Path)
// =========================================================================

/// Streaming vectorized operator probing a right-side secondary B+ tree index per outer row.
pub struct IndexNestedLoopJoinOp {
    kind: JoinKind,
    right_table_id: TableId,
    right_index_id: IndexId,
    key_col_types: Vec<DataType>,
    probe_exprs: Vec<VecExpr>,
    right_projection: Vec<usize>,
    right_include_row_id: bool,
    right_compact_schema: SchemaRef,
    right_widen_exprs: Vec<VecExpr>,
    right_output_types: Vec<DataType>,
    right_schema: SchemaRef,
    right_filters: Vec<VecExpr>,
    residual_on: Option<VecExpr>,
    combined_schema: SchemaRef,
    output_schema: SchemaRef,
}

enum InljTileState {
    InnerOrCross,
    Left {
        matched: Vec<bool>,
    },
    SemiOrAnti {
        matched: Vec<bool>,
    },
    Single {
        first_match: Vec<Option<u32>>,
        retained_batches: Vec<RecordBatch>,
        retained_count: u32,
    },
    MarkExists {
        matched: Vec<bool>,
    },
}

impl InljTileState {
    fn new(kind: JoinKind, n_left: usize) -> Result<Self> {
        Ok(match kind {
            JoinKind::Inner | JoinKind::Cross => Self::InnerOrCross,
            JoinKind::Left => Self::Left {
                matched: vec![false; n_left],
            },
            JoinKind::Semi | JoinKind::Anti => Self::SemiOrAnti {
                matched: vec![false; n_left],
            },
            JoinKind::Single => Self::Single {
                first_match: vec![None; n_left],
                retained_batches: Vec::new(),
                retained_count: 0,
            },
            JoinKind::Mark { is_in: false } => Self::MarkExists {
                matched: vec![false; n_left],
            },
            JoinKind::Mark { is_in: true } => {
                return Err(Error::Unsupported(
                    "IndexNestedLoopJoinOp does not support JoinKind::Mark { is_in: true }".into(),
                ));
            }
        })
    }

    #[inline]
    fn is_left_row_decided(&self, l_idx: usize) -> bool {
        match self {
            Self::SemiOrAnti { matched } | Self::MarkExists { matched } => matched[l_idx],
            _ => false,
        }
    }

    #[inline]
    fn mark_direct_match(&mut self, l_idx: usize) {
        match self {
            Self::SemiOrAnti { matched } | Self::MarkExists { matched } => {
                matched[l_idx] = true;
            }
            _ => {}
        }
    }
}

impl IndexNestedLoopJoinOp {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        kind: JoinKind,
        right_table_id: TableId,
        right_index_id: IndexId,
        key_col_types: Vec<DataType>,
        probe_exprs: Vec<VecExpr>,
        right_projection: Vec<usize>,
        right_include_row_id: bool,
        right_compact_schema: SchemaRef,
        right_widen_exprs: Vec<VecExpr>,
        right_output_types: Vec<DataType>,
        right_schema: SchemaRef,
        right_filters: Vec<VecExpr>,
        residual_on: Option<VecExpr>,
        combined_schema: SchemaRef,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            kind,
            right_table_id,
            right_index_id,
            key_col_types,
            probe_exprs,
            right_projection,
            right_include_row_id,
            right_compact_schema,
            right_widen_exprs,
            right_output_types,
            right_schema,
            right_filters,
            residual_on,
            combined_schema,
            output_schema,
        }
    }

    fn validate(&self) -> Result<()> {
        if matches!(self.kind, JoinKind::Mark { is_in: true }) {
            return Err(Error::Unsupported(
                "IndexNestedLoopJoinOp does not support JoinKind::Mark { is_in: true }".into(),
            ));
        }
        if self.key_col_types.is_empty() {
            return Err(Error::InvalidSchema(
                "IndexNestedLoopJoinOp requires at least one index probe key".into(),
            ));
        }
        if self.key_col_types.len() != self.probe_exprs.len() {
            return Err(Error::InvalidSchema(format!(
                "IndexNestedLoopJoinOp key_col_types length ({}) does not match probe_exprs length ({})",
                self.key_col_types.len(),
                self.probe_exprs.len()
            )));
        }
        if self.right_widen_exprs.len() != self.right_output_types.len() {
            return Err(Error::InvalidSchema(format!(
                "IndexNestedLoopJoinOp right_widen_exprs length ({}) does not match right_output_types length ({})",
                self.right_widen_exprs.len(),
                self.right_output_types.len()
            )));
        }
        Ok(())
    }

    #[inline]
    fn can_short_circuit_first_live_row(&self) -> bool {
        matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::Mark { is_in: false }
        ) && self.right_filters.is_empty()
            && self.residual_on.is_none()
    }

    fn materialize_right_chunk(
        &self,
        cand_l: Vec<u32>,
        compact_rows: Vec<Vec<Value>>,
        ctx: &ExecContext<'_>,
    ) -> Result<(Vec<u32>, RecordBatch)> {
        ctx.stats.add_rows_scanned(compact_rows.len() as u64);
        let compact_rb = rows_to_record_batch(&self.right_compact_schema, &compact_rows)?;

        // Widen right columns vectorially.
        let right_rb = if self.right_widen_exprs.is_empty() {
            zero_col_record_batch(Arc::clone(&self.right_schema), compact_rb.num_rows())?
        } else {
            let mut rcols = Vec::with_capacity(self.right_widen_exprs.len());
            for (e, &ty) in self
                .right_widen_exprs
                .iter()
                .zip(self.right_output_types.iter())
            {
                rcols.push(e.eval_array(&compact_rb, ctx.params, ty)?);
            }
            RecordBatch::try_new(Arc::clone(&self.right_schema), rcols)?
        };

        // Apply right_filters vectorially and filter `cand_l` in lockstep.
        let mut live_right = right_rb;
        let mut live_cand_l = cand_l;
        for rf in &self.right_filters {
            if live_right.num_rows() == 0 {
                break;
            }
            let mask = rf.eval_bool_mask(&live_right, ctx.params)?;
            let next_l: Vec<u32> = live_cand_l
                .iter()
                .enumerate()
                .filter_map(|(i, &l)| mask.value(i).then_some(l))
                .collect();
            live_cand_l = next_l;
            live_right = ExecBatch::new(live_right).filter(&mask)?.batch;
        }

        Ok((live_cand_l, live_right))
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_chunk(
        &self,
        sub_left: &ExecBatch,
        cand_l: &mut Vec<u32>,
        compact_rows: &mut Vec<Vec<Value>>,
        state: &mut InljTileState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if compact_rows.is_empty() {
            return Ok(true);
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let chunk_l = std::mem::take(cand_l);
        let chunk_rows = std::mem::take(compact_rows);
        let (live_cand_l, live_right) = self.materialize_right_chunk(chunk_l, chunk_rows, ctx)?;
        let n_live = live_right.num_rows();
        if n_live == 0 {
            return Ok(true);
        }
        let n_live_u32 = checked_row_count_u32(n_live, "index nested loop join right")?;
        let cand_r: Vec<u32> = (0..n_live_u32).collect();
        // Freshly materialized index rows are uncharged; the left owner flows to outputs.
        let live_right_eb = ExecBatch::new(live_right.clone());

        match state {
            InljTileState::InnerOrCross => {
                let combined = build_combined_batch(
                    sub_left,
                    &live_right_eb,
                    &live_cand_l,
                    &cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match &self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        combined.into_filtered(&mask)?
                    }
                    None => combined,
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            InljTileState::Left { matched } => {
                let combined = build_combined_batch(
                    sub_left,
                    &live_right_eb,
                    &live_cand_l,
                    &cand_r,
                    &self.output_schema,
                    ctx,
                )?;
                let out = match &self.residual_on {
                    Some(pred) => {
                        let mask = pred.eval_bool_mask(&combined.batch, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                        combined.into_filtered(&mask)?
                    }
                    None => {
                        for &l_idx in &live_cand_l {
                            matched[l_idx as usize] = true;
                        }
                        combined
                    }
                };
                if !out.is_empty() { emit(out) } else { Ok(true) }
            }
            InljTileState::SemiOrAnti { matched } | InljTileState::MarkExists { matched } => {
                match &self.residual_on {
                    None => {
                        for &l_idx in &live_cand_l {
                            matched[l_idx as usize] = true;
                        }
                    }
                    Some(pred) => {
                        let combined = build_combined_batch_raw(
                            &sub_left.batch,
                            &live_right,
                            &live_cand_l,
                            &cand_r,
                            &self.combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                matched[l_idx as usize] = true;
                            }
                        }
                    }
                }
                Ok(true)
            }
            InljTileState::Single {
                first_match,
                retained_batches,
                retained_count,
            } => {
                let mut keep_r: Vec<u32> = Vec::new();
                match &self.residual_on {
                    None => {
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            let slot = &mut first_match[l_idx as usize];
                            if slot.is_some() {
                                return Err(Error::SqlExec(
                                    "scalar subquery produced more than one row".into(),
                                ));
                            }
                            *slot = Some(*retained_count);
                            *retained_count += 1;
                            keep_r.push(pos as u32);
                        }
                    }
                    Some(pred) => {
                        let combined = build_combined_batch_raw(
                            &sub_left.batch,
                            &live_right,
                            &live_cand_l,
                            &cand_r,
                            &self.combined_schema,
                        )?;
                        let mask = pred.eval_bool_mask(&combined, ctx.params)?;
                        for (pos, &l_idx) in live_cand_l.iter().enumerate() {
                            if mask.value(pos) {
                                let slot = &mut first_match[l_idx as usize];
                                if slot.is_some() {
                                    return Err(Error::SqlExec(
                                        "scalar subquery produced more than one row".into(),
                                    ));
                                }
                                *slot = Some(*retained_count);
                                *retained_count += 1;
                                keep_r.push(pos as u32);
                            }
                        }
                    }
                }
                if !keep_r.is_empty() {
                    let retained = if live_right.num_columns() > 0 {
                        let idx = UInt32Array::from(keep_r);
                        compact_sparse_byte_view_record_batch(take::take_record_batch(
                            &live_right,
                            &idx,
                        )?)?
                    } else {
                        zero_col_record_batch(Arc::clone(&self.right_schema), keep_r.len())?
                    };
                    retained_batches.push(retained);
                }
                Ok(true)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_tile(
        &self,
        sub_left: &ExecBatch,
        take_l_u32: u32,
        cand_l: &mut Vec<u32>,
        compact_rows: &mut Vec<Vec<Value>>,
        mut state: InljTileState,
        chunk_size: usize,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if !self.flush_chunk(sub_left, cand_l, compact_rows, &mut state, ctx, emit)? {
            return Ok(false);
        }
        match state {
            InljTileState::InnerOrCross => Ok(true),
            InljTileState::Left { matched } => emit_left_unmatched_chunks(
                sub_left,
                take_l_u32,
                &matched,
                self.right_schema.fields().len(),
                &self.output_schema,
                chunk_size,
                ctx,
                emit,
            ),
            InljTileState::SemiOrAnti { matched } => emit_semi_anti_chunks(
                sub_left,
                take_l_u32,
                &matched,
                self.kind == JoinKind::Semi,
                chunk_size,
                ctx,
                emit,
            ),
            InljTileState::Single {
                first_match,
                retained_batches,
                ..
            } => {
                let retained_right = ExecBatch::new(concat_record_batches(
                    &self.right_schema,
                    &retained_batches,
                )?);
                emit_single_chunks(
                    sub_left,
                    &retained_right,
                    &first_match,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )
            }
            InljTileState::MarkExists { matched } => emit_mark_exists_chunks(
                sub_left,
                &matched,
                &self.output_schema,
                chunk_size,
                ctx,
                emit,
            ),
        }
    }
}

impl VectorizedOp for IndexNestedLoopJoinOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        self.validate()
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "IndexNestedLoopJoinOp does not support weighted Z-set batches".into(),
            ));
        }
        self.validate()?;
        let n_left = batch.num_rows();
        if n_left == 0 {
            return Ok(true);
        }
        checked_row_count_u32(n_left, "index nested loop join probe")?;
        let txn = ctx.txn()?;
        let chunk_size = ctx.target_batch_size().max(1);
        let fast_short_circuit = self.can_short_circuit_first_live_row();
        let byte_budget = join_byte_budget(ctx);

        let mut probe_cols = Vec::with_capacity(self.probe_exprs.len());
        let mut probe_vals = Vec::with_capacity(self.probe_exprs.len());
        let mut seen_rids: HashSet<RowId> = HashSet::new();
        let mut cand_l: Vec<u32> = Vec::with_capacity(chunk_size);
        let mut right_compact_rows: Vec<Vec<Value>> = Vec::with_capacity(chunk_size);

        let mut offset = 0usize;
        while offset < n_left {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let take_l = (n_left - offset).min(chunk_size);
            let take_l_u32 = checked_row_count_u32(take_l, "index nested loop join tile")?;
            let sub_left = batch.slice(offset, take_l);
            offset += take_l;
            let left_sizer = BatchRowSizer::from_exec_batch(&sub_left);
            let mut cand_bytes = 0usize;

            probe_cols.clear();
            for pe in &self.probe_exprs {
                probe_cols.push(pe.eval(&sub_left.batch, ctx.params)?);
            }

            let mut state = InljTileState::new(self.kind, take_l)?;
            cand_l.clear();
            right_compact_rows.clear();

            for l_idx_u32 in 0..take_l_u32 {
                let l_idx = l_idx_u32 as usize;
                probe_vals.clear();
                let mut satisfiable = true;
                for (&col_type, pcol) in self.key_col_types.iter().zip(probe_cols.iter()) {
                    let raw = pcol.value_at(l_idx)?;
                    match coerce_index_eq_value(raw, col_type)? {
                        Some(v) => probe_vals.push(v),
                        None => {
                            satisfiable = false;
                            break;
                        }
                    }
                }
                if !satisfiable {
                    continue;
                }
                let Some((lower, upper)) = encode_scan_bounds(&probe_vals, None, None) else {
                    continue;
                };
                seen_rids.clear();
                let mut stopped = false;

                txn.index_scan_range(self.right_index_id, &lower, upper.as_deref(), |rid| {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    if !seen_rids.insert(rid) {
                        return Ok(true);
                    }
                    let Some(row) = txn.get_projected(
                        self.right_table_id,
                        rid,
                        Some(self.right_projection.as_slice()),
                    )?
                    else {
                        return Ok(true);
                    };
                    if fast_short_circuit {
                        ctx.stats.add_rows_scanned(1);
                        state.mark_direct_match(l_idx);
                        return Ok(false);
                    }
                    let mut compact = Vec::with_capacity(
                        usize::from(self.right_include_row_id) + row.values.len(),
                    );
                    if self.right_include_row_id {
                        compact.push(Value::UInt64(row.row_id.0));
                    }
                    compact.extend(row.values);
                    cand_bytes = cand_bytes
                        .saturating_add(left_sizer.row_bytes(l_idx))
                        .saturating_add(compact_row_bytes(&compact));
                    cand_l.push(l_idx_u32);
                    right_compact_rows.push(compact);

                    // Flush at the row or byte budget (`F-014`).
                    if right_compact_rows.len() >= chunk_size || cand_bytes >= byte_budget {
                        cand_bytes = 0;
                        if !self.flush_chunk(
                            &sub_left,
                            &mut cand_l,
                            &mut right_compact_rows,
                            &mut state,
                            ctx,
                            emit,
                        )? {
                            stopped = true;
                            return Ok(false);
                        }
                        if state.is_left_row_decided(l_idx) {
                            return Ok(false);
                        }
                    }
                    Ok(true)
                })?;

                if stopped {
                    return Ok(false);
                }
            }

            if !self.finish_tile(
                &sub_left,
                take_l_u32,
                &mut cand_l,
                &mut right_compact_rows,
                state,
                chunk_size,
                ctx,
                emit,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn can_amplify(&self) -> bool {
        true
    }
}

// =========================================================================
// Columnar RecordBatch Gathering Helpers
// =========================================================================

/// Estimated output bytes of one compact index-probe row (fixed slot plus string payload).
fn compact_row_bytes(values: &[Value]) -> usize {
    values.iter().fold(0usize, |total, value| {
        let heap = match value {
            Value::VarChar(s) => s.len(),
            Value::VarBytes(b) => b.len(),
            _ => 0,
        };
        total.saturating_add(16).saturating_add(heap)
    })
}

pub(crate) fn concat_record_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        let batch = &batches[0];
        if batch.schema_ref() == schema {
            return Ok(batch.clone());
        }
        if schema.fields().is_empty() {
            return zero_col_record_batch(Arc::clone(schema), batch.num_rows());
        }
        return Ok(RecordBatch::try_new(
            Arc::clone(schema),
            batch.columns().to_vec(),
        )?);
    }
    if schema.fields().is_empty() {
        let total = batches.iter().try_fold(0usize, |acc, b| {
            acc.checked_add(b.num_rows()).ok_or_else(|| {
                Error::SqlExec("concat_record_batches: total row count overflow".into())
            })
        })?;
        return zero_col_record_batch(Arc::clone(schema), total);
    }
    compact_sparse_byte_view_record_batch(concat::concat_batches(schema, batches)?)
}

/// Concatenate multiple `ExecBatch`es into `schema`, preserving `concat_record_batches`'s
/// schema rewrap semantics (e.g., across aliased/nullable `UNION ALL` inputs) while keeping
/// Z-set `weights` in lockstep (promoting unweighted batches to `+1` on mixed streams).
pub(crate) fn concat_exec_batches(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<ExecBatch> {
    if batches.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        let single = &batches[0];
        let rb = concat_record_batches(schema, std::slice::from_ref(&single.batch))?;
        let eb = match &single.weights {
            Some(w) => ExecBatch::with_weights(rb, w.clone())?,
            None => ExecBatch::new(rb),
        };
        return eb.compact_sparse_views();
    }
    let total_rows = batches.iter().try_fold(0usize, |acc, b| {
        if let Some(w) = &b.weights {
            if w.len() != b.num_rows() {
                return Err(Error::InvalidSchema(format!(
                    "ExecBatch weight length {} does not match batch row count {}",
                    w.len(),
                    b.num_rows()
                )));
            }
            if w.null_count() != 0 {
                return Err(Error::InvalidSchema(format!(
                    "ExecBatch weights must not contain NULLs (found {})",
                    w.null_count()
                )));
            }
        }
        acc.checked_add(b.num_rows())
            .ok_or_else(|| Error::SqlExec("concat_exec_batches: total row count overflow".into()))
    })?;
    let batch = if schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(schema), total_rows)?
    } else {
        concat::concat_batches(schema, batches.iter().map(|b| &b.batch))?
    };
    let weights = if batches.iter().any(|b| b.weights.is_some()) {
        let mut merged = Vec::new();
        merged.try_reserve_exact(total_rows).map_err(|err| {
            Error::SqlExec(format!(
                "cannot allocate concatenated ExecBatch weights: {err}"
            ))
        })?;
        for b in batches {
            match &b.weights {
                Some(w) => merged.extend_from_slice(w.values().as_ref()),
                None => merged.resize(merged.len() + b.num_rows(), 1),
            }
        }
        Some(Int64Array::from(merged))
    } else {
        None
    };
    let detach_views = batches.iter().any(ExecBatch::is_charged_or_pinned);
    let eb = ExecBatch::from_optional_weights(batch, weights)?;
    if detach_views {
        eb.detach_fully()
    } else {
        eb.compact_sparse_views()
    }
}

/// Wrap a join output derived from `parents`, retaining exactly the parent owner groups whose
/// buffers `rb` still aliases and admitting the freshly allocated remainder (`F-003`, `F-004`).
///
/// With no charged or pinned parent this is a zero-overhead `ExecBatch::new`.
fn finalize_derived_join_batch(
    rb: RecordBatch,
    parents: &[&ExecBatch],
    ctx: &ExecContext<'_>,
    label: &'static str,
) -> Result<ExecBatch> {
    if !parents.iter().any(|p| p.is_charged_or_pinned()) {
        return Ok(ExecBatch::new(rb));
    }
    let groups: Vec<_> = parents.iter().flat_map(|p| p.owner_groups()).collect();
    let uncovered = uncovered_batch_bytes(&rb, None, &groups);
    let res = if uncovered > 0 {
        let mut res = ctx.reserve_memory(label);
        res.try_grow(uncovered)?;
        Some(res)
    } else {
        None
    };
    Ok(ExecBatch::from_derived(rb, None, parents, res))
}

/// Gather `left[left_indices] ++ right[right_indices]` into a temporary, non-escaping batch
/// (residual evaluation only).
fn build_combined_batch_raw(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    left_indices: &[u32],
    right_indices: &[u32],
    combined_schema: &SchemaRef,
) -> Result<RecordBatch> {
    debug_assert_eq!(left_indices.len(), right_indices.len());
    let n = left_indices.len();
    if combined_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(combined_schema), n);
    }
    let mut cols = Vec::with_capacity(combined_schema.fields().len());
    for (batch, indices) in [(left_batch, left_indices), (right_batch, right_indices)] {
        if batch.num_columns() == 0 {
            continue;
        }
        // Reuse a contiguous, dense range. Avoid pinning a large backing
        // for a small match set. The escaping caller retains both owners.
        if let Some(&start) = indices.first()
            && n >= batch.num_rows().div_ceil(2)
            && (start as usize).saturating_add(n) <= batch.num_rows()
            && indices
                .windows(2)
                .all(|p| p[0].checked_add(1) == Some(p[1]))
        {
            let slice = batch.slice(start as usize, n);
            let retained = record_batch_memory_bytes(&slice);
            if retained <= 4096
                || retained
                    <= crate::exec::spill::logical_record_batch_bytes(&slice).saturating_mul(2)
            {
                cols.extend_from_slice(slice.columns());
                #[cfg(test)]
                crate::exec::profile::event("join_slice", 0);
                continue;
            }
        }
        {
            let idx = UInt32Array::from(indices.to_vec());
            let taken = take::take_record_batch(batch, &idx)?;
            #[cfg(test)]
            crate::exec::profile::transfer("join_gather", batch, None, &taken, None);
            cols.extend_from_slice(taken.columns());
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(combined_schema), cols)?)
}

/// Escaping `Inner` / `Cross` / `Left` output keeping both sides' owners (`F-003`).
fn build_combined_batch(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    left_indices: &[u32],
    right_indices: &[u32],
    combined_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let rb = build_combined_batch_raw(
        &left_batch.batch,
        &right_batch.batch,
        left_indices,
        right_indices,
        combined_schema,
    )?;
    finalize_derived_join_batch(rb, &[left_batch, right_batch], ctx, "join_output")
}

/// Escaping left rows padded with NULL right columns, keeping the left owner.
fn build_null_padded_left(
    left_batch: &ExecBatch,
    left_indices: &[u32],
    right_width: usize,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let n = left_indices.len();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut cols = Vec::with_capacity(output_schema.fields().len());
        if left_batch.num_columns() > 0 {
            let l_idx = UInt32Array::from(left_indices.to_vec());
            let lt = take::take_record_batch(&left_batch.batch, &l_idx)?;
            cols.extend_from_slice(lt.columns());
        }
        let left_width = left_batch.num_columns();
        for j in 0..right_width {
            let dt = output_schema.field(left_width + j).data_type();
            cols.push(new_null_array(dt, n));
        }
        RecordBatch::try_new(Arc::clone(output_schema), cols)?
    };
    finalize_derived_join_batch(rb, &[left_batch], ctx, "join_left_padded_output")
}

/// Escaping scalar (`Single`) join output: every left row plus its optional right match.
fn build_single_join_batch(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    right_matches: &[Option<u32>],
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let n = left_batch.num_rows();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut cols = left_batch.batch.columns().to_vec();
        let left_width = left_batch.num_columns();
        let right_width = right_batch.num_columns();
        if right_width > 0 {
            if right_batch.num_rows() == 0 || right_matches.iter().all(Option::is_none) {
                for j in 0..right_width {
                    cols.push(new_null_array(
                        output_schema.field(left_width + j).data_type(),
                        n,
                    ));
                }
            } else {
                let r_idx = UInt32Array::from(right_matches.to_vec());
                for col in right_batch.batch.columns() {
                    cols.push(take::take(col.as_ref(), &r_idx, None)?);
                }
            }
        }
        RecordBatch::try_new(Arc::clone(output_schema), cols)?
    };
    finalize_derived_join_batch(rb, &[left_batch, right_batch], ctx, "join_single_output")
}

#[cfg(test)]
mod tests {
    use crate::sql::expr::sql_compare;
    use std::cmp::Ordering;
    #[test]
    fn typed_slot_checks_equality_when_hash_buckets_collide() {
        let hash = KeyHash::random();
        let mut buckets = [EMPTY_SLOT; 16];
        let first = i64::MIN;
        let slot = hash.fixed(first as u64) as usize & 15;
        let second = (0i64..)
            .find(|&v| hash.fixed(v as u64) as usize & 15 == slot)
            .unwrap();
        let values = Int64Array::from(vec![first, second]);
        buckets[slot] = 0;
        let next = fixed_slot(hash, &buckets, &values, second as u64);
        assert_eq!(next, (slot + 1) & 15);
        buckets[next] = 1;
        assert_eq!(fixed_slot(hash, &buckets, &values, first as u64), slot);
        assert_eq!(fixed_slot(hash, &buckets, &values, second as u64), next);
    }

    use std::sync::atomic::AtomicBool;

    use super::*;
    use crate::exec::batch::arrow_schema_from_types;
    use crate::exec::pipeline::spool::{ResultBuffer, ResultSink, SpoolSource};
    use crate::exec::pipeline::{Pipeline, execute_pipelines};
    use crate::exec::{AtomicExecutionStats, ExecutionConfig};
    use crate::sql::expr::{BinaryOp, BoundExpr};

    #[test]
    fn grace_skew_splits_decoded_block_under_competing_memory() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let key = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let rows: Vec<_> = (0..256).map(|k| vec![Value::Int64(k)]).collect();
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &rows).unwrap());
        let mut writer = RunFileWriter::create_budgeted_spill(
            ctx.spill_manager(),
            ctx.query_id(),
            Arc::clone(&schema),
            RunWriteOptions::unsorted(false),
            &stats,
            ctx.reserve_memory("test_grace_index"),
        )
        .unwrap();
        writer.append_block(&batch, None, Some(&stats)).unwrap();
        let reader = writer.finish(Some(&stats)).unwrap();
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![key.clone()],
            vec![false],
        ));
        let probe = HashJoinProbeOp::new(
            state,
            JoinKind::Inner,
            vec![key],
            None,
            Arc::clone(&schema),
            schema,
        );
        let mut competing = ctx.memory_manager().reserve("competing query", None);
        competing
            .try_grow(ctx.memory_manager().available_bytes() - 12 * 1024)
            .unwrap();
        let baseline = ctx.memory_manager().used_bytes();
        let mut cursor = GraceBuildPosition::default();
        let mut seen = 0;
        while cursor.block == 0 {
            let (table, reservation) = probe
                .load_skew_chunk(&reader, &mut cursor, 64 * 1024, None, &ctx)
                .unwrap();
            let count = table.right_batch.num_rows();
            assert!(count < rows.len());
            assert!(
                ctx.memory_manager().used_bytes()
                    >= baseline
                        + record_batch_memory_bytes(&table.right_batch)
                        + table.key_bytes.capacity()
            );
            let mut actual = Vec::new();
            ExecBatch::new(table.right_batch.clone())
                .append_rows(&mut actual)
                .unwrap();
            assert_eq!(actual, rows[seen..seen + count]);
            seen += count;
            drop((table, reservation));
            assert_eq!(ctx.memory_manager().used_bytes(), baseline);
        }
        assert_eq!(seen, rows.len());
        assert!(ctx.memory_manager().peak_bytes() <= ctx.memory_manager().limit_bytes());
    }

    #[test]
    fn funded_hash_build_releases_shared_staging_under_a_competitor() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        let expected: Vec<_> = (0..32)
            .map(|key| {
                vec![
                    Value::Int64(key),
                    Value::VarChar(format!("{key}{}", "x".repeat(256))),
                ]
            })
            .collect();
        let batch = ExecBatch::new(rows_to_record_batch(&schema, &expected).unwrap());
        for (limit, ratio) in [(128 * 1024, 0.75), (256 * 1024, 1.0)] {
            for funded in [true, false] {
                let config = ExecutionConfig {
                    memory_limit_bytes: limit,
                    spill_trigger_ratio: ratio,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                let state = Arc::new(HashJoinState::new(
                    Arc::clone(&schema),
                    vec![grace_test_key(DataType::Int64)],
                    vec![false],
                ));
                let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
                let mut local = sink.init_local(&ctx).unwrap();
                let mut competitor = ctx.memory_manager().reserve("competitor", None);
                if funded {
                    sink.consume(batch.clone(), &mut local, &ctx).unwrap();
                    assert_eq!(state.staged.lock().unwrap().rows, expected.len());
                }
                competitor.try_grow(competitor.available_bytes()).unwrap();
                assert!(competitor.try_grow(1).is_err());
                if funded {
                    sink.combine(local, &ctx).unwrap();
                    sink.finalize(&ctx).unwrap();
                    assert!(state.is_spilled());
                    let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
                        unreachable!()
                    };
                    drop(competitor);
                    let mut actual = Vec::new();
                    for run in readers.acquire().unwrap().partitions.into_iter().flatten() {
                        for i in 0..run.block_count() {
                            run.read_batch_retained(i, ctx.reserve_memory("test_build_read"))
                                .unwrap()
                                .append_rows(&mut actual)
                                .unwrap();
                        }
                    }
                    actual.sort_unstable_by_key(|row| match row[0] {
                        Value::Int64(key) => key,
                        _ => unreachable!(),
                    });
                    assert_eq!(actual, expected);
                } else {
                    assert!(matches!(
                        sink.consume(batch.clone(), &mut local, &ctx),
                        Err(Error::MemoryLimitExceeded { .. })
                    ));
                    assert!(state.staged.lock().unwrap().batches.is_empty());
                    assert!(!state.spilled_flag.load(AtomicOrdering::Acquire));
                    drop(competitor);
                }
                drop((sink, state));
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
            }
        }
    }

    #[test]
    fn ram_build_protects_the_first_probe_or_spills_before_publication() {
        for ratio in [0.75, 1.0] {
            for short in [false, true] {
                let config = ExecutionConfig {
                    memory_limit_bytes: 128 * 1024,
                    spill_trigger_ratio: ratio,
                    worker_threads: 4,
                    ..ExecutionConfig::default()
                };
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
                let state = Arc::new(HashJoinState::new(
                    schema,
                    vec![grace_test_key(DataType::Int64)],
                    vec![false],
                ));
                // An empty build still has to pull its probe (e.g. LEFT).
                let bytes = 32 * 1024;
                let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false)
                    .with_probe_bytes(bytes, false);
                let mut competitor = ctx.memory_manager().reserve("competitor", None);
                let table_bytes = {
                    let control = Arc::new(HashJoinState::new(
                        Arc::clone(&state.right_schema),
                        state.right_keys.clone(),
                        vec![false],
                    ));
                    HashJoinBuildSink::new(Arc::clone(&control))
                        .finalize(&ctx)
                        .unwrap();
                    ctx.memory_manager().used_bytes()
                };
                competitor
                    .try_grow(
                        competitor.available_bytes() - bytes - table_bytes + usize::from(short),
                    )
                    .unwrap();
                sink.finalize(&ctx).unwrap();
                assert_eq!(state.is_spilled(), short);
                if !short {
                    competitor.try_grow(competitor.available_bytes()).unwrap();
                    assert!(competitor.try_grow(1).is_err());
                    let mut source = ctx.reserve_memory("spool_read_block");
                    let mut output = ctx.reserve_memory("join_output");
                    state.with_probe_credit(|| {
                        assert!(competitor.try_grow(1).is_err());
                        source.try_grow(bytes / 2).unwrap();
                        output.try_grow(bytes / 2).unwrap();
                    });
                    ctx.cancel();
                    drop((source, output));
                }
                drop((state, sink, competitor));
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
            }
        }
    }

    #[test]
    fn hash_build_spills_untouched_rows_when_actual_key_growth_is_refused() {
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            spill_trigger_ratio: 1.0,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
        let rows: Vec<_> = (0..64)
            .map(|key| vec![Value::VarChar(format!("{key:02}{}", "x".repeat(512)))])
            .collect();
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![grace_test_key(DataType::VarChar)],
            vec![false],
        ));
        let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
        let mut local = sink.init_local(&ctx).unwrap();
        sink.consume(ExecBatch::new(batch), &mut local, &ctx)
            .unwrap();
        assert_eq!(state.staged.lock().unwrap().rows, rows.len());

        let mut competitor = ctx.memory_manager().reserve("competitor", None);
        competitor
            .try_grow(competitor.available_bytes() - 12 * 1024)
            .unwrap();
        sink.combine(local, &ctx).unwrap();
        sink.finalize(&ctx).unwrap();
        assert!(ctx.memory_manager().admission_trace().iter().any(|e| {
            e.label == "hash_join_table"
                && e.outcome == crate::exec::spill::workspace::AdmissionOutcome::Refused
        }));
        let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
            panic!("expected Grace fallback")
        };
        drop(competitor);
        let mut replayed = Vec::new();
        for run in readers.acquire().unwrap().partitions.into_iter().flatten() {
            for i in 0..run.block_count() {
                run.read_batch_retained(i, ctx.reserve_memory("test_build_read"))
                    .unwrap()
                    .append_rows(&mut replayed)
                    .unwrap();
            }
        }
        replayed.sort_unstable_by(|a, b| {
            let (Value::VarChar(a), Value::VarChar(b)) = (&a[0], &b[0]) else {
                unreachable!()
            };
            a.cmp(b)
        });
        assert_eq!(replayed, rows);
        drop((sink, state));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn hash_join_build_admission_honors_competing_reservation() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let key = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let rows: Vec<_> = (0..64).map(|k| vec![Value::Int64(k)]).collect();
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let table_bytes = estimate_hash_table_bytes(record_batch_memory_bytes(&batch), 64, 1);
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        for over_trigger in [false, true] {
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![key.clone()],
                vec![false],
            ));
            let sink = HashJoinBuildSink::new(Arc::clone(&state));
            let mut local = sink.init_local(&ctx).unwrap();
            sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
                .unwrap();
            sink.combine(local, &ctx).unwrap();

            let mut competing = ctx.memory_manager().reserve("competing query", None);
            let competing_bytes = ctx.memory_manager().spill_trigger_bytes() - table_bytes
                + usize::from(over_trigger);
            assert_eq!(
                competing.try_grow(competing_bytes).unwrap(),
                MemoryPressure::Ok
            );
            sink.finalize(&ctx).unwrap();
            assert_eq!(state.is_spilled(), over_trigger);

            drop((sink, state));
            assert_eq!(ctx.memory_manager().used_bytes(), competing_bytes);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        }
    }

    #[test]
    fn grace_build_readers_follow_planned_and_reusable_probe_ownership() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("right_k", DataType::Int64, false),
        ]);
        let key = VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        };
        let right_rows: Vec<_> = (0..64).map(|k| vec![Value::Int64(k)]).collect();
        let right = rows_to_record_batch(&schema, &right_rows).unwrap();
        let left = ExecBatch::new(rows_to_record_batch(&schema, &right_rows[..1]).unwrap());
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            ..ExecutionConfig::default()
        };
        for planned_probes in [Some(1), Some(2), None] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let mut state = HashJoinState::new(Arc::clone(&schema), vec![key.clone()], vec![false]);
            state.hasher = PartitionHasher::from_seed(23);
            let state = Arc::new(state);
            state
                .spill_build_batches(std::slice::from_ref(&right), false, &ctx)
                .unwrap();
            let build = match planned_probes {
                Some(count) => HashJoinBuildSink::new_for_plan(Arc::clone(&state), count, false),
                None => HashJoinBuildSink::new(Arc::clone(&state)),
            };
            build.finalize(&ctx).unwrap();
            drop(build);
            let retained_index_bytes = ctx.memory_manager().used_bytes();
            assert!(retained_index_bytes > 0);
            let roots: Vec<_> = std::fs::read_dir(ctx.spill_manager().dir())
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|ext| ext == "run"))
                .collect();
            assert!(roots.len() > 1, "the probe should leave unused build roots");

            for acquired in 1..=planned_probes.unwrap_or(2) {
                let retained_by_build = planned_probes != Some(acquired);
                let mut iter = crate::exec::pipeline::PipelineBatchIter::new(
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        left.clone(),
                    ])),
                    vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                        Arc::clone(&state),
                        JoinKind::Inner,
                        vec![key.clone()],
                        None,
                        Arc::clone(&output),
                        Arc::clone(&output),
                    ))],
                );
                let first = iter.next_batch(&ctx).unwrap().unwrap();
                // The output aliases the loaded build block and keeps its charge (`F-003`).
                assert!(first.is_charged_or_pinned());
                let mut rows = Vec::new();
                first.append_rows(&mut rows).unwrap();
                drop(first);
                assert_eq!(rows, [vec![Value::Int64(0), Value::Int64(0)]]);
                assert!(
                    roots.iter().all(|root| root.exists() == retained_by_build),
                    "roots should live until the last planned probe loads or discards them"
                );
                assert!(iter.next_batch(&ctx).unwrap().is_none());
                assert_eq!(
                    ctx.memory_manager().used_bytes(),
                    if retained_by_build {
                        retained_index_bytes
                    } else {
                        0
                    }
                );
                assert_eq!(
                    ctx.spill_manager().active_file_count(),
                    if retained_by_build { roots.len() } else { 0 }
                );
            }
            drop(state);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            assert!(roots.iter().all(|root| !root.exists()));
        }
    }

    #[test]
    fn hash_join_covers_all_join_kinds_null_safe_and_cross_numeric_keys() {
        let l_schema = arrow_schema_from_types(&[("lk", DataType::UInt64, true)]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Float64, true),
            ("tag", DataType::VarChar, true),
        ]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::UInt64, true),
            ("rk", DataType::Float64, true),
            ("tag", DataType::VarChar, true),
        ]);
        let mark_schema = arrow_schema_from_types(&[
            ("lk", DataType::UInt64, true),
            ("mark", DataType::Bool, true),
        ]);

        let left_batch = ExecBatch::new(
            rows_to_record_batch(
                &l_schema,
                &[
                    vec![Value::UInt64(1)],
                    vec![Value::UInt64(2)],
                    vec![Value::UInt64(3)],
                    vec![Value::Null],
                ],
            )
            .unwrap(),
        );
        // Right has 1.0 (matches 1), 2.0 (matches 2), -0.0 (does NOT match 0), NULL
        let right_batch = ExecBatch::new(
            rows_to_record_batch(
                &r_schema,
                &[
                    vec![Value::Float64(1.0), Value::VarChar("one".into())],
                    vec![Value::Float64(2.0), Value::VarChar("two".into())],
                    vec![Value::Null, Value::VarChar("nil".into())],
                ],
            )
            .unwrap(),
        );

        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::UInt64,
        })];
        let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Float64,
        })];

        let run = |kind: JoinKind,
                   null_safe: bool,
                   out_schema: SchemaRef|
         -> Result<Vec<Vec<Value>>> {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                rk.clone(),
                vec![null_safe],
            ));
            let p_build = Pipeline::new(
                "build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    right_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    kind,
                    lk.clone(),
                    None,
                    Arc::clone(&combined_schema),
                    out_schema,
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipelines(&[p_build, p_probe], &ctx)?;
            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut rows)?;
            }
            Ok(rows)
        };

        // Inner (standard SQL NULL != NULL)
        let inner = run(JoinKind::Inner, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(
            inner,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::Float64(1.0),
                    Value::VarChar("one".into()),
                ],
                vec![
                    Value::UInt64(2),
                    Value::Float64(2.0),
                    Value::VarChar("two".into()),
                ],
            ]
        );

        // Inner null_safe (NULL IS NOT DISTINCT FROM NULL matches!)
        let inner_ns = run(JoinKind::Inner, true, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(
            inner_ns,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::Float64(1.0),
                    Value::VarChar("one".into()),
                ],
                vec![
                    Value::UInt64(2),
                    Value::Float64(2.0),
                    Value::VarChar("two".into()),
                ],
                vec![Value::Null, Value::Null, Value::VarChar("nil".into())],
            ]
        );

        // Left
        let left = run(JoinKind::Left, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(
            left,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::Float64(1.0),
                    Value::VarChar("one".into()),
                ],
                vec![
                    Value::UInt64(2),
                    Value::Float64(2.0),
                    Value::VarChar("two".into()),
                ],
                vec![Value::UInt64(3), Value::Null, Value::Null],
                vec![Value::Null, Value::Null, Value::Null],
            ]
        );

        // Semi & Anti
        let semi = run(JoinKind::Semi, false, Arc::clone(&l_schema)).unwrap();
        assert_eq!(semi, vec![vec![Value::UInt64(1)], vec![Value::UInt64(2)]]);
        let anti = run(JoinKind::Anti, false, Arc::clone(&l_schema)).unwrap();
        assert_eq!(anti, vec![vec![Value::UInt64(3)], vec![Value::Null]]);

        // Single (succeeds on <= 1 match, NULL-pads unmatched)
        let single = run(JoinKind::Single, false, Arc::clone(&combined_schema)).unwrap();
        assert_eq!(
            single,
            vec![
                vec![
                    Value::UInt64(1),
                    Value::Float64(1.0),
                    Value::VarChar("one".into()),
                ],
                vec![
                    Value::UInt64(2),
                    Value::Float64(2.0),
                    Value::VarChar("two".into()),
                ],
                vec![Value::UInt64(3), Value::Null, Value::Null],
                vec![Value::Null, Value::Null, Value::Null],
            ]
        );

        // Mark (EXISTS)
        let mark = run(
            JoinKind::Mark { is_in: false },
            false,
            Arc::clone(&mark_schema),
        )
        .unwrap();
        assert_eq!(
            mark,
            vec![
                vec![Value::UInt64(1), Value::Bool(true)],
                vec![Value::UInt64(2), Value::Bool(true)],
                vec![Value::UInt64(3), Value::Bool(false)],
                vec![Value::Null, Value::Bool(false)],
            ]
        );

        // Mark (IN 3-valued) via NestedLoopJoin with `lk = rk`
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
        let p_b = Pipeline::new(
            "nlj_b",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &nlj_state,
            ))),
        );
        let on_in = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "lk".into(),
                data_type: DataType::UInt64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Float64,
            }),
        });
        let out_buf = Arc::new(ResultBuffer::new());
        let p_p = Pipeline::new(
            "nlj_p",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
            vec![crate::exec::pipeline::BoxedOp::new(
                NestedLoopJoinProbeOp::new(
                    nlj_state,
                    JoinKind::Mark { is_in: true },
                    Some(on_in),
                    combined_schema,
                    mark_schema,
                ),
            )],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_b, p_p], &ctx).unwrap();
        let mut mark_in = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut mark_in).unwrap();
        }
        assert_eq!(
            mark_in,
            vec![
                vec![Value::UInt64(1), Value::Bool(true)],
                vec![Value::UInt64(2), Value::Bool(true)],
                vec![Value::UInt64(3), Value::Null], // 3 != 1, 3 != 2, 3 = NULL => NULL!
                vec![Value::Null, Value::Null],      // NULL = anything => NULL!
            ]
        );
    }

    fn temp_db_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fdb_join_test_{label}_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn single_and_left_join_preserve_nullable_output_schema_for_non_nullable_right() {
        use crate::{ColumnDef, Database, DbConfig};

        let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
        let r_schema_non_null = arrow_schema_from_types(&[("rk", DataType::Int64, false)]);
        let r_schema_nullable = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
        let combined_non_null = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
        ]);
        let output_nullable = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, true),
        ]);

        let left_batch = ExecBatch::new(
            rows_to_record_batch(
                &l_schema,
                &[
                    vec![Value::Int64(1)],
                    vec![Value::Int64(2)],
                    vec![Value::Int64(3)],
                ],
            )
            .unwrap(),
        );
        let r_single = rows_to_record_batch(
            &r_schema_non_null,
            &[vec![Value::Int64(1)], vec![Value::Int64(3)]],
        )
        .unwrap();
        let r_part1 = rows_to_record_batch(&r_schema_non_null, &[vec![Value::Int64(1)]]).unwrap();
        let r_part2 = rows_to_record_batch(&r_schema_non_null, &[vec![Value::Int64(3)]]).unwrap();

        // 1. concat_record_batches rewraps a single batch to the requested schema.
        let rewrapped =
            concat_record_batches(&r_schema_nullable, std::slice::from_ref(&r_single)).unwrap();
        assert_eq!(rewrapped.schema(), r_schema_nullable);

        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        })];
        let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Int64,
        })];
        let eq_on = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "lk".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "rk".into(),
                data_type: DataType::Int64,
            }),
        });

        // 2. HashJoin (1 build batch and 2 build batches): Single & Left.
        for right_batches in [
            vec![ExecBatch::new(r_single.clone())],
            vec![ExecBatch::new(r_part1), ExecBatch::new(r_part2)],
        ] {
            for kind in [JoinKind::Single, JoinKind::Left] {
                let state = Arc::new(HashJoinState::new(
                    Arc::clone(&r_schema_non_null),
                    rk.clone(),
                    vec![false],
                ));
                let p_build = Pipeline::new(
                    "hj_build",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                        right_batches.clone(),
                    )),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                        &state,
                    ))),
                );
                let out_buf = Arc::new(ResultBuffer::new());
                let p_probe = Pipeline::new(
                    "hj_probe",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        left_batch.clone(),
                    ])),
                    vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                        state,
                        kind,
                        lk.clone(),
                        None,
                        Arc::clone(&combined_non_null),
                        Arc::clone(&output_nullable),
                    ))],
                    crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
                );
                let cfg = ExecutionConfig::default();
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
                execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

                let out_batches = out_buf.take_batches();
                let rbs: Vec<RecordBatch> = out_batches
                    .iter()
                    .map(|b| {
                        assert_eq!(b.batch.schema(), output_nullable);
                        b.batch.clone()
                    })
                    .collect();
                let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
                let mut rows = Vec::new();
                ExecBatch::new(glued).append_rows(&mut rows).unwrap();
                rows.sort_by_key(|r| match r[0] {
                    Value::Int64(v) => v,
                    _ => i64::MIN,
                });
                assert_eq!(
                    rows,
                    vec![
                        vec![Value::Int64(1), Value::Int64(1)],
                        vec![Value::Int64(2), Value::Null],
                        vec![Value::Int64(3), Value::Int64(3)],
                    ]
                );
            }
        }

        // 3. NestedLoopJoin: Single & Left with non-nullable right schema.
        for kind in [JoinKind::Single, JoinKind::Left] {
            let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema_non_null)));
            let p_build = Pipeline::new(
                "nlj_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ExecBatch::new(r_single.clone()),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                    &state,
                ))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "nlj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    NestedLoopJoinProbeOp::new(
                        state,
                        kind,
                        Some(eq_on.clone()),
                        Arc::clone(&combined_non_null),
                        Arc::clone(&output_nullable),
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let cfg = ExecutionConfig::default();
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

            let rbs: Vec<RecordBatch> = out_buf
                .take_batches()
                .into_iter()
                .map(|b| {
                    assert_eq!(b.batch.schema(), output_nullable);
                    b.batch
                })
                .collect();
            let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
            let mut rows = Vec::new();
            ExecBatch::new(glued).append_rows(&mut rows).unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Int64(v) => v,
                _ => i64::MIN,
            });
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::Int64(1)],
                    vec![Value::Int64(2), Value::Null],
                    vec![Value::Int64(3), Value::Int64(3)],
                ]
            );
        }

        // 4. IndexNestedLoopJoinOp: Single & Left against non-nullable PK right table.
        let dir = temp_db_dir("single_left_non_null");
        let db = Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    ..DbConfig::default()
                },
            )
            .unwrap(),
        );
        let tid = db
            .create_table("r", vec![ColumnDef::new("rk", DataType::Int64, false)])
            .unwrap();
        let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();
        let mut w = db.begin_txn();
        w.insert(tid, vec![Value::Int64(1)]).unwrap();
        w.insert(tid, vec![Value::Int64(3)]).unwrap();
        w.commit().unwrap();

        let txn = db.begin_owned_txn();
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);

        for kind in [JoinKind::Single, JoinKind::Left] {
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    IndexNestedLoopJoinOp::new(
                        kind,
                        tid,
                        iid,
                        vec![DataType::Int64],
                        lk.clone(),
                        vec![0],
                        false,
                        Arc::clone(&r_schema_non_null),
                        vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
                            index: 0,
                            name: "rk".into(),
                            data_type: DataType::Int64,
                        })],
                        vec![DataType::Int64],
                        Arc::clone(&r_schema_non_null),
                        vec![],
                        None,
                        Arc::clone(&combined_non_null),
                        Arc::clone(&output_nullable),
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();

            let rbs: Vec<RecordBatch> = out_buf
                .take_batches()
                .into_iter()
                .map(|b| {
                    assert_eq!(b.batch.schema(), output_nullable);
                    b.batch
                })
                .collect();
            let glued = concat::concat_batches(&output_nullable, &rbs).unwrap();
            let mut rows = Vec::new();
            ExecBatch::new(glued).append_rows(&mut rows).unwrap();
            rows.sort_by_key(|r| match r[0] {
                Value::Int64(v) => v,
                _ => i64::MIN,
            });
            assert_eq!(
                rows,
                vec![
                    vec![Value::Int64(1), Value::Int64(1)],
                    vec![Value::Int64(2), Value::Null],
                    vec![Value::Int64(3), Value::Int64(3)],
                ]
            );
        }

        txn.finish_readonly().unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn hash_join_table_deduplicates_key_bytes_for_duplicate_keys() {
        let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
        let rows: Vec<Vec<Value>> = (0..1_000)
            .map(|i| {
                let s = if i % 2 == 0 {
                    "repeated_key_alpha"
                } else {
                    "repeated_key_beta"
                };
                vec![Value::VarChar(s.into())]
            })
            .collect();
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let right_keys = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::VarChar,
        })];

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let table =
            HashJoinTable::build(&schema, vec![batch], &right_keys, &[false], &ctx).unwrap();

        let mut enc_alpha = Vec::new();
        assert!(encode_join_key_value(
            &Value::VarChar("repeated_key_alpha".into()),
            false,
            &mut enc_alpha
        ));
        let mut enc_beta = Vec::new();
        assert!(encode_join_key_value(
            &Value::VarChar("repeated_key_beta".into()),
            false,
            &mut enc_beta
        ));

        assert_eq!(
            table.key_bytes.len(),
            enc_alpha.len() + enc_beta.len(),
            "key_bytes must store each distinct key only once"
        );

        let mut matches = Vec::new();
        table.probe_exact(&enc_alpha, &mut matches);
        let expected_alpha: Vec<u32> = (0..1_000u32).filter(|i| i % 2 == 0).collect();
        assert_eq!(matches, expected_alpha);

        table.probe_exact(&enc_beta, &mut matches);
        let expected_beta: Vec<u32> = (0..1_000u32).filter(|i| i % 2 == 1).collect();
        assert_eq!(matches, expected_beta);
    }

    #[test]
    fn hash_join_table_rejects_empty_slot_boundary_without_allocating() {
        let schema = arrow_schema_from_types(&[]);
        let huge = zero_col_record_batch(Arc::clone(&schema), u32::MAX as usize).unwrap();
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let err = match HashJoinTable::build(&schema, vec![huge], &[], &[], &ctx) {
            Ok(_) => panic!("expected SqlExec error at EMPTY_SLOT boundary"),
            Err(e) => e,
        };
        assert!(
            matches!(err, Error::SqlExec(_)),
            "expected SqlExec error, got {err:?}"
        );
    }

    #[test]
    fn concat_record_batches_rejects_zero_col_row_count_overflow() {
        let schema = arrow_schema_from_types(&[]);
        let b1 = zero_col_record_batch(Arc::clone(&schema), usize::MAX - 1).unwrap();
        let b2 = zero_col_record_batch(Arc::clone(&schema), 2).unwrap();
        let err = concat_record_batches(&schema, &[b1, b2]).unwrap_err();
        assert!(
            matches!(err, Error::SqlExec(_)),
            "expected SqlExec error on overflow, got {err:?}"
        );
    }

    #[test]
    fn hash_join_table_uses_randomized_per_table_hash_seed() {
        let schema = arrow_schema_from_types(&[("k", DataType::VarChar, false)]);
        let rows = vec![
            vec![Value::VarChar("k0".into())],
            vec![Value::VarChar("k1".into())],
            vec![Value::VarChar("k2".into())],
            vec![Value::VarChar("k3".into())],
        ];
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let right_keys = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::VarChar,
        })];

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let t1 = HashJoinTable::build(&schema, vec![batch.clone()], &right_keys, &[false], &ctx)
            .unwrap();
        let t2 = HashJoinTable::build(&schema, vec![batch], &right_keys, &[false], &ctx).unwrap();

        assert_ne!(
            t1.key_hashes, t2.key_hashes,
            "independent HashJoinTables must use randomized hash seeds"
        );

        let mut probe_key = Vec::new();
        for (expected_idx, label) in ["k0", "k1", "k2", "k3"].iter().enumerate() {
            probe_key.clear();
            encode_join_key_value(&Value::VarChar((*label).into()), false, &mut probe_key);
            let mut m1 = Vec::new();
            let mut m2 = Vec::new();
            t1.probe_exact(&probe_key, &mut m1);
            t2.probe_exact(&probe_key, &mut m2);
            assert_eq!(m1, vec![expected_idx as u32]);
            assert_eq!(m2, vec![expected_idx as u32]);
        }
    }

    struct BatchSpyStats {
        batches: std::sync::atomic::AtomicUsize,
        max_rows: std::sync::atomic::AtomicUsize,
    }

    impl BatchSpyStats {
        fn new() -> Self {
            Self {
                batches: std::sync::atomic::AtomicUsize::new(0),
                max_rows: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn batches(&self) -> usize {
            self.batches.load(std::sync::atomic::Ordering::Relaxed)
        }

        fn max_rows(&self) -> usize {
            self.max_rows.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    struct BatchSpyOp {
        stats: Arc<BatchSpyStats>,
    }

    impl VectorizedOp for BatchSpyOp {
        type LocalState = ();

        fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
            Ok(())
        }

        fn process(
            &self,
            batch: ExecBatch,
            _local: &mut (),
            _ctx: &ExecContext<'_>,
            emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
        ) -> Result<bool> {
            self.stats
                .batches
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.stats
                .max_rows
                .fetch_max(batch.num_rows(), std::sync::atomic::Ordering::Relaxed);
            emit(batch)
        }
    }

    fn assert_grace_output(
        op: impl Fn() -> HashJoinProbeOp,
        probe: &RecordBatch,
        expected: &[Vec<Value>],
        ctx: &ExecContext<'_>,
    ) {
        use crate::exec::pipeline::{
            BoxedOp, BoxedSink, BoxedSource, LimitOffsetOp, PipelineBatchIter,
        };

        let source = || {
            BoxedSource::new(SpoolSource::from_batches(vec![ExecBatch::new(
                probe.clone(),
            )]))
        };
        let retained_files = ctx.spill_manager().active_file_count();

        let mut iter = PipelineBatchIter::new(source(), vec![BoxedOp::new(op())]);
        let mut rows = Vec::new();
        let first = iter
            .next_batch(ctx)
            .unwrap()
            .expect("first Grace output batch");
        assert!(first.num_rows() <= ctx.target_batch_size());
        assert_eq!(iter.buffered_len(), 0, "queued output after first pull");
        first.append_rows(&mut rows).unwrap();
        while let Some(batch) = iter.next_batch(ctx).unwrap() {
            assert!(batch.num_rows() <= ctx.target_batch_size());
            assert_eq!(iter.buffered_len(), 0);
            batch.append_rows(&mut rows).unwrap();
        }
        assert_eq!(rows, expected);
        assert_eq!(ctx.spill_manager().active_file_count(), retained_files);

        // Collect owned rows: a materializing `ResultSink` charges every retained batch (F-010),
        // and hundreds of tiny output batches legitimately exceed this test's 128 KiB budget.
        let pushed = Arc::new(Mutex::new(Vec::new()));
        let pipeline = Pipeline::new(
            "grace output test",
            source(),
            vec![BoxedOp::new(op())],
            BoxedSink::new(crate::exec::pipeline::spool::RowResultSink(Arc::clone(
                &pushed,
            ))),
        );
        execute_pipelines(&[pipeline], ctx).unwrap();
        let rows = std::mem::take(&mut *pushed.lock().unwrap());
        assert_eq!(rows, expected);

        let mut limited = PipelineBatchIter::new(
            source(),
            vec![
                BoxedOp::new(op()),
                BoxedOp::new(LimitOffsetOp::new(Some(1), 0)),
            ],
        );
        let mut rows = Vec::new();
        limited
            .next_batch(ctx)
            .unwrap()
            .unwrap()
            .append_rows(&mut rows)
            .unwrap();
        assert_eq!(rows, expected[..1]);
        assert_eq!(ctx.spill_manager().active_file_count(), retained_files);
        assert!(limited.next_batch(ctx).unwrap().is_none());
    }

    fn grace_test_key(data_type: DataType) -> VecExpr {
        VecExpr::Column {
            index: 0,
            name: "k".into(),
            data_type,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_hash_join(
        build: &[RecordBatch],
        probe: &RecordBatch,
        build_keys: Vec<VecExpr>,
        probe_keys: Vec<VecExpr>,
        kind: JoinKind,
        residual: Option<VecExpr>,
        combined: &SchemaRef,
        output: &SchemaRef,
        spill: bool,
        stop_after_first_output: bool,
        target_batch_size: usize,
    ) -> Result<Vec<Vec<Value>>> {
        let config = ExecutionConfig {
            target_batch_size,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
        let null_safe = vec![false; build_keys.len()];
        let state = Arc::new(HashJoinState::new(build[0].schema(), build_keys, null_safe));
        let sink = HashJoinBuildSink::new(Arc::clone(&state));
        if spill {
            for batch in build {
                sink.spill_build_batches(std::slice::from_ref(batch), &ctx)?;
            }
        } else {
            let mut local = sink.init_local(&ctx)?;
            for batch in build {
                sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)?;
            }
            sink.combine(local, &ctx)?;
        }
        sink.finalize(&ctx)?;
        assert_eq!(state.is_spilled(), spill);

        let op = HashJoinProbeOp::new(
            state,
            kind,
            probe_keys,
            residual,
            Arc::clone(combined),
            Arc::clone(output),
        );
        let mut local = op.init_local(&ctx)?;
        let mut rows = Vec::new();
        let mut emit = |batch: ExecBatch| {
            assert!(batch.num_rows() <= target_batch_size);
            batch.append_rows(&mut rows)?;
            Ok(!stop_after_first_output)
        };
        if op.process(ExecBatch::new(probe.clone()), &mut local, &ctx, &mut emit)? {
            while op.flush_next(&mut local, &ctx, &mut emit)? == FlushStatus::More {}
        }
        drop((op, local, sink));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
        Ok(rows)
    }

    #[test]
    fn grace_cross_family_join_qualifies_matches_before_finalizing_rows() {
        let left_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
        let right_schema = arrow_schema_from_types(&[
            ("ts", DataType::Timestamp, false),
            ("qualifies", DataType::Bool, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("text", DataType::VarChar, false),
            ("ts", DataType::Timestamp, true),
            ("qualifies", DataType::Bool, true),
        ]);
        let marked = arrow_schema_from_types(&[
            ("text", DataType::VarChar, false),
            ("mark", DataType::Bool, true),
        ]);
        let left = Value::VarChar("1970-01-01 00:00:00".into());
        let probe = rows_to_record_batch(&left_schema, &[vec![left.clone()]]).unwrap();
        let residual = VecExpr::Column {
            index: 2,
            name: "qualifies".into(),
            data_type: DataType::Bool,
        };

        for (qualifies, include_hit) in [
            (Value::Bool(false), false),
            (Value::Null, false),
            (Value::Null, true),
        ] {
            // Separate consume calls preserve separate fallback build blocks.
            let build: Vec<_> = [qualifies.clone(), Value::Bool(include_hit)]
                .into_iter()
                .map(|value| {
                    rows_to_record_batch(&right_schema, &[vec![Value::Timestamp(0), value]])
                        .unwrap()
                })
                .collect();
            let joined = vec![vec![left.clone(), Value::Timestamp(0), Value::Bool(true)]];
            let unmatched = vec![vec![left.clone(), Value::Null, Value::Null]];
            let left_only = vec![vec![left.clone()]];
            for kind in [
                JoinKind::Inner,
                JoinKind::Cross,
                JoinKind::Left,
                JoinKind::Single,
                JoinKind::Semi,
                JoinKind::Anti,
                JoinKind::Mark { is_in: false },
                JoinKind::Mark { is_in: true },
            ] {
                let (output, expected) = match kind {
                    JoinKind::Inner | JoinKind::Cross if !include_hit => (&combined, vec![]),
                    JoinKind::Left | JoinKind::Single if !include_hit => {
                        (&combined, unmatched.clone())
                    }
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Left | JoinKind::Single => {
                        (&combined, joined.clone())
                    }
                    JoinKind::Semi if include_hit => (&left_schema, left_only.clone()),
                    JoinKind::Anti if !include_hit => (&left_schema, left_only.clone()),
                    JoinKind::Semi | JoinKind::Anti => (&left_schema, vec![]),
                    JoinKind::Mark { is_in } => {
                        let mark = if is_in && !include_hit && qualifies == Value::Null {
                            Value::Null
                        } else {
                            Value::Bool(include_hit)
                        };
                        (&marked, vec![vec![left.clone(), mark]])
                    }
                };
                for spill in [false, true] {
                    let got = run_hash_join(
                        &build,
                        &probe,
                        vec![grace_test_key(DataType::Timestamp)],
                        vec![grace_test_key(DataType::VarChar)],
                        kind,
                        Some(residual.clone()),
                        &combined,
                        output,
                        spill,
                        false,
                        3,
                    )
                    .unwrap();
                    assert_eq!(got, expected, "{kind:?}, {qualifies:?}, spilled={spill}");
                }
            }
        }
    }

    #[test]
    fn grace_cross_family_single_checks_later_blocks_before_output() {
        let left_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
        let right_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
        let combined = arrow_schema_from_types(&[
            ("text", DataType::VarChar, false),
            ("ts", DataType::Timestamp, true),
        ]);
        let probe = rows_to_record_batch(
            &left_schema,
            &[vec![Value::VarChar("1970-01-01 00:00:00".into())]],
        )
        .unwrap();
        let right = rows_to_record_batch(&right_schema, &[vec![Value::Timestamp(0)]]).unwrap();
        for residual in [None, Some(VecExpr::Literal(Value::Bool(true)))] {
            for spill in [false, true] {
                for stop_after_first_output in [false, true] {
                    let err = run_hash_join(
                        &[right.clone(), right.clone()],
                        &probe,
                        vec![grace_test_key(DataType::Timestamp)],
                        vec![grace_test_key(DataType::VarChar)],
                        JoinKind::Single,
                        residual.clone(),
                        &combined,
                        &combined,
                        spill,
                        stop_after_first_output,
                        3,
                    )
                    .unwrap_err();
                    assert!(
                        matches!(err, Error::SqlExec(ref msg) if msg.contains("more than one row"))
                    );
                }
            }
        }
    }

    fn assert_single_join_before_early_stop(hash: bool) {
        let left_schema = arrow_schema_from_types(&[
            ("left_key", DataType::Int64, false),
            ("minimum", DataType::Int64, false),
        ]);
        let right_schema = arrow_schema_from_types(&[
            ("right_key", DataType::Int64, false),
            ("score", DataType::Int64, true),
        ]);
        let output = arrow_schema_from_types(&[
            ("left_key", DataType::Int64, false),
            ("minimum", DataType::Int64, false),
            ("right_key", DataType::Int64, true),
            ("score", DataType::Int64, true),
        ]);
        let on = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 3,
                name: "score".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(VecExpr::Column {
                index: 1,
                name: "minimum".into(),
                data_type: DataType::Int64,
            }),
        };
        let mut build_rows = vec![vec![Value::Int64(1), Value::Null]; 3000];
        build_rows[0][1] = Value::Int64(1);
        build_rows[2999][1] = Value::Int64(2);
        let build: Vec<_> = build_rows
            .chunks(1500)
            .map(|rows| rows_to_record_batch(&right_schema, rows).unwrap())
            .collect();
        for (spill, target_batch_size) in [(false, 1), (true, 1), (false, 2), (true, 2)] {
            let config = ExecutionConfig {
                target_batch_size,
                memory_limit_bytes: if spill { 128 * 1024 } else { 1024 * 1024 },
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let op = if hash {
                let state = Arc::new(HashJoinState::new(
                    Arc::clone(&right_schema),
                    vec![grace_test_key(DataType::Int64)],
                    vec![false],
                ));
                let sink = HashJoinBuildSink::new(Arc::clone(&state));
                if spill {
                    sink.spill_build_batches(&build, &ctx).unwrap();
                } else {
                    let mut local = sink.init_local(&ctx).unwrap();
                    for batch in &build {
                        sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
                            .unwrap();
                    }
                    sink.combine(local, &ctx).unwrap();
                }
                sink.finalize(&ctx).unwrap();
                assert_eq!(state.is_spilled(), spill);
                if let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() {
                    let readers = readers.acquire().unwrap();
                    let reader = readers.partitions.iter().flatten().next().unwrap();
                    assert_eq!(reader.row_count(), 3000);
                    assert!(reader.block_count() > 1);
                    let budget =
                        (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
                    // Even without payload bytes, one skew chunk cannot contain both ends.
                    assert!(estimate_hash_table_bytes(0, 3000, 1) > budget);
                }
                crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    JoinKind::Single,
                    vec![grace_test_key(DataType::Int64)],
                    Some(on.clone()),
                    Arc::clone(&output),
                    Arc::clone(&output),
                ))
            } else {
                let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&right_schema)));
                let sink = NestedLoopJoinBuildSink::new(Arc::clone(&state));
                if spill {
                    state.spill_batches(&build, &ctx).unwrap();
                } else {
                    let mut local = sink.init_local(&ctx).unwrap();
                    for batch in &build {
                        sink.consume(ExecBatch::new(batch.clone()), &mut local, &ctx)
                            .unwrap();
                    }
                    sink.combine(local, &ctx).unwrap();
                }
                sink.finalize(&ctx).unwrap();
                match state.mode().unwrap() {
                    NestedLoopJoinMode::Spilled(reader) => {
                        assert!(spill);
                        assert_eq!(reader.row_count(), build_rows.len() as u64);
                        // Bounded writes split the input batches. The two matching rows
                        // still land in the first and last blocks of the run.
                        assert!(reader.block_count() > build.len());
                        for block in 0..reader.block_count() {
                            assert!(
                                reader.retained_block_read_bytes(block).unwrap().unwrap()
                                    <= ctx.memory_manager().limit_bytes()
                            );
                        }
                    }
                    NestedLoopJoinMode::InMemory { .. } => assert!(!spill),
                }
                crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                    state,
                    JoinKind::Single,
                    Some(on.clone()),
                    Arc::clone(&output),
                    Arc::clone(&output),
                ))
            };
            let retained_files = ctx.spill_manager().active_file_count();
            let retained_bytes = ctx.memory_manager().used_bytes();
            let run = |minimums: &[i64], stop_after_output: bool| {
                let probe_rows: Vec<_> = minimums
                    .iter()
                    .map(|&minimum| vec![Value::Int64(1), Value::Int64(minimum)])
                    .collect();
                let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
                let mut local = op.0.init_local_dyn(&ctx).unwrap();
                let mut rows = Vec::new();
                let emitted_batches = std::cell::Cell::new(0);
                let mut emit = |batch: ExecBatch| {
                    assert!(batch.num_rows() <= target_batch_size);
                    emitted_batches.set(emitted_batches.get() + 1);
                    batch.append_rows(&mut rows)?;
                    Ok(!stop_after_output)
                };
                let result = (|| {
                    if op
                        .0
                        .process_dyn(ExecBatch::new(probe), &mut local, &ctx, &mut emit)?
                    {
                        loop {
                            let before = emitted_batches.get();
                            let status = op.0.flush_next_dyn(&mut local, &ctx, &mut emit);
                            assert!(emitted_batches.get() - before <= 1);
                            if status? != FlushStatus::More {
                                break;
                            }
                        }
                    }
                    Ok(())
                })();
                assert_eq!(ctx.memory_manager().used_bytes(), retained_bytes);
                assert_eq!(ctx.spill_manager().active_file_count(), retained_files);
                (result, rows)
            };

            let assert_duplicate = |(result, rows): (Result<()>, Vec<Vec<Value>>)| {
                assert!(
                    matches!(result, Err(Error::SqlExec(ref msg))
                    if msg == "scalar subquery produced more than one row"),
                    "{result:?}"
                );
                assert!(rows.is_empty());
            };
            for stop_after_output in [true, false] {
                assert_duplicate(run(&[0], stop_after_output));
            }
            let unique = vec![
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(1),
                Value::Int64(2),
            ];
            let unmatched = vec![Value::Int64(1), Value::Int64(2), Value::Null, Value::Null];
            let (result, rows) = run(&[1, 2], false);
            result.unwrap();
            assert_eq!(rows, vec![unique.clone(), unmatched]);

            if target_batch_size == 1 {
                let (result, rows) = run(&[1, 0], true);
                result.unwrap();
                assert_eq!(rows, vec![unique]);
            } else {
                assert_duplicate(run(&[1, 0], true));
            }
        }
    }

    #[test]
    fn grace_skew_single_checks_later_chunks_before_output() {
        assert_single_join_before_early_stop(true);
    }

    #[test]
    fn spilled_nested_loop_single_checks_later_blocks_before_output() {
        assert_single_join_before_early_stop(false);
    }

    #[test]
    fn grace_cross_family_join_retains_rows_before_dynamic_family_change() {
        let left_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
        let right_schema = arrow_schema_from_types(&[("timestamp_key", DataType::Bool, false)]);
        let combined = arrow_schema_from_types(&[
            ("ts", DataType::Timestamp, false),
            ("timestamp_key", DataType::Bool, false),
        ]);
        let build: Vec<_> = [true, false]
            .into_iter()
            .map(|value| rows_to_record_batch(&right_schema, &[vec![Value::Bool(value)]]).unwrap())
            .collect();
        let probe = rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0)]]).unwrap();
        let dynamic_key = VecExpr::Case {
            operand: None,
            when_then: vec![(
                grace_test_key(DataType::Bool),
                VecExpr::Literal(Value::Timestamp(0)),
            )],
            else_expr: Some(Box::new(VecExpr::Literal(Value::VarChar(
                "1970-01-02 00:00:00".into(),
            )))),
        };
        for spill in [false, true] {
            let got = run_hash_join(
                &build,
                &probe,
                vec![dynamic_key.clone()],
                vec![grace_test_key(DataType::Timestamp)],
                JoinKind::Inner,
                None,
                &combined,
                &combined,
                spill,
                false,
                1,
            )
            .unwrap();
            assert_eq!(got, vec![vec![Value::Timestamp(0), Value::Bool(true)]]);
        }
    }

    #[test]
    fn grace_cross_family_join_gates_both_sides_before_composite_comparison() {
        let left_schema = arrow_schema_from_types(&[
            ("ts", DataType::Timestamp, false),
            ("left_id", DataType::Int64, true),
        ]);
        let right_schema = arrow_schema_from_types(&[
            ("text", DataType::VarChar, false),
            ("right_id", DataType::Int64, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("ts", DataType::Timestamp, false),
            ("left_id", DataType::Int64, true),
            ("text", DataType::VarChar, true),
            ("right_id", DataType::Int64, true),
        ]);
        let id_key = VecExpr::Column {
            index: 1,
            name: "id".into(),
            data_type: DataType::Int64,
        };
        let valid = Value::VarChar("1970-01-01 00:00:00".into());
        let invalid = Value::VarChar("not a timestamp".into());

        // A later ordinary NULL excludes this build row even when the probe
        // is eligible. An invalid timestamp on an eligible row still fails.
        let build: Vec<_> = [
            vec![invalid.clone(), Value::Null],
            vec![valid.clone(), Value::Int64(1)],
        ]
        .into_iter()
        .map(|row| rows_to_record_batch(&right_schema, &[row]).unwrap())
        .collect();
        let probe =
            rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0), Value::Int64(1)]])
                .unwrap();
        let run = |build: &[RecordBatch], spill| {
            run_hash_join(
                build,
                &probe,
                vec![grace_test_key(DataType::VarChar), id_key.clone()],
                vec![grace_test_key(DataType::Timestamp), id_key.clone()],
                JoinKind::Inner,
                None,
                &combined,
                &combined,
                spill,
                false,
                1,
            )
        };
        let eligible =
            [
                rows_to_record_batch(&right_schema, &[vec![invalid.clone(), Value::Int64(1)]])
                    .unwrap(),
            ];
        for spill in [false, true] {
            assert_eq!(
                run(&build, spill).unwrap(),
                vec![vec![
                    Value::Timestamp(0),
                    Value::Int64(1),
                    valid.clone(),
                    Value::Int64(1)
                ]]
            );
            assert!(run(&eligible, spill).is_err());
        }

        // A probe that fails the NULL gate is excluded even when another
        // probe row in its batch needs the cross-family comparison.
        let reversed_combined = arrow_schema_from_types(&[
            ("text", DataType::VarChar, false),
            ("left_id", DataType::Int64, true),
            ("ts", DataType::Timestamp, true),
            ("right_id", DataType::Int64, true),
        ]);
        let probe = rows_to_record_batch(
            &right_schema,
            &[
                vec![valid.clone(), Value::Int64(1)],
                vec![invalid.clone(), Value::Null],
            ],
        )
        .unwrap();
        let build =
            [
                rows_to_record_batch(&left_schema, &[vec![Value::Timestamp(0), Value::Int64(1)]])
                    .unwrap(),
            ];
        for spill in [false, true] {
            let mut got = run_hash_join(
                &build,
                &probe,
                vec![grace_test_key(DataType::Timestamp), id_key.clone()],
                vec![grace_test_key(DataType::VarChar), id_key.clone()],
                JoinKind::Left,
                None,
                &reversed_combined,
                &reversed_combined,
                spill,
                false,
                1,
            )
            .unwrap();
            got.sort_by_key(|row| row[1] == Value::Null);
            assert_eq!(
                got,
                vec![
                    vec![
                        valid.clone(),
                        Value::Int64(1),
                        Value::Timestamp(0),
                        Value::Int64(1)
                    ],
                    vec![invalid.clone(), Value::Null, Value::Null, Value::Null],
                ]
            );
        }
    }

    #[test]
    fn grace_cross_family_exists_checks_build_rows_in_order() {
        let left_schema = arrow_schema_from_types(&[("ts", DataType::Timestamp, false)]);
        let right_schema = arrow_schema_from_types(&[("text", DataType::VarChar, false)]);
        let combined = arrow_schema_from_types(&[
            ("ts", DataType::Timestamp, false),
            ("text", DataType::VarChar, false),
        ]);
        let probe_rows = vec![vec![Value::Timestamp(0)]];
        let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
        let build: Vec<_> = ["1970-01-01 00:00:00", "not a timestamp"]
            .into_iter()
            .map(|s| {
                rows_to_record_batch(&right_schema, &[vec![Value::VarChar(s.into())]]).unwrap()
            })
            .collect();
        for (residual, target, fails) in [
            (None, 2, false),
            (Some(VecExpr::Literal(Value::Bool(true))), 1, false),
            (Some(VecExpr::Literal(Value::Bool(true))), 2, true),
        ] {
            let run = |spill| {
                run_hash_join(
                    &build,
                    &probe,
                    vec![grace_test_key(DataType::VarChar)],
                    vec![grace_test_key(DataType::Timestamp)],
                    JoinKind::Semi,
                    residual.clone(),
                    &combined,
                    &left_schema,
                    spill,
                    false,
                    target,
                )
            };
            if fails {
                assert_eq!(
                    run(true).unwrap_err().to_string(),
                    run(false).unwrap_err().to_string()
                );
            } else {
                assert_eq!(run(false).unwrap(), probe_rows);
                assert_eq!(run(true).unwrap(), probe_rows);
            }
        }
    }

    #[test]
    fn grace_duplicate_fanout_is_bounded_across_probe_paths() {
        for target in [3, 17] {
            for (right_count, kind, cross_family) in [
                (37, JoinKind::Inner, false),
                (1500, JoinKind::Left, false),
                (49, JoinKind::Inner, true),
            ] {
                let stats = AtomicExecutionStats::default();
                let cancelled = AtomicBool::new(false);
                let config = ExecutionConfig {
                    target_batch_size: target,
                    memory_limit_bytes: 128 * 1024,
                    ..ExecutionConfig::default()
                };
                let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
                let (left_type, right_type, left_key, right_key) = if cross_family {
                    (
                        DataType::VarChar,
                        DataType::Timestamp,
                        Value::VarChar("1970-01-01 00:00:00".into()),
                        Value::Timestamp(0),
                    )
                } else {
                    (
                        DataType::Int64,
                        DataType::Int64,
                        Value::Int64(1),
                        Value::Int64(1),
                    )
                };
                let left_schema = arrow_schema_from_types(&[
                    ("left_k", left_type, false),
                    ("qualifies", DataType::Bool, true),
                ]);
                let right_schema = arrow_schema_from_types(&[
                    ("right_k", right_type, false),
                    ("right_id", DataType::Int64, false),
                ]);
                let output_schema = arrow_schema_from_types(&[
                    ("left_k", left_type, false),
                    ("qualifies", DataType::Bool, true),
                    ("right_k", right_type, kind == JoinKind::Left),
                    ("right_id", DataType::Int64, kind == JoinKind::Left),
                ]);
                let mut probe_rows = vec![vec![left_key.clone(), Value::Bool(true)]];
                if kind == JoinKind::Left {
                    probe_rows.push(vec![left_key.clone(), Value::Null]);
                }
                let probe = rows_to_record_batch(&left_schema, &probe_rows).unwrap();
                let right_rows: Vec<_> = (0..right_count)
                    .map(|id| vec![right_key.clone(), Value::Int64(id)])
                    .collect();
                let right_batches: Vec<_> = right_rows
                    .chunks(128)
                    .map(|rows| rows_to_record_batch(&right_schema, rows).unwrap())
                    .collect();
                let state = Arc::new(HashJoinState::new(
                    right_schema,
                    vec![grace_test_key(right_type)],
                    vec![false],
                ));
                state
                    .spill_build_batches(&right_batches, cross_family, &ctx)
                    .unwrap();
                HashJoinBuildSink::new(Arc::clone(&state))
                    .finalize(&ctx)
                    .unwrap();

                let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
                    panic!("expected Grace build");
                };
                let readers = readers.acquire().unwrap();
                let reader = readers.partitions.iter().flatten().next().unwrap();
                let estimate = estimate_hash_table_bytes(
                    reader.file_bytes() as usize,
                    reader.row_count() as usize,
                    1,
                );
                let budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
                assert_eq!(estimate > budget, kind == JoinKind::Left);
                if kind == JoinKind::Left {
                    assert!(
                        reader.block_count() > 1,
                        "skew fixture should span build blocks"
                    );
                }
                drop(readers);

                let mut expected: Vec<_> = right_rows
                    .into_iter()
                    .map(|right_row| [probe_rows[0].clone(), right_row].concat())
                    .collect();
                if kind == JoinKind::Left {
                    expected.push(vec![left_key, Value::Null, Value::Null, Value::Null]);
                }
                assert_grace_output(
                    || {
                        HashJoinProbeOp::new(
                            Arc::clone(&state),
                            kind,
                            vec![grace_test_key(left_type)],
                            (kind == JoinKind::Left).then(|| VecExpr::Column {
                                index: 1,
                                name: "qualifies".into(),
                                data_type: DataType::Bool,
                            }),
                            Arc::clone(&output_schema),
                            Arc::clone(&output_schema),
                        )
                    },
                    &probe,
                    &expected,
                    &ctx,
                );
                drop(state);
                assert_eq!(ctx.spill_manager().active_file_count(), 0);
                assert_eq!(ctx.memory_manager().used_bytes(), 0);
            }
        }
    }

    #[test]
    fn grace_repartition_empty_child_output_is_bounded() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("id", DataType::Int64, false),
        ]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("left_id", DataType::Int64, false),
            ("right_k", DataType::Int64, true),
            ("right_id", DataType::Int64, true),
        ]);
        for target in [3, 17] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let config = ExecutionConfig {
                target_batch_size: target,
                memory_limit_bytes: 128 * 1024,
                ..ExecutionConfig::default()
            };
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let mut state = HashJoinState::new(
                Arc::clone(&schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            );
            state.hasher = PartitionHasher::from_seed(23);
            let sub_hasher = state.hasher.next_depth(1);
            let part_count = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
            let part_budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
            let child_count = choose_partition_count(part_budget);
            let mut keys = [None; 3];
            let mut encoded = Vec::new();
            for key in 0..10_000 {
                encoded.clear();
                encode_join_key_value(&Value::Int64(key), false, &mut encoded);
                if state.hasher.partition_of(&encoded, part_count) == 0 {
                    let child = sub_hasher.partition_of(&encoded, child_count);
                    if let Some(slot) = keys.get_mut(child) {
                        slot.get_or_insert(key);
                    }
                }
                if keys.iter().all(Option::is_some) {
                    break;
                }
            }
            let [first, second, empty] = keys.map(Option::unwrap);
            let state = Arc::new(state);
            let build_rows: Vec<_> = [first, second]
                .into_iter()
                .flat_map(|key| (0..620).map(move |id| vec![Value::Int64(key), Value::Int64(id)]))
                .collect();
            let build = rows_to_record_batch(&schema, &build_rows).unwrap();
            state.spill_build_batches(&[build], false, &ctx).unwrap();
            HashJoinBuildSink::new(Arc::clone(&state))
                .finalize(&ctx)
                .unwrap();

            let HashJoinMode::Spilled { readers, .. } = state.mode().unwrap() else {
                panic!("expected Grace build");
            };
            let roots = readers.acquire().unwrap();
            let reader = roots.partitions[0].as_ref().unwrap();
            assert!(
                estimate_hash_table_bytes(reader.file_bytes() as usize, build_rows.len(), 1)
                    > part_budget
            );
            drop(roots);

            let mut probe_rows: Vec<_> = (0..90)
                .map(|id| vec![Value::Int64(empty), Value::Int64(id)])
                .collect();
            let mut expected: Vec<_> = probe_rows
                .iter()
                .map(|row| [row.clone(), vec![Value::Null, Value::Null]].concat())
                .collect();
            probe_rows.push(vec![Value::Int64(first), Value::Int64(90)]);
            expected.extend(
                build_rows[..620]
                    .iter()
                    .map(|row| [probe_rows[90].clone(), row.clone()].concat()),
            );
            let probe = rows_to_record_batch(&schema, &probe_rows).unwrap();
            assert_grace_output(
                || {
                    HashJoinProbeOp::new(
                        Arc::clone(&state),
                        JoinKind::Left,
                        vec![grace_test_key(DataType::Int64)],
                        None,
                        Arc::clone(&output),
                        Arc::clone(&output),
                    )
                },
                &probe,
                &expected,
                &ctx,
            );
            drop(state);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
        }
    }

    #[test]
    fn recursive_probe_repartition_writes_from_its_workspace_under_a_competitor() {
        use std::cell::RefCell;
        use std::rc::Rc;

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("id", DataType::Int64, false),
        ]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("left_id", DataType::Int64, false),
            ("right_k", DataType::Int64, false),
            ("right_id", DataType::Int64, false),
        ]);
        for withheld in [false, true] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let config = ExecutionConfig {
                target_batch_size: 64,
                memory_limit_bytes: 128 * 1024,
                ..ExecutionConfig::default()
            };
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let mut state = HashJoinState::new(
                Arc::clone(&schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            );
            state.hasher = PartitionHasher::from_seed(23);
            let sub_hasher = state.hasher.next_depth(1);
            let part_count = choose_partition_count(ctx.memory_manager().spill_trigger_bytes());
            let part_budget = (ctx.memory_manager().spill_trigger_bytes() * 3 / 4).max(64 * 1024);
            let child_count = choose_partition_count(part_budget);
            // Three keys in root partition 0 that open three different child partitions,
            // the last without any build rows.
            let mut keys = [None; 3];
            let mut encoded = Vec::new();
            for key in 0..10_000 {
                encoded.clear();
                encode_join_key_value(&Value::Int64(key), false, &mut encoded);
                if state.hasher.partition_of(&encoded, part_count) == 0 {
                    let child = sub_hasher.partition_of(&encoded, child_count);
                    if let Some(slot) = keys.get_mut(child) {
                        slot.get_or_insert(key);
                    }
                }
                if keys.iter().all(Option::is_some) {
                    break;
                }
            }
            let [first, second, empty] = keys.map(Option::unwrap);
            let state = Arc::new(state);
            let build_rows: Vec<_> = [first, second]
                .into_iter()
                .flat_map(|key| (0..620).map(move |id| vec![Value::Int64(key), Value::Int64(id)]))
                .collect();
            let build = rows_to_record_batch(&schema, &build_rows).unwrap();
            state.spill_build_batches(&[build], false, &ctx).unwrap();
            HashJoinBuildSink::new(Arc::clone(&state))
                .finalize(&ctx)
                .unwrap();

            let probe_rows: Vec<_> = [first, empty, second, first, second, empty]
                .into_iter()
                .enumerate()
                .map(|(id, key)| vec![Value::Int64(key), Value::Int64(id as i64)])
                .collect();
            let mut expected: Vec<_> = probe_rows
                .iter()
                .flat_map(|probe| {
                    build_rows
                        .iter()
                        .filter(move |build| build[0] == probe[0])
                        .map(move |build| [probe.clone(), build.clone()].concat())
                })
                .collect();
            let ints = |row: &Vec<Value>| -> Vec<i64> {
                row.iter()
                    .map(|value| match value {
                        Value::Int64(value) => *value,
                        other => panic!("unexpected {other:?}"),
                    })
                    .collect()
            };
            expected.sort_by_key(ints);
            let probe = rows_to_record_batch(&schema, &probe_rows).unwrap();

            let memory = Arc::clone(ctx.memory_manager());
            let spill = Arc::clone(ctx.spill_manager());
            let competitor = Rc::new(RefCell::new(memory.reserve("competitor", None)));
            let events = Rc::new(RefCell::new(Vec::new()));
            let spill_before_funding = Rc::new(RefCell::new(None));
            let previous = PROBE_REPARTITION_HOOK.with(|slot| {
                let (competitor, events, files, memory, spill) = (
                    Rc::clone(&competitor),
                    Rc::clone(&events),
                    Rc::clone(&spill_before_funding),
                    Arc::clone(&memory),
                    Arc::clone(&spill),
                );
                slot.borrow_mut().replace(Box::new(move |point| {
                    events.borrow_mut().push(point);
                    let claim = match point {
                        ProbeRepartitionPoint::BeforeFunding => withheld,
                        ProbeRepartitionPoint::Funded => true,
                        ProbeRepartitionPoint::Scattered => {
                            competitor.borrow_mut().release_all();
                            false
                        }
                    };
                    if claim {
                        *files.borrow_mut() =
                            Some((spill.total_files_created(), spill.total_bytes_spilled()));
                        let mut competitor = competitor.borrow_mut();
                        competitor.try_grow(memory.available_bytes()).unwrap();
                        assert!(competitor.try_grow(1).is_err());
                    }
                })
                    as Box<dyn FnMut(ProbeRepartitionPoint)>)
            });
            assert!(previous.is_none());

            let op = HashJoinProbeOp::new(
                Arc::clone(&state),
                JoinKind::Inner,
                vec![grace_test_key(DataType::Int64)],
                None,
                Arc::clone(&output),
                Arc::clone(&output),
            );
            let mut local = op.init_local(&ctx).unwrap();
            let mut rows = Vec::new();
            let mut emit = |batch: ExecBatch| {
                batch.append_rows(&mut rows)?;
                Ok(true)
            };
            let result = op
                .process(ExecBatch::new(probe), &mut local, &ctx, &mut emit)
                .and_then(|_| {
                    while op.flush_next(&mut local, &ctx, &mut emit)? == FlushStatus::More {}
                    Ok(())
                });
            PROBE_REPARTITION_HOOK.with(|slot| slot.borrow_mut().take());
            let events = events.borrow().clone();
            if withheld {
                // The mandatory routing and write workspace is refused before the block is
                // routed or any child probe file is opened.
                assert!(
                    matches!(result, Err(Error::MemoryLimitExceeded { .. })),
                    "{result:?}"
                );
                assert_eq!(events, [ProbeRepartitionPoint::BeforeFunding]);
                assert_eq!(
                    Some((spill.total_files_created(), spill.total_bytes_spilled())),
                    *spill_before_funding.borrow()
                );
                assert!(rows.is_empty());
            } else {
                result.unwrap();
                assert!(!events.is_empty());
                assert_eq!(
                    events,
                    events
                        .chunks(3)
                        .flat_map(|_| [
                            ProbeRepartitionPoint::BeforeFunding,
                            ProbeRepartitionPoint::Funded,
                            ProbeRepartitionPoint::Scattered,
                        ])
                        .collect::<Vec<_>>()
                );
                rows.sort_by_key(ints);
                assert_eq!(rows, expected);
            }
            drop((op, local, state, competitor));
            assert_eq!(spill.active_file_count(), 0);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    /// Every sampled admission refusal and run-file write failure across the build sink,
    /// the Grace partitions and the probe either leaves the exact join result or fails
    /// cleanly: `MemoryLimitExceeded` or the write error, zero memory and zero files.
    #[test]
    fn hash_join_refusal_or_write_failure_at_each_boundary_is_exact_or_clean() {
        use std::collections::BTreeMap;

        use crate::exec::spill::memory::{
            act_at_nth_admission, record_admission_labels, refuse_nth_admission,
        };
        use crate::exec::spill::run_file::{count_run_writes, fail_run_write_after};

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("left_payload", DataType::VarChar, false),
            ("right_k", DataType::Int64, true),
            ("right_payload", DataType::VarChar, true),
        ]);
        let row = |key: i64, tag: &str| {
            vec![
                Value::Int64(key),
                Value::VarChar(format!("{tag}{key:05}{}", "x".repeat(180))),
            ]
        };
        let build: Vec<_> = (0..1200)
            .map(|i| row(i % 400, &format!("b{}", i / 400)))
            .collect();
        let probe: Vec<_> = (-60..540).map(|key| row(key, "p")).collect();
        let batches = |rows: &[Vec<Value>]| -> Vec<ExecBatch> {
            rows.chunks(100)
                .map(|chunk| ExecBatch::new(rows_to_record_batch(&schema, chunk).unwrap()))
                .collect()
        };
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        let run = |ctx: &ExecContext<'_>| -> Result<Vec<Vec<Value>>> {
            let mut state = HashJoinState::new(
                Arc::clone(&schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            );
            state.hasher = PartitionHasher::from_seed(41);
            let state = Arc::new(state);
            let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
            let mut local = sink.init_local(ctx)?;
            for batch in batches(&build) {
                sink.consume(batch, &mut local, ctx)?;
            }
            sink.combine(local, ctx)?;
            sink.finalize(ctx)?;
            let op = HashJoinProbeOp::new(
                state,
                JoinKind::Left,
                vec![grace_test_key(DataType::Int64)],
                None,
                Arc::clone(&output),
                Arc::clone(&output),
            );
            let mut local = op.init_local(ctx)?;
            let mut rows = Vec::new();
            let mut emit = |batch: ExecBatch| {
                batch.append_rows(&mut rows)?;
                Ok(true)
            };
            for batch in batches(&probe) {
                op.process(batch, &mut local, ctx, &mut emit)?;
            }
            while op.flush_next(&mut local, ctx, &mut emit)? == FlushStatus::More {}
            drop((op, local, sink));
            rows.sort_by_key(|row| format!("{row:?}"));
            Ok(rows)
        };
        let fresh = |check: &mut dyn FnMut(&ExecContext<'_>)| {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            check(&ctx);
            assert_eq!(ctx.memory_manager().used_bytes(), 0);
            assert_eq!(ctx.spill_manager().active_file_count(), 0);
        };

        let mut expected = Vec::new();
        let mut labels = Vec::new();
        let mut writes = 0;
        fresh(&mut |ctx| {
            let ((rows, recorded), count) =
                count_run_writes(|| record_admission_labels(|| run(ctx)));
            expected = rows.unwrap();
            labels = recorded;
            writes = count;
            assert!(
                ctx.stats.snapshot().bytes_spilled > 0,
                "the build must spill"
            );
        });
        assert_eq!(expected.len(), 1200 + 200);

        let mut occurrences: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (nth, label) in labels.iter().enumerate() {
            occurrences.entry(label).or_default().push(nth);
        }
        let mut selected: Vec<usize> = occurrences
            .values()
            .flat_map(|positions| {
                let last = positions.len() - 1;
                (0..8).map(move |step| positions[step * last / 7])
            })
            .collect();
        selected.sort_unstable();
        selected.dedup();
        let mut outcomes: BTreeMap<&str, [usize; 2]> = BTreeMap::new();
        for &nth in &selected {
            fresh(&mut |ctx| {
                let (result, fired) = refuse_nth_admission(nth, || run(ctx));
                assert_eq!(fired, Some(labels[nth]), "admission {nth}");
                let entry = outcomes.entry(labels[nth]).or_default();
                match result {
                    Ok(rows) => {
                        entry[0] += 1;
                        assert!(
                            rows == expected,
                            "admission {nth} ({}) changed rows",
                            labels[nth]
                        );
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => entry[1] += 1,
                    Err(error) => panic!("admission {nth} ({}): {error}", labels[nth]),
                }
            });
        }
        eprintln!("admissions={} outcomes={outcomes:?}", labels.len());

        // Writes fail from the chosen one onwards, as on a failed device.
        assert!(writes > 2);
        let mut failed = 0;
        for write in (0..writes)
            .step_by(writes.div_ceil(24).max(1))
            .chain([writes - 1])
        {
            fresh(&mut |ctx| match fail_run_write_after(write, || run(ctx)) {
                Err(error) if error.to_string().contains("injected run write failure") => {
                    failed += 1;
                }
                other => panic!("write {write}: {other:?}"),
            });
        }
        eprintln!("writes={writes} failed={failed}");

        // Cancellation just before each sampled admission ends the query with `Cancelled`
        // and releases everything, or arrives after the last check and leaves exact rows.
        let mut cancelled_runs = 0;
        for &nth in &selected {
            let stats = AtomicExecutionStats::default();
            let cancelled = Arc::new(AtomicBool::new(false));
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let flag = Arc::clone(&cancelled);
            let (result, fired) = act_at_nth_admission(
                nth,
                move || flag.store(true, AtomicOrdering::Release),
                || run(&ctx),
            );
            assert_eq!(fired, Some(labels[nth]), "admission {nth}");
            match result {
                Ok(rows) => assert!(rows == expected, "cancel at {nth} changed rows"),
                Err(Error::Cancelled) => cancelled_runs += 1,
                Err(error) => panic!("cancel at {nth} ({}): {error}", labels[nth]),
            }
            assert_eq!(ctx.memory_manager().used_bytes(), 0, "cancel at {nth}");
            assert_eq!(
                ctx.spill_manager().active_file_count(),
                0,
                "cancel at {nth}"
            );
        }
        eprintln!(
            "cancellation points={} cancelled={cancelled_runs}",
            selected.len()
        );
        assert!(cancelled_runs * 2 > selected.len());
    }

    /// A1.3.3 with four real build workers. Workers stage into one shared build under its
    /// lock, so the one-worker sweep already reaches every admission; this adds contention.
    /// Four threads start together, and one of them is refused at a sampled admission of its
    /// own, fails from a sampled run write, or cancels the query there. Whatever the
    /// interleaving, the join returns the exact rows or a clean error, every fired build
    /// refusal recovers, and nothing is left charged or on disk.
    #[test]
    fn four_build_workers_refusal_write_failure_or_cancellation_is_exact_or_clean() {
        use std::sync::Barrier;

        use crate::exec::spill::memory::{
            act_at_nth_admission, record_admission_labels, refuse_nth_admission,
        };
        use crate::exec::spill::run_file::{count_run_writes, fail_run_write_after};

        #[derive(Clone, Copy, Debug)]
        enum Fault {
            Refuse(usize),
            FailWrite(usize),
            Cancel(usize),
        }
        const WORKERS: usize = 4;

        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("payload", DataType::VarChar, false),
        ]);
        let output = arrow_schema_from_types(&[
            ("left_k", DataType::Int64, false),
            ("left_payload", DataType::VarChar, false),
            ("right_k", DataType::Int64, true),
            ("right_payload", DataType::VarChar, true),
        ]);
        let row = |key: i64, tag: &str| {
            vec![
                Value::Int64(key),
                Value::VarChar(format!("{tag}{key:05}{}", "x".repeat(180))),
            ]
        };
        let build: Vec<_> = (0..1200)
            .map(|i| row(i % 400, &format!("b{}", i / 400)))
            .collect();
        let probe: Vec<_> = (-60..540).map(|key| row(key, "p")).collect();
        let batches = |rows: &[Vec<Value>], size: usize| -> Vec<ExecBatch> {
            rows.chunks(size)
                .map(|chunk| ExecBatch::new(rows_to_record_batch(&schema, chunk).unwrap()))
                .collect()
        };
        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            target_batch_size: 64,
            ..ExecutionConfig::default()
        };
        // Returns the rows, and per worker its admission labels, run writes and fired label.
        type WorkerReport = (Vec<&'static str>, usize, Option<&'static str>);
        let run = |ctx: &ExecContext<'_>,
                   cancel: &Arc<AtomicBool>,
                   target: usize,
                   fault: Option<Fault>|
         -> (Result<Vec<Vec<Value>>>, Vec<WorkerReport>) {
            let mut state = HashJoinState::new(
                Arc::clone(&schema),
                vec![grace_test_key(DataType::Int64)],
                vec![false],
            );
            state.hasher = PartitionHasher::from_seed(41);
            let state = Arc::new(state);
            let sink = HashJoinBuildSink::new_for_plan(Arc::clone(&state), 1, false);
            let mut assigned: Vec<Vec<ExecBatch>> = (0..WORKERS).map(|_| Vec::new()).collect();
            for (index, batch) in batches(&build, 25).into_iter().enumerate() {
                assigned[index % WORKERS].push(batch);
            }
            let barrier = Barrier::new(WORKERS);
            let (sink_ref, barrier) = (&sink, &barrier);
            let joined: Vec<(Result<HashJoinBuildLocal>, WorkerReport)> =
                std::thread::scope(|scope| {
                    let handles: Vec<_> = assigned
                        .into_iter()
                        .enumerate()
                        .map(|(worker, own)| {
                            scope.spawn(move || {
                                let consume = || -> Result<HashJoinBuildLocal> {
                                    let mut local = sink_ref.init_local(ctx)?;
                                    barrier.wait();
                                    for batch in own {
                                        sink_ref.consume(batch, &mut local, ctx)?;
                                    }
                                    Ok(local)
                                };
                                let (((result, labels), writes), fired) =
                                    match (worker == target).then_some(fault).flatten() {
                                        None => (
                                            count_run_writes(|| record_admission_labels(consume)),
                                            None,
                                        ),
                                        Some(Fault::Refuse(nth)) => {
                                            let (value, fired) = refuse_nth_admission(nth, consume);
                                            (((value, Vec::new()), 0), fired)
                                        }
                                        Some(Fault::FailWrite(write)) => (
                                            ((fail_run_write_after(write, consume), Vec::new()), 0),
                                            None,
                                        ),
                                        Some(Fault::Cancel(nth)) => {
                                            let flag = Arc::clone(cancel);
                                            let (value, fired) = act_at_nth_admission(
                                                nth,
                                                move || flag.store(true, AtomicOrdering::Release),
                                                consume,
                                            );
                                            (((value, Vec::new()), 0), fired)
                                        }
                                    };
                                (result, (labels, writes, fired))
                            })
                        })
                        .collect();
                    handles.into_iter().map(|h| h.join().unwrap()).collect()
                });
            let mut reports = Vec::with_capacity(WORKERS);
            let mut locals = Vec::with_capacity(WORKERS);
            let mut first_error = None;
            for (result, report) in joined {
                reports.push(report);
                match result {
                    Ok(local) => locals.push(local),
                    Err(error) => {
                        first_error.get_or_insert(error);
                    }
                }
            }
            let rows = (|| {
                if let Some(error) = first_error {
                    return Err(error);
                }
                for local in locals {
                    sink.combine(local, ctx)?;
                }
                sink.finalize(ctx)?;
                let op = HashJoinProbeOp::new(
                    Arc::clone(&state),
                    JoinKind::Left,
                    vec![grace_test_key(DataType::Int64)],
                    None,
                    Arc::clone(&output),
                    Arc::clone(&output),
                );
                let mut local = op.init_local(ctx)?;
                let mut rows = Vec::new();
                let mut emit = |batch: ExecBatch| {
                    batch.append_rows(&mut rows)?;
                    Ok(true)
                };
                for batch in batches(&probe, 100) {
                    op.process(batch, &mut local, ctx, &mut emit)?;
                }
                while op.flush_next(&mut local, ctx, &mut emit)? == FlushStatus::More {}
                drop((op, local));
                rows.sort_by_key(|row| format!("{row:?}"));
                Ok(rows)
            })();
            drop((sink, state));
            (rows, reports)
        };
        let fresh = |fault: Option<(usize, Fault)>| {
            let stats = AtomicExecutionStats::default();
            let cancelled = Arc::new(AtomicBool::new(false));
            let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);
            let (target, fault) = fault.map_or((usize::MAX, None), |(w, f)| (w, Some(f)));
            let result = run(&ctx, &cancelled, target, fault);
            assert_eq!(ctx.memory_manager().used_bytes(), 0, "{fault:?}");
            assert_eq!(ctx.spill_manager().active_file_count(), 0, "{fault:?}");
            assert!(ctx.stats.snapshot().bytes_spilled > 0 || fault.is_some());
            result
        };

        let (rows, reports) = fresh(None);
        let expected = rows.unwrap();
        assert_eq!(expected.len(), 1200 + 200);
        let sample = |count: usize| -> Vec<usize> {
            let mut points: Vec<usize> = (0..8)
                .map(|step| step * count.saturating_sub(1) / 7)
                .collect();
            points.dedup();
            points
        };
        let (mut refused, mut recovered, mut failed_writes, mut cancelled_runs) = (0, 0, 0, 0);
        let mut runs = 0;
        for (worker, (labels, writes, _)) in reports.iter().enumerate() {
            assert!(!labels.is_empty(), "worker {worker} admitted nothing");
            for nth in sample(labels.len()) {
                runs += 1;
                let (result, reports) = fresh(Some((worker, Fault::Refuse(nth))));
                let fired = reports[worker].2;
                match result {
                    Ok(rows) => {
                        assert!(rows == expected, "refusal {nth} on worker {worker}");
                        if fired.is_some() {
                            refused += 1;
                            recovered += 1;
                        }
                    }
                    Err(error) => panic!(
                        "worker {worker} refused at {nth} ({fired:?}) ended the query: {error}"
                    ),
                }
            }
            for write in sample(*writes).into_iter().filter(|_| *writes > 0) {
                runs += 1;
                match fresh(Some((worker, Fault::FailWrite(write)))).0 {
                    Ok(rows) => assert!(rows == expected, "write {write} on worker {worker}"),
                    // A sibling that next writes to the shared partition reports the poisoned
                    // writer, which may be the error the query returns.
                    Err(error)
                        if error.to_string().contains("injected run write failure")
                            || error
                                .to_string()
                                .contains("poisoned after a prior write error") =>
                    {
                        failed_writes += 1;
                    }
                    Err(error) => panic!("write {write} on worker {worker}: {error}"),
                }
            }
            for nth in sample(labels.len()) {
                runs += 1;
                match fresh(Some((worker, Fault::Cancel(nth)))).0 {
                    Ok(rows) => assert!(rows == expected, "cancel {nth} on worker {worker}"),
                    Err(Error::Cancelled) => cancelled_runs += 1,
                    Err(error) => panic!("cancel {nth} on worker {worker}: {error}"),
                }
            }
        }
        eprintln!(
            "runs={runs} admissions={:?} writes={:?} refused={refused} recovered={recovered} \
             failed_writes={failed_writes} cancelled={cancelled_runs}",
            reports.iter().map(|r| r.0.len()).collect::<Vec<_>>(),
            reports.iter().map(|r| r.1).collect::<Vec<_>>(),
        );
        assert!(refused > 0 && failed_writes > 0 && cancelled_runs > 0);
    }

    #[test]
    fn hash_join_skewed_many_to_many_streams_and_early_stops_under_limit() {
        use crate::exec::pipeline::LimitOffsetOp;

        let l_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("l_id", DataType::Int64, false),
        ]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Int64, false),
            ("r_id", DataType::Int64, false),
        ]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("l_id", DataType::Int64, false),
            ("rk", DataType::Int64, false),
            ("r_id", DataType::Int64, false),
        ]);

        // 5,000 x 5,000 = 25,000,000 potential pairs on a single skewed key.
        let left_rows: Vec<Vec<Value>> = (0..5_000i64)
            .map(|i| vec![Value::Int64(1), Value::Int64(i)])
            .collect();
        let right_rows: Vec<Vec<Value>> = (0..5_000i64)
            .map(|i| vec![Value::Int64(1), Value::Int64(i)])
            .collect();
        let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
        let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        })];
        let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Int64,
        })];

        let state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), rk, vec![false]));
        let p_build = Pipeline::new(
            "skew_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        let spy = Arc::new(BatchSpyStats::new());
        let out_buf = Arc::new(ResultBuffer::new());
        let p_probe = Pipeline::new(
            "skew_probe",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![left_batch])),
            vec![
                crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    JoinKind::Inner,
                    lk,
                    None,
                    Arc::clone(&combined_schema),
                    Arc::clone(&combined_schema),
                )),
                crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                    stats: Arc::clone(&spy),
                }),
                crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(3), 0)),
            ],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );

        let cfg = ExecutionConfig {
            target_batch_size: 16,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_build, p_probe], &ctx).unwrap();

        let mut rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut rows).unwrap();
        }
        assert_eq!(
            rows,
            vec![
                vec![
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(0),
                ],
                vec![
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(1),
                ],
                vec![
                    Value::Int64(1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(2),
                ],
            ]
        );
        assert_eq!(
            spy.batches(),
            1,
            "HashJoinProbeOp must stop after emitting 1 chunk under LIMIT 3"
        );
        assert_eq!(spy.max_rows(), 16);
    }

    #[test]
    fn nested_loop_join_2d_tiling_and_early_stop() {
        use crate::exec::pipeline::LimitOffsetOp;

        let l_schema = arrow_schema_from_types(&[("l", DataType::Int64, false)]);
        let r_schema = arrow_schema_from_types(&[("r", DataType::Int64, false)]);
        let combined_schema =
            arrow_schema_from_types(&[("l", DataType::Int64, false), ("r", DataType::Int64, true)]);
        let mark_schema =
            arrow_schema_from_types(&[("l", DataType::Int64, false), ("m", DataType::Bool, true)]);

        let left_rows: Vec<Vec<Value>> = (0..200i64).map(|i| vec![Value::Int64(i)]).collect();
        let right_rows: Vec<Vec<Value>> = (0..200i64).map(|i| vec![Value::Int64(i)]).collect();
        let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
        let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

        let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
        let p_build = Pipeline::new(
            "nlj_2d_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![right_batch])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(&state))),
        );
        let cfg = ExecutionConfig {
            target_batch_size: 16,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        execute_pipelines(&[p_build], &ctx).unwrap();

        // 1. Inner join with n_right = 200 > target_batch_size = 16 under LIMIT 5.
        let spy = Arc::new(BatchSpyStats::new());
        let out_buf = Arc::new(ResultBuffer::new());
        let p_inner = Pipeline::new(
            "nlj_2d_inner",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                left_batch.clone(),
            ])),
            vec![
                crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                    Arc::clone(&state),
                    JoinKind::Inner,
                    None,
                    Arc::clone(&combined_schema),
                    Arc::clone(&combined_schema),
                )),
                crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                    stats: Arc::clone(&spy),
                }),
                crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(5), 0)),
            ],
            crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
        );
        execute_pipelines(&[p_inner], &ctx).unwrap();
        let mut inner_rows = Vec::new();
        for b in out_buf.take_batches() {
            b.append_rows(&mut inner_rows).unwrap();
        }
        assert_eq!(inner_rows.len(), 5);
        assert_eq!(
            spy.batches(),
            1,
            "NLJ must flush after 16 pairs and stop immediately under LIMIT 5"
        );
        assert!(spy.max_rows() <= 16);

        // 2. Left, Single, Mark { is_in: false | true } with equality predicate `l = r` on 200x200.
        let eq_on = VecExpr::from_bound(&BoundExpr::Binary {
            left: Box::new(BoundExpr::ColumnRef {
                index: 0,
                name: "l".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Eq,
            right: Box::new(BoundExpr::ColumnRef {
                index: 1,
                name: "r".into(),
                data_type: DataType::Int64,
            }),
        });
        for (kind, out_schema) in [
            (JoinKind::Left, Arc::clone(&combined_schema)),
            (JoinKind::Single, Arc::clone(&combined_schema)),
            (JoinKind::Mark { is_in: false }, Arc::clone(&mark_schema)),
            (JoinKind::Mark { is_in: true }, Arc::clone(&mark_schema)),
        ] {
            let spy = Arc::new(BatchSpyStats::new());
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "nlj_2d_kind",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![
                    crate::exec::pipeline::BoxedOp::new(NestedLoopJoinProbeOp::new(
                        Arc::clone(&state),
                        kind,
                        Some(eq_on.clone()),
                        Arc::clone(&combined_schema),
                        out_schema,
                    )),
                    crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                        stats: Arc::clone(&spy),
                    }),
                ],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let batches = out_buf.take_batches();
            let total: usize = batches.iter().map(ExecBatch::num_rows).sum();
            assert_eq!(total, 200, "unexpected total rows for {kind:?}");
            assert!(
                spy.max_rows() <= 16,
                "batch exceeded target_batch_size for {kind:?}: {}",
                spy.max_rows()
            );
            assert!(
                spy.batches() >= 13,
                "expected chunked emission for {kind:?}, got {} batches",
                spy.batches()
            );
        }
    }

    fn wide_key_batch(
        schema: &SchemaRef,
        keys: impl Iterator<Item = i64>,
        pad: usize,
    ) -> ExecBatch {
        let rows: Vec<Vec<Value>> = keys
            .map(|k| vec![Value::Int64(k), Value::VarChar("w".repeat(pad))])
            .collect();
        ExecBatch::new(rows_to_record_batch(schema, &rows).unwrap())
    }

    /// `F-014`/`F-003`: wide probe outputs are cut by bytes, not only rows, and every output
    /// carries its own charge.
    #[test]
    fn hash_join_probe_outputs_are_byte_bounded_and_charged() {
        let l_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("lp", DataType::VarChar, false),
        ]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Int64, false),
            ("rp", DataType::VarChar, false),
        ]);
        let out_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("lp", DataType::VarChar, false),
            ("rk", DataType::Int64, false),
            ("rp", DataType::VarChar, false),
        ]);
        let col = |name: &str| VecExpr::Column {
            index: 0,
            name: name.into(),
            data_type: DataType::Int64,
        };
        let cfg = ExecutionConfig {
            memory_limit_bytes: 64 * 1024 * 1024,
            target_batch_size: 4096,
            target_batch_bytes: 16 * 1024,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let budget = join_byte_budget(&ctx);
        assert_eq!(budget, 16 * 1024);

        let state = Arc::new(HashJoinState::new(
            Arc::clone(&r_schema),
            vec![col("rk")],
            vec![false],
        ));
        let build = Pipeline::new(
            "wide_hj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                wide_key_batch(&r_schema, std::iter::repeat_n(1, 4), 2048),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
        );
        execute_pipelines(&[build], &ctx).unwrap();

        for kind in [JoinKind::Inner, JoinKind::Left] {
            let op = HashJoinProbeOp::new(
                Arc::clone(&state),
                kind,
                vec![col("lk")],
                None,
                Arc::clone(&out_schema),
                Arc::clone(&out_schema),
            );
            let mut local = op.init_local(&ctx).unwrap();
            let mut outputs = Vec::new();
            op.process(
                wide_key_batch(&l_schema, std::iter::repeat_n(1, 64), 2048),
                &mut local,
                &ctx,
                &mut |out| {
                    outputs.push(out);
                    Ok(true)
                },
            )
            .unwrap();
            while op
                .flush_next(&mut local, &ctx, &mut |out| {
                    outputs.push(out);
                    Ok(true)
                })
                .unwrap()
                != FlushStatus::Done
            {}
            let total: usize = outputs.iter().map(ExecBatch::num_rows).sum();
            assert_eq!(total, 256, "{kind:?}");
            assert!(outputs.len() > 16, "{kind:?}: {} outputs", outputs.len());
            for out in &outputs {
                let bytes = crate::exec::spill::logical_exec_batch_bytes(out);
                let row = bytes / out.num_rows();
                assert!(bytes <= budget + row, "{kind:?}: {bytes} bytes > {budget}");
                assert!(out.is_charged_or_pinned(), "{kind:?}: uncharged output");
            }
            let used = ctx.memory_manager().used_bytes();
            drop(outputs);
            assert!(ctx.memory_manager().used_bytes() < used, "{kind:?}");
        }
    }

    /// Build workers share one staging area, so their combined staged bytes spill before any
    /// worker admits a batch past the spill trigger.
    #[test]
    fn hash_join_build_workers_share_staging_below_trigger() {
        let schema = arrow_schema_from_types(&[
            ("k", DataType::Int64, false),
            ("p", DataType::VarChar, false),
        ]);
        let cfg = ExecutionConfig {
            memory_limit_bytes: 512 * 1024,
            worker_threads: 2,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
        let state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![VecExpr::Column {
                index: 0,
                name: "k".into(),
                data_type: DataType::Int64,
            }],
            vec![false],
        ));
        let sink = HashJoinBuildSink::new(Arc::clone(&state));
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        std::thread::scope(|scope| {
            for worker in 0..2i64 {
                let (sink, ctx, state, schema) = (&sink, &ctx, &state, &schema);
                scope.spawn(move || {
                    let mut local = sink.init_local(ctx).unwrap();
                    for i in 0..24i64 {
                        let start = (worker * 24 + i) * 32;
                        sink.consume(
                            wide_key_batch(schema, start..start + 32, 512),
                            &mut local,
                            ctx,
                        )
                        .unwrap();
                        let staged = state.staged.lock().unwrap().bytes;
                        assert!(staged <= trigger, "staged {staged} > trigger {trigger}");
                    }
                    sink.combine(local, ctx).unwrap();
                });
            }
        });
        assert!(
            state.spilled_flag.load(AtomicOrdering::Acquire),
            "48 x 32 wide rows must exceed the trigger"
        );
        assert!(
            ctx.memory_manager().peak_bytes() <= cfg.memory_limit_bytes,
            "peak {} > limit",
            ctx.memory_manager().peak_bytes()
        );
        sink.finalize(&ctx).unwrap();
        assert!(state.is_spilled());
        drop((sink, state));
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }

    #[test]
    fn join_final_outputs_are_chunked_for_all_kinds_when_left_exceeds_target_batch_size() {
        let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
        let r_schema = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("rk", DataType::Int64, true),
        ]);
        let mark_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("mark", DataType::Bool, true),
        ]);

        // n_left = 50, right has only even keys 0, 2, ..., 28 (15 matches, 35 unmatched).
        let left_rows: Vec<Vec<Value>> = (0..50i64).map(|i| vec![Value::Int64(i)]).collect();
        let right_rows: Vec<Vec<Value>> = (0..30i64)
            .step_by(2)
            .map(|i| vec![Value::Int64(i)])
            .collect();
        let left_batch = ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap());
        let right_batch = ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap());

        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        })];
        let rk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "rk".into(),
            data_type: DataType::Int64,
        })];

        let cfg = ExecutionConfig {
            target_batch_size: 16,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        let hj_state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), rk, vec![false]));
        let p_build = Pipeline::new(
            "chunk_hj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                right_batch.clone(),
            ])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&hj_state))),
        );
        execute_pipelines(&[p_build], &ctx).unwrap();

        let cases = [
            (JoinKind::Left, Arc::clone(&combined_schema), 50usize),
            (JoinKind::Semi, Arc::clone(&l_schema), 15usize),
            (JoinKind::Anti, Arc::clone(&l_schema), 35usize),
            (JoinKind::Single, Arc::clone(&combined_schema), 50usize),
            (
                JoinKind::Mark { is_in: false },
                Arc::clone(&mark_schema),
                50usize,
            ),
            (
                JoinKind::Mark { is_in: true },
                Arc::clone(&mark_schema),
                50usize,
            ),
        ];

        for (kind, out_schema, expected_rows) in cases {
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "chunk_hj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(&hj_state),
                    kind,
                    lk.clone(),
                    None,
                    Arc::clone(&combined_schema),
                    Arc::clone(&out_schema),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_probe], &ctx).unwrap();
            let batches = out_buf.take_batches();
            let mut total = 0usize;
            for b in &batches {
                assert!(
                    b.num_rows() <= 16,
                    "HashJoin {kind:?} emitted unchunked batch of {} rows (> 16)",
                    b.num_rows()
                );
                total += b.num_rows();
            }
            assert_eq!(total, expected_rows, "HashJoin {kind:?} row count mismatch");
        }

        // Also check empty right side chunking in NestedLoopJoin for unmatched Left/Anti/Single/Mark.
        let empty_nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
        let p_empty_build = Pipeline::new(
            "chunk_empty_nlj_build",
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
            vec![],
            crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                &empty_nlj_state,
            ))),
        );
        execute_pipelines(&[p_empty_build], &ctx).unwrap();

        for (kind, out_schema, expected_rows) in [
            (JoinKind::Left, Arc::clone(&combined_schema), 50usize),
            (JoinKind::Anti, Arc::clone(&l_schema), 50usize),
            (JoinKind::Single, Arc::clone(&combined_schema), 50usize),
            (
                JoinKind::Mark { is_in: false },
                Arc::clone(&mark_schema),
                50usize,
            ),
            (
                JoinKind::Mark { is_in: true },
                Arc::clone(&mark_schema),
                50usize,
            ),
        ] {
            let out_buf = Arc::new(ResultBuffer::new());
            let p_probe = Pipeline::new(
                "chunk_empty_nlj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    NestedLoopJoinProbeOp::new(
                        Arc::clone(&empty_nlj_state),
                        kind,
                        None,
                        Arc::clone(&combined_schema),
                        out_schema,
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_probe], &ctx).unwrap();
            let batches = out_buf.take_batches();
            let mut total = 0usize;
            for b in &batches {
                assert!(
                    b.num_rows() <= 16,
                    "Empty-right NLJ {kind:?} emitted unchunked batch of {} rows (> 16)",
                    b.num_rows()
                );
                total += b.num_rows();
            }
            assert_eq!(
                total, expected_rows,
                "Empty-right NLJ {kind:?} row count mismatch"
            );
        }
    }

    #[test]
    fn index_nested_loop_join_streams_chunks_short_circuits_and_checks_single_across_chunks() {
        use crate::exec::pipeline::LimitOffsetOp;
        use crate::{ColumnDef, Database, DbConfig};

        let dir = temp_db_dir("inlj_streaming");
        let db = Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    ..DbConfig::default()
                },
            )
            .unwrap(),
        );
        let tid = db
            .create_table(
                "r",
                vec![
                    ColumnDef::new("rk", DataType::Int64, false),
                    ColumnDef::new("val", DataType::Int64, false),
                ],
            )
            .unwrap();
        let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();
        let mut w = db.begin_txn();
        for v in 0..50i64 {
            w.insert(tid, vec![Value::Int64(1), Value::Int64(v)])
                .unwrap();
        }
        w.commit().unwrap();

        let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
        let r_schema = arrow_schema_from_types(&[
            ("rk", DataType::Int64, false),
            ("val", DataType::Int64, false),
        ]);
        let combined_non_null = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
            ("val", DataType::Int64, false),
        ]);
        let output_nullable = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, true),
            ("val", DataType::Int64, true),
        ]);

        let left_batch =
            ExecBatch::new(rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)]]).unwrap());
        let lk = vec![VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        })];
        let widen_exprs = vec![
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 0,
                name: "rk".into(),
                data_type: DataType::Int64,
            }),
            VecExpr::from_bound(&BoundExpr::ColumnRef {
                index: 1,
                name: "val".into(),
                data_type: DataType::Int64,
            }),
        ];

        let txn = db.begin_owned_txn();
        let cfg = ExecutionConfig {
            target_batch_size: 8,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };

        let make_inlj = |kind: JoinKind, right_filters: Vec<VecExpr>, out_schema: SchemaRef| {
            IndexNestedLoopJoinOp::new(
                kind,
                tid,
                iid,
                vec![DataType::Int64],
                lk.clone(),
                vec![0, 1],
                false,
                Arc::clone(&r_schema),
                widen_exprs.clone(),
                vec![DataType::Int64, DataType::Int64],
                Arc::clone(&r_schema),
                right_filters,
                None,
                Arc::clone(&combined_non_null),
                out_schema,
            )
        };

        // 1. Inner + LimitOffsetOp(Some(3), 0): fetches/emits at most 1 chunk (8 rows < 50).
        {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let spy = Arc::new(BatchSpyStats::new());
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_inner_limit",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![
                    crate::exec::pipeline::BoxedOp::new(make_inlj(
                        JoinKind::Inner,
                        vec![],
                        Arc::clone(&combined_non_null),
                    )),
                    crate::exec::pipeline::BoxedOp::new(BatchSpyOp {
                        stats: Arc::clone(&spy),
                    }),
                    crate::exec::pipeline::BoxedOp::new(LimitOffsetOp::new(Some(3), 0)),
                ],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut rows).unwrap();
            }
            assert_eq!(rows.len(), 3);
            assert_eq!(spy.batches(), 1);
            assert!(spy.max_rows() <= 8);
            assert!(
                stats.snapshot().rows_scanned <= 8,
                "expected <= 8 rows scanned under LIMIT 3, got {}",
                stats.snapshot().rows_scanned
            );
        }

        // 2. Semi & Anti short-circuit on the first matching row (rows_scanned < 50).
        for (kind, expected_rows) in [(JoinKind::Semi, 1usize), (JoinKind::Anti, 0usize)] {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_semi_anti",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                    kind,
                    vec![],
                    Arc::clone(&l_schema),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let total: usize = out_buf.take_batches().iter().map(ExecBatch::num_rows).sum();
            assert_eq!(total, expected_rows);
            assert!(
                stats.snapshot().rows_scanned < 50,
                "INLJ {kind:?} must short-circuit, scanned {}",
                stats.snapshot().rows_scanned
            );
            assert_eq!(stats.snapshot().rows_scanned, 1);
        }

        // 2b. Semi with a right_filter still short-circuits after the first matching chunk.
        {
            let filter_ge_10 = VecExpr::from_bound(&BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 1,
                    name: "val".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Ge,
                right: Box::new(BoundExpr::Literal(Value::Int64(10))),
            });
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_semi_filtered",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                    JoinKind::Semi,
                    vec![filter_ge_10],
                    Arc::clone(&l_schema),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let total: usize = out_buf.take_batches().iter().map(ExecBatch::num_rows).sum();
            assert_eq!(total, 1);
            assert!(
                stats.snapshot().rows_scanned <= 16 && stats.snapshot().rows_scanned < 50,
                "filtered Semi must short-circuit after matching chunk, scanned {}",
                stats.snapshot().rows_scanned
            );
        }

        // 3. Single detects >1 match across chunk boundary (match at val=2 in chunk 1 and val=20 in chunk 3).
        {
            let filter_two_chunks = VecExpr::from_bound(&BoundExpr::Binary {
                left: Box::new(BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef {
                        index: 1,
                        name: "val".into(),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(BoundExpr::Literal(Value::Int64(2))),
                }),
                op: BinaryOp::Or,
                right: Box::new(BoundExpr::Binary {
                    left: Box::new(BoundExpr::ColumnRef {
                        index: 1,
                        name: "val".into(),
                        data_type: DataType::Int64,
                    }),
                    op: BinaryOp::Eq,
                    right: Box::new(BoundExpr::Literal(Value::Int64(20))),
                }),
            });
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_single_multi_chunk_err",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                    JoinKind::Single,
                    vec![filter_two_chunks],
                    Arc::clone(&output_nullable),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let err = execute_pipelines(&[p], &ctx).unwrap_err();
            assert!(
                matches!(err, Error::SqlExec(ref msg) if msg.contains("more than one row")),
                "expected Single >1 match SqlExec error, got {err:?}"
            );
            assert!(
                stats.snapshot().rows_scanned < 50,
                "Single error must stop immediately upon 2nd match, scanned {}",
                stats.snapshot().rows_scanned
            );
        }

        // 4. Single succeeds when exactly 1 row survives right_filters across multiple chunks.
        {
            let filter_only_20 = VecExpr::from_bound(&BoundExpr::Binary {
                left: Box::new(BoundExpr::ColumnRef {
                    index: 1,
                    name: "val".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Eq,
                right: Box::new(BoundExpr::Literal(Value::Int64(20))),
            });
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let out_buf = Arc::new(ResultBuffer::new());
            let p = Pipeline::new(
                "inlj_single_ok",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch,
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(make_inlj(
                    JoinKind::Single,
                    vec![filter_only_20],
                    Arc::clone(&output_nullable),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                assert_eq!(b.batch.schema(), output_nullable);
                b.append_rows(&mut rows).unwrap();
            }
            assert_eq!(
                rows,
                vec![vec![Value::Int64(1), Value::Int64(1), Value::Int64(20)]]
            );
        }

        txn.finish_readonly().unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn join_build_sinks_and_probe_ops_respect_cancellation() {
        use std::sync::atomic::Ordering as AtomicOrdering;

        struct CancelAfterOneOp {
            fired: AtomicBool,
        }
        impl VectorizedOp for CancelAfterOneOp {
            type LocalState = ();
            fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
                Ok(())
            }
            fn process(
                &self,
                batch: ExecBatch,
                _local: &mut (),
                ctx: &ExecContext<'_>,
                emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
            ) -> Result<bool> {
                if !self.fired.swap(true, AtomicOrdering::Relaxed) {
                    ctx.cancel();
                }
                emit(batch)
            }
        }

        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
        ]);
        let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        });
        let batch = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
        );

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();

        // 1. HashJoinBuildSink direct consume / combine / finalize cancellation
        {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![col0.clone()],
                vec![false],
            ));
            let sink = HashJoinBuildSink::new(Arc::clone(&state));
            let live_flag = AtomicBool::new(false);
            let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
            let cancel_flag = AtomicBool::new(true);
            let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

            let mut local = sink.init_local(&live_ctx).unwrap();
            assert!(matches!(
                sink.consume(batch.clone(), &mut local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
            assert!(matches!(
                sink.combine(local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert!(state.staged.lock().unwrap().batches.is_empty());
            assert!(state.mode.get().is_none());

            let mut local2 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
            sink.combine(local2, &live_ctx).unwrap();
            assert!(!state.staged.lock().unwrap().batches.is_empty());
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(state.staged.lock().unwrap().batches.is_empty());
            assert!(state.mode.get().is_none());

            // Direct HashJoinTable::build cancellation
            assert!(matches!(
                HashJoinTable::build(
                    &schema,
                    vec![batch.batch.clone()],
                    std::slice::from_ref(&col0),
                    &[false],
                    &cancel_ctx,
                ),
                Err(Error::Cancelled)
            ));
        }

        // 2. NestedLoopJoinBuildSink direct consume / combine / finalize cancellation
        {
            let state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
            let sink = NestedLoopJoinBuildSink::new(Arc::clone(&state));
            let live_flag = AtomicBool::new(false);
            let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
            let cancel_flag = AtomicBool::new(true);
            let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

            let mut local = sink.init_local(&live_ctx).unwrap();
            assert!(matches!(
                sink.consume(batch.clone(), &mut local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            sink.consume(batch.clone(), &mut local, &live_ctx).unwrap();
            assert!(matches!(
                sink.combine(local, &cancel_ctx),
                Err(Error::Cancelled)
            ));
            assert!(state.staged.lock().unwrap().is_empty());
            assert!(state.mode.get().is_none());

            let mut local2 = sink.init_local(&live_ctx).unwrap();
            sink.consume(batch.clone(), &mut local2, &live_ctx).unwrap();
            sink.combine(local2, &live_ctx).unwrap();
            assert!(matches!(sink.finalize(&cancel_ctx), Err(Error::Cancelled)));
            assert!(state.staged.lock().unwrap().is_empty());
            assert!(state.mode.get().is_none());
        }

        // 3. HashJoinProbeOp, HashJoinTable::probe_fallback_each, and NestedLoopJoinProbeOp
        {
            let live_flag = AtomicBool::new(false);
            let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live_flag);
            let cancel_flag = AtomicBool::new(true);
            let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancel_flag);

            let hj_state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![col0.clone()],
                vec![false],
            ));
            let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
            let mut local = hj_sink.init_local(&live_ctx).unwrap();
            hj_sink
                .consume(batch.clone(), &mut local, &live_ctx)
                .unwrap();
            hj_sink.combine(local, &live_ctx).unwrap();
            hj_sink.finalize(&live_ctx).unwrap();

            let hj_probe = HashJoinProbeOp::new(
                Arc::clone(&hj_state),
                JoinKind::Inner,
                vec![col0.clone()],
                None,
                Arc::clone(&combined_schema),
                Arc::clone(&combined_schema),
            );
            assert!(matches!(
                hj_probe.process(
                    batch.clone(),
                    &mut HashJoinProbeLocal::in_memory(),
                    &cancel_ctx,
                    &mut |_| Ok(true)
                ),
                Err(Error::Cancelled)
            ));

            let probe_col = col0.eval(&batch.batch, &[]).unwrap();
            assert!(matches!(
                hj_state.table().unwrap().probe_fallback_each(
                    &[probe_col],
                    0,
                    &[false],
                    &cancel_ctx,
                    |_| Ok(ProbeAction::Continue),
                ),
                Err(Error::Cancelled)
            ));

            let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
            let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
            let mut nlj_local = nlj_sink.init_local(&live_ctx).unwrap();
            nlj_sink
                .consume(batch.clone(), &mut nlj_local, &live_ctx)
                .unwrap();
            nlj_sink.combine(nlj_local, &live_ctx).unwrap();
            nlj_sink.finalize(&live_ctx).unwrap();

            let nlj_probe = NestedLoopJoinProbeOp::new(
                nlj_state,
                JoinKind::Cross,
                None,
                Arc::clone(&combined_schema),
                Arc::clone(&combined_schema),
            );
            assert!(matches!(
                nlj_probe.process(batch.clone(), &mut (), &cancel_ctx, &mut |_| Ok(true)),
                Err(Error::Cancelled)
            ));
        }

        // 4. execute_pipeline mid-run cancellation on HashJoinBuildSink and NestedLoopJoinBuildSink
        for workers in [1usize, 2] {
            let wcfg = ExecutionConfig {
                worker_threads: workers,
                ..ExecutionConfig::default()
            };

            let hj_state = Arc::new(HashJoinState::new(
                Arc::clone(&schema),
                vec![col0.clone()],
                vec![false],
            ));
            let hj_cancel = AtomicBool::new(false);
            let hj_ctx = ExecContext::for_test(&[], &wcfg, &stats, &hj_cancel);
            let p_hj = Pipeline::new(
                "hj_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                    &hj_state,
                ))),
            );
            assert!(matches!(
                crate::exec::pipeline::execute_pipeline(&p_hj, &hj_ctx),
                Err(Error::Cancelled)
            ));
            assert!(hj_state.mode.get().is_none());

            let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
            let nlj_cancel = AtomicBool::new(false);
            let nlj_ctx = ExecContext::for_test(&[], &wcfg, &stats, &nlj_cancel);
            let p_nlj = Pipeline::new(
                "nlj_mid_cancel",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    batch.clone(),
                    batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(CancelAfterOneOp {
                    fired: AtomicBool::new(false),
                })],
                crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                    &nlj_state,
                ))),
            );
            assert!(matches!(
                crate::exec::pipeline::execute_pipeline(&p_nlj, &nlj_ctx),
                Err(Error::Cancelled)
            ));
            assert!(nlj_state.mode.get().is_none());
        }
    }

    #[test]
    fn join_operators_reject_weighted_zset_batches() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
        ]);
        let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        });
        let unweighted =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap());
        let weighted = ExecBatch::with_weights(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap(),
            Int64Array::from(vec![-1i64]),
        )
        .unwrap();
        let empty_weighted = ExecBatch::with_weights(
            RecordBatch::new_empty(Arc::clone(&schema)),
            Int64Array::from(Vec::<i64>::new()),
        )
        .unwrap();

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. HashJoinBuildSink & HashJoinProbeOp
        let hj_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
        for wb in [&weighted, &empty_weighted] {
            let mut local = hj_sink.init_local(&ctx).unwrap();
            assert!(matches!(
                hj_sink.consume(wb.clone(), &mut local, &ctx),
                Err(Error::Unsupported(_))
            ));
        }
        let mut local = hj_sink.init_local(&ctx).unwrap();
        hj_sink
            .consume(unweighted.clone(), &mut local, &ctx)
            .unwrap();
        hj_sink.combine(local, &ctx).unwrap();
        hj_sink.finalize(&ctx).unwrap();

        let hj_probe = HashJoinProbeOp::new(
            hj_state,
            JoinKind::Inner,
            vec![col0.clone()],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        for wb in [&weighted, &empty_weighted] {
            assert!(matches!(
                hj_probe.process(
                    wb.clone(),
                    &mut HashJoinProbeLocal::in_memory(),
                    &ctx,
                    &mut |_| Ok(true)
                ),
                Err(Error::Unsupported(_))
            ));
        }

        // 2. NestedLoopJoinBuildSink & NestedLoopJoinProbeOp
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
        for wb in [&weighted, &empty_weighted] {
            let mut local = nlj_sink.init_local(&ctx).unwrap();
            assert!(matches!(
                nlj_sink.consume(wb.clone(), &mut local, &ctx),
                Err(Error::Unsupported(_))
            ));
        }
        let mut local = nlj_sink.init_local(&ctx).unwrap();
        nlj_sink.consume(unweighted, &mut local, &ctx).unwrap();
        nlj_sink.combine(local, &ctx).unwrap();
        nlj_sink.finalize(&ctx).unwrap();

        let nlj_probe = NestedLoopJoinProbeOp::new(
            nlj_state,
            JoinKind::Cross,
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        for wb in [&weighted, &empty_weighted] {
            assert!(matches!(
                nlj_probe.process(wb.clone(), &mut (), &ctx, &mut |_| Ok(true)),
                Err(Error::Unsupported(_))
            ));
        }

        // 3. IndexNestedLoopJoinOp
        let inlj_op = IndexNestedLoopJoinOp::new(
            JoinKind::Inner,
            TableId(1),
            IndexId(1),
            vec![DataType::Int64],
            vec![col0.clone()],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![col0],
            vec![DataType::Int64],
            Arc::clone(&schema),
            vec![],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        for wb in [&weighted, &empty_weighted] {
            assert!(matches!(
                inlj_op.process(wb.clone(), &mut (), &ctx, &mut |_| Ok(true)),
                Err(Error::Unsupported(_))
            ));
        }
    }

    #[test]
    fn join_state_unfinalized_probe_double_finalize_and_poisoned_mutex_return_errors() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
        ]);
        let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        });
        let batch = ExecBatch::new(
            rows_to_record_batch(&schema, &[vec![Value::Int64(1)], vec![Value::Int64(2)]]).unwrap(),
        );
        let empty_batch = ExecBatch::new(RecordBatch::new_empty(Arc::clone(&schema)));

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let live = AtomicBool::new(false);
        let live_ctx = ExecContext::for_test(&[], &cfg, &stats, &live);
        let cancelled = AtomicBool::new(true);
        let cancel_ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. HashJoinProbeOp before finalize (and after cancelled build) returns SqlExec instead of panicking.
        let hj_uninit = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let hj_sink_cancelled = HashJoinBuildSink::new(Arc::clone(&hj_uninit));
        assert!(matches!(
            hj_sink_cancelled.finalize(&cancel_ctx),
            Err(Error::Cancelled)
        ));
        let hj_probe_uninit = HashJoinProbeOp::new(
            Arc::clone(&hj_uninit),
            JoinKind::Inner,
            vec![col0.clone()],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        for b in [&batch, &empty_batch] {
            assert!(matches!(
                hj_probe_uninit.process(
                    b.clone(),
                    &mut HashJoinProbeLocal::in_memory(),
                    &live_ctx,
                    &mut |_| Ok(true)
                ),
                Err(Error::SqlExec(_))
            ));
        }

        // 2. HashJoinBuildSink double finalize returns SqlExec instead of silently dropping.
        let hj_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let hj_sink = HashJoinBuildSink::new(Arc::clone(&hj_state));
        let mut hj_local = hj_sink.init_local(&live_ctx).unwrap();
        hj_sink
            .consume(batch.clone(), &mut hj_local, &live_ctx)
            .unwrap();
        hj_sink.combine(hj_local, &live_ctx).unwrap();
        hj_sink.finalize(&live_ctx).unwrap();
        assert!(matches!(
            hj_sink.finalize(&live_ctx),
            Err(Error::SqlExec(_))
        ));

        // 3. NestedLoopJoinProbeOp before finalize (and after cancelled build) returns SqlExec instead of panicking.
        let nlj_uninit = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_sink_cancelled = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_uninit));
        assert!(matches!(
            nlj_sink_cancelled.finalize(&cancel_ctx),
            Err(Error::Cancelled)
        ));
        let nlj_probe_uninit = NestedLoopJoinProbeOp::new(
            Arc::clone(&nlj_uninit),
            JoinKind::Cross,
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        for b in [&batch, &empty_batch] {
            assert!(matches!(
                nlj_probe_uninit.process(b.clone(), &mut (), &live_ctx, &mut |_| Ok(true)),
                Err(Error::SqlExec(_))
            ));
        }

        // 4. NestedLoopJoinBuildSink double finalize returns SqlExec instead of silently dropping.
        let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_sink = NestedLoopJoinBuildSink::new(Arc::clone(&nlj_state));
        let mut nlj_local = nlj_sink.init_local(&live_ctx).unwrap();
        nlj_sink
            .consume(batch.clone(), &mut nlj_local, &live_ctx)
            .unwrap();
        nlj_sink.combine(nlj_local, &live_ctx).unwrap();
        nlj_sink.finalize(&live_ctx).unwrap();
        assert!(matches!(
            nlj_sink.finalize(&live_ctx),
            Err(Error::SqlExec(_))
        ));

        // 5. Poisoned staging mutex returns SqlExec error instead of panicking.
        let hj_poisoned = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0],
            vec![false],
        ));
        let hj_p_clone = Arc::clone(&hj_poisoned);
        let _ = std::thread::spawn(move || {
            let _guard = hj_p_clone.staged.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        let hj_poison_sink = HashJoinBuildSink::new(hj_poisoned);
        assert!(matches!(
            hj_poison_sink.combine(
                HashJoinBuildLocal {
                    template: live_ctx.reserve_memory("test"),
                },
                &live_ctx,
            ),
            Err(Error::SqlExec(_))
        ));
        assert!(matches!(
            hj_poison_sink.finalize(&live_ctx),
            Err(Error::SqlExec(_))
        ));

        let nlj_poisoned = Arc::new(NestedLoopJoinState::new(Arc::clone(&schema)));
        let nlj_p_clone = Arc::clone(&nlj_poisoned);
        let _ = std::thread::spawn(move || {
            let _guard = nlj_p_clone.staged.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        let nlj_poison_sink = NestedLoopJoinBuildSink::new(nlj_poisoned);
        assert!(matches!(
            nlj_poison_sink.combine(
                {
                    let template = live_ctx.reserve_memory("test");
                    let staged = StagedBatch::prepare_strict(batch, &template).unwrap().0;
                    NestedLoopJoinBuildLocal {
                        staged_bytes: staged.reserved_bytes(),
                        staged: vec![staged],
                        template,
                    }
                },
                &live_ctx,
            ),
            Err(Error::SqlExec(_))
        ));
        assert!(matches!(
            nlj_poison_sink.finalize(&live_ctx),
            Err(Error::SqlExec(_))
        ));
    }

    #[test]
    fn join_operators_validate_key_and_inlj_invariants() {
        let schema = arrow_schema_from_types(&[("k", DataType::Int64, false)]);
        let combined_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, false),
            ("rk", DataType::Int64, false),
        ]);
        let col0 = VecExpr::from_bound(&BoundExpr::ColumnRef {
            index: 0,
            name: "k".into(),
            data_type: DataType::Int64,
        });
        let batch =
            ExecBatch::new(rows_to_record_batch(&schema, &[vec![Value::Int64(1)]]).unwrap());

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. HashJoinBuildSink with right_keys.len() != null_safe.len() returns InvalidSchema.
        let bad_build_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone(), col0.clone()],
            vec![false],
        ));
        let bad_build_sink = HashJoinBuildSink::new(Arc::clone(&bad_build_state));
        assert!(matches!(
            bad_build_sink.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            bad_build_sink.finalize(&ctx),
            Err(Error::InvalidSchema(_))
        ));

        // 2. HashJoinProbeOp with left_keys.len() != state.right_keys.len() returns InvalidSchema (no panic).
        let good_state = Arc::new(HashJoinState::new(
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![false],
        ));
        let good_sink = HashJoinBuildSink::new(Arc::clone(&good_state));
        let mut local = good_sink.init_local(&ctx).unwrap();
        good_sink.consume(batch.clone(), &mut local, &ctx).unwrap();
        good_sink.combine(local, &ctx).unwrap();
        good_sink.finalize(&ctx).unwrap();

        let bad_probe = HashJoinProbeOp::new(
            Arc::clone(&good_state),
            JoinKind::Inner,
            vec![col0.clone(), col0.clone()],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            bad_probe.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            bad_probe.process(
                batch.clone(),
                &mut HashJoinProbeLocal::in_memory(),
                &ctx,
                &mut |_| Ok(true)
            ),
            Err(Error::InvalidSchema(_))
        ));

        // Also check probe_fallback_each rejects mismatched key counts.
        let probe_col = col0.eval(&batch.batch, &[]).unwrap();
        assert!(matches!(
            good_state.table().unwrap().probe_fallback_each(
                &[probe_col.clone(), probe_col],
                0,
                &[false],
                &ctx,
                |_| Ok(ProbeAction::Continue),
            ),
            Err(Error::InvalidSchema(_))
        ));

        // 3. IndexNestedLoopJoinOp rejects JoinKind::Mark { is_in: true } with Unsupported.
        let mark_in_op = IndexNestedLoopJoinOp::new(
            JoinKind::Mark { is_in: true },
            TableId(1),
            IndexId(1),
            vec![DataType::Int64],
            vec![col0.clone()],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![DataType::Int64],
            Arc::clone(&schema),
            vec![],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            mark_in_op.init_local(&ctx),
            Err(Error::Unsupported(_))
        ));
        assert!(matches!(
            mark_in_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
            Err(Error::Unsupported(_))
        ));

        // 4. IndexNestedLoopJoinOp rejects empty key_col_types with InvalidSchema.
        let empty_keys_op = IndexNestedLoopJoinOp::new(
            JoinKind::Inner,
            TableId(1),
            IndexId(1),
            vec![],
            vec![],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![DataType::Int64],
            Arc::clone(&schema),
            vec![],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            empty_keys_op.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            empty_keys_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
            Err(Error::InvalidSchema(_))
        ));

        // 5. IndexNestedLoopJoinOp rejects mismatched key_col_types / probe_exprs with InvalidSchema.
        let mismatched_probe_op = IndexNestedLoopJoinOp::new(
            JoinKind::Inner,
            TableId(1),
            IndexId(1),
            vec![DataType::Int64, DataType::Int64],
            vec![col0.clone()],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![col0.clone()],
            vec![DataType::Int64],
            Arc::clone(&schema),
            vec![],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            mismatched_probe_op.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            mismatched_probe_op.process(batch.clone(), &mut (), &ctx, &mut |_| Ok(true)),
            Err(Error::InvalidSchema(_))
        ));

        // 6. IndexNestedLoopJoinOp rejects mismatched right_widen_exprs / right_output_types with InvalidSchema.
        let mismatched_widen_op = IndexNestedLoopJoinOp::new(
            JoinKind::Inner,
            TableId(1),
            IndexId(1),
            vec![DataType::Int64],
            vec![col0.clone()],
            vec![0],
            false,
            Arc::clone(&schema),
            vec![col0],
            vec![DataType::Int64, DataType::Int64],
            Arc::clone(&schema),
            vec![],
            None,
            Arc::clone(&combined_schema),
            Arc::clone(&combined_schema),
        );
        assert!(matches!(
            mismatched_widen_op.init_local(&ctx),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            mismatched_widen_op.process(batch, &mut (), &ctx, &mut |_| Ok(true)),
            Err(Error::InvalidSchema(_))
        ));
    }

    #[test]
    fn hash_join_numeric_total_cmp_signed_zero_nan_u64_max_and_cross_single_errors() {
        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. Cross-numeric float/int total_cmp edge cases verified against `sql_compare`:
        //    - `-0.0` vs `+0.0` must NOT match (and `UInt64(0)` matches `+0.0` but NOT `-0.0`)
        //    - `Float32(NaN)` vs `Float64(NaN)` matches iff `sql_compare == Equal`
        //    - `-NaN` vs `+NaN` must NOT match
        //    - `u64::MAX` vs `u64::MAX as f64` (`2^64`) must NOT falsely match
        assert_ne!(
            sql_compare(&Value::Float64(-0.0), &Value::Float64(0.0)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_ne!(
            sql_compare(&Value::UInt64(0), &Value::Float64(-0.0)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            sql_compare(&Value::UInt64(0), &Value::Float64(0.0)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            sql_compare(&Value::Float32(f32::NAN), &Value::Float64(f64::NAN)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_ne!(
            sql_compare(&Value::Float32(-f32::NAN), &Value::Float64(f64::NAN)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_eq!(
            sql_compare(&Value::Float32(-f32::NAN), &Value::Float64(-f64::NAN)).unwrap(),
            Some(Ordering::Equal)
        );
        assert_ne!(
            sql_compare(&Value::UInt64(u64::MAX), &Value::Float64(u64::MAX as f64)).unwrap(),
            Some(Ordering::Equal)
        );

        // 1a. Float32 left vs Float64 right: -0.0, +0.0, -NaN, +NaN
        {
            let l_schema = arrow_schema_from_types(&[
                ("lid", DataType::Int64, false),
                ("lk", DataType::Float32, true),
            ]);
            let r_schema = arrow_schema_from_types(&[
                ("rid", DataType::Int64, false),
                ("rk", DataType::Float64, true),
            ]);
            let combined = arrow_schema_from_types(&[
                ("lid", DataType::Int64, false),
                ("lk", DataType::Float32, true),
                ("rid", DataType::Int64, false),
                ("rk", DataType::Float64, true),
            ]);
            let left_rows = vec![
                vec![Value::Int64(1), Value::Float32(-0.0)],
                vec![Value::Int64(2), Value::Float32(0.0)],
                vec![Value::Int64(3), Value::Float32(f32::NAN)],
                vec![Value::Int64(4), Value::Float32(-f32::NAN)],
            ];
            let right_rows = vec![
                vec![Value::Int64(10), Value::Float64(0.0)],
                vec![Value::Int64(20), Value::Float64(-0.0)],
                vec![Value::Int64(30), Value::Float64(f64::NAN)],
                vec![Value::Int64(40), Value::Float64(-f64::NAN)],
            ];
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                vec![VecExpr::Column {
                    index: 1,
                    name: "rk".into(),
                    data_type: DataType::Float64,
                }],
                vec![false],
            ));
            let p_b = Pipeline::new(
                "f32_f64_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap()),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_p = Pipeline::new(
                "f32_f64_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap()),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    JoinKind::Inner,
                    vec![VecExpr::Column {
                        index: 1,
                        name: "lk".into(),
                        data_type: DataType::Float32,
                    }],
                    None,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_b, p_p], &ctx).unwrap();
            let mut got = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut got).unwrap();
            }
            let pairs: Vec<(i64, i64)> = got
                .iter()
                .map(|r| match (&r[0], &r[2]) {
                    (Value::Int64(l), Value::Int64(ri)) => (*l, *ri),
                    _ => unreachable!(),
                })
                .collect();
            // Exact total_cmp matches: (-0.0 == -0.0), (+0.0 == +0.0), (+NaN == +NaN), (-NaN == -NaN).
            assert_eq!(pairs, vec![(1, 20), (2, 10), (3, 30), (4, 40)]);
        }

        // 1b. UInt64 left vs Float64 right: 0 vs -0.0/+0.0, u64::MAX vs u64::MAX as f64, 2^53 vs 2^53+1
        {
            let l_schema = arrow_schema_from_types(&[
                ("lid", DataType::Int64, false),
                ("lk", DataType::UInt64, true),
            ]);
            let r_schema = arrow_schema_from_types(&[
                ("rid", DataType::Int64, false),
                ("rk", DataType::Float64, true),
            ]);
            let combined = arrow_schema_from_types(&[
                ("lid", DataType::Int64, false),
                ("lk", DataType::UInt64, true),
                ("rid", DataType::Int64, false),
                ("rk", DataType::Float64, true),
            ]);
            let exact_pow53 = 1u64 << 53;
            let left_rows = vec![
                vec![Value::Int64(1), Value::UInt64(0)],
                vec![Value::Int64(2), Value::UInt64(u64::MAX)],
                vec![Value::Int64(3), Value::UInt64(exact_pow53)],
                vec![Value::Int64(4), Value::UInt64(exact_pow53 + 1)],
            ];
            let right_rows = vec![
                vec![Value::Int64(10), Value::Float64(-0.0)],
                vec![Value::Int64(11), Value::Float64(0.0)],
                vec![Value::Int64(20), Value::Float64(u64::MAX as f64)],
                vec![Value::Int64(30), Value::Float64(exact_pow53 as f64)],
            ];
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                vec![VecExpr::Column {
                    index: 1,
                    name: "rk".into(),
                    data_type: DataType::Float64,
                }],
                vec![false],
            ));
            let p_b = Pipeline::new(
                "u64_f64_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ExecBatch::new(rows_to_record_batch(&r_schema, &right_rows).unwrap()),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_p = Pipeline::new(
                "u64_f64_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ExecBatch::new(rows_to_record_batch(&l_schema, &left_rows).unwrap()),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    JoinKind::Inner,
                    vec![VecExpr::Column {
                        index: 1,
                        name: "lk".into(),
                        data_type: DataType::UInt64,
                    }],
                    None,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_b, p_p], &ctx).unwrap();
            let mut got = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut got).unwrap();
            }
            assert_eq!(
                got,
                vec![
                    vec![
                        Value::Int64(1),
                        Value::UInt64(0),
                        Value::Int64(11),
                        Value::Float64(0.0),
                    ],
                    vec![
                        Value::Int64(3),
                        Value::UInt64(exact_pow53),
                        Value::Int64(30),
                        Value::Float64(exact_pow53 as f64),
                    ],
                ]
            );
        }

        // 2. Cross join exact rows on both HashJoin (0 keys) and NestedLoopJoin
        {
            let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
            let r_schema = arrow_schema_from_types(&[("rk", DataType::VarChar, true)]);
            let combined = arrow_schema_from_types(&[
                ("lk", DataType::Int64, true),
                ("rk", DataType::VarChar, true),
            ]);
            let l_batch = ExecBatch::new(
                rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)], vec![Value::Null]])
                    .unwrap(),
            );
            let r_batch = ExecBatch::new(
                rows_to_record_batch(
                    &r_schema,
                    &[vec![Value::VarChar("x".into())], vec![Value::Null]],
                )
                .unwrap(),
            );
            let expected_cross = vec![
                vec![Value::Int64(1), Value::VarChar("x".into())],
                vec![Value::Int64(1), Value::Null],
                vec![Value::Null, Value::VarChar("x".into())],
                vec![Value::Null, Value::Null],
            ];

            // HashJoin Cross (0 equi keys)
            let hj_state = Arc::new(HashJoinState::new(Arc::clone(&r_schema), vec![], vec![]));
            let p_hb = Pipeline::new(
                "hj_cross_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    r_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                    &hj_state,
                ))),
            );
            let hj_buf = Arc::new(ResultBuffer::new());
            let p_hp = Pipeline::new(
                "hj_cross_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    l_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    hj_state,
                    JoinKind::Cross,
                    vec![],
                    None,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&hj_buf))),
            );
            execute_pipelines(&[p_hb, p_hp], &ctx).unwrap();
            let mut hj_rows = Vec::new();
            for b in hj_buf.take_batches() {
                b.append_rows(&mut hj_rows).unwrap();
            }
            assert_eq!(hj_rows, expected_cross);

            // NestedLoopJoin Cross
            let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
            let p_nb = Pipeline::new(
                "nlj_cross_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![r_batch])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                    &nlj_state,
                ))),
            );
            let nlj_buf = Arc::new(ResultBuffer::new());
            let p_np = Pipeline::new(
                "nlj_cross_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![l_batch])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    NestedLoopJoinProbeOp::new(
                        nlj_state,
                        JoinKind::Cross,
                        None,
                        Arc::clone(&combined),
                        Arc::clone(&combined),
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&nlj_buf))),
            );
            execute_pipelines(&[p_nb, p_np], &ctx).unwrap();
            let mut nlj_rows = Vec::new();
            for b in nlj_buf.take_batches() {
                b.append_rows(&mut nlj_rows).unwrap();
            }
            assert_eq!(nlj_rows, expected_cross);
        }

        // 3. Single > 1 match error on BOTH HashJoin and NestedLoopJoin (with and without residual)
        {
            let l_schema = arrow_schema_from_types(&[("lk", DataType::Int64, false)]);
            let r_schema = arrow_schema_from_types(&[
                ("rk", DataType::Int64, false),
                ("rv", DataType::Int64, false),
            ]);
            let combined = arrow_schema_from_types(&[
                ("lk", DataType::Int64, false),
                ("rk", DataType::Int64, true),
                ("rv", DataType::Int64, true),
            ]);
            let l_batch =
                ExecBatch::new(rows_to_record_batch(&l_schema, &[vec![Value::Int64(1)]]).unwrap());
            let r_batch = ExecBatch::new(
                rows_to_record_batch(
                    &r_schema,
                    &[
                        vec![Value::Int64(1), Value::Int64(10)],
                        vec![Value::Int64(1), Value::Int64(20)],
                    ],
                )
                .unwrap(),
            );
            let residual_gt_0 = VecExpr::Binary {
                left: Box::new(VecExpr::Column {
                    index: 2,
                    name: "rv".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Gt,
                right: Box::new(VecExpr::Literal(Value::Int64(0))),
            };
            let eq_on = VecExpr::Binary {
                left: Box::new(VecExpr::Column {
                    index: 0,
                    name: "lk".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Eq,
                right: Box::new(VecExpr::Column {
                    index: 1,
                    name: "rk".into(),
                    data_type: DataType::Int64,
                }),
            };

            // HashJoin Single (>1 match without residual and with residual)
            for residual in [None, Some(residual_gt_0.clone())] {
                let hj_state = Arc::new(HashJoinState::new(
                    Arc::clone(&r_schema),
                    vec![VecExpr::Column {
                        index: 0,
                        name: "rk".into(),
                        data_type: DataType::Int64,
                    }],
                    vec![false],
                ));
                let p_b = Pipeline::new(
                    "hj_single_err_b",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        r_batch.clone(),
                    ])),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                        &hj_state,
                    ))),
                );
                let p_p = Pipeline::new(
                    "hj_single_err_p",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        l_batch.clone(),
                    ])),
                    vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                        hj_state,
                        JoinKind::Single,
                        vec![VecExpr::Column {
                            index: 0,
                            name: "lk".into(),
                            data_type: DataType::Int64,
                        }],
                        residual,
                        Arc::clone(&combined),
                        Arc::clone(&combined),
                    ))],
                    crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::new(
                        ResultBuffer::new(),
                    ))),
                );
                let err = execute_pipelines(&[p_b, p_p], &ctx).unwrap_err();
                assert!(
                    matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")),
                    "expected HashJoin Single >1 match error, got {err:?}"
                );
            }

            // NestedLoopJoin Single (>1 match without ON and with ON)
            for on_expr in [None, Some(eq_on)] {
                let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&r_schema)));
                let p_b = Pipeline::new(
                    "nlj_single_err_b",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        r_batch.clone(),
                    ])),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(
                        Arc::clone(&nlj_state),
                    )),
                );
                let p_p = Pipeline::new(
                    "nlj_single_err_p",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        l_batch.clone(),
                    ])),
                    vec![crate::exec::pipeline::BoxedOp::new(
                        NestedLoopJoinProbeOp::new(
                            nlj_state,
                            JoinKind::Single,
                            on_expr,
                            Arc::clone(&combined),
                            Arc::clone(&combined),
                        ),
                    )],
                    crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::new(
                        ResultBuffer::new(),
                    ))),
                );
                let err = execute_pipelines(&[p_b, p_p], &ctx).unwrap_err();
                assert!(
                    matches!(err, Error::SqlExec(ref m) if m.contains("more than one row")),
                    "expected NestedLoopJoin Single >1 match error, got {err:?}"
                );
            }
        }
    }

    #[test]
    fn hash_join_timestamp_varchar_cross_family_fallback_and_empty_mark_in_null() {
        use crate::sql::types::parse_timestamp_micros;

        let cfg = ExecutionConfig::default();
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);

        // 1. Timestamp vs VarChar cross-family join exercising `HashJoinTable::probe_fallback_each`.
        let ts1 = parse_timestamp_micros("2024-01-02 03:04:05").unwrap();
        let ts2 = parse_timestamp_micros("2025-06-07 08:09:10").unwrap();
        let l_schema = arrow_schema_from_types(&[("ls", DataType::VarChar, true)]);
        let r_schema = arrow_schema_from_types(&[
            ("rt", DataType::Timestamp, true),
            ("tag", DataType::VarChar, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("ls", DataType::VarChar, true),
            ("rt", DataType::Timestamp, true),
            ("tag", DataType::VarChar, true),
        ]);
        let l_batch = ExecBatch::new(
            rows_to_record_batch(
                &l_schema,
                &[
                    vec![Value::VarChar("2024-01-02 03:04:05".into())],
                    vec![Value::VarChar("1999-12-31 23:59:59".into())],
                    vec![Value::Null],
                ],
            )
            .unwrap(),
        );
        let r_batch = ExecBatch::new(
            rows_to_record_batch(
                &r_schema,
                &[
                    vec![Value::Timestamp(ts1), Value::VarChar("hit".into())],
                    vec![Value::Timestamp(ts2), Value::VarChar("miss".into())],
                    vec![Value::Null, Value::VarChar("nil".into())],
                ],
            )
            .unwrap(),
        );
        let lk = vec![VecExpr::Column {
            index: 0,
            name: "ls".into(),
            data_type: DataType::VarChar,
        }];
        let rk = vec![VecExpr::Column {
            index: 0,
            name: "rt".into(),
            data_type: DataType::Timestamp,
        }];

        for (null_safe, expected_inner) in [
            (
                false,
                vec![vec![
                    Value::VarChar("2024-01-02 03:04:05".into()),
                    Value::Timestamp(ts1),
                    Value::VarChar("hit".into()),
                ]],
            ),
            (
                true,
                vec![
                    vec![
                        Value::VarChar("2024-01-02 03:04:05".into()),
                        Value::Timestamp(ts1),
                        Value::VarChar("hit".into()),
                    ],
                    vec![Value::Null, Value::Null, Value::VarChar("nil".into())],
                ],
            ),
        ] {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                rk.clone(),
                vec![null_safe],
            ));
            let p_b = Pipeline::new(
                "ts_vc_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    r_batch.clone(),
                ])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_p = Pipeline::new(
                "ts_vc_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    l_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(&state),
                    JoinKind::Inner,
                    lk.clone(),
                    None,
                    Arc::clone(&combined),
                    Arc::clone(&combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_b, p_p], &ctx).unwrap();
            // Confirm families are indeed incompatible so `probe_fallback_each` was taken.
            assert!(
                !state
                    .table()
                    .unwrap()
                    .has_compatible_families(&[Some(KeyFamily::Other(DataType::VarChar))])
            );
            let mut got = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut got).unwrap();
            }
            assert_eq!(got, expected_inner);
        }

        // Also test Left join on Timestamp(probe) vs VarChar(build).
        {
            let rev_combined = arrow_schema_from_types(&[
                ("rt", DataType::Timestamp, true),
                ("tag", DataType::VarChar, true),
                ("ls", DataType::VarChar, true),
            ]);
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&l_schema),
                lk.clone(),
                vec![false],
            ));
            let p_b = Pipeline::new(
                "vc_ts_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![l_batch])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_p = Pipeline::new(
                "vc_ts_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![r_batch])),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    JoinKind::Left,
                    rk,
                    None,
                    Arc::clone(&rev_combined),
                    Arc::clone(&rev_combined),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p_b, p_p], &ctx).unwrap();
            let mut got = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut got).unwrap();
            }
            assert_eq!(
                got,
                vec![
                    vec![
                        Value::Timestamp(ts1),
                        Value::VarChar("hit".into()),
                        Value::VarChar("2024-01-02 03:04:05".into()),
                    ],
                    vec![
                        Value::Timestamp(ts2),
                        Value::VarChar("miss".into()),
                        Value::Null
                    ],
                    vec![Value::Null, Value::VarChar("nil".into()), Value::Null],
                ]
            );
        }

        // 2. Mark { is_in: true } on EMPTY build side with a NULL left key -> must return `Some(false)`, NOT `NULL`!
        {
            let ml_schema = arrow_schema_from_types(&[("lk", DataType::Int64, true)]);
            let mr_schema = arrow_schema_from_types(&[("rk", DataType::Int64, true)]);
            let m_combined = arrow_schema_from_types(&[
                ("lk", DataType::Int64, true),
                ("rk", DataType::Int64, true),
            ]);
            let m_out = arrow_schema_from_types(&[
                ("lk", DataType::Int64, true),
                ("mark", DataType::Bool, true),
            ]);
            let ml_batch = ExecBatch::new(
                rows_to_record_batch(&ml_schema, &[vec![Value::Int64(1)], vec![Value::Null]])
                    .unwrap(),
            );
            let eq_on = VecExpr::Binary {
                left: Box::new(VecExpr::Column {
                    index: 0,
                    name: "lk".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Eq,
                right: Box::new(VecExpr::Column {
                    index: 1,
                    name: "rk".into(),
                    data_type: DataType::Int64,
                }),
            };
            let expected = vec![
                vec![Value::Int64(1), Value::Bool(false)],
                vec![Value::Null, Value::Bool(false)],
            ];

            // NestedLoopJoin empty right
            let nlj_state = Arc::new(NestedLoopJoinState::new(Arc::clone(&mr_schema)));
            let p_nb = Pipeline::new(
                "empty_mark_in_nlj_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(NestedLoopJoinBuildSink::new(Arc::clone(
                    &nlj_state,
                ))),
            );
            let nlj_buf = Arc::new(ResultBuffer::new());
            let p_np = Pipeline::new(
                "empty_mark_in_nlj_p",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    ml_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(
                    NestedLoopJoinProbeOp::new(
                        nlj_state,
                        JoinKind::Mark { is_in: true },
                        Some(eq_on.clone()),
                        Arc::clone(&m_combined),
                        Arc::clone(&m_out),
                    ),
                )],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&nlj_buf))),
            );
            execute_pipelines(&[p_nb, p_np], &ctx).unwrap();
            let mut nlj_rows = Vec::new();
            for b in nlj_buf.take_batches() {
                b.append_rows(&mut nlj_rows).unwrap();
            }
            assert_eq!(nlj_rows, expected);

            // HashJoin empty right (both without and with residual_on)
            for residual in [None, Some(eq_on)] {
                let hj_state = Arc::new(HashJoinState::new(
                    Arc::clone(&mr_schema),
                    vec![VecExpr::Column {
                        index: 0,
                        name: "rk".into(),
                        data_type: DataType::Int64,
                    }],
                    vec![false],
                ));
                let p_hb = Pipeline::new(
                    "empty_mark_in_hj_b",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![])),
                    vec![],
                    crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(
                        &hj_state,
                    ))),
                );
                let hj_buf = Arc::new(ResultBuffer::new());
                let p_hp = Pipeline::new(
                    "empty_mark_in_hj_p",
                    crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                        ml_batch.clone(),
                    ])),
                    vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                        hj_state,
                        JoinKind::Mark { is_in: true },
                        vec![VecExpr::Column {
                            index: 0,
                            name: "lk".into(),
                            data_type: DataType::Int64,
                        }],
                        residual,
                        Arc::clone(&m_combined),
                        Arc::clone(&m_out),
                    ))],
                    crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&hj_buf))),
                );
                execute_pipelines(&[p_hb, p_hp], &ctx).unwrap();
                let mut hj_rows = Vec::new();
                for b in hj_buf.take_batches() {
                    b.append_rows(&mut hj_rows).unwrap();
                }
                assert_eq!(hj_rows, expected);
            }
        }
    }

    #[test]
    fn hash_join_parallel_workers_match_single_thread_across_join_kinds() {
        use crate::types::OrdValue;

        let l_schema = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::Int64, true),
        ]);
        let r_schema = arrow_schema_from_types(&[
            ("rid", DataType::Int64, false),
            ("rk", DataType::Int64, true),
        ]);
        let combined = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::Int64, true),
            ("rid", DataType::Int64, true),
            ("rk", DataType::Int64, true),
        ]);
        let mark_schema = arrow_schema_from_types(&[
            ("lid", DataType::Int64, false),
            ("lk", DataType::Int64, true),
            ("mark", DataType::Bool, true),
        ]);

        // 8 probe morsels (64 rows with hits, misses, NULLs) and 4 build morsels (20 rows with dupes + NULL).
        let left_batches: Vec<ExecBatch> = (0..8i64)
            .map(|m| {
                let rows: Vec<Vec<Value>> = (0..8i64)
                    .map(|j| {
                        let lid = m * 8 + j;
                        let lk = if lid % 11 == 0 {
                            Value::Null
                        } else {
                            Value::Int64(lid % 12)
                        };
                        vec![Value::Int64(lid), lk]
                    })
                    .collect();
                ExecBatch::new(rows_to_record_batch(&l_schema, &rows).unwrap())
            })
            .collect();

        let right_batches_dup: Vec<ExecBatch> = (0..4i64)
            .map(|m| {
                let rows: Vec<Vec<Value>> = (0..5i64)
                    .map(|j| {
                        let rid = m * 5 + j;
                        let rk = if rid == 19 {
                            Value::Null
                        } else {
                            Value::Int64(rid % 8)
                        };
                        vec![Value::Int64(rid), rk]
                    })
                    .collect();
                ExecBatch::new(rows_to_record_batch(&r_schema, &rows).unwrap())
            })
            .collect();

        let right_batches_unique: Vec<ExecBatch> = (0..4i64)
            .map(|m| {
                let rows: Vec<Vec<Value>> = (0..2i64)
                    .map(|j| {
                        let k = m * 2 + j;
                        vec![Value::Int64(100 + k), Value::Int64(k)]
                    })
                    .collect();
                ExecBatch::new(rows_to_record_batch(&r_schema, &rows).unwrap())
            })
            .collect();

        let lk = vec![VecExpr::Column {
            index: 1,
            name: "lk".into(),
            data_type: DataType::Int64,
        }];
        let rk = vec![VecExpr::Column {
            index: 1,
            name: "rk".into(),
            data_type: DataType::Int64,
        }];

        let run_with_workers = |workers: usize,
                                kind: JoinKind,
                                null_safe: bool,
                                right_batches: &[ExecBatch],
                                out_schema: &SchemaRef|
         -> Vec<Vec<Value>> {
            let state = Arc::new(HashJoinState::new(
                Arc::clone(&r_schema),
                rk.clone(),
                vec![null_safe],
            ));
            let p_b = Pipeline::new(
                "par_hj_build",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    right_batches.to_vec(),
                )),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new(Arc::clone(&state))),
            );
            let out_buf = Arc::new(ResultBuffer::new());
            let p_p = Pipeline::new(
                "par_hj_probe",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(
                    left_batches.clone(),
                )),
                vec![crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    state,
                    kind,
                    lk.clone(),
                    None,
                    Arc::clone(&combined),
                    Arc::clone(out_schema),
                ))],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            let cfg = ExecutionConfig {
                worker_threads: workers,
                target_batch_size: 16,
                ..ExecutionConfig::default()
            };
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::for_test(&[], &cfg, &stats, &cancelled);
            execute_pipelines(&[p_b, p_p], &ctx).unwrap();

            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows.sort_by_key(|r| r.iter().cloned().map(OrdValue).collect::<Vec<_>>());
            rows
        };

        for (kind, null_safe, right_batches, out_schema) in [
            (JoinKind::Inner, false, &right_batches_dup, &combined),
            (JoinKind::Inner, true, &right_batches_dup, &combined),
            (JoinKind::Left, false, &right_batches_dup, &combined),
            (JoinKind::Semi, false, &right_batches_dup, &l_schema),
            (JoinKind::Anti, false, &right_batches_dup, &l_schema),
            (JoinKind::Single, false, &right_batches_unique, &combined),
            (
                JoinKind::Mark { is_in: false },
                false,
                &right_batches_dup,
                &mark_schema,
            ),
        ] {
            let single = run_with_workers(1, kind, null_safe, right_batches, out_schema);
            let parallel = run_with_workers(4, kind, null_safe, right_batches, out_schema);
            assert!(
                !single.is_empty(),
                "expected non-empty output for {kind:?} (null_safe={null_safe})"
            );
            assert_eq!(
                parallel, single,
                "worker_threads=4 diverged from worker_threads=1 for {kind:?} (null_safe={null_safe})"
            );
        }
    }

    #[test]
    fn index_nested_loop_join_mvcc_visibility_widen_filters_and_residual_end_to_end() {
        use crate::{ColumnDef, Database, DbConfig};

        let dir = temp_db_dir("inlj_mvcc_e2e");
        let db = Arc::new(
            Database::open(
                &dir,
                DbConfig {
                    sync_on_commit: false,
                    ..DbConfig::default()
                },
            )
            .unwrap(),
        );
        let tid = db
            .create_table(
                "r",
                vec![
                    ColumnDef::new("rk", DataType::Int64, false),
                    ColumnDef::new("val", DataType::Int64, false),
                    ColumnDef::new("tag", DataType::VarChar, false),
                ],
            )
            .unwrap();
        let iid = db.create_index("idx_rk", tid, vec![0], false).unwrap();

        // 1. Committed baseline rows (some will be deleted before the read snapshot).
        let (rid_del_10, rid_del_20) = {
            let mut w = db.begin_txn();
            // Live match: rk=10, val=5 -> scaled = 51, passes right_filters (scaled >= 30) & residual (51 > 45).
            w.insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(5),
                    Value::VarChar("live_match".into()),
                ],
            )
            .unwrap();
            // Live but rejected by right_filters (val=1 -> scaled=11 < 30).
            w.insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(1),
                    Value::VarChar("filtered_by_right".into()),
                ],
            )
            .unwrap();
            // Live & passes right_filters (val=4 -> scaled=41 >= 30), rejected by residual_on (41 <= 45).
            w.insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(4),
                    Value::VarChar("filtered_by_residual".into()),
                ],
            )
            .unwrap();
            // Rows to delete before snapshot (index entries exist, MVCC versions are deleted).
            let rid_del_10 = w
                .insert(
                    tid,
                    vec![
                        Value::Int64(10),
                        Value::Int64(9),
                        Value::VarChar("deleted_10".into()),
                    ],
                )
                .unwrap();
            let rid_del_20 = w
                .insert(
                    tid,
                    vec![
                        Value::Int64(20),
                        Value::Int64(9),
                        Value::VarChar("deleted_20".into()),
                    ],
                )
                .unwrap();
            w.commit().unwrap();
            (rid_del_10, rid_del_20)
        };

        // 2. Delete both deleted_* rows and commit before snapshot.
        {
            let mut w_del = db.begin_txn();
            assert!(w_del.delete(tid, rid_del_10).unwrap());
            assert!(w_del.delete(tid, rid_del_20).unwrap());
            w_del.commit().unwrap();
        }

        // 3. Aborted insert before snapshot (must be invisible).
        {
            let mut w_abort = db.begin_txn();
            w_abort
                .insert(
                    tid,
                    vec![
                        Value::Int64(10),
                        Value::Int64(99),
                        Value::VarChar("aborted_10".into()),
                    ],
                )
                .unwrap();
            w_abort
                .insert(
                    tid,
                    vec![
                        Value::Int64(20),
                        Value::Int64(99),
                        Value::VarChar("aborted_20".into()),
                    ],
                )
                .unwrap();
            w_abort.abort().unwrap();
        }

        // 4. Uncommitted in-flight write txn held open across the read snapshot.
        let mut w_uncommitted = db.begin_txn();
        w_uncommitted
            .insert(
                tid,
                vec![
                    Value::Int64(10),
                    Value::Int64(88),
                    Value::VarChar("uncommitted_10".into()),
                ],
            )
            .unwrap();
        w_uncommitted
            .insert(
                tid,
                vec![
                    Value::Int64(20),
                    Value::Int64(88),
                    Value::VarChar("uncommitted_20".into()),
                ],
            )
            .unwrap();

        // 5. Open read snapshot BEFORE future committed writes.
        let txn = db.begin_owned_txn();

        // 6. Future committed insert AFTER read snapshot opened (must be invisible to `txn`).
        {
            let mut w_future = db.begin_txn();
            w_future
                .insert(
                    tid,
                    vec![
                        Value::Int64(10),
                        Value::Int64(77),
                        Value::VarChar("future_10".into()),
                    ],
                )
                .unwrap();
            w_future
                .insert(
                    tid,
                    vec![
                        Value::Int64(20),
                        Value::Int64(77),
                        Value::VarChar("future_20".into()),
                    ],
                )
                .unwrap();
            w_future.commit().unwrap();
        }

        let l_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("min_scaled", DataType::Int64, false),
        ]);
        let r_compact_schema = arrow_schema_from_types(&[
            ("rk", DataType::Int64, false),
            ("val", DataType::Int64, false),
            ("tag", DataType::VarChar, false),
        ]);
        // Widened right schema computes `scaled = val * 10 + 1` and reorders `(tag, scaled)`.
        let r_widened_schema = arrow_schema_from_types(&[
            ("tag", DataType::VarChar, false),
            ("scaled", DataType::Int64, false),
        ]);
        let combined_non_null = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("min_scaled", DataType::Int64, false),
            ("tag", DataType::VarChar, false),
            ("scaled", DataType::Int64, false),
        ]);
        let combined_nullable = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("min_scaled", DataType::Int64, false),
            ("tag", DataType::VarChar, true),
            ("scaled", DataType::Int64, true),
        ]);
        let mark_schema = arrow_schema_from_types(&[
            ("lk", DataType::Int64, true),
            ("min_scaled", DataType::Int64, false),
            ("mark", DataType::Bool, false),
        ]);

        let left_batch = ExecBatch::new(
            rows_to_record_batch(
                &l_schema,
                &[
                    vec![Value::Int64(10), Value::Int64(45)],
                    vec![Value::Int64(20), Value::Int64(10)],
                    vec![Value::Null, Value::Int64(10)],
                ],
            )
            .unwrap(),
        );
        let probe_exprs = vec![VecExpr::Column {
            index: 0,
            name: "lk".into(),
            data_type: DataType::Int64,
        }];
        let scaled_expr = VecExpr::Binary {
            left: Box::new(VecExpr::Binary {
                left: Box::new(VecExpr::Column {
                    index: 1,
                    name: "val".into(),
                    data_type: DataType::Int64,
                }),
                op: BinaryOp::Mul,
                right: Box::new(VecExpr::Literal(Value::Int64(10))),
            }),
            op: BinaryOp::Add,
            right: Box::new(VecExpr::Literal(Value::Int64(1))),
        };
        let widen_exprs = vec![
            VecExpr::Column {
                index: 2,
                name: "tag".into(),
                data_type: DataType::VarChar,
            },
            scaled_expr,
        ];
        // `right_filters` evaluates on `r_widened_schema`: `scaled >= 30` (drops val=1 => 11).
        let right_filter = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 1,
                name: "scaled".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Ge,
            right: Box::new(VecExpr::Literal(Value::Int64(30))),
        };
        // `residual_on` evaluates on `combined`: `scaled > min_scaled` (col 3 > col 1; drops val=4 => 41).
        let residual_on = VecExpr::Binary {
            left: Box::new(VecExpr::Column {
                index: 3,
                name: "scaled".into(),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(VecExpr::Column {
                index: 1,
                name: "min_scaled".into(),
                data_type: DataType::Int64,
            }),
        };

        let cfg = ExecutionConfig {
            target_batch_size: 4,
            worker_threads: 1,
            ..ExecutionConfig::default()
        };

        let run_inlj = |kind: JoinKind, out_schema: SchemaRef| -> Vec<Vec<Value>> {
            let stats = AtomicExecutionStats::default();
            let cancelled = AtomicBool::new(false);
            let ctx = ExecContext::new(&db, &txn, &[], &cfg, &stats, &cancelled);
            let out_buf = Arc::new(ResultBuffer::new());
            let op = IndexNestedLoopJoinOp::new(
                kind,
                tid,
                iid,
                vec![DataType::Int64],
                probe_exprs.clone(),
                vec![0, 1, 2],
                false,
                Arc::clone(&r_compact_schema),
                widen_exprs.clone(),
                vec![DataType::VarChar, DataType::Int64],
                Arc::clone(&r_widened_schema),
                vec![right_filter.clone()],
                Some(residual_on.clone()),
                Arc::clone(&combined_non_null),
                out_schema,
            );
            let p = Pipeline::new(
                "inlj_mvcc",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![
                    left_batch.clone(),
                ])),
                vec![crate::exec::pipeline::BoxedOp::new(op)],
                crate::exec::pipeline::BoxedSink::new(ResultSink::new(Arc::clone(&out_buf))),
            );
            execute_pipelines(&[p], &ctx).unwrap();
            let mut rows = Vec::new();
            for b in out_buf.take_batches() {
                b.append_rows(&mut rows).unwrap();
            }
            rows
        };

        // Only `(10, 45) -> ("live_match", 51)` survives MVCC + right_filters + residual_on.
        assert_eq!(
            run_inlj(JoinKind::Inner, Arc::clone(&combined_non_null)),
            vec![vec![
                Value::Int64(10),
                Value::Int64(45),
                Value::VarChar("live_match".into()),
                Value::Int64(51),
            ]]
        );
        assert_eq!(
            run_inlj(JoinKind::Left, Arc::clone(&combined_nullable)),
            vec![
                vec![
                    Value::Int64(10),
                    Value::Int64(45),
                    Value::VarChar("live_match".into()),
                    Value::Int64(51),
                ],
                vec![Value::Int64(20), Value::Int64(10), Value::Null, Value::Null],
                vec![Value::Null, Value::Int64(10), Value::Null, Value::Null],
            ]
        );
        // Single succeeds because all invisible/filtered rows are excluded, leaving exactly 1 match for lk=10!
        assert_eq!(
            run_inlj(JoinKind::Single, Arc::clone(&combined_nullable)),
            vec![
                vec![
                    Value::Int64(10),
                    Value::Int64(45),
                    Value::VarChar("live_match".into()),
                    Value::Int64(51),
                ],
                vec![Value::Int64(20), Value::Int64(10), Value::Null, Value::Null],
                vec![Value::Null, Value::Int64(10), Value::Null, Value::Null],
            ]
        );
        assert_eq!(
            run_inlj(JoinKind::Semi, Arc::clone(&l_schema)),
            vec![vec![Value::Int64(10), Value::Int64(45)]]
        );
        assert_eq!(
            run_inlj(JoinKind::Anti, Arc::clone(&l_schema)),
            vec![
                vec![Value::Int64(20), Value::Int64(10)],
                vec![Value::Null, Value::Int64(10)],
            ]
        );
        assert_eq!(
            run_inlj(JoinKind::Mark { is_in: false }, Arc::clone(&mark_schema)),
            vec![
                vec![Value::Int64(10), Value::Int64(45), Value::Bool(true)],
                vec![Value::Int64(20), Value::Int64(10), Value::Bool(false)],
                vec![Value::Null, Value::Int64(10), Value::Bool(false)],
            ]
        );

        w_uncommitted.abort().unwrap();
        txn.finish_readonly().unwrap();
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chained_grace_hash_join_respects_downstream_radix_headroom() {
        let schema_a = arrow_schema_from_types(&[
            ("a_id", DataType::Int64, false),
            ("a_k", DataType::Int64, false),
        ]);
        let schema_b = arrow_schema_from_types(&[
            ("b_id", DataType::Int64, false),
            ("b_k", DataType::Int64, false),
            ("b_pad", DataType::VarChar, false),
        ]);
        let schema_c = arrow_schema_from_types(&[
            ("c_k", DataType::Int64, false),
            ("c_label", DataType::VarChar, false),
        ]);
        let ab_schema = arrow_schema_from_types(&[
            ("a_id", DataType::Int64, false),
            ("a_k", DataType::Int64, false),
            ("b_id", DataType::Int64, false),
            ("b_k", DataType::Int64, false),
            ("b_pad", DataType::VarChar, false),
        ]);
        let abc_schema = arrow_schema_from_types(&[
            ("a_id", DataType::Int64, false),
            ("a_k", DataType::Int64, false),
            ("b_id", DataType::Int64, false),
            ("b_k", DataType::Int64, false),
            ("b_pad", DataType::VarChar, false),
            ("c_k", DataType::Int64, false),
            ("c_label", DataType::VarChar, false),
        ]);

        // Deterministic dataset sized so a single depth-0 build partition of `b` sits right
        // under the legacy 72 KiB part_budget (~60 KiB) while emitting many rows into join 2's
        // downstream RadixPartitionWriter under a strict 128 KiB hard limit.
        let rows_a: Vec<_> = (0..640i64)
            .map(|i| vec![Value::Int64(i), Value::Int64(i % 320)])
            .collect();
        let pad_b = "B".repeat(500);
        let rows_b: Vec<_> = (0..640i64)
            .map(|i| {
                vec![
                    Value::Int64(i),
                    Value::Int64(i % 320),
                    Value::VarChar(format!("b{i:04}_{pad_b}")),
                ]
            })
            .collect();
        let pad_c = "C".repeat(600);
        let rows_c: Vec<_> = (0..320i64)
            .map(|i| vec![Value::Int64(i), Value::VarChar(format!("c{i:04}_{pad_c}"))])
            .collect();

        let batch_a = ExecBatch::new(rows_to_record_batch(&schema_a, &rows_a).unwrap());
        let batch_b = ExecBatch::new(rows_to_record_batch(&schema_b, &rows_b).unwrap());
        let batch_c = ExecBatch::new(rows_to_record_batch(&schema_c, &rows_c).unwrap());

        let config = ExecutionConfig {
            memory_limit_bytes: 128 * 1024,
            spill_trigger_ratio: 0.75,
            worker_threads: 1,
            target_batch_size: 256,
            ..ExecutionConfig::default()
        };
        let stats = AtomicExecutionStats::default();
        let cancelled = AtomicBool::new(false);
        let ctx = ExecContext::for_test(&[], &config, &stats, &cancelled);

        let key_col = |index: usize, name: &str| VecExpr::Column {
            index,
            name: name.into(),
            data_type: DataType::Int64,
        };

        let mut state_ab =
            HashJoinState::new(Arc::clone(&schema_b), vec![key_col(1, "b_k")], vec![false]);
        state_ab.hasher = PartitionHasher::from_seed(0x1234_5678_9ABC_DEF0);
        let state_ab = Arc::new(state_ab);

        let mut state_abc =
            HashJoinState::new(Arc::clone(&schema_c), vec![key_col(0, "c_k")], vec![false]);
        state_abc.hasher = PartitionHasher::from_seed(0x0FED_CBA9_8765_4321);
        let state_abc = Arc::new(state_abc);

        let build_pipelines = vec![
            Pipeline::new(
                "build_b",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_b])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new_for_plan(
                    Arc::clone(&state_ab),
                    1,
                    false,
                )),
            ),
            Pipeline::new(
                "build_c",
                crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_c])),
                vec![],
                crate::exec::pipeline::BoxedSink::new(HashJoinBuildSink::new_for_plan(
                    Arc::clone(&state_abc),
                    1,
                    false,
                )),
            ),
        ];

        // Add competing pressure during lazy streaming probe to force the tight chained headroom path.
        execute_pipelines(&build_pipelines, &ctx).unwrap();
        assert!(state_ab.is_spilled());
        assert!(state_abc.is_spilled());
        let mut competing = ctx.memory_manager().reserve("chained_competing", None);
        competing.try_grow(32 * 1024).unwrap();
        let mut stream = crate::exec::pipeline::PipelineBatchIter::new(
            crate::exec::pipeline::BoxedSource::new(SpoolSource::from_batches(vec![batch_a])),
            vec![
                crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(&state_ab),
                    JoinKind::Inner,
                    vec![key_col(1, "a_k")],
                    None,
                    Arc::clone(&ab_schema),
                    Arc::clone(&ab_schema),
                )),
                crate::exec::pipeline::BoxedOp::new(HashJoinProbeOp::new(
                    Arc::clone(&state_abc),
                    JoinKind::Inner,
                    vec![key_col(3, "b_k")],
                    None,
                    Arc::clone(&abc_schema),
                    Arc::clone(&abc_schema),
                )),
            ],
        );
        let mut total_rows = 0usize;
        while let Some(batch) = stream.next_batch(&ctx).unwrap() {
            total_rows += batch.num_rows();
        }
        drop(stream);
        drop(competing);
        // Each of 320 keys appears twice in `a`, twice in `b`, and once in `c` => 320 * 4 = 1280.
        assert_eq!(total_rows, 1_280);
        drop(build_pipelines);
        drop(state_ab);
        drop(state_abc);
        assert!(ctx.memory_manager().peak_bytes() <= config.memory_limit_bytes);
        assert_eq!(ctx.memory_manager().used_bytes(), 0);
        assert_eq!(ctx.spill_manager().active_file_count(), 0);
    }
}
