use super::*;

/// Concatenated build-side batch + flat-chain hash table (lock-free & `Sync` during probe).
pub struct HashJoinTable {
    pub(super) strategy: JoinKeys,
    pub(super) right_batch: RecordBatch,
    /// `right_batch` with its memory owner, so every escaping output aliasing build-side buffers
    /// (e.g., `Utf8View` data buffers shared by `take`) keeps that charge alive after the table's
    /// buckets and keys drop (`F-003`).
    pub(super) right_exec: ExecBatch,
    /// Per-table randomized hasher defending against deterministic hash-collision flooding.
    hash_builder: KeyHash,
    /// Open-addressed hash table: slot -> head build row index (`EMPTY_SLOT` if empty).
    buckets: Vec<u32>,
    mask: usize,
    /// Singly linked chain per build row: `next[row] = next build row with same key` or `EMPTY_SLOT`.
    pub(super) next: Vec<u32>,
    /// Contiguous encoded canonical key bytes for distinct inserted build keys.
    pub(super) key_bytes: Vec<u8>,
    /// Byte offset range `(start, len)` per build row (reused across duplicate keys; `(usize::MAX, 0)` if not inserted).
    key_spans: Vec<(usize, usize)>,
    pub(super) key_hashes: Vec<u64>,
    /// Observed key families per equi-key column on the build side (detects cross-family fallback).
    right_families: Vec<Option<KeyFamily>>,
    pub(super) mixed_families: bool,
    /// Cached evaluated right key columns for exact `sql_compare` fallback on cross-family keys
    /// (e.g., `Timestamp` vs `VarChar` or incompatible-type error checking).
    pub(super) right_key_cols: Vec<ColumnarValue>,
}

impl HashJoinTable {
    #[cfg(test)]
    pub(super) fn build(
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

    pub(super) fn build_with_workspace(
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
        #[cfg(any(test, feature = "test-hooks"))]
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
            #[cfg(any(test, feature = "test-hooks"))]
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
    pub(super) fn attach_right_reservation(&mut self, table_res: &mut MemoryReservation) {
        let bytes = record_batch_memory_bytes(&self.right_batch);
        let part = table_res.try_split_off(bytes, "hash_join_right_batch");
        self.right_exec = ExecBatch::new(self.right_batch.clone()).attach_reservation(part);
    }

    #[inline]
    pub(super) fn has_compatible_families(&self, probe_fams: &[Option<KeyFamily>]) -> bool {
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
    pub(super) fn probe_exact_head(&self, probe_key: &[u8]) -> u32 {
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
    pub(super) fn probe_exact_iter(&self, probe_key: &[u8]) -> HashJoinMatchIter<'_> {
        HashJoinMatchIter {
            next: &self.next,
            cur: self.probe_exact_head(probe_key),
        }
    }

    /// Look up all matching build-row indices for `probe_key` into `out` (in build order).
    #[cfg(test)]
    pub(super) fn probe_exact(&self, probe_key: &[u8], out: &mut Vec<u32>) {
        out.clear();
        out.extend(self.probe_exact_iter(probe_key));
    }

    /// Fallback exact comparison when probe & build families differ (e.g., `Timestamp` vs `VarChar`
    /// or type error validation), streaming matches directly to `on_match` with early-stop.
    pub(super) fn probe_fallback_each(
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

pub(super) struct HashJoinMatchIter<'a> {
    pub(super) next: &'a [u32],
    pub(super) cur: u32,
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
pub(super) const FIXED_PROBE_ROWS: usize = 1024;

pub(super) fn fixed_keys(batch: &RecordBatch, index: usize) -> Result<&dyn Array> {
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
pub(super) fn fixed_slot<T: FixedKey>(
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
pub(super) fn fixed_heads<P: FixedKey, B: FixedKey>(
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
pub(super) fn estimate_hash_table_bytes(raw_bytes: usize, rows: usize, num_keys: usize) -> usize {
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
pub(super) fn families_compatible(
    probe_fams: &[Option<KeyFamily>],
    right_fams: &[Option<KeyFamily>],
) -> bool {
    probe_fams
        .iter()
        .zip(right_fams.iter())
        .all(|(pf, rf)| match (pf, rf) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        })
}
