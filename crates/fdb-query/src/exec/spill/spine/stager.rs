use super::*;

/// Runs of one delta on their way into a [`ColumnarSpine`]. Staged RAM stays within the spine's
/// budget: runs past it, or under memory pressure, are merged to disk.
pub(crate) struct SpineRunStager<'a> {
    pub(super) spine: &'a ColumnarSpine,
    pub(super) mem_runs: Vec<SpineRun>,
    pub(super) disk_runs: Vec<SpineRun>,
    pub(super) staged_mem_bytes: usize,
}

impl SpineRunStager<'_> {
    pub(crate) fn push(&mut self, batch: &ExecBatch, keys: &EncodedKeys) -> Result<()> {
        let Some(run) = self.spine.stage_incoming_keyed_batch(batch, keys)? else {
            return Ok(());
        };
        match &run {
            SpineRun::InMemory(m) => {
                self.staged_mem_bytes = self.staged_mem_bytes.saturating_add(m.mem_bytes);
                self.mem_runs.push(run);
                if self.spine.is_ram_only() {
                    return self.merge_small_runs();
                }
                if self.staged_mem_bytes > self.spine.mem_budget_bytes
                    || self.spine.memory.should_spill()
                    || self.mem_runs.len() >= LEVEL_FANOUT
                {
                    let to_spill = std::mem::take(&mut self.mem_runs);
                    self.staged_mem_bytes = 0;
                    if let Some(d) = self.spine.compact_runs_to_disk(to_spill, false)? {
                        self.disk_runs.push(SpineRun::OnDisk(d));
                    }
                }
            }
            SpineRun::OnDisk(_) => self.disk_runs.push(run),
        }
        if self.disk_runs.len() >= LEVEL_FANOUT * 2 {
            let to_merge = std::mem::take(&mut self.disk_runs);
            if let Some(d) = self.spine.compact_runs_to_disk(to_merge, false)? {
                self.disk_runs.push(SpineRun::OnDisk(d));
            }
        }
        Ok(())
    }

    /// Keep the number of staged RAM runs small. The latest runs are merged as far as they are
    /// no larger than the ones after them together, so every row is merged O(log n) times.
    fn merge_small_runs(&mut self) -> Result<()> {
        if self.mem_runs.len() < super::ram::RAM_MAX_RUNS {
            return Ok(());
        }
        let mut start = self.mem_runs.len() - 1;
        let mut after = self.mem_runs[start].mem_bytes();
        while start > 0
            && (self.mem_runs.len() - start < LEVEL_FANOUT
                || self.mem_runs[start - 1].mem_bytes() <= after)
        {
            start -= 1;
            after = after.saturating_add(self.mem_runs[start].mem_bytes());
        }
        let merged = self
            .spine
            .merge_runs_in_ram(&self.mem_runs[start..], true)?;
        self.mem_runs.truncate(start);
        self.mem_runs.extend(merged.map(SpineRun::InMemory));
        Ok(())
    }

    /// The staged delta as at most one consolidated run.
    pub(crate) fn finish(self) -> Result<Vec<SpineRun>> {
        let Self {
            spine,
            mut mem_runs,
            mut disk_runs,
            ..
        } = self;
        if !disk_runs.is_empty() {
            disk_runs.extend(mem_runs);
            let merged = spine.compact_runs_to_disk(disk_runs, false)?;
            return Ok(merged.map(SpineRun::OnDisk).into_iter().collect());
        }
        if spine.is_ram_only() {
            return Ok(spine.merge_runs(mem_runs)?.into_iter().collect());
        }
        if mem_runs.len() <= 1 {
            return Ok(mem_runs.pop().into_iter().collect());
        }
        match spine.compact_runs_to_mem(&mem_runs) {
            Ok(Some(m))
                if m.mem_bytes <= spine.mem_budget_bytes && !spine.memory.should_spill() =>
            {
                Ok(vec![SpineRun::InMemory(m)])
            }
            Ok(None) => Ok(Vec::new()),
            Ok(Some(_)) | Err(Error::MemoryLimitExceeded { .. }) => {
                let merged = spine.compact_runs_to_disk(mem_runs, false)?;
                Ok(merged.map(SpineRun::OnDisk).into_iter().collect())
            }
            Err(e) => Err(e),
        }
    }
}

/// Key source for chunked staging of an oversized batch.
pub(super) enum ChunkKeys<'a> {
    /// Caller-encoded keys covering every row of the batch.
    Encoded(&'a EncodedKeys),
    /// Encode each admitted chunk with this spec.
    Encode(&'a SpineKeySpec),
}

#[cfg(test)]
std::thread_local! {
    pub(super) static TEST_BEFORE_SPINE_SPILL_RETRY_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn set_test_before_spine_spill_retry_hook(hook: Option<Box<dyn FnMut()>>) {
    TEST_BEFORE_SPINE_SPILL_RETRY_HOOK.with(|slot| {
        *slot.borrow_mut() = hook;
    });
}

fn count_byte_view_columns(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .filter(|c| {
            matches!(
                c.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        })
        .count()
}

/// Exact workspace peak for [`build_mem_run_keyed_range`] over `batch[offset..offset + len]`,
/// performing zero heap allocations.
pub(super) fn estimate_build_mem_run_range_bytes(
    batch: &ExecBatch,
    offset: usize,
    len: usize,
    non_zero_count: usize,
    range_key_payload_bytes: usize,
    max_key_len: usize,
) -> usize {
    let view_cols = count_byte_view_columns(&batch.batch);
    let order_and_picks = non_zero_count.saturating_mul(size_of::<u32>() * 2);
    let out_weights = non_zero_count.saturating_mul(size_of::<i64>());
    let out_keys = range_key_payload_bytes
        .saturating_add(
            non_zero_count
                .saturating_add(1)
                .saturating_mul(size_of::<u32>()),
        )
        .saturating_add(size_of::<EncodedKeys>());
    // `take_record_batch` allocates a temporary 16-byte views buffer per view column before
    // `compact_owned_byte_view_record_batch` replaces it with a packed copy.
    let taken_view_scratch = view_cols.saturating_mul(non_zero_count).saturating_mul(16);
    let detached_payload = batch.exact_detached_peak_bytes(offset, len);
    let min_max_keys = max_key_len.saturating_mul(2);
    order_and_picks
        .saturating_add(out_weights)
        .saturating_add(out_keys)
        .saturating_add(taken_view_scratch)
        .saturating_add(detached_payload)
        .saturating_add(min_max_keys)
        .saturating_add(size_of::<MemSpineRun>())
        .saturating_add(batch_reservation_overhead(batch.num_columns(), true))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_mem_run_keyed_range(
    schema: &SchemaRef,
    batch: &ExecBatch,
    offset: usize,
    len: usize,
    keys: &EncodedKeys,
    keys_offset: usize,
    allow_split_pieces: bool,
    mut res: MemoryReservation,
) -> Result<Option<Arc<MemSpineRun>>> {
    if len == 0 {
        return Ok(None);
    }
    let weights = batch.weights_slice();
    let non_zero_count = match weights {
        Some(ws) => ws[offset..offset + len].iter().filter(|&&w| w != 0).count(),
        None => len,
    };
    if non_zero_count == 0 {
        return Ok(None);
    }

    let range_key_payload_bytes = (keys.offsets[keys_offset + len] as usize)
        .saturating_sub(keys.offsets[keys_offset] as usize);
    let mut max_key_len = 0usize;
    for i in 0..len {
        let klen = (keys.offsets[keys_offset + i + 1] as usize)
            .saturating_sub(keys.offsets[keys_offset + i] as usize);
        if klen > max_key_len {
            max_key_len = klen;
        }
    }
    let est_sort_scratch = estimate_build_mem_run_range_bytes(
        batch,
        offset,
        len,
        non_zero_count,
        range_key_payload_bytes,
        max_key_len,
    );

    res.resize(est_sort_scratch)?;

    let mut order: Vec<u32> = Vec::with_capacity(non_zero_count);
    for local in 0..len {
        if weights.is_none_or(|ws| ws[offset + local] != 0) {
            order.push(local as u32);
        }
    }
    stop::sort(&mut order, range_key_payload_bytes, |&a, &b| {
        keys.key_at(keys_offset + a as usize)
            .cmp(keys.key_at(keys_offset + b as usize))
            .then_with(|| a.cmp(&b))
    })?;

    let mut picks: Vec<u32> = Vec::with_capacity(order.len());
    let mut out_weights: Vec<i64> = Vec::with_capacity(order.len());
    let mut out_keys = EncodedKeys::with_capacity(order.len(), range_key_payload_bytes);
    let mut has_split_pieces = false;
    let mut poller = stop::Poller::default();

    let mut i = 0usize;
    while i < order.len() {
        let rep_local = order[i] as usize;
        let rep_batch_idx = offset + rep_local;
        let k = keys.key_at(keys_offset + rep_local);
        let mut acc = i128::from(weights.map_or(1i64, |ws| ws[rep_batch_idx]));
        let mut j = i + 1;
        poller.spend(k.len())?;
        while j < order.len() && keys.key_at(keys_offset + order[j] as usize) == k {
            poller.spend(k.len())?;
            let w = weights.map_or(1i64, |ws| ws[offset + order[j] as usize]);
            acc = acc.checked_add(i128::from(w)).ok_or_else(|| {
                Error::SqlExec("Z-set weight overflow while consolidating spine run".into())
            })?;
            j += 1;
        }
        if acc != 0 {
            if let Ok(w) = i64::try_from(acc) {
                picks.push(rep_batch_idx as u32);
                out_weights.push(w);
                out_keys.push_key(k)?;
            } else if allow_split_pieces {
                has_split_pieces = true;
                let mut rem = acc;
                while rem != 0 {
                    let piece = if rem > i128::from(i64::MAX) {
                        i64::MAX
                    } else if rem < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        rem as i64
                    };
                    rem -= i128::from(piece);
                    picks.push(rep_batch_idx as u32);
                    out_weights.push(piece);
                    out_keys.push_key(k)?;
                }
            } else {
                return Err(Error::SqlExec(
                    "Z-set weight overflow while consolidating spine run".into(),
                ));
            }
        }
        i = j;
    }

    if picks.is_empty() {
        return Ok(None);
    }

    drop(order);
    let rb = if schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(schema), picks.len())?
    } else {
        let idx_arr = UInt32Array::from(picks);
        let taken = stop::take_batch(&batch.batch, &idx_arr)?;
        compact_owned_byte_view_record_batch(taken)?
    };
    let out_eb = ExecBatch::with_weights(rb, Int64Array::from(out_weights))?;
    MemSpineRun::new_charged(out_eb, out_keys, has_split_pieces, res).map(Some)
}

/// Sum of [`SpineRun::key_weight_bound`] over `runs` (saturating). Allocation-free.
#[doc(hidden)]
pub fn runs_key_weight_bound(runs: &[SpineRun]) -> u128 {
    runs.iter()
        .fold(0u128, |acc, r| acc.saturating_add(r.key_weight_bound()))
}
