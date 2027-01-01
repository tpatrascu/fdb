use super::*;

/// Forward-sweeping exact weight prober caching the active decoded block per on-disk run so
/// batches of sorted point lookups decode each touched disk block once instead of once per row.
pub(crate) struct SpineWeightProbe {
    pub(super) runs: Vec<WeightProbeRun>,
    pub(super) memory: Arc<MemoryManager>,
    pub(super) query_account: Option<Arc<QueryMemoryAccount>>,
}

pub(super) enum WeightProbeRun {
    InMemory {
        run: Arc<MemSpineRun>,
        pos: usize,
    },
    OnDisk {
        reader: Arc<RunFileReader>,
        cached_block_idx: Option<usize>,
        cached_block: Option<Box<DecodedRunBlock>>,
    },
}

impl SpineWeightProbe {
    /// Give up the blocks that are kept for the next keys.
    pub(crate) fn evict_all_disk_blocks(&mut self) {
        for run in &mut self.runs {
            if let WeightProbeRun::OnDisk {
                cached_block_idx,
                cached_block,
                ..
            } = run
            {
                *cached_block = None;
                *cached_block_idx = None;
            }
        }
    }

    fn load_disk_block(
        memory: &Arc<MemoryManager>,
        query_account: &Option<Arc<QueryMemoryAccount>>,
        reader: &RunFileReader,
        block_idx: usize,
    ) -> Result<DecodedRunBlock> {
        let kind = if query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        reader.read_block_reserved(
            block_idx,
            memory.reserve_with_kind("spine_weight_probe", kind, query_account.clone()),
        )
    }

    /// Return the exact consolidated `i128` weight for `full_key` across all runs.
    ///
    /// Optimized for keys probed in non-decreasing order; also handles arbitrary order cleanly.
    pub(crate) fn get_weight(&mut self, full_key: &[u8]) -> Result<i128> {
        let mut total = 0i128;
        let run_count = self.runs.len();
        for idx in 0..run_count {
            match &mut self.runs[idx] {
                WeightProbeRun::InMemory { run, pos } => {
                    if run.batch.is_empty()
                        || full_key < run.min_key.as_slice()
                        || full_key > run.max_key.as_slice()
                    {
                        continue;
                    }
                    let keys = run.keys.as_ref();
                    if *pos > 0 && (*pos >= keys.len() || keys.key_at(*pos) > full_key) {
                        *pos = binary_search_keys(keys, full_key);
                    } else {
                        // Forward galloping search from `*pos` for O(1) amortized sorted lookups.
                        let len = keys.len();
                        if *pos < len && keys.key_at(*pos) < full_key {
                            let mut step = 1usize;
                            let mut hi = (*pos + step).min(len);
                            while hi < len && keys.key_at(hi) < full_key {
                                *pos = hi;
                                step = step.saturating_mul(2);
                                hi = (*pos + step).min(len);
                            }
                            let mut lo = *pos;
                            while lo < hi {
                                let mid = lo + (hi - lo) / 2;
                                if keys.key_at(mid) < full_key {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            *pos = lo;
                        }
                    }
                    let weights = run.batch.weights_slice();
                    let mut scan = *pos;
                    while scan < keys.len() && keys.key_at(scan) == full_key {
                        let w = weights.map_or(1i64, |ws| ws[scan]);
                        total = total.checked_add(i128::from(w)).ok_or_else(|| {
                            Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                        })?;
                        scan += 1;
                    }
                    *pos = scan;
                }
                WeightProbeRun::OnDisk { reader, .. } => {
                    if !reader.may_contain_key(full_key) {
                        continue;
                    }
                    let reader = Arc::clone(reader);
                    let block_count = reader.block_count();
                    let start_block = {
                        let WeightProbeRun::OnDisk {
                            cached_block_idx,
                            cached_block,
                            ..
                        } = &self.runs[idx]
                        else {
                            unreachable!()
                        };
                        if let (Some(c_idx), Some(blk)) = (*cached_block_idx, cached_block.as_ref())
                            && let Some(keys) = blk.keys.as_ref()
                            && !keys.is_empty()
                            && full_key >= keys.key_at(0)
                            && full_key <= keys.key_at(keys.len() - 1)
                        {
                            Some(c_idx)
                        } else {
                            reader.seek_block(full_key)?
                        }
                    };
                    let Some(mut b_idx) = start_block else {
                        continue;
                    };
                    while b_idx < block_count {
                        if reader.block_min_key_gt(b_idx, full_key) {
                            break;
                        }
                        let is_cached = matches!(
                            &self.runs[idx],
                            WeightProbeRun::OnDisk {
                                cached_block_idx: Some(c),
                                cached_block: Some(_),
                                ..
                            } if *c == b_idx
                        );
                        if !is_cached {
                            if let WeightProbeRun::OnDisk {
                                cached_block_idx,
                                cached_block,
                                ..
                            } = &mut self.runs[idx]
                            {
                                *cached_block = None;
                                *cached_block_idx = None;
                            }
                            let decoded = match Self::load_disk_block(
                                &self.memory,
                                &self.query_account,
                                &reader,
                                b_idx,
                            ) {
                                Ok(blk) => blk,
                                Err(Error::MemoryLimitExceeded { .. }) => {
                                    // Under a tight cap, evict other runs' cached blocks and retry.
                                    self.evict_all_disk_blocks();
                                    Self::load_disk_block(
                                        &self.memory,
                                        &self.query_account,
                                        &reader,
                                        b_idx,
                                    )?
                                }
                                Err(e) => return Err(e),
                            };
                            if let WeightProbeRun::OnDisk {
                                cached_block_idx,
                                cached_block,
                                ..
                            } = &mut self.runs[idx]
                            {
                                *cached_block_idx = Some(b_idx);
                                *cached_block = Some(Box::new(decoded));
                            }
                        }
                        let WeightProbeRun::OnDisk {
                            cached_block: Some(decoded),
                            ..
                        } = &self.runs[idx]
                        else {
                            unreachable!()
                        };
                        let keys = decoded.keys.as_ref().ok_or_else(|| Error::SpillCorrupt {
                            path: reader.path().to_path_buf(),
                            reason: format!("spine block {b_idx} missing encoded keys"),
                        })?;
                        if keys.key_at(0) > full_key {
                            break;
                        }
                        let mut pos = binary_search_keys(keys, full_key);
                        let weights = decoded.batch.weights_slice();
                        while pos < keys.len() && keys.key_at(pos) == full_key {
                            let w = weights.map_or(1i64, |ws| ws[pos]);
                            total = total.checked_add(i128::from(w)).ok_or_else(|| {
                                Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                            })?;
                            pos += 1;
                        }
                        if keys.key_at(keys.len() - 1) > full_key {
                            break;
                        }
                        b_idx += 1;
                    }
                }
            }
        }
        Ok(total)
    }
}

/// First consolidated positive-weight row `(batch, row_idx, weight)` returned by a prefix probe,
/// keeping the [`ExecBatch`] owner alive while callers read its columns (`F-003`).
pub(crate) type FirstPositiveHit = (ExecBatch, usize, i64);

/// Reusable seekable prefix cursor over a [`SpineSnapshot`] (avoids allocating a fresh
/// `MergeCursor` per touched group in `SpineGroupByOp`).
pub(crate) enum SpinePrefixCursor {
    Empty,
    SingleMem { run: Arc<MemSpineRun> },
    Merge(Box<MergeCursor>),
}

impl SpinePrefixCursor {
    /// Return `(Option<(batch, row_idx, weight)>, skipped_cancelled_keys)` for the very first
    /// consolidated row with `weight > 0` under `prefix`.
    pub(crate) fn first_positive_under_prefix(
        &mut self,
        prefix: &[u8],
        cancelled: &AtomicBool,
    ) -> Result<(Option<FirstPositiveHit>, u64)> {
        if cancelled.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        match self {
            SpinePrefixCursor::Empty => Ok((None, 0)),
            SpinePrefixCursor::SingleMem { run } => {
                let lo = binary_search_keys(&run.keys, prefix);
                let hi = match prefix_successor(prefix) {
                    Some(succ) => binary_search_keys(&run.keys, &succ),
                    None => run.keys.len(),
                };
                let ws = run.batch.weights_slice();
                for row in lo..hi {
                    let w = ws.map_or(1i64, |s| s[row]);
                    if w > 0 {
                        return Ok((Some((run.batch.clone(), row, w)), 0));
                    }
                }
                Ok((None, 0))
            }
            SpinePrefixCursor::Merge(cursor) => {
                cursor.seek_prefix(prefix)?;
                while let Some(eb) = cursor.next_payload_batch(cancelled)? {
                    if let Some(ws) = eb.weights_slice() {
                        for (i, &w) in ws.iter().enumerate() {
                            if w > 0 {
                                let skipped = cursor.skipped_cancelled_keys();
                                return Ok((Some((eb, i, w)), skipped));
                            }
                        }
                    } else if !eb.is_empty() {
                        let skipped = cursor.skipped_cancelled_keys();
                        return Ok((Some((eb, 0, 1)), skipped));
                    }
                }
                Ok((None, cursor.skipped_cancelled_keys()))
            }
        }
    }
}

pub(super) fn single_mem_seek_le(
    run: &Arc<MemSpineRun>,
    lo: &[u8],
    hi: Option<&[u8]>,
    with_key: bool,
) -> Result<Option<PredecessorHit>> {
    if hi.is_some_and(|h| lo >= h) || run.batch.is_empty() {
        return Ok(None);
    }
    let start = binary_search_keys(&run.keys, lo);
    let end = match hi {
        Some(h) => binary_search_keys(&run.keys, h),
        None => run.keys.len(),
    };
    if start >= end {
        return Ok(None);
    }
    let ws = run.batch.weights_slice();
    for pos in (start..end).rev() {
        let w = ws.map_or(1i64, |s| s[pos]);
        if w > 0 {
            let key = if with_key {
                let key_bytes = run.keys.slice_memory_bytes(pos, 1);
                let mut key_res = run.reservation.sibling("spine_rev_single_key");
                key_res.try_grow(key_bytes)?;
                let sliced = run.keys.slice(pos, 1);
                key_res.resize(sliced.memory_bytes())?;
                Some(OwnedEncodedKeys::with_reservation(sliced, key_res))
            } else {
                None
            };
            return Ok(Some(PredecessorHit {
                batch: run.batch.slice(pos, 1),
                row_idx: 0,
                weight: i128::from(w),
                key,
            }));
        }
    }
    Ok(None)
}

/// Reusable seekable range cursor over a [`SpineSnapshot`] supporting both keyed and payload-only
/// consumption plus `next_live_timestamp`.
pub(crate) enum SpineRangeCursor {
    Empty,
    SingleMem {
        run: Arc<MemSpineRun>,
        offset: usize,
        end: usize,
        target_batch_size: usize,
    },
    Merge(Box<MergeCursor>),
}

impl SpineRangeCursor {
    pub(crate) fn seek_range(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("range_seek", 1);

        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match self {
            SpineRangeCursor::Empty => Ok(()),
            SpineRangeCursor::SingleMem {
                run, offset, end, ..
            } => {
                if hi.is_some_and(|h| lo >= h) {
                    *offset = 0;
                    *end = 0;
                    return Ok(());
                }
                let s = binary_search_keys(&run.keys, lo);
                let e = match hi {
                    Some(h) => binary_search_keys(&run.keys, h),
                    None => run.keys.len(),
                };
                if s >= e {
                    *offset = 0;
                    *end = 0;
                } else {
                    *offset = s;
                    *end = e;
                }
                Ok(())
            }
            SpineRangeCursor::Merge(cursor) => {
                cursor.seek_range_with_bloom(lo, hi, bloom_prefix, cancelled)
            }
        }
    }

    pub(crate) fn next_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match self {
            SpineRangeCursor::Empty => Ok(None),
            SpineRangeCursor::SingleMem {
                run,
                offset,
                end,
                target_batch_size,
            } => {
                if *offset >= *end {
                    return Ok(None);
                }
                let len = (*end - *offset).min(*target_batch_size);
                let (batch, keys) = if *offset == 0 && len == run.batch.num_rows() {
                    (
                        run.batch.clone(),
                        OwnedEncodedKeys::from_arc(
                            Arc::clone(&run.keys),
                            Some(Arc::clone(&run.reservation)),
                        ),
                    )
                } else {
                    let key_bytes = run.keys.slice_memory_bytes(*offset, len);
                    let mut key_res = run.reservation.sibling("spine_range_keys_slice");
                    key_res.try_grow(key_bytes)?;
                    let sliced = run.keys.slice(*offset, len);
                    key_res.resize(sliced.memory_bytes())?;
                    (
                        run.batch.slice(*offset, len),
                        OwnedEncodedKeys::with_reservation(sliced, key_res),
                    )
                };
                *offset += len;
                Ok(Some((batch, keys)))
            }
            SpineRangeCursor::Merge(cursor) => cursor.next_batch(cancelled),
        }
    }

    pub(crate) fn next_payload_batch(
        &mut self,
        cancelled: &AtomicBool,
    ) -> Result<Option<ExecBatch>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match self {
            SpineRangeCursor::Empty => Ok(None),
            SpineRangeCursor::SingleMem {
                run,
                offset,
                end,
                target_batch_size,
            } => {
                if *offset >= *end {
                    return Ok(None);
                }
                let len = (*end - *offset).min(*target_batch_size);
                let batch = if *offset == 0 && len == run.batch.num_rows() {
                    run.batch.clone()
                } else {
                    run.batch.slice(*offset, len)
                };
                *offset += len;
                Ok(Some(batch))
            }
            SpineRangeCursor::Merge(cursor) => cursor.next_payload_batch(cancelled),
        }
    }

    /// Find the next distinct live non-NULL timestamp strictly after `after_ts` in sort order
    /// under `prefix` using this reusable cursor.
    pub(crate) fn next_live_timestamp(
        &mut self,
        prefix: &[u8],
        dir: SortKeyDir,
        after_ts: Option<i64>,
        bloom_compatible: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<i64>> {
        let bound_val = after_ts.map(crate::types::Value::Timestamp);
        let range = if dir.asc {
            crate::exec::keys::encode_temporal_bounds(
                prefix,
                dir,
                bound_val.as_ref().map(|v| (v, false)),
                None,
                bloom_compatible,
            )
        } else {
            crate::exec::keys::encode_temporal_bounds(
                prefix,
                dir,
                None,
                bound_val.as_ref().map(|v| (v, false)),
                bloom_compatible,
            )
        };
        let Some(range) = range else {
            return Ok(None);
        };
        self.seek_range(
            &range.lo,
            range.hi.as_deref(),
            range.bloom_prefix.as_deref(),
            cancelled,
        )?;
        while let Some((eb, keys)) = self.next_batch(cancelled)? {
            let ws = eb.weights_slice();
            for r in 0..eb.num_rows() {
                if ws.map_or(1, |s| s[r]) > 0 {
                    return crate::exec::keys::decode_ordered_timestamp_at(
                        keys.key_at(r),
                        prefix.len(),
                        dir.asc,
                    );
                }
            }
        }
        Ok(None)
    }
}

/// Reusable reverse predecessor cursor over a [`SpineSnapshot`] (avoids re-allocating a
/// [`ReverseMergeCursor`] on each ASOF probe and parks decoded disk blocks across probes).
pub(crate) enum SpinePredecessorCursor {
    Empty,
    SingleMem { run: Arc<MemSpineRun> },
    Reverse(Box<ReverseMergeCursor>),
}

impl SpinePredecessorCursor {
    pub(crate) fn seek_le(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.seek_le_inner(lo, hi, bloom_prefix, false, cancelled)
    }

    pub(crate) fn seek_le_keyed(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.seek_le_inner(lo, hi, bloom_prefix, true, cancelled)
    }

    fn seek_le_inner(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        with_key: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }

        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("predecessor_seek", 1);
        match self {
            SpinePredecessorCursor::Empty => Ok(None),
            SpinePredecessorCursor::SingleMem { run } => single_mem_seek_le(run, lo, hi, with_key),
            SpinePredecessorCursor::Reverse(cursor) => {
                if with_key {
                    cursor.seek_le_keyed(lo, hi, bloom_prefix, cancelled)
                } else {
                    cursor.seek_le(lo, hi, bloom_prefix, cancelled)
                }
            }
        }
    }
}
