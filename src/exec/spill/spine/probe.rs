use super::*;

/// Forward-sweeping exact weight prober caching the active decoded block per on-disk run so
/// batches of sorted point lookups decode each touched disk block once instead of once per row.
pub(crate) struct SpineWeightProbe {
    pub(super) runs: Vec<WeightProbeRun>,
    pub(super) memory: Arc<MemoryManager>,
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
    fn evict_all_disk_blocks(&mut self) {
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
        reader: &RunFileReader,
        block_idx: usize,
    ) -> Result<DecodedRunBlock> {
        reader.read_block_reserved(
            block_idx,
            memory.reserve_with_kind("spine_weight_probe", ReservationKind::Spine, None),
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
                            let decoded = match Self::load_disk_block(&self.memory, &reader, b_idx)
                            {
                                Ok(blk) => blk,
                                Err(Error::MemoryLimitExceeded { .. }) => {
                                    // Under a tight cap, evict other runs' cached blocks and retry.
                                    self.evict_all_disk_blocks();
                                    Self::load_disk_block(&self.memory, &reader, b_idx)?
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
