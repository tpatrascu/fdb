use super::*;

/// Constant-time cloneable, lock-free immutable snapshot of a [`ColumnarSpine`] (or a
/// consolidated, potentially spill-backed delta).
#[derive(Debug, Clone)]
pub struct SpineSnapshot {
    schema: SchemaRef,
    pub(super) runs: SpineRunList,
    memory: Arc<MemoryManager>,
    target_batch_size: usize,
}

impl SpineSnapshot {
    /// Construct an empty snapshot carrying zero runs.
    pub fn empty(schema: SchemaRef, memory: Arc<MemoryManager>, target_batch_size: usize) -> Self {
        Self {
            schema,
            runs: Arc::new(SpineRuns::default()),
            memory,
            target_batch_size: target_batch_size.max(1),
        }
    }

    /// Construct a snapshot directly over an immutable list of runs.
    pub fn from_runs(
        schema: SchemaRef,
        runs: impl IntoSpineRunList,
        memory: Arc<MemoryManager>,
        target_batch_size: usize,
    ) -> Self {
        Self {
            schema,
            runs: runs.into_spine_run_list(),
            memory,
            target_batch_size: target_batch_size.max(1),
        }
    }

    /// The same contents, with the work of reading them charged to `memory`. The runs keep
    /// their own charges.
    #[doc(hidden)]
    pub fn with_memory(mut self, memory: &Arc<MemoryManager>) -> Self {
        if !Arc::ptr_eq(&self.memory, memory) {
            self.memory = Arc::clone(memory);
        }
        self
    }

    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[inline]
    pub fn runs(&self) -> &[SpineRun] {
        &self.runs
    }

    #[inline]
    pub fn run_count(&self) -> usize {
        self.runs.len()
    }

    #[inline]
    pub fn is_physically_empty(&self) -> bool {
        self.runs.iter().all(SpineRun::is_empty)
    }

    #[inline]
    pub fn memory(&self) -> &Arc<MemoryManager> {
        &self.memory
    }

    #[inline]
    pub fn target_batch_size(&self) -> usize {
        self.target_batch_size
    }

    /// Total `MemoryManager` bytes reserved by this snapshot's run list and runs (in-memory runs
    /// plus on-disk reader metadata).
    #[doc(hidden)]
    pub fn total_reserved_bytes(&self) -> usize {
        let mut total = self.runs.charged_bytes();
        for run in self.runs.iter() {
            total = total.saturating_add(match run {
                SpineRun::InMemory(m) => m.mem_bytes(),
                SpineRun::OnDisk(r) => r.reserved_metadata_bytes(),
            });
        }
        total
    }

    /// Approximate total retained byte footprint (in-memory + on-disk) for bounded subscriber caps.
    pub fn total_bytes_estimate(&self) -> usize {
        self.runs.iter().fold(0usize, |acc, run| {
            acc.saturating_add(run.mem_bytes())
                .saturating_add(usize::try_from(run.disk_bytes()).unwrap_or(usize::MAX))
        })
    }

    /// Build a new immutable overlay snapshot combining `self`'s runs with `extra` runs.
    pub fn with_extra_runs(&self, extra: &[SpineRun]) -> Self {
        if extra.is_empty() {
            return self.clone();
        }
        let mut combined = Vec::with_capacity(self.runs.len() + extra.len());
        combined.extend(self.runs.iter().cloned());
        combined.extend(extra.iter().cloned());
        Self {
            schema: Arc::clone(&self.schema),
            runs: Arc::new(SpineRuns::from(combined)),
            memory: Arc::clone(&self.memory),
            target_batch_size: self.target_batch_size,
        }
    }

    /// Stream all consolidated non-zero rows from this snapshot in full-key order.
    pub fn scan_all<'a>(&self, cancelled: &'a AtomicBool) -> Result<SpineScanIter<'a>> {
        self.scan_all_with_account(cancelled, None)
    }

    /// Construct an owned, `'static + Send` streaming cursor charging merge memory to `reservation`
    /// (used by lock-free `SpineScanSource`).
    #[doc(hidden)]
    pub fn owned_scan_cursor(
        &self,
        reservation: MemoryReservation,
    ) -> Result<OwnedSpineScanCursor> {
        let inner = self.build_scan_inner(reservation, None, self.target_batch_size)?;
        Ok(OwnedSpineScanCursor { inner })
    }

    /// Stream all consolidated non-zero rows charging merge memory to `query_account`.
    pub(crate) fn scan_all_with_account<'a>(
        &self,
        cancelled: &'a AtomicBool,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> Result<SpineScanIter<'a>> {
        let kind = if query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        let res = self
            .memory
            .reserve_with_kind("spine_scan_cursor", kind, query_account);
        let inner = self.build_scan_inner(res, None, self.target_batch_size)?;
        Ok(SpineScanIter { inner, cancelled })
    }

    pub(super) fn retention_scan<'a>(
        &self,
        cancelled: &'a AtomicBool,
        skip: Option<super::super::merge::BlockSkip>,
    ) -> Result<SpineScanIter<'a>> {
        let res = self
            .memory
            .reserve_with_kind("spine_scan_cursor", ReservationKind::Spine, None);
        let inner = self.build_scan_inner(res, skip, self.target_batch_size)?;
        Ok(SpineScanIter { inner, cancelled })
    }

    fn build_scan_inner(
        &self,
        res: MemoryReservation,
        skip: Option<super::super::merge::BlockSkip>,
        batch_size: usize,
    ) -> Result<SpineScanInner> {
        if self.runs.is_empty() {
            return Ok(SpineScanInner::Empty);
        }
        if self.runs.len() == 1
            && let SpineRun::InMemory(mem) = &self.runs[0]
            && !mem.has_split_pieces
        {
            return Ok(SpineScanInner::SingleMem {
                run: Arc::clone(mem),
                offset: 0,
                end: mem.batch.num_rows(),
                target_batch_size: batch_size,
            });
        }
        let sources: Vec<MergeRunSource> = self
            .runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(SpineScanInner::Empty);
        }
        let mut cursor = MergeCursor::new_filtered(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size,
            skip,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineScanInner::Merge(Box::new(cursor)))
    }

    /// Stream all consolidated non-zero rows whose `full_key` starts with `prefix`.
    pub fn seek_prefix_iter<'a>(
        &self,
        prefix: &[u8],
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.seek_prefix_iter_with_batch_size(prefix, self.target_batch_size, cancelled)
    }

    fn seek_prefix_iter_with_batch_size<'a>(
        &self,
        prefix: &[u8],
        batch_size: usize,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        let matching: Vec<&SpineRun> = self
            .runs
            .iter()
            .filter(|r| r.may_contain_prefix(prefix))
            .collect();
        if matching.is_empty() {
            return Ok(SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            });
        }
        if matching.len() == 1
            && let SpineRun::InMemory(mem) = matching[0]
            && !mem.has_split_pieces
        {
            let lo = binary_search_keys(&mem.keys, prefix);
            let hi = match prefix_successor(prefix) {
                Some(succ) => binary_search_keys(&mem.keys, &succ),
                None => mem.keys.len(),
            };
            if lo >= hi {
                return Ok(SpineScanIter {
                    inner: SpineScanInner::Empty,
                    cancelled,
                });
            }
            return Ok(SpineScanIter {
                inner: SpineScanInner::SingleMem {
                    run: Arc::clone(mem),
                    offset: lo,
                    end: hi,
                    target_batch_size: batch_size.max(1),
                },
                cancelled,
            });
        }
        let sources: Vec<MergeRunSource> = matching
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res =
            self.memory
                .reserve_with_kind("spine_prefix_cursor", ReservationKind::Spine, None);
        let mut cursor = MergeCursor::new_for_prefix(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            prefix,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineScanIter {
            inner: SpineScanInner::Merge(Box::new(cursor)),
            cancelled,
        })
    }

    /// Stream all consolidated non-zero rows whose `full_key` lies in `[lo, hi)` (inclusive
    /// `lo`, optional exclusive `hi`) without decoding out-of-range disk blocks.
    pub fn seek_range_iter<'a>(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.seek_range_iter_with_bloom(lo, hi, None, cancelled)
    }

    /// Stream all consolidated non-zero rows in `[lo, hi)`, consulting run Bloom filters when
    /// `bloom_prefix` is an exact, descriptor-compatible prefix covering the entire range.
    pub fn seek_range_iter_with_bloom<'a>(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        self.seek_range_iter_inner(lo, hi, bloom_prefix, self.target_batch_size, cancelled)
    }

    fn seek_range_iter_inner<'a>(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        batch_size: usize,
        cancelled: &'a AtomicBool,
    ) -> Result<SpineScanIter<'a>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        if hi.is_some_and(|h| lo >= h) {
            return Ok(SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            });
        }
        let matching: Vec<&SpineRun> = self
            .runs
            .iter()
            .filter(|r| r.may_overlap_range(lo, hi, bloom_prefix))
            .collect();
        if matching.is_empty() {
            return Ok(SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            });
        }
        if matching.len() == 1
            && let SpineRun::InMemory(mem) = matching[0]
            && !mem.has_split_pieces
        {
            let start = binary_search_keys(&mem.keys, lo);
            let end = match hi {
                Some(h) => binary_search_keys(&mem.keys, h),
                None => mem.keys.len(),
            };
            if start >= end {
                return Ok(SpineScanIter {
                    inner: SpineScanInner::Empty,
                    cancelled,
                });
            }
            return Ok(SpineScanIter {
                inner: SpineScanInner::SingleMem {
                    run: Arc::clone(mem),
                    offset: start,
                    end,
                    target_batch_size: batch_size.max(1),
                },
                cancelled,
            });
        }
        let sources: Vec<MergeRunSource> = matching
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res = self
            .memory
            .reserve_with_kind("spine_range_cursor", ReservationKind::Spine, None);
        let mut cursor = MergeCursor::new_for_range(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            lo,
            hi,
            bloom_prefix,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineScanIter {
            inner: SpineScanInner::Merge(Box::new(cursor)),
            cancelled,
        })
    }

    /// Find the greatest surviving positive full key in `[lo, hi)` across all runs (summing
    /// signed pieces across blocks and levels in checked `i128` before testing presence).
    pub fn seek_le(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.seek_le_inner(lo, hi, bloom_prefix, false, cancelled)
    }

    /// Like [`Self::seek_le`], additionally returning the winning row's [`OwnedEncodedKeys`].
    pub fn seek_le_keyed(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.seek_le_inner(lo, hi, bloom_prefix, true, cancelled)
    }

    fn seek_le_inner(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        with_key: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        if hi.is_some_and(|h| lo >= h) {
            return Ok(None);
        }
        let matching: Vec<&SpineRun> = self
            .runs
            .iter()
            .filter(|r| r.may_overlap_range(lo, hi, bloom_prefix))
            .collect();
        if matching.is_empty() {
            return Ok(None);
        }
        if matching.len() == 1
            && let SpineRun::InMemory(mem) = matching[0]
            && !mem.has_split_pieces
        {
            return single_mem_seek_le(mem, lo, hi, with_key);
        }
        let sources: Vec<MergeRunSource> = matching
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res = self
            .memory
            .reserve_with_kind("spine_rev_cursor", ReservationKind::Spine, None);
        let mut cursor = ReverseMergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            res,
        )?;
        if with_key {
            cursor.seek_le_keyed(lo, hi, bloom_prefix, cancelled)
        } else {
            cursor.seek_le(lo, hi, bloom_prefix, cancelled)
        }
    }

    /// Construct a reusable seekable range cursor over this snapshot for repeated sorted range
    /// lookups (band joins, rolling windows, next-timestamp checks) without re-allocating a
    /// [`MergeCursor`] per probe.
    pub(crate) fn reusable_range_cursor(&self, batch_size: usize) -> Result<SpineRangeCursor> {
        self.reusable_range_cursor_with_account(batch_size, None)
    }

    /// Like [`Self::reusable_range_cursor`], charging merge buffers to `query_account` (`Olap`)
    /// when provided.
    pub(crate) fn reusable_range_cursor_with_account(
        &self,
        batch_size: usize,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> Result<SpineRangeCursor> {
        let non_empty: Vec<&SpineRun> = self.runs.iter().filter(|r| !r.is_empty()).collect();
        if non_empty.is_empty() {
            return Ok(SpineRangeCursor::Empty);
        }
        if non_empty.len() == 1
            && let SpineRun::InMemory(mem) = non_empty[0]
            && !mem.has_split_pieces
        {
            return Ok(SpineRangeCursor::SingleMem {
                run: Arc::clone(mem),
                offset: 0,
                end: 0,
                target_batch_size: batch_size.max(1),
            });
        }
        let sources: Vec<MergeRunSource> = non_empty
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let kind = if query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        let res = self
            .memory
            .reserve_with_kind("spine_reusable_range_cursor", kind, query_account);
        let mut cursor = MergeCursor::new_for_range(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            &[],
            Some(&[]),
            None,
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpineRangeCursor::Merge(Box::new(cursor)))
    }

    /// Construct a reusable reverse predecessor cursor over this snapshot for repeated `seek_le`
    /// lookups (e.g., ASOF joins) while parking decoded disk blocks across consecutive probes.
    pub(crate) fn reusable_predecessor_cursor(&self) -> Result<SpinePredecessorCursor> {
        self.reusable_predecessor_cursor_with_account(None)
    }

    /// Like [`Self::reusable_predecessor_cursor`], charging reverse merge buffers to
    /// `query_account` (`Olap`) when provided.
    pub(crate) fn reusable_predecessor_cursor_with_account(
        &self,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> Result<SpinePredecessorCursor> {
        let non_empty: Vec<&SpineRun> = self.runs.iter().filter(|r| !r.is_empty()).collect();
        if non_empty.is_empty() {
            return Ok(SpinePredecessorCursor::Empty);
        }
        if non_empty.len() == 1
            && let SpineRun::InMemory(mem) = non_empty[0]
            && !mem.has_split_pieces
        {
            return Ok(SpinePredecessorCursor::SingleMem {
                run: Arc::clone(mem),
            });
        }
        let sources: Vec<MergeRunSource> = non_empty
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let kind = if query_account.is_some() {
            ReservationKind::Olap
        } else {
            ReservationKind::Spine
        };
        let res = self
            .memory
            .reserve_with_kind("spine_reusable_rev_cursor", kind, query_account);
        let cursor = ReverseMergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            res,
        )?;
        Ok(SpinePredecessorCursor::Reverse(Box::new(cursor)))
    }

    /// Find the next distinct live non-NULL timestamp strictly after `after_ts` in sort order
    /// (`> after_ts` when `dir.asc`, `< after_ts` when `!dir.asc`) under `prefix` (or the first
    /// live non-NULL timestamp under `prefix` when `after_ts` is `None`).
    pub fn next_live_timestamp(
        &self,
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
        let mut iter = self.seek_range_iter_inner(
            &range.lo,
            range.hi.as_deref(),
            range.bloom_prefix.as_deref(),
            16,
            cancelled,
        )?;
        while let Some((eb, keys)) = iter.next_batch()? {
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

    /// Exact consolidated weight (`i128`) for `full_key` across all in-memory and on-disk runs,
    /// summing any signed pieces spanning runs or block boundaries.
    pub fn get_exact_weight(&self, full_key: &[u8]) -> Result<i128> {
        let mut total = 0i128;
        for run in self.runs.iter() {
            if !run.may_contain_key(full_key) {
                continue;
            }
            match run {
                SpineRun::InMemory(mem) => {
                    let mut pos = binary_search_keys(&mem.keys, full_key);
                    let weights = mem.batch.weights_slice();
                    while pos < mem.keys.len() && mem.keys.key_at(pos) == full_key {
                        let w = weights.map_or(1i64, |ws| ws[pos]);
                        total = total.checked_add(i128::from(w)).ok_or_else(|| {
                            Error::SqlExec("Z-set weight overflow in spine point lookup".into())
                        })?;
                        pos += 1;
                    }
                }
                SpineRun::OnDisk(reader) => {
                    let Some(mut b_idx) = reader.seek_block(full_key)? else {
                        continue;
                    };
                    let block_count = reader.block_count();
                    while b_idx < block_count {
                        if reader.block_min_key_gt(b_idx, full_key) {
                            break;
                        }
                        let decoded = reader.read_block_reserved(
                            b_idx,
                            self.memory.reserve_with_kind(
                                "spine_point_get",
                                ReservationKind::Spine,
                                None,
                            ),
                        )?;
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

    /// Construct a reusable sorted-key weight prober that caches decoded disk blocks across
    /// consecutive sorted probes (converting N point reads into one forward block sweep).
    pub(crate) fn weight_probe(&self) -> SpineWeightProbe {
        self.weight_probe_with_account(None)
    }

    pub(crate) fn weight_probe_with_account(
        &self,
        query_account: Option<Arc<QueryMemoryAccount>>,
    ) -> SpineWeightProbe {
        let runs = self
            .runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(|run| match run {
                SpineRun::InMemory(mem) => WeightProbeRun::InMemory {
                    run: Arc::clone(mem),
                    pos: 0,
                },
                SpineRun::OnDisk(reader) => WeightProbeRun::OnDisk {
                    reader: Arc::clone(reader),
                    cached_block_idx: None,
                    cached_block: None,
                },
            })
            .collect();
        SpineWeightProbe {
            runs,
            memory: Arc::clone(&self.memory),
            query_account,
        }
    }

    /// Construct a reusable seekable prefix cursor for repeated sorted prefix lookups (e.g.
    /// `SpineGroupByOp` `MIN`/`MAX` and `state_spine` lookups) without allocating a fresh
    /// `MergeCursor` per group.
    pub(crate) fn reusable_prefix_cursor(&self, batch_size: usize) -> Result<SpinePrefixCursor> {
        self.reusable_prefix_cursor_with_account(batch_size, None)
    }

    pub(crate) fn reusable_prefix_cursor_with_account(
        &self,
        batch_size: usize,
        account: Option<Arc<QueryMemoryAccount>>,
    ) -> Result<SpinePrefixCursor> {
        let non_empty: Vec<&SpineRun> = self.runs.iter().filter(|r| !r.is_empty()).collect();
        if non_empty.is_empty() {
            return Ok(SpinePrefixCursor::Empty);
        }
        if non_empty.len() == 1
            && let SpineRun::InMemory(mem) = non_empty[0]
            && !mem.has_split_pieces
        {
            return Ok(SpinePrefixCursor::SingleMem {
                run: Arc::clone(mem),
            });
        }
        let sources: Vec<MergeRunSource> = non_empty
            .into_iter()
            .map(SpineRun::to_merge_source)
            .collect();
        let res = self.memory.reserve_with_kind(
            "spine_reusable_prefix_cursor",
            ReservationKind::Spine,
            account,
        );
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: false,
            },
            batch_size.max(1),
            res,
        )?;
        let out_cap = (self.memory.limit_bytes() / 32).clamp(32 * 1024, 1024 * 1024);
        cursor.set_output_limit(out_cap);
        Ok(SpinePrefixCursor::Merge(Box::new(cursor)))
    }

    /// Return the very first consolidated row with `weight > 0` under `prefix` (in key order),
    /// retaining its batch ownership until the caller drops it (`F-003`).
    ///
    /// Used by `SpineGroupByOp` for retraction-safe O(log B) `MIN`/`MAX` queries.
    pub fn first_positive_under_prefix(
        &self,
        prefix: &[u8],
        cancelled: &AtomicBool,
    ) -> Result<Option<(ExecBatch, usize)>> {
        let mut iter = self.seek_prefix_iter_with_batch_size(prefix, 16, cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            if let Some(ws) = eb.weights_slice() {
                for (i, &w) in ws.iter().enumerate() {
                    if w > 0 {
                        return Ok(Some((eb, i)));
                    }
                }
            } else if !eb.is_empty() {
                return Ok(Some((eb, 0)));
            }
        }
        Ok(None)
    }

    /// Stream the positive-weight slice `[offset, offset + limit)` in sorted key order,
    /// accounting for row multiplicities without expanding weights into repeated rows. Reads in
    /// batches of at most `offset + limit` rows, since preparing a batch costs as much as its size.
    pub fn positive_range_iter<'a>(
        &self,
        offset: usize,
        limit: usize,
        cancelled: &'a AtomicBool,
    ) -> Result<SpinePositiveRangeIter<'a>> {
        let inner = if limit == 0 {
            SpineScanIter {
                inner: SpineScanInner::Empty,
                cancelled,
            }
        } else {
            let batch_size = offset
                .saturating_add(limit)
                .min(self.target_batch_size)
                .max(1);
            let res =
                self.memory
                    .reserve_with_kind("spine_scan_cursor", ReservationKind::Spine, None);
            SpineScanIter {
                inner: self.build_scan_inner(res, None, batch_size)?,
                cancelled,
            }
        };
        Ok(SpinePositiveRangeIter {
            inner,
            memory: Arc::clone(&self.memory),
            skip_remaining: offset as u128,
            take_remaining: limit as u128,
        })
    }
}

pub(super) enum SpineScanInner {
    Empty,
    SingleMem {
        run: Arc<MemSpineRun>,
        offset: usize,
        end: usize,
        target_batch_size: usize,
    },
    Merge(Box<MergeCursor>),
}

/// Owned `'static + Send` streaming cursor over consolidated non-zero `(ExecBatch, EncodedKeys)`
/// from a [`SpineSnapshot`].
#[doc(hidden)]
pub struct OwnedSpineScanCursor {
    inner: SpineScanInner,
}

impl OwnedSpineScanCursor {
    /// Returns `true` when no further batches can be yielded by this cursor.
    #[doc(hidden)]
    pub fn is_exhausted(&self) -> bool {
        match &self.inner {
            SpineScanInner::Empty => true,
            SpineScanInner::SingleMem { offset, end, .. } => *offset >= *end,
            SpineScanInner::Merge(cursor) => cursor.is_exhausted(),
        }
    }

    #[doc(hidden)]
    pub fn next_payload_batch(&mut self, cancelled: &AtomicBool) -> Result<Option<ExecBatch>> {
        if cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match &mut self.inner {
            SpineScanInner::Empty => Ok(None),
            SpineScanInner::SingleMem {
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
            SpineScanInner::Merge(cursor) => cursor.next_payload_batch(cancelled),
        }
    }
}

/// Streaming iterator over consolidated non-zero `(ExecBatch, OwnedEncodedKeys)` from a [`SpineSnapshot`].
pub struct SpineScanIter<'a> {
    pub(super) inner: SpineScanInner,
    cancelled: &'a AtomicBool,
}

impl SpineScanIter<'_> {
    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match &mut self.inner {
            SpineScanInner::Empty => Ok(None),
            SpineScanInner::SingleMem {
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
                    let mut key_res = run.reservation.sibling("spine_scan_keys_slice");
                    key_res.try_grow(key_bytes)?;
                    let sliced = run.keys.slice(*offset, len);
                    key_res.resize(sliced.memory_bytes())?;
                    if !sliced.is_empty() {
                        crate::exec::block::note_scan_output_key_built();
                    }
                    (
                        run.batch.slice(*offset, len),
                        OwnedEncodedKeys::with_reservation(sliced, key_res),
                    )
                };
                *offset += len;
                Ok(Some((batch, keys)))
            }
            SpineScanInner::Merge(cursor) => cursor.next_batch(self.cancelled),
        }
    }

    /// Stream the next consolidated payload batch without slicing or copying output keys (`F-013`).
    pub fn next_payload_batch(&mut self) -> Result<Option<ExecBatch>> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(Error::Cancelled);
        }
        match &mut self.inner {
            SpineScanInner::Empty => Ok(None),
            SpineScanInner::SingleMem {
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
            SpineScanInner::Merge(cursor) => cursor.next_payload_batch(self.cancelled),
        }
    }
}

/// Streaming iterator emitting the exact `[offset, offset + limit)` positive-weight window of a
/// [`SpineSnapshot`] (counting multiplicities toward `offset` and `limit`).
pub struct SpinePositiveRangeIter<'a> {
    pub(super) inner: SpineScanIter<'a>,
    memory: Arc<MemoryManager>,
    skip_remaining: u128,
    take_remaining: u128,
}

impl SpinePositiveRangeIter<'_> {
    /// Whether the window is full. Otherwise the snapshot has no more rows for it, once the
    /// iterator has ended.
    pub(crate) fn is_complete(&self) -> bool {
        self.take_remaining == 0
    }

    fn collect_positive_indices(&mut self, eb: &ExecBatch) -> (Vec<u32>, Vec<i64>) {
        let n = eb.num_rows();
        let ws = eb.weights_slice();
        let mut indices: Vec<u32> = Vec::new();
        let mut out_weights: Vec<i64> = Vec::new();
        for row in 0..n {
            let w = ws.map_or(1i64, |s| s[row]);
            if w <= 0 {
                continue;
            }
            let mut avail = w as u128;
            if self.skip_remaining > 0 {
                let skipped = self.skip_remaining.min(avail);
                self.skip_remaining -= skipped;
                avail -= skipped;
            }
            if avail == 0 {
                continue;
            }
            let taken = avail.min(self.take_remaining);
            self.take_remaining -= taken;
            indices.push(row as u32);
            out_weights.push(taken as i64);
            if self.take_remaining == 0 {
                break;
            }
        }
        (indices, out_weights)
    }

    fn materialize_positive_batch(
        &self,
        eb: ExecBatch,
        indices: &[u32],
        out_weights: Vec<i64>,
    ) -> Result<ExecBatch> {
        let n = eb.num_rows();
        if indices.len() == n {
            let mut w_res =
                self.memory
                    .reserve_with_kind("spine_range_weights", ReservationKind::Spine, None);
            w_res.try_grow(out_weights.len().saturating_mul(size_of::<i64>()))?;
            let w_arr = Int64Array::from(out_weights);
            w_res.resize(logical_array_bytes(&w_arr))?;
            Ok(ExecBatch::from_derived(
                eb.batch.clone(),
                Some(w_arr),
                &[&eb],
                Some(w_res),
            ))
        } else {
            let sizer = BatchRowSizer::from_exec_batch(&eb);
            let payload_bytes = indices.iter().fold(0usize, |acc, &r| {
                acc.saturating_add(sizer.row_bytes(r as usize))
            });
            let idx_bytes = indices.len().saturating_mul(size_of::<u32>());
            let w_bytes = out_weights.len().saturating_mul(size_of::<i64>());
            let wrapper_bytes = eb
                .batch
                .num_columns()
                .saturating_mul(128)
                .saturating_add(256);
            let peak = payload_bytes
                .saturating_mul(2)
                .saturating_add(idx_bytes)
                .saturating_add(w_bytes)
                .saturating_add(wrapper_bytes);
            let mut batch_res =
                self.memory
                    .reserve_with_kind("spine_range_gather", ReservationKind::Spine, None);
            batch_res.try_grow(peak)?;
            let idx_arr = UInt32Array::from(indices.to_vec());
            let gathered = take_record_batch(&eb.batch, &idx_arr)?;
            let taken_rb = compact_owned_byte_view_record_batch(gathered)?;
            let out_eb = ExecBatch::with_weights(taken_rb, Int64Array::from(out_weights))?;
            batch_res.resize(exec_batch_memory_bytes(&out_eb))?;
            Ok(out_eb.attach_reservation(batch_res))
        }
    }

    pub fn next_batch(&mut self) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        if self.take_remaining == 0 {
            return Ok(None);
        }
        while let Some((eb, keys)) = self.inner.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            let n = eb.num_rows();
            let (indices, out_weights) = self.collect_positive_indices(&eb);
            if indices.is_empty() {
                if self.take_remaining == 0 {
                    return Ok(None);
                }
                continue;
            }
            let taken_keys = if indices.len() == n {
                keys
            } else {
                let key_bytes = keys.take_memory_bytes(&indices);
                let mut key_res = self.memory.reserve_with_kind(
                    "spine_range_keys_take",
                    ReservationKind::Spine,
                    None,
                );
                key_res.try_grow(key_bytes)?;
                let taken = keys.take(&indices)?;
                key_res.resize(taken.memory_bytes())?;
                if !taken.is_empty() {
                    crate::exec::block::note_scan_output_key_built();
                }
                OwnedEncodedKeys::with_reservation(taken, key_res)
            };
            let out_eb = self.materialize_positive_batch(eb, &indices, out_weights)?;
            return Ok(Some((out_eb, taken_keys)));
        }
        Ok(None)
    }

    /// Stream the positive-weight slice without building or copying output keys (`F-013`).
    pub fn next_payload_batch(&mut self) -> Result<Option<ExecBatch>> {
        if self.take_remaining == 0 {
            return Ok(None);
        }
        while let Some(eb) = self.inner.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            let (indices, out_weights) = self.collect_positive_indices(&eb);
            if indices.is_empty() {
                if self.take_remaining == 0 {
                    return Ok(None);
                }
                continue;
            }
            let out_eb = self.materialize_positive_batch(eb, &indices, out_weights)?;
            return Ok(Some(out_eb));
        }
        Ok(None)
    }
}
