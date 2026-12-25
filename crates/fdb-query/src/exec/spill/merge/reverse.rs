//! Bounded reverse-order k-way merge cursor (`ReverseMergeCursor`) for O(log B) predecessor
//! seeks (`seek_le`) over any mix of in-memory and on-disk sorted runs.

use super::*;

/// One surviving row returned by a reverse predecessor seek (`seek_le`), retaining its own
/// compact 1-row [`ExecBatch`] reservation so decoded disk blocks are never pinned by callers.
#[derive(Debug, Clone)]
pub struct PredecessorHit {
    pub batch: ExecBatch,
    pub row_idx: usize,
    pub weight: i128,
    pub key: Option<OwnedEncodedKeys>,
}

enum RevRunSource {
    InMemory {
        floor_idx: usize,
    },
    OnDisk {
        reader: Arc<RunFileReader>,
        loaded_block_idx: Option<usize>,
        prev_block_idx: Option<usize>,
    },
}

struct RevRunCursor {
    source: RevRunSource,
    current_batch: Option<ExecBatch>,
    current_keys: Option<Arc<EncodedKeys>>,
    /// Active row index within `current_batch`, or `None` when exhausted.
    row_idx: Option<usize>,
    block_reservation: Option<Arc<MemoryReservation>>,
}

impl RevRunCursor {
    fn from_source(src: MergeRunSource) -> Result<Self> {
        match src {
            MergeRunSource::InMemory { batch, keys } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RevRunSource::InMemory { floor_idx: 0 },
                        current_batch: None,
                        current_keys: None,
                        row_idx: None,
                        block_reservation: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "ReverseMergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                Ok(Self {
                    source: RevRunSource::InMemory { floor_idx: 0 },
                    current_batch: Some(batch),
                    current_keys: Some(Arc::new(keys)),
                    row_idx: None,
                    block_reservation: None,
                })
            }
            MergeRunSource::InMemoryShared { batch, keys, owner } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RevRunSource::InMemory { floor_idx: 0 },
                        current_batch: None,
                        current_keys: None,
                        row_idx: None,
                        block_reservation: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "ReverseMergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                Ok(Self {
                    source: RevRunSource::InMemory { floor_idx: 0 },
                    current_batch: Some(batch),
                    current_keys: Some(keys),
                    row_idx: None,
                    block_reservation: Some(owner),
                })
            }
            MergeRunSource::OnDisk(reader) => Ok(Self {
                source: RevRunSource::OnDisk {
                    reader,
                    loaded_block_idx: None,
                    prev_block_idx: None,
                },
                current_batch: None,
                current_keys: None,
                row_idx: None,
                block_reservation: None,
            }),
        }
    }

    #[inline]
    fn is_active(&self) -> bool {
        self.row_idx.is_some()
    }

    #[inline]
    fn current_key(&self) -> &[u8] {
        let row = self.row_idx.expect("active reverse heap run has row_idx");
        self.current_keys
            .as_ref()
            .expect("active reverse heap run has keys")
            .key_at(row)
    }

    #[inline]
    fn current_weight(&self) -> i64 {
        let Some(row) = self.row_idx else {
            return 0;
        };
        let Some(b) = &self.current_batch else {
            return 0;
        };
        match b.weights_slice() {
            Some(ws) => ws[row],
            None => 1,
        }
    }

    fn clear_disk_block(&mut self) {
        self.row_idx = None;
        if let RevRunSource::OnDisk {
            loaded_block_idx,
            prev_block_idx,
            ..
        } = &mut self.source
        {
            self.current_batch = None;
            self.current_keys = None;
            self.block_reservation = None;
            *loaded_block_idx = None;
            *prev_block_idx = None;
        }
    }

    fn disk_block_bytes(&self) -> usize {
        match (&self.source, &self.block_reservation) {
            (RevRunSource::OnDisk { .. }, Some(charge)) => charge.reserved(),
            _ => 0,
        }
    }

    fn exhaust_disk(&mut self, park_bytes: usize) {
        self.row_idx = None;
        let bytes = self.disk_block_bytes();
        if bytes == 0 || bytes > park_bytes {
            self.clear_disk_block();
        } else if let RevRunSource::OnDisk { prev_block_idx, .. } = &mut self.source {
            *prev_block_idx = None;
        }
    }

    fn will_evict_block_on_retreat(&self, lo: &[u8]) -> bool {
        if !matches!(self.source, RevRunSource::OnDisk { .. }) {
            return false;
        }
        match self.row_idx {
            None | Some(0) => true,
            Some(r) => self
                .current_keys
                .as_ref()
                .is_none_or(|keys| keys.key_at(r - 1) < lo),
        }
    }

    fn load_disk_block(&mut self, block_idx: usize, reservation: &MemoryReservation) -> Result<()> {
        // Release any prior block first so tight memory caps never overlap two blocks for one run.
        self.clear_disk_block();
        let RevRunSource::OnDisk {
            reader,
            loaded_block_idx,
            prev_block_idx,
        } = &mut self.source
        else {
            return Ok(());
        };
        let DecodedRunBlock {
            batch,
            keys,
            reservation: charge,
        } = reader.read_merge_head(block_idx, reservation.sibling("merge_rev_block"))?;
        let keys = keys.ok_or_else(|| Error::SpillCorrupt {
            path: reader.path().to_path_buf(),
            reason: format!("reverse sorted merge block {block_idx} missing encoded keys"),
        })?;
        if keys.is_empty() {
            return Err(Error::SpillCorrupt {
                path: reader.path().to_path_buf(),
                reason: format!("reverse sorted merge block {block_idx} has zero keys"),
            });
        }
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::event("merge_rev_block_load", charge.reserved());
        let charge = Arc::new(charge);
        self.current_batch = Some(batch.attach_shared_reservation(Arc::clone(&charge), false));
        self.current_keys = Some(Arc::new(keys));
        self.block_reservation = Some(charge);
        *loaded_block_idx = Some(block_idx);
        *prev_block_idx = block_idx.checked_sub(1);
        Ok(())
    }

    /// Position this reverse cursor at the greatest key in `[lo, hi)`.
    fn seek_last_in_range(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        reservation: &MemoryReservation,
        park_bytes: usize,
    ) -> Result<()> {
        if let Some(hi) = hi
            && lo >= hi
        {
            match &mut self.source {
                RevRunSource::InMemory { .. } => self.row_idx = None,
                RevRunSource::OnDisk { .. } => self.exhaust_disk(park_bytes),
            }
            return Ok(());
        }
        match &mut self.source {
            RevRunSource::InMemory { floor_idx } => {
                let Some(keys) = &self.current_keys else {
                    self.row_idx = None;
                    return Ok(());
                };
                let start = binary_search_keys(keys, lo);
                let end = match hi {
                    Some(h) => binary_search_keys(keys, h),
                    None => keys.len(),
                };
                *floor_idx = start;
                self.row_idx = (start < end).then(|| end - 1);
                Ok(())
            }
            RevRunSource::OnDisk { .. } => {
                let (reader, already_loaded) = match &self.source {
                    RevRunSource::OnDisk {
                        reader,
                        loaded_block_idx,
                        ..
                    } => (Arc::clone(reader), *loaded_block_idx),
                    _ => unreachable!(),
                };
                if !reader.may_overlap_range(lo, hi, bloom_prefix) {
                    self.exhaust_disk(park_bytes);
                    return Ok(());
                }
                let Some(mut blk_idx) = reader.seek_last_block_lt(hi)? else {
                    self.exhaust_disk(park_bytes);
                    return Ok(());
                };
                loop {
                    if reader.block_max_key_lt(blk_idx, lo) {
                        self.exhaust_disk(park_bytes);
                        return Ok(());
                    }
                    if already_loaded == Some(blk_idx) && self.current_keys.is_some() {
                        if let RevRunSource::OnDisk { prev_block_idx, .. } = &mut self.source {
                            *prev_block_idx = blk_idx.checked_sub(1);
                        }
                    } else {
                        self.load_disk_block(blk_idx, reservation)?;
                    }
                    let keys = self.current_keys.as_ref().unwrap();
                    let end = match hi {
                        Some(h) => binary_search_keys(keys, h),
                        None => keys.len(),
                    };
                    if end == 0 {
                        if reader.has_exact_fences() {
                            return Err(Error::SpillCorrupt {
                                path: reader.path().to_path_buf(),
                                reason: format!(
                                    "reverse seek block {blk_idx} min_key disagrees with exclusive upper fence"
                                ),
                            });
                        }
                        if let Some(prev) = blk_idx.checked_sub(1) {
                            blk_idx = prev;
                            continue;
                        }
                        self.exhaust_disk(park_bytes);
                        return Ok(());
                    }
                    let pos = end - 1;
                    if keys.key_at(pos) < lo {
                        self.exhaust_disk(park_bytes);
                        return Ok(());
                    }
                    self.row_idx = Some(pos);
                    return Ok(());
                }
            }
        }
    }

    /// Step backward by one row within `[lo, hi)`, loading the previous disk block on demand.
    fn retreat(
        &mut self,
        lo: &[u8],
        reservation: &MemoryReservation,
        park_bytes: usize,
    ) -> Result<()> {
        let Some(cur_row) = self.row_idx else {
            return Ok(());
        };
        if cur_row > 0 {
            let next_row = cur_row - 1;
            match &self.source {
                RevRunSource::InMemory { floor_idx } => {
                    if next_row < *floor_idx {
                        self.row_idx = None;
                    } else {
                        self.row_idx = Some(next_row);
                    }
                }
                RevRunSource::OnDisk { .. } => {
                    let keys = self.current_keys.as_ref().unwrap();
                    if keys.key_at(next_row) < lo {
                        self.exhaust_disk(park_bytes);
                    } else {
                        self.row_idx = Some(next_row);
                    }
                }
            }
            return Ok(());
        }
        // `cur_row == 0`: advance to previous disk block (or exhaust in-memory run).
        match &self.source {
            RevRunSource::InMemory { .. } => {
                self.row_idx = None;
                Ok(())
            }
            RevRunSource::OnDisk { prev_block_idx, .. } => {
                let prev = *prev_block_idx;
                let Some(prev_blk) = prev else {
                    self.exhaust_disk(park_bytes);
                    return Ok(());
                };
                self.retreat_to_disk_block(prev_blk, lo, reservation, park_bytes)
            }
        }
    }

    fn retreat_to_disk_block(
        &mut self,
        prev_blk: usize,
        lo: &[u8],
        reservation: &MemoryReservation,
        park_bytes: usize,
    ) -> Result<()> {
        let RevRunSource::OnDisk { reader, .. } = &self.source else {
            return Ok(());
        };
        let reader = Arc::clone(reader);
        if reader.block_max_key_lt(prev_blk, lo) {
            self.exhaust_disk(park_bytes);
            return Ok(());
        }
        self.load_disk_block(prev_blk, reservation)?;
        let keys = self.current_keys.as_ref().unwrap();
        let last = keys.len() - 1;
        if keys.key_at(last) < lo {
            self.exhaust_disk(park_bytes);
        } else {
            self.row_idx = Some(last);
        }
        Ok(())
    }
}

/// Index-based max-heap over active reverse run cursors ordered by `(current_key DESC, run_idx ASC)`.
struct RevRunMaxHeap {
    entries: Vec<usize>,
}

impl RevRunMaxHeap {
    fn with_capacity(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
        }
    }

    #[inline]
    fn clear(&mut self) {
        self.entries.clear();
    }

    #[inline]
    fn peek(&self) -> Option<usize> {
        self.entries.first().copied()
    }

    #[inline]
    fn higher(runs: &[RevRunCursor], a: usize, b: usize) -> bool {
        match runs[a].current_key().cmp(runs[b].current_key()) {
            Ordering::Greater => true,
            Ordering::Less => false,
            Ordering::Equal => a < b,
        }
    }

    #[inline]
    fn push(&mut self, run_idx: usize, runs: &[RevRunCursor]) {
        let mut idx = self.entries.len();
        self.entries.push(run_idx);
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if Self::higher(runs, self.entries[idx], self.entries[parent]) {
                self.entries.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn sift_down(&mut self, mut idx: usize, runs: &[RevRunCursor]) {
        let len = self.entries.len();
        loop {
            let left = idx * 2 + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let best = if right < len && Self::higher(runs, self.entries[right], self.entries[left])
            {
                right
            } else {
                left
            };
            if Self::higher(runs, self.entries[best], self.entries[idx]) {
                self.entries.swap(idx, best);
                idx = best;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn pop(&mut self, runs: &[RevRunCursor]) -> Option<usize> {
        if self.entries.is_empty() {
            return None;
        }
        let top = self.entries.swap_remove(0);
        if !self.entries.is_empty() {
            self.sift_down(0, runs);
        }
        Some(top)
    }

    #[inline]
    fn replace_top(&mut self, runs: &[RevRunCursor]) {
        debug_assert!(!self.entries.is_empty());
        self.sift_down(0, runs);
    }
}

/// Reusable reverse-order k-way merge cursor supporting O(log B) predecessor lookups (`seek_le`)
/// across mixed RAM and disk runs, consolidated signed weight summing, and raw duplicate streams.
pub struct ReverseMergeCursor {
    schema: SchemaRef,
    mode: MergeMode,
    runs: Vec<RevRunCursor>,
    heap: RevRunMaxHeap,
    reservation: MemoryReservation,
    bound_reservation: MemoryReservation,
    floor: Box<[u8]>,
    upper_bound: Option<Box<[u8]>>,
    skipped_cancelled_keys: u64,
    park_bytes: usize,
}

impl ReverseMergeCursor {
    pub fn new(
        schema: SchemaRef,
        sources: Vec<MergeRunSource>,
        mode: MergeMode,
        mut reservation: MemoryReservation,
    ) -> Result<Self> {
        let run_count = sources.len();
        let mut source_memory = reservation.sibling("merge_rev_sources");
        source_memory.try_grow(
            sources
                .capacity()
                .saturating_mul(size_of::<MergeRunSource>()),
        )?;
        let overhead = run_count.saturating_mul(size_of::<RevRunCursor>() + size_of::<usize>());
        reservation.try_grow(overhead)?;
        let bound_reservation = reservation.sibling("merge_rev_bounds");
        let mut runs = Vec::with_capacity(run_count);
        for src in sources {
            runs.push(RevRunCursor::from_source(src)?);
        }
        Ok(Self {
            schema,
            mode,
            runs,
            heap: RevRunMaxHeap::with_capacity(run_count),
            reservation,
            bound_reservation,
            floor: Box::new([]),
            upper_bound: None,
            skipped_cancelled_keys: 0,
            park_bytes: 0,
        })
    }

    #[inline]
    pub fn skipped_cancelled_keys(&self) -> u64 {
        self.skipped_cancelled_keys
    }

    fn clear_position(&mut self) {
        self.heap.clear();
        for cur in &mut self.runs {
            cur.clear_disk_block();
        }
    }

    /// Position all runs at the greatest key in `[lo, hi)` (inclusive `lo`, optional exclusive
    /// `hi`). Replaces the charged bounds transactionally and releases all disk blocks on error.
    pub fn seek_reverse_range(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        let new_bound_bytes = lo.len().saturating_add(hi.map_or(0, <[u8]>::len));
        // Transactional bound resize: leave previous bounds untouched on MemoryLimitExceeded.
        self.bound_reservation.resize(new_bound_bytes)?;
        self.floor = lo.to_vec().into_boxed_slice();
        self.upper_bound = hi.map(|h| h.to_vec().into_boxed_slice());
        self.skipped_cancelled_keys = 0;

        let res = self.seek_runs_reverse(bloom_prefix, cancelled);
        if res.is_err() {
            self.clear_position();
        }
        res
    }

    fn seek_runs_reverse(
        &mut self,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        self.heap.clear();
        let lo = self.floor.as_ref();
        let hi = self.upper_bound.as_deref();
        let kept: usize = self.runs.iter().map(RevRunCursor::disk_block_bytes).sum();
        let free = self.reservation.available_bytes().saturating_add(kept);
        let park_bytes = (free / 4).saturating_sub(kept);
        self.park_bytes = park_bytes;

        // Release loaded disk blocks that will not be reused by this reverse seek BEFORE reading
        // replacement blocks so tight budgets never double-charge two blocks for one run.
        for cur in &mut self.runs {
            let keep = match &cur.source {
                RevRunSource::InMemory { .. } => true,
                RevRunSource::OnDisk {
                    reader,
                    loaded_block_idx,
                    ..
                } => {
                    if loaded_block_idx.is_none() {
                        false
                    } else if !reader.may_overlap_range(lo, hi, bloom_prefix) {
                        park_bytes > 0
                    } else {
                        *loaded_block_idx == reader.seek_last_block_lt(hi)?
                    }
                }
            };
            if !keep {
                cur.clear_disk_block();
            }
        }

        for run_idx in 0..self.runs.len() {
            if cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            let res = &self.reservation;
            match self.runs[run_idx].seek_last_in_range(lo, hi, bloom_prefix, res, park_bytes) {
                Err(error @ Error::MemoryLimitExceeded { .. }) => {
                    let mut released = false;
                    for (idx, cur) in self.runs.iter_mut().enumerate() {
                        let later = idx > run_idx || !cur.is_active();
                        if idx != run_idx && later && cur.disk_block_bytes() > 0 {
                            cur.clear_disk_block();
                            released = true;
                        }
                    }
                    if !released {
                        return Err(error);
                    }
                    self.runs[run_idx].seek_last_in_range(lo, hi, bloom_prefix, res, 0)?;
                }
                sought => sought?,
            }
            if self.runs[run_idx].is_active() {
                self.heap.push(run_idx, &self.runs);
            }
        }
        Ok(())
    }

    /// Find the greatest surviving key in `[lo, hi)` (for `SpineConsolidate`, the greatest key
    /// with consolidated net weight `> 0`; for `RawSort`, the greatest raw row).
    pub fn seek_le(
        &mut self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        self.seek_le_inner(lo, hi, bloom_prefix, false, cancelled)
    }

    /// Like [`Self::seek_le`], additionally returning the winning row's [`OwnedEncodedKeys`].
    pub fn seek_le_keyed(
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
        self.seek_reverse_range(lo, hi, bloom_prefix, cancelled)?;
        match self.mode {
            MergeMode::RawSort => self.next_reverse_raw(with_key, cancelled),
            MergeMode::SpineConsolidate { .. } => {
                self.next_reverse_consolidated(true, with_key, cancelled)
            }
            MergeMode::ZSetConsolidate => Err(Error::Unsupported(
                "ReverseMergeCursor does not support ZSetConsolidate".into(),
            )),
        }
    }

    /// Pull the next row in reverse key order without collapsing duplicates (`MergeMode::RawSort`).
    pub fn next_reverse_raw(
        &mut self,
        with_key: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        let Some(run_idx) = self.heap.peek() else {
            return Ok(None);
        };
        let row_idx = self.runs[run_idx].row_idx.expect("active reverse run");
        let weight = i128::from(self.runs[run_idx].current_weight());
        let hit = self.materialize_hit(run_idx, row_idx, weight, with_key);
        let hit = match hit {
            Ok(h) => h,
            Err(e) => {
                self.clear_position();
                return Err(e);
            }
        };
        if let Err(e) = self.retreat_heap_top(None) {
            self.clear_position();
            return Err(e);
        }
        Ok(Some(hit))
    }

    /// Pull the next consolidated key in reverse key order (`MergeMode::SpineConsolidate`),
    /// summing all pieces across blocks and runs in checked `i128` before testing presence.
    /// When `positive_only == true`, skips keys with net weight `<= 0`; otherwise skips `== 0`.
    pub fn next_reverse_consolidated(
        &mut self,
        positive_only: bool,
        with_key: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        let res = self.next_reverse_consolidated_inner(positive_only, with_key, cancelled);
        if res.is_err() {
            self.clear_position();
        }
        res
    }

    fn next_reverse_consolidated_inner(
        &mut self,
        positive_only: bool,
        with_key: bool,
        cancelled: &AtomicBool,
    ) -> Result<Option<PredecessorHit>> {
        let mut key_buf: Vec<u8> = Vec::new();
        let mut key_res = self.reservation.sibling("merge_rev_key");
        let mut iter_count = 0u64;

        while let Some(top_run) = self.heap.peek() {
            if iter_count & 63 == 0 && cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            iter_count += 1;

            let top_row = self.runs[top_run].row_idx.expect("active reverse run");
            let k_slice = self.runs[top_run].current_key();
            key_res.resize(k_slice.len())?;
            key_buf.clear();
            key_buf.extend_from_slice(k_slice);

            let mut acc = i128::from(self.runs[top_run].current_weight());
            // Keep a zero-copy borrow of `(top_run, top_row)` unless `top_run` is about to evict
            // its disk block while we continue summing pieces of `key_buf`.
            let mut rep_borrowed: Option<(usize, usize)> = Some((top_run, top_row));
            let mut rep_owned: Option<(RecordBatch, MemoryReservation)> = None;

            if self.runs[top_run].will_evict_block_on_retreat(&self.floor) {
                rep_owned = Some(self.gather_single_row(top_run, top_row)?);
                rep_borrowed = None;
            }
            self.retreat_heap_top(rep_borrowed.map(|(r, _)| r))?;

            while let Some(r) = self.heap.peek() {
                if self.runs[r].current_key() != key_buf.as_slice() {
                    break;
                }
                if cancelled.load(AtomicOrdering::Relaxed) {
                    return Err(Error::Cancelled);
                }
                let w = i128::from(self.runs[r].current_weight());
                acc = acc.checked_add(w).ok_or_else(|| {
                    Error::SqlExec("Z-set weight overflow during reverse spine seek".into())
                })?;
                if let Some((b_run, b_row)) = rep_borrowed
                    && b_run == r
                    && self.runs[r].will_evict_block_on_retreat(&self.floor)
                {
                    rep_owned = Some(self.gather_single_row(b_run, b_row)?);
                    rep_borrowed = None;
                }
                self.retreat_heap_top(rep_borrowed.map(|(br, _)| br))?;
            }

            let survives = if positive_only { acc > 0 } else { acc != 0 };
            if !survives {
                if acc == 0 {
                    self.skipped_cancelled_keys += 1;
                }
                drop(rep_owned);
                continue;
            }

            let (rb, mut row_res) = match rep_owned {
                Some(owned) => owned,
                None => {
                    let (b_run, b_row) = rep_borrowed.expect("representative present");
                    self.gather_single_row(b_run, b_row)?
                }
            };
            let out_w = i64::try_from(acc).ok();
            let eb = match out_w {
                Some(w) => ExecBatch::with_weights(rb, Int64Array::from(vec![w]))?,
                None => ExecBatch::new(rb),
            };
            row_res.resize(exec_batch_memory_bytes(&eb))?;
            let batch = eb.attach_reservation(row_res);

            let key = if with_key {
                let mut enc = EncodedKeys::new();
                enc.push_key(&key_buf)?;
                let mut out_key_res = self.reservation.sibling("merge_rev_winner_key");
                out_key_res.try_grow(enc.memory_bytes())?;
                Some(OwnedEncodedKeys::with_reservation(enc, out_key_res))
            } else {
                None
            };
            return Ok(Some(PredecessorHit {
                batch,
                row_idx: 0,
                weight: acc,
                key,
            }));
        }
        Ok(None)
    }

    fn gather_single_row(
        &self,
        run_idx: usize,
        row_idx: usize,
    ) -> Result<(RecordBatch, MemoryReservation)> {
        let src = self.runs[run_idx]
            .current_batch
            .as_ref()
            .expect("representative run has batch");
        let gather_bytes = self
            .schema
            .fields()
            .len()
            .saturating_mul(384)
            .saturating_add(spill_gather_row_bytes(&src.batch, row_idx))
            .saturating_add(RAW_GATHER_ROW_OVERHEAD)
            .saturating_add(view_selection_scratch(&src.batch))
            .saturating_add(256);
        let mut res = self.reservation.sibling("merge_rev_winner");
        res.try_grow(gather_bytes)?;
        let rb = gather_interleaved(
            &self.schema,
            std::slice::from_ref(&src.batch),
            &[(0, row_idx)],
        )?;
        res.resize(record_batch_memory_bytes(&rb).saturating_add(64))?;
        Ok((rb, res))
    }

    fn materialize_hit(
        &self,
        run_idx: usize,
        row_idx: usize,
        weight: i128,
        with_key: bool,
    ) -> Result<PredecessorHit> {
        let (rb, mut row_res) = self.gather_single_row(run_idx, row_idx)?;
        let eb = if let Ok(w) = i64::try_from(weight) {
            ExecBatch::with_weights(rb, Int64Array::from(vec![w]))?
        } else {
            ExecBatch::new(rb)
        };
        row_res.resize(exec_batch_memory_bytes(&eb))?;
        let batch = eb.attach_reservation(row_res);
        let key = if with_key {
            let k_slice = self.runs[run_idx].current_key();
            let mut enc = EncodedKeys::new();
            enc.push_key(k_slice)?;
            let mut out_key_res = self.reservation.sibling("merge_rev_winner_key");
            out_key_res.try_grow(enc.memory_bytes())?;
            Some(OwnedEncodedKeys::with_reservation(enc, out_key_res))
        } else {
            None
        };
        Ok(PredecessorHit {
            batch,
            row_idx: 0,
            weight,
            key,
        })
    }

    fn retreat_heap_top(&mut self, protected_run: Option<usize>) -> Result<()> {
        let run_idx = self.heap.peek().expect("non-empty reverse heap");
        let lo = self.floor.as_ref();
        let park_bytes = self.park_bytes;
        let retry_blk = match &self.runs[run_idx].source {
            RevRunSource::OnDisk { prev_block_idx, .. }
                if self.runs[run_idx].row_idx == Some(0) =>
            {
                *prev_block_idx
            }
            _ => None,
        };
        let res = &self.reservation;
        let step = self.runs[run_idx].retreat(lo, res, park_bytes);
        match step {
            Ok(()) => {}
            Err(error @ Error::MemoryLimitExceeded { .. }) => {
                // Evict parked disk blocks on inactive runs (never evicting a borrowed rep) and retry once.
                let mut released = false;
                for (idx, cur) in self.runs.iter_mut().enumerate() {
                    if idx != run_idx
                        && Some(idx) != protected_run
                        && !cur.is_active()
                        && cur.disk_block_bytes() > 0
                    {
                        cur.clear_disk_block();
                        released = true;
                    }
                }
                if !released {
                    return Err(error);
                }
                let Some(prev_blk) = retry_blk else {
                    return Err(error);
                };
                self.runs[run_idx].retreat_to_disk_block(prev_blk, lo, res, 0)?;
            }
            Err(e) => return Err(e),
        }
        if self.runs[run_idx].is_active() {
            self.heap.replace_top(&self.runs);
        } else {
            self.heap.pop(&self.runs);
        }
        Ok(())
    }
}
