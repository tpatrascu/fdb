use super::*;

/// Hoisted per-batch typed Arrow column reader avoiding repeated dynamic downcasts and
/// `Value::VarChar` / `Value::VarBytes` heap allocations while encoding row payloads.
enum OwnedColumnReader {
    Bool(BooleanArray),
    Int32(Int32Array),
    Int64(Int64Array),
    UInt64(UInt64Array),
    Float32(Float32Array),
    Float64(Float64Array),
    Timestamp(TimestampMicrosecondArray),
    VarChar(StringViewArray),
    VarBytes(BinaryViewArray),
    List(arrow_array::ListArray),
}

impl OwnedColumnReader {
    fn from_batch(batch: &RecordBatch) -> Result<Vec<Self>> {
        let mut out = Vec::with_capacity(batch.num_columns());
        for col in batch.columns() {
            let reader = match DataType::from_arrow_type(col.data_type()) {
                Some(DataType::Bool) => Self::Bool(
                    col.as_any()
                        .downcast_ref::<BooleanArray>()
                        .expect("BooleanArray")
                        .clone(),
                ),
                Some(DataType::Int32) => Self::Int32(
                    col.as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("Int32Array")
                        .clone(),
                ),
                Some(DataType::Int64) => Self::Int64(
                    col.as_any()
                        .downcast_ref::<Int64Array>()
                        .expect("Int64Array")
                        .clone(),
                ),
                Some(DataType::UInt64) => Self::UInt64(
                    col.as_any()
                        .downcast_ref::<UInt64Array>()
                        .expect("UInt64Array")
                        .clone(),
                ),
                Some(DataType::Float32) => Self::Float32(
                    col.as_any()
                        .downcast_ref::<Float32Array>()
                        .expect("Float32Array")
                        .clone(),
                ),
                Some(DataType::Float64) => Self::Float64(
                    col.as_any()
                        .downcast_ref::<Float64Array>()
                        .expect("Float64Array")
                        .clone(),
                ),
                Some(DataType::Timestamp) => Self::Timestamp(
                    col.as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .expect("TimestampMicrosecondArray")
                        .clone(),
                ),
                Some(DataType::VarChar) => Self::VarChar(
                    col.as_any()
                        .downcast_ref::<StringViewArray>()
                        .expect("StringViewArray")
                        .clone(),
                ),
                Some(DataType::VarBytes) => Self::VarBytes(
                    col.as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .expect("BinaryViewArray")
                        .clone(),
                ),
                Some(DataType::List { .. }) => Self::List(
                    col.as_any()
                        .downcast_ref::<arrow_array::ListArray>()
                        .expect("ListArray")
                        .clone(),
                ),
                None => {
                    return Err(Error::Unsupported(format!(
                        "unsupported Arrow column type in SQL scan: {}",
                        col.data_type()
                    )));
                }
            };
            out.push(reader);
        }
        Ok(out)
    }

    #[inline]
    fn encode_at(&self, row: usize, out: &mut Vec<u8>) {
        match self {
            Self::Bool(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Bool(a.value(row)), out);
                }
            }
            Self::Int32(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Int32(a.value(row)), out);
                }
            }
            Self::Int64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Int64(a.value(row)), out);
                }
            }
            Self::UInt64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::UInt64(a.value(row)), out);
                }
            }
            Self::Float32(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Float32(a.value(row)), out);
                }
            }
            Self::Float64(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Float64(a.value(row)), out);
                }
            }
            Self::Timestamp(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    encode_value(&Value::Timestamp(a.value(row)), out);
                }
            }
            Self::VarChar(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    out.push(TAG_NON_NULL);
                    encode_ordered_bytes(a.value(row).as_bytes(), out);
                }
            }
            Self::VarBytes(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    out.push(TAG_NON_NULL);
                    encode_ordered_bytes(a.value(row), out);
                }
            }
            Self::List(a) => {
                if a.is_null(row) {
                    out.push(TAG_NULL);
                } else {
                    let val = crate::exec::batch::extract_value_at(a, row)
                        .expect("validated ListArray row");
                    encode_value(&val, out);
                }
            }
        }
    }
}

pub(super) struct RunCursor {
    pub(super) source: RunCursorSource,
    /// Persistent batch and keys for a RAM run, or the currently loaded disk block.
    pub(super) current_batch: Option<ExecBatch>,
    pub(super) current_keys: Option<Arc<EncodedKeys>>,
    /// Current row index within `current_batch`, or the batch length at RAM EOF.
    pub(super) row_idx: usize,
    /// Also held by the block's Arrow buffers while output assembly references them.
    pub(super) block_reservation: Option<Arc<MemoryReservation>>,
    /// Lazily constructed per-batch typed column readers for `ZSetConsolidate`.
    row_readers: Option<std::result::Result<Vec<OwnedColumnReader>, String>>,
}

pub(super) enum RunCursorSource {
    InMemory,
    OnDisk {
        reader: Arc<RunFileReader>,
        next_block_idx: usize,
        loaded_block_idx: Option<usize>,
        skip: Option<BlockSkip>,
    },
}

impl RunCursor {
    pub(super) fn from_source(
        src: MergeRunSource,
        initial_seek: Option<&[u8]>,
        upper_bound: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        skip: Option<BlockSkip>,
        reservation: &MemoryReservation,
    ) -> Result<Self> {
        match src {
            MergeRunSource::InMemory { batch, keys } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RunCursorSource::InMemory,
                        current_batch: None,
                        current_keys: None,
                        row_idx: 0,
                        block_reservation: None,
                        row_readers: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "MergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                let row_idx =
                    if upper_bound.is_some_and(|hi| initial_seek.is_some_and(|lo| lo >= hi)) {
                        keys.len()
                    } else {
                        initial_seek.map_or(0, |target| binary_search_keys(&keys, target))
                    };
                Ok(Self {
                    source: RunCursorSource::InMemory,
                    current_batch: Some(batch),
                    current_keys: Some(Arc::new(keys)),
                    row_idx,
                    block_reservation: None,
                    row_readers: None,
                })
            }
            MergeRunSource::InMemoryShared { batch, keys, owner } => {
                if batch.is_empty() {
                    return Ok(Self {
                        source: RunCursorSource::InMemory,
                        current_batch: None,
                        current_keys: None,
                        row_idx: 0,
                        block_reservation: None,
                        row_readers: None,
                    });
                }
                if keys.len() != batch.num_rows() {
                    return Err(Error::InvalidSchema(format!(
                        "MergeCursor in-memory run keys len {} != batch rows {}",
                        keys.len(),
                        batch.num_rows()
                    )));
                }
                let row_idx =
                    if upper_bound.is_some_and(|hi| initial_seek.is_some_and(|lo| lo >= hi)) {
                        keys.len()
                    } else {
                        initial_seek.map_or(0, |target| binary_search_keys(&keys, target))
                    };
                Ok(Self {
                    source: RunCursorSource::InMemory,
                    current_batch: Some(batch),
                    current_keys: Some(keys),
                    row_idx,
                    block_reservation: Some(owner),
                    row_readers: None,
                })
            }
            MergeRunSource::OnDisk(reader) => {
                let mut cur = Self {
                    source: RunCursorSource::OnDisk {
                        reader,
                        next_block_idx: 0,
                        loaded_block_idx: None,
                        skip,
                    },
                    current_batch: None,
                    current_keys: None,
                    row_idx: 0,
                    block_reservation: None,
                    row_readers: None,
                };
                if let Some(target) = initial_seek {
                    cur.seek(target, upper_bound, bloom_prefix, reservation, 0)?;
                } else {
                    cur.load_next_block(upper_bound, reservation)?;
                }
                Ok(cur)
            }
        }
    }

    #[inline]
    pub(super) fn has_active_row(&self, upper_bound: Option<&[u8]>) -> bool {
        let Some(keys) = self.current_keys.as_ref() else {
            return false;
        };
        if self.row_idx >= keys.len() {
            return false;
        }
        if let Some(hi) = upper_bound
            && keys.key_at(self.row_idx) >= hi
        {
            return false;
        }
        true
    }

    #[inline]
    pub(super) fn current_key(&self) -> &[u8] {
        self.current_keys
            .as_ref()
            .expect("active heap run has loaded keys")
            .key_at(self.row_idx)
    }

    #[inline]
    pub(super) fn current_weight(&self) -> i64 {
        let Some(b) = &self.current_batch else {
            return 0;
        };
        match b.weights_slice() {
            Some(ws) => ws[self.row_idx],
            None => 1,
        }
    }

    pub(super) fn clear_disk_block(&mut self) {
        self.current_batch = None;
        self.current_keys = None;
        self.block_reservation = None;
        self.row_readers = None;
        self.row_idx = 0;
        if let RunCursorSource::OnDisk {
            loaded_block_idx, ..
        } = &mut self.source
        {
            *loaded_block_idx = None;
        }
    }

    /// Charge of the decoded block this cursor can read again. Zero for an in-memory run, whose
    /// rows exist only here.
    pub(super) fn disk_block_bytes(&self) -> usize {
        match (&self.source, &self.block_reservation) {
            (RunCursorSource::OnDisk { .. }, Some(charge)) => charge.reserved(),
            _ => 0,
        }
    }

    /// Leave this run without an active row. A decoded block of at most `park_bytes` stays
    /// loaded: sorted lookups often skip a run and then return to the same block.
    pub(super) fn exhaust_disk(&mut self, park_bytes: usize) {
        let bytes = self.disk_block_bytes();
        match &self.current_keys {
            Some(keys) if bytes > 0 && bytes <= park_bytes => self.row_idx = keys.len(),
            _ => self.clear_disk_block(),
        }
        if let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
            ..
        } = &mut self.source
        {
            *next_block_idx = reader.block_count();
        }
    }

    pub(super) fn next_disk_block_reaches_bound(&self, upper_bound: Option<&[u8]>) -> bool {
        let Some(hi) = upper_bound else {
            return false;
        };
        let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
            ..
        } = &self.source
        else {
            return false;
        };
        reader.block_min_key_ge(*next_block_idx, hi)
    }

    /// True if this on-disk run has a remaining block that could legally repeat `key` (only
    /// possible when the run contains split pieces and the next block's minimum key is not
    /// strictly greater than `key`).
    #[inline]
    pub(super) fn next_disk_block_may_repeat_key(&self, key: &[u8]) -> bool {
        match &self.source {
            RunCursorSource::InMemory => false,
            RunCursorSource::OnDisk {
                reader,
                next_block_idx,
                ..
            } => {
                *next_block_idx < reader.block_count()
                    && reader.has_split_pieces()
                    && !reader.block_min_key_gt(*next_block_idx, key)
            }
        }
    }

    pub(super) fn load_next_block(
        &mut self,
        upper_bound: Option<&[u8]>,
        reservation: &MemoryReservation,
    ) -> Result<bool> {
        self.clear_disk_block();
        let RunCursorSource::OnDisk {
            reader,
            next_block_idx,
            loaded_block_idx,
            skip,
        } = &mut self.source
        else {
            return Ok(false);
        };

        if let Some(expired) = skip {
            while *next_block_idx < reader.block_count()
                && reader.skip_block(*next_block_idx, reservation, expired.as_ref())?
            {
                #[cfg(any(test, feature = "test-hooks"))]
                crate::exec::profile::count("expired_blocks", 1);
                *next_block_idx += 1;
            }
        }
        let idx = *next_block_idx;
        if idx >= reader.block_count() {
            return Ok(false);
        }
        if let Some(hi) = upper_bound
            && reader.block_min_key_ge(idx, hi)
        {
            *next_block_idx = reader.block_count();
            return Ok(false);
        }
        let DecodedRunBlock {
            batch,
            keys,
            reservation: charge,
        } = reader.read_merge_head(idx, reservation.sibling("merge_disk_block"))?;
        let keys = keys.ok_or_else(|| Error::SpillCorrupt {
            path: reader.path().to_path_buf(),
            reason: format!("sorted merge block {idx} missing encoded keys"),
        })?;
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::event("merge_block_load", charge.reserved());
        let charge = Arc::new(charge);
        self.current_batch = Some(batch.attach_shared_reservation(Arc::clone(&charge), false));
        self.current_keys = Some(Arc::new(keys));
        self.block_reservation = Some(charge);
        *loaded_block_idx = Some(idx);
        *next_block_idx = idx + 1;
        Ok(true)
    }

    pub(super) fn encode_current_row_payload(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if self.row_readers.is_none() {
            let batch = &self.current_batch.as_ref().unwrap().batch;
            let built = match OwnedColumnReader::from_batch(batch) {
                Ok(readers) => Ok(readers),
                Err(Error::Unsupported(msg)) => Err(msg),
                Err(e) => return Err(e),
            };
            self.row_readers = Some(built);
        }
        match self.row_readers.as_ref().unwrap() {
            Ok(readers) => {
                for reader in readers {
                    reader.encode_at(self.row_idx, out);
                }
                Ok(())
            }
            Err(msg) => Err(Error::Unsupported(msg.clone())),
        }
    }

    /// Position this cursor at the first row whose encoded key is `>= target_key` (and `< upper_bound`).
    pub(super) fn seek(
        &mut self,
        target_key: &[u8],
        upper_bound: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
        reservation: &MemoryReservation,
        park_bytes: usize,
    ) -> Result<()> {
        if let Some(hi) = upper_bound
            && target_key >= hi
        {
            match &mut self.source {
                RunCursorSource::InMemory => {
                    if let Some(keys) = &self.current_keys {
                        self.row_idx = keys.len();
                    }
                }
                RunCursorSource::OnDisk { .. } => self.exhaust_disk(park_bytes),
            }
            return Ok(());
        }
        match &mut self.source {
            RunCursorSource::InMemory => {
                if let Some(keys) = &self.current_keys {
                    self.row_idx = binary_search_keys(keys, target_key);
                }
                Ok(())
            }
            RunCursorSource::OnDisk {
                reader,
                next_block_idx,
                loaded_block_idx,
                ..
            } => {
                if !reader.may_overlap_range(target_key, upper_bound, bloom_prefix) {
                    self.exhaust_disk(park_bytes);
                    return Ok(());
                }
                if let Some(block_idx) = reader.seek_block(target_key)? {
                    // Reuse the already-decoded block when consecutive sorted seeks land on it.
                    if *loaded_block_idx == Some(block_idx)
                        && let Some(keys) = &self.current_keys
                    {
                        let pos = binary_search_keys(keys, target_key);
                        if pos < keys.len() {
                            if let Some(hi) = upper_bound
                                && keys.key_at(pos) >= hi
                            {
                                self.exhaust_disk(park_bytes);
                            } else {
                                self.row_idx = pos;
                                *next_block_idx = block_idx + 1;
                            }
                            return Ok(());
                        }
                        *next_block_idx = block_idx + 1;
                    } else {
                        *next_block_idx = block_idx;
                    }
                    while self.load_next_block(upper_bound, reservation)? {
                        if let Some(keys) = &self.current_keys {
                            let pos = binary_search_keys(keys, target_key);
                            if pos < keys.len() {
                                if let Some(hi) = upper_bound
                                    && keys.key_at(pos) >= hi
                                {
                                    self.exhaust_disk(park_bytes);
                                } else {
                                    self.row_idx = pos;
                                }
                                return Ok(());
                            }
                        }
                    }
                } else {
                    self.exhaust_disk(park_bytes);
                }
                Ok(())
            }
        }
    }
}

pub(super) fn binary_search_keys(keys: &EncodedKeys, target: &[u8]) -> usize {
    let mut lo = 0usize;
    let mut hi = keys.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if keys.key_at(mid) < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Index-based min-heap over active run cursors ordered by `(current_key, run_idx)`.
///
/// Stores only `run_idx: usize` (zero `Arc::clone` / atomic refcount churn per row).
pub(super) struct RunMinHeap {
    entries: Vec<usize>,
}

impl RunMinHeap {
    pub(super) fn with_capacity(cap: usize) -> Self {
        Self {
            entries: Vec::with_capacity(cap),
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub(super) fn clear(&mut self) {
        self.entries.clear();
    }

    #[inline]
    pub(super) fn peek(&self) -> Option<usize> {
        self.entries.first().copied()
    }

    #[inline]
    fn less(runs: &[RunCursor], a: usize, b: usize) -> bool {
        match runs[a].current_key().cmp(runs[b].current_key()) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => a < b,
        }
    }

    #[inline]
    pub(super) fn push(&mut self, run_idx: usize, runs: &[RunCursor]) {
        let mut idx = self.entries.len();
        self.entries.push(run_idx);
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if Self::less(runs, self.entries[idx], self.entries[parent]) {
                self.entries.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn sift_down(&mut self, mut idx: usize, runs: &[RunCursor]) {
        let len = self.entries.len();
        loop {
            let left = idx * 2 + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let smallest =
                if right < len && Self::less(runs, self.entries[right], self.entries[left]) {
                    right
                } else {
                    left
                };
            if Self::less(runs, self.entries[smallest], self.entries[idx]) {
                self.entries.swap(idx, smallest);
                idx = smallest;
            } else {
                break;
            }
        }
    }

    #[inline]
    pub(super) fn pop(&mut self, runs: &[RunCursor]) -> Option<usize> {
        if self.entries.is_empty() {
            return None;
        }
        let top = self.entries.swap_remove(0);
        if !self.entries.is_empty() {
            self.sift_down(0, runs);
        }
        Some(top)
    }

    /// Re-establish heap order after advancing the root run in place without pop+push.
    #[inline]
    pub(super) fn replace_top(&mut self, runs: &[RunCursor]) {
        debug_assert!(!self.entries.is_empty());
        self.sift_down(0, runs);
    }
}
