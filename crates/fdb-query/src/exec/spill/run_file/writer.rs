use super::*;

/// Sequential writer producing a checksummed Format v1 `.run` or `.spine` file.
pub struct RunFileWriter {
    spill_mgr: Option<Arc<SpillManager>>,
    fd_pool: Arc<RunFdPool>,
    /// Final published path of this run (equals `write_path` for ephemeral/standalone runs).
    final_path: PathBuf,
    /// Path currently written to (`.tmp` staging path for durable directory spines).
    write_path: PathBuf,
    /// RAII cleanup guard for durable `.tmp` staging files (disarmed on atomic rename).
    pending_guard: Option<PendingFileGuard>,
    /// Managed writable leases can be evicted between positional appends.
    writable: Option<WritableRun>,
    pub(super) file: Option<File>,
    /// After the open files, so that they are closed before it is deleted.
    spill_file: Option<Arc<SpillFile>>,
    identity: FileIdentity,
    standalone_handle: bool,
    poisoned: bool,
    schema: SchemaRef,
    options: RunWriteOptions,
    schema_len: u32,
    schema_prefix_crc: u32,
    write_offset: u64,
    row_count: u64,
    max_merge_row: usize,
    max_merge_key: usize,
    total_abs_weight: u128,
    max_key_abs_weight: u128,
    net_weight: i128,
    cur_key_abs_weight: u128,
    has_split_pieces: bool,
    /// Resident full entries while they fit `index_budget`.
    pub(super) index: Vec<BlockIndexEntry>,
    /// Fence bytes held by `index`.
    resident_key_bytes: usize,
    /// Entries streamed to a temporary file once the resident budget is exceeded.
    pub(super) paged: Option<PagedWriterIndex>,
    /// Exact maximum key of the previous block while paged (ordering and split-piece checks).
    prev_max_key: Vec<u8>,
    /// Bytes of `reservation` charged for the paged index.
    pub(super) index_charge: usize,
    index_budget: usize,
    pub(super) anchor_budget: usize,
    compact_index: Option<Vec<BlockLocation>>,
    compact_in_memory_fences: bool,
    bloom: Option<BlockedBloomFilter>,
    /// Distinct Bloom keys appended so far for sorted runs (`None` for unsorted runs).
    distinct_prefixes: Option<u64>,
    pub(super) reservation: Option<MemoryReservation>,
    workspace: Option<MemoryReservation>,
}

/// Writer index state after paging: block locations, sampled anchors and the temporary file
/// holding every serialized entry.
pub(super) struct PagedWriterIndex {
    spool: IndexSpool,
    pub(super) locs: Locations,
    sampler: AnchorSampler,
}

/// Fraction of the currently available memory a new run's Bloom filter may claim. The rest stays
/// free for the merge cursor, write headroom and block encoding that follow writer creation.
const BLOOM_HEADROOM_DIVISOR: usize = 4;

/// Admit a Bloom filter for a new sorted run.
///
/// The filter is optional pruning metadata: readers treat a missing filter as "may contain", so
/// correctness never depends on it. Under memory pressure the filter is therefore degraded
/// rather than failing the write: it is capped at `available / BLOOM_HEADROOM_DIVISOR` bytes
/// (fewer blocks, so a higher false-positive rate than the ~1% target), and omitted entirely
/// (fence-only run) when not even one block can be admitted.
fn admit_bloom_filter(
    expected_keys: usize,
    reservation: Option<&mut MemoryReservation>,
) -> Result<Option<BlockedBloomFilter>> {
    const SEED: u64 = 0x517C_C1B7_2722_0A95;
    let full_blocks = BlockedBloomFilter::block_count(expected_keys);
    let Some(res) = reservation else {
        return Ok(Some(BlockedBloomFilter::with_blocks(full_blocks, SEED)));
    };
    let headroom_blocks =
        res.available_bytes() / BLOOM_HEADROOM_DIVISOR / BlockedBloomFilter::BLOCK_BYTES;
    let blocks = full_blocks.min(headroom_blocks);
    if blocks == 0 {
        return Ok(None);
    }
    match res.try_grow_optional(blocks * BlockedBloomFilter::BLOCK_BYTES) {
        Ok(_) => Ok(Some(BlockedBloomFilter::with_blocks(blocks, SEED))),
        // Lost a race for the headroom: fall back to a fence-only run.
        Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

impl RunFileWriter {
    /// Create a new ephemeral `.run` writer managed by `spill_mgr`.
    pub fn create_spill(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
    ) -> Result<Self> {
        Self::create_managed(spill_mgr, query_id, schema, options, stats, None, None)
    }

    pub(crate) fn create_budgeted_spill(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::create_managed(
            spill_mgr,
            query_id,
            schema,
            options,
            stats,
            Some(reservation),
            None,
        )
    }

    pub(crate) fn create_budgeted_spill_with_workspace(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: MemoryReservation,
        workspace: &mut MemoryReservation,
    ) -> Result<Self> {
        Self::create_managed(
            spill_mgr,
            query_id,
            schema,
            options,
            stats,
            Some(reservation),
            Some(workspace),
        )
    }

    fn create_managed(
        spill_mgr: &Arc<SpillManager>,
        query_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: &AtomicExecutionStats,
        reservation: Option<MemoryReservation>,
        workspace: Option<&mut MemoryReservation>,
    ) -> Result<Self> {
        let (spill_file, file) = spill_mgr
            .fd_pool()
            .open_new(|| spill_mgr.create_spill_file(query_id, stats))?;
        let path = spill_file.path().to_path_buf();
        Self::new_inner(
            Some(spill_file),
            Some(Arc::clone(spill_mgr)),
            Arc::clone(spill_mgr.fd_pool()),
            path.clone(),
            path,
            None,
            file.file,
            Some(file.permit),
            schema,
            options,
            Some(stats),
            reservation,
            workspace,
        )
    }

    /// Create a new ephemeral `.spine` writer managed by `spill_mgr` (`s_<spine_id>_<run_id>.spine`).
    pub fn create_spine(
        spill_mgr: &Arc<SpillManager>,
        spine_id: u64,
        run_id: u64,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        let (spill_file, file) = spill_mgr
            .fd_pool()
            .open_new(|| spill_mgr.create_spine_file(spine_id, run_id))?;
        let path = spill_file.path().to_path_buf();
        Self::new_inner(
            Some(spill_file),
            Some(Arc::clone(spill_mgr)),
            Arc::clone(spill_mgr.fd_pool()),
            path.clone(),
            path,
            None,
            file.file,
            Some(file.permit),
            schema,
            options,
            None,
            Some(reservation),
            None,
        )
    }

    /// Create a durable `.spine` writer inside a checkpoint directory,
    /// staged via `<path>.tmp` with RAII cleanup and atomic `rename` on seal.
    pub fn create_directory_spine(
        path: PathBuf,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        Self::create_directory_spine_in_pool(
            path,
            Arc::clone(RunFdPool::global()),
            schema,
            options,
            reservation,
        )
    }

    /// Create a durable `.spine` writer inside a checkpoint directory sharing an explicit
    /// bounded [`RunFdPool`].
    pub fn create_directory_spine_in_pool(
        path: PathBuf,
        fd_pool: Arc<RunFdPool>,
        schema: SchemaRef,
        options: RunWriteOptions,
        reservation: MemoryReservation,
    ) -> Result<Self> {
        if let Some(parent) = path.parent() {
            crate::private_fs::create_dir_all(parent)?;
        }
        let tmp_path = staging_tmp_path(&path);
        let ((), file) =
            fd_pool.open_new(|| Ok(((), crate::private_fs::create_new(&tmp_path)?)))?;
        let pending_guard = PendingFileGuard::new(tmp_path.clone());
        Self::new_inner(
            None,
            None,
            fd_pool,
            path,
            tmp_path,
            Some(pending_guard),
            file.file,
            Some(file.permit),
            schema,
            options,
            None,
            Some(reservation),
            None,
        )
    }

    /// Create a `.spine` / `.run` writer over an empty, read-write file positioned at offset zero.
    ///
    /// The caller must open the file without append mode and grant this writer exclusive access
    /// until sealing completes. To replace a file, truncate it when opening it.
    pub fn create_file(
        path: PathBuf,
        mut file: File,
        schema: SchemaRef,
        options: RunWriteOptions,
    ) -> Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() != 0 || file.stream_position()? != 0 {
            return Err(Error::InvalidSchema(
                "RunFileWriter requires an empty regular file positioned at offset zero".into(),
            ));
        }
        // A newly sealed run must support positional reads. Check that the handle can read
        // before writing anything, without changing its position.
        file.read_at(&mut [0u8; 1], 0)?;
        Self::new_inner(
            None,
            None,
            Arc::clone(RunFdPool::global()),
            path.clone(),
            path,
            None,
            file,
            None,
            schema,
            options,
            None,
            None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        spill_file: Option<Arc<SpillFile>>,
        spill_mgr: Option<Arc<SpillManager>>,
        fd_pool: Arc<RunFdPool>,
        final_path: PathBuf,
        write_path: PathBuf,
        pending_guard: Option<PendingFileGuard>,
        mut file: File,
        permit: Option<FdPermit>,
        schema: SchemaRef,
        options: RunWriteOptions,
        stats: Option<&AtomicExecutionStats>,
        mut reservation: Option<MemoryReservation>,
        mut workspace: Option<&mut MemoryReservation>,
    ) -> Result<Self> {
        validate_sort_and_bloom_policy(
            options.sorted,
            &options.sort_dirs,
            &options.bloom_extractor,
        )?;
        let schema_bytes = spill_schema_bytes(&schema)
            .saturating_add(options.sort_dirs.len())
            .saturating_add(options.bloom_extractor.extra_encoded_bytes());
        let schema_len = u32::try_from(schema_bytes).map_err(|_| {
            Error::Unsupported("run file schema descriptor exceeds u32::MAX".into())
        })?;
        let mut schema_scratch = if let Some(workspace) = workspace.as_deref_mut() {
            workspace.try_grow(schema_bytes.saturating_sub(workspace.reserved()))?;
            Some(workspace.split_off(schema_bytes))
        } else if let Some(reservation) = &reservation {
            let mut scratch = reservation.sibling("spill_schema");
            scratch.try_grow(schema_bytes)?;
            Some(scratch)
        } else {
            None
        };
        let encoded = (|| -> Result<(u64, u32)> {
            let prefix_cap = schema_bytes.saturating_sub(RUN_STATS_TRAILER_LEN);
            let schema_prefix = encode_schema_descriptor_prefix(
                &schema,
                &options.sort_dirs,
                &options.bloom_extractor,
                prefix_cap,
            )?;
            debug_assert_eq!(schema_prefix.len() + RUN_STATS_TRAILER_LEN, schema_bytes);
            let schema_prefix_crc = crc32c(&schema_prefix);
            let _growth =
                fd_pool.grow_run(spill_file.as_ref(), (RUN_HEADER_LEN + schema_bytes) as u64)?;
            file.write_all(&[0u8; RUN_HEADER_LEN])?;
            file.write_all(&schema_prefix)?;
            file.write_all(&[0u8; RUN_STATS_TRAILER_LEN])?;
            Ok(((RUN_HEADER_LEN + schema_bytes) as u64, schema_prefix_crc))
        })();
        if let (Some(workspace), Some(schema_scratch)) = (workspace, schema_scratch.as_mut()) {
            workspace.absorb(schema_scratch);
        }
        let (write_offset, schema_prefix_crc) = encoded?;
        if let Some(mgr) = &spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(write_offset, st);
            } else {
                mgr.record_spine_bytes_spilled(write_offset);
            }
        }
        let bloom = if options.enable_bloom && options.sorted {
            admit_bloom_filter(options.expected_rows, reservation.as_mut())?
        } else {
            None
        };
        let identity = FileIdentity::of(&file)?;
        // A standalone writer keeps its caller's handle, which no pool opened.
        let standalone_handle = permit.is_none();
        let (file, writable) = match permit {
            None => (Some(file), None),
            Some(permit) => {
                let file = PermittedFile { file, permit };
                (None, Some(WritableRun::new(&fd_pool, file)?))
            }
        };
        let is_sorted = options.sorted;
        let limit = reservation.as_ref().map(MemoryReservation::limit_bytes);
        let index_budget = resident_index_budget(limit);
        Ok(Self {
            spill_file,
            spill_mgr,
            fd_pool,
            final_path,
            write_path,
            pending_guard,
            writable,
            file,
            identity,
            standalone_handle,
            poisoned: false,
            schema,
            options,
            schema_len,
            schema_prefix_crc,
            write_offset,
            row_count: 0,
            max_merge_row: 0,
            max_merge_key: 0,
            total_abs_weight: 0,
            max_key_abs_weight: 0,
            net_weight: 0,
            cur_key_abs_weight: 0,
            has_split_pieces: false,
            index: Vec::new(),
            resident_key_bytes: 0,
            paged: None,
            prev_max_key: Vec::new(),
            index_charge: 0,
            index_budget,
            anchor_budget: anchor_budget(limit),
            compact_index: None,
            compact_in_memory_fences: false,
            bloom,
            distinct_prefixes: is_sorted.then_some(0),
            reservation,
            workspace: None,
        })
    }

    pub(crate) fn use_compact_index(&mut self) {
        assert!(!self.options.sorted && self.row_count == 0);
        self.compact_index = Some(Vec::new());
    }

    /// Compact per-block fences into [`RunIndex::CompactSampled`] on seal (retaining bounded
    /// sampled fence anchors so prefix seek and upper-bound pruning stay fast without O(B) RAM).
    pub(crate) fn set_compact_in_memory_fences(&mut self) {
        self.compact_in_memory_fences = true;
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.final_path
    }

    #[inline]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    #[inline]
    pub fn bytes_written(&self) -> u64 {
        self.write_offset
    }

    /// Limit query spill blocks by decoded row width so that multiple run heads, I/O scratch,
    /// and an output batch can be admitted together during a later merge.
    pub(crate) fn append_bounded(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        self.append_bounded_opt(batch, keys, Some(stats))
    }

    pub(crate) fn append_bounded_opt(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        self.append_bounded_range(batch, keys, 0, batch.num_rows(), stats)
    }

    /// [`Self::append_bounded_opt`] of rows `offset..offset + len`. Blocks are encoded from the
    /// borrowed range: the encoder copies only the payload its rows use, so a sparse slice
    /// needs no compaction first.
    pub(crate) fn append_bounded_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        let divisor = if self.options.sorted { 8 } else { 16 };
        let rows = offset..offset + len;
        self.append_sized_blocks(batch, keys, rows, stats, divisor, |batch, row| {
            spill_gather_row_bytes(&batch.batch, row)
        })
    }

    pub(crate) fn append_bounded_with_workspace(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
        workspace: &mut MemoryReservation,
    ) -> Result<()> {
        self.with_workspace(workspace, |writer| {
            writer.append_bounded(batch, None, stats)
        })
    }

    pub(crate) fn with_workspace<T>(
        &mut self,
        workspace: &mut MemoryReservation,
        write: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        debug_assert!(self.workspace.is_none());
        self.workspace = Some(workspace.split_off(workspace.reserved()));
        let result = write(self);
        workspace.absorb(&mut self.workspace.take().unwrap());
        result
    }

    fn reserve_write_scratch(
        &mut self,
        label: &'static str,
        bytes: usize,
    ) -> Result<Option<MemoryReservation>> {
        if let Some(workspace) = self.workspace.as_mut() {
            workspace.try_grow(bytes.saturating_sub(workspace.reserved()))?;
            Ok(Some(workspace.split_off(bytes)))
        } else if let Some(index) = &self.reservation {
            let mut reservation = index.sibling(label);
            reservation.try_grow(bytes)?;
            Ok(Some(reservation))
        } else {
            Ok(None)
        }
    }

    fn restore_write_scratch(&mut self, reservation: &mut Option<MemoryReservation>) {
        if let (Some(workspace), Some(reservation)) = (self.workspace.as_mut(), reservation) {
            workspace.absorb(reservation);
        }
    }

    /// Leave space for spool consumers' working sets without fragmenting narrow physical rows.
    pub(crate) fn append_spool_batch(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
    ) -> Result<()> {
        self.append_sized_blocks(
            batch,
            None,
            0..batch.num_rows(),
            Some(stats),
            32,
            spool_block_row_bytes,
        )
    }

    /// Append `batch` in blocks of at most `block_target` encoded bytes (a single wider row
    /// still forms its own block), so a caller-funded workspace covers every block.
    pub(crate) fn append_spool_blocks(
        &mut self,
        batch: &ExecBatch,
        stats: &AtomicExecutionStats,
        block_target: usize,
    ) -> Result<()> {
        let divisor = self
            .reservation
            .as_ref()
            .map_or(1, |r| (r.limit_bytes() / block_target.max(1)).max(1));
        self.append_sized_blocks(
            batch,
            None,
            0..batch.num_rows(),
            Some(stats),
            divisor,
            spool_block_row_bytes,
        )
    }

    /// Encode a borrowed row without making a gathered Arrow copy first.
    pub(crate) fn append_borrowed_row(
        &mut self,
        batch: &ExecBatch,
        row: usize,
        stats: &AtomicExecutionStats,
        workspace: &mut MemoryReservation,
    ) -> Result<()> {
        self.with_workspace(workspace, |writer| {
            writer.append_range(batch, None, row, 1, Some(stats))
        })
    }

    fn append_sized_blocks(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        rows: std::ops::Range<usize>,
        stats: Option<&AtomicExecutionStats>,
        divisor: usize,
        row_size: impl Fn(&ExecBatch, usize) -> usize,
    ) -> Result<()> {
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
        let block_target = (self.reservation.as_ref())
            .map_or(usize::MAX, |memory| memory.limit_bytes() / divisor)
            .min(self.options.block_bytes);
        if block_target == usize::MAX {
            return self.append_range(batch, keys, rows.start, rows.len(), stats);
        }
        if let Some(keys) = keys {
            keys.validate_for_rows(batch.num_rows())?;
        }
        let mut bytes = 0usize;
        let mut offset = rows.start;
        for row in rows.clone() {
            let row_bytes = row_size(batch, row)
                .saturating_add(keys.map_or(0, |keys| keys.key_at(row).len().saturating_add(4)));
            if row > offset && bytes.saturating_add(row_bytes) > block_target {
                self.append_range(batch, keys, offset, row - offset, stats)?;
                offset = row;
                bytes = 0;
            }
            bytes = bytes.saturating_add(row_bytes);
        }
        self.append_range(batch, keys, offset, rows.end - offset, stats)
    }

    fn append_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        match self.try_append_range(batch, keys, offset, len, stats) {
            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                let first = len / 2;
                self.append_range(batch, keys, offset, first, stats)?;
                self.append_range(batch, keys, offset + first, len - first, stats)
            }
            result => result,
        }
    }

    fn try_append_range(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        offset: usize,
        len: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        if offset == 0 && len == batch.num_rows() {
            return self.append_block(batch, keys, stats);
        }
        let mut slice_bytes = batch.num_columns().saturating_mul(256);
        if let Some(keys) = keys {
            let key_bytes = (keys.offsets[offset + len] - keys.offsets[offset]) as usize;
            slice_bytes = slice_bytes
                .saturating_add(key_bytes)
                .saturating_add(len.saturating_add(1).saturating_mul(4));
        }
        let mut range_memory = self.reserve_write_scratch("spill_write_slice", slice_bytes)?;
        let keys = keys.map(|keys| keys.slice(offset, len));
        let result = self.append_block(&batch.slice(offset, len), keys.as_ref(), stats);
        drop(keys);
        self.restore_write_scratch(&mut range_memory);
        result
    }

    /// Append one non-empty `ExecBatch` block (with encoded keys iff `options.sorted`).
    pub fn append_block(
        &mut self,
        batch: &ExecBatch,
        keys: Option<&EncodedKeys>,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        if self.schema.fields().len() != batch.num_columns() {
            return Err(Error::InvalidSchema(format!(
                "RunFileWriter expected {} columns, got {}",
                self.schema.fields().len(),
                batch.num_columns()
            )));
        }
        for (i, (field, col)) in self
            .schema
            .fields()
            .iter()
            .zip(batch.batch.columns())
            .enumerate()
        {
            if field.data_type() != col.data_type() {
                return Err(Error::InvalidSchema(format!(
                    "RunFileWriter column {i} type {:?} != expected {:?}",
                    col.data_type(),
                    field.data_type()
                )));
            }
            if !field.is_nullable() && col.null_count() != 0 {
                return Err(Error::InvalidSchema(format!(
                    "RunFileWriter non-nullable column {i} contains NULL"
                )));
            }
        }
        if self.options.sorted && keys.is_none() {
            return Err(Error::InvalidSchema(
                "sorted RunFileWriter requires EncodedKeys for every block".into(),
            ));
        }
        if !self.options.sorted && keys.is_some() {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot accept EncodedKeys".into(),
            ));
        }
        if self.options.has_weights != batch.weights.is_some() {
            return Err(Error::InvalidSchema(format!(
                "RunFileWriter weight mode mismatch: writer has_weights={}, batch has weights={}",
                self.options.has_weights,
                batch.weights.is_some()
            )));
        }

        let encoded_len = keyed_exec_batch_len(batch, keys)?;
        let bytes = encoded_len.saturating_add(batch.num_columns().saturating_mul(3));
        let mut scratch_memory = self.reserve_write_scratch("spill_encode", bytes)?;
        let weights = batch.weights_slice();
        let result = (|| {
            let mut scratch = Vec::with_capacity(encoded_len);
            encode_keyed_exec_batch(batch, keys, &mut scratch)?;
            debug_assert_eq!(encoded_len, scratch.len());
            self.write_encoded_block(scratch, keys, weights, n, stats)
        })();
        self.restore_write_scratch(&mut scratch_memory);
        if result.is_ok()
            && let Some(keys) = keys
        {
            self.max_merge_row = self
                .max_merge_row
                .max(spill_gather_max_row_bytes(&batch.batch));
            self.max_merge_key = self.max_merge_key.max(
                keys.offsets
                    .windows(2)
                    .map(|ends| (ends[1] - ends[0]) as usize)
                    .max()
                    .unwrap_or_default(),
            );
        }
        result
    }

    /// Exact previous block maximum key (sorted runs), independent of optional anchors.
    fn last_max_key(&self) -> Option<&[u8]> {
        match &self.paged {
            Some(_) => (self.row_count > 0).then_some(self.prev_max_key.as_slice()),
            None => self.index.last().map(|entry| entry.max_key.as_slice()),
        }
    }

    fn index_len(&self) -> usize {
        match (&self.paged, &self.compact_index) {
            (Some(paged), _) => paged.locs.len(),
            (None, Some(locs)) => locs.len(),
            (None, None) => self.index.len(),
        }
    }

    /// Bytes charged for the resident index while it holds full entries.
    fn resident_index_charge(&self) -> usize {
        self.index
            .capacity()
            .saturating_mul(size_of::<BlockIndexEntry>())
            .saturating_add(self.resident_key_bytes)
    }

    /// Admit index growth for one more block before any mutation. Returns the number of spare
    /// entries to reserve. Paged growth beyond the next mandatory entry is optional.
    ///
    /// Moving an index to disk is optional too, as the resident form is valid and charged. If
    /// the memory to move it is refused, the index grows past its budget by this one entry and
    /// the next block tries again.
    fn admit_index_entry(&mut self, fence_bytes: usize, max_key_len: usize) -> Result<usize> {
        if self.paged.is_none()
            && self.compact_index.is_none()
            && self
                .resident_index_charge()
                .saturating_add(fence_bytes)
                .saturating_add(size_of::<BlockIndexEntry>())
                > self.index_budget
        {
            self.page_index()?;
        }
        if let Some(compact) = &self.compact_index
            && compact
                .len()
                .saturating_add(1)
                .saturating_mul(size_of::<BlockLocation>())
                > self.index_budget
            && let Some(mut grant) = self.location_page_grant()?
        {
            // Compact unsorted blocks have no fences. Stream both directories
            // before relinquishing any of the original location charge.
            let compact = self.compact_index.as_ref().unwrap();
            let mut spool =
                IndexSpool::create(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            let mut locs = Locations::default();
            locs.page(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            for &loc in compact {
                let entry_offset =
                    spool.append(loc.file_offset, loc.block_len, loc.row_count, &[], &[])?;
                locs.push(PagedLoc { loc, entry_offset })?;
            }
            let old = compact.capacity() * size_of::<BlockLocation>();
            self.compact_index = None;
            if let (Some(res), Some(grant)) = (&mut self.reservation, &mut grant) {
                res.absorb(grant);
                res.shrink(old);
            }
            self.index_charge = Locations::PAGE_CHARGE;
            self.paged = Some(PagedWriterIndex {
                spool,
                locs,
                sampler: AnchorSampler::new(0),
            });
        }
        if self.paged.as_ref().is_some_and(|p| {
            !p.locs.on_disk()
                && (p.locs.len() + 1).saturating_mul(size_of::<PagedLoc>()) > self.index_budget
        }) && let Some(mut grant) = self.location_page_grant()?
        {
            let locs = &mut self.paged.as_mut().unwrap().locs;
            let old = locs.capacity() * size_of::<PagedLoc>();
            locs.page(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
            if let (Some(res), Some(grant)) = (&mut self.reservation, &mut grant) {
                res.absorb(grant);
                res.shrink(old);
            }
            self.index_charge = self.index_charge.saturating_sub(old) + Locations::PAGE_CHARGE;
        }
        if let Some(paged) = &self.paged {
            let len = paged.locs.len();
            let capacity = paged.locs.capacity();
            let key_growth = max_key_len.saturating_sub(self.prev_max_key.capacity());
            let mut extra = if len == capacity && !paged.locs.on_disk() {
                // At least the next entry, also past the budget while paging is postponed.
                len.min((self.index_budget / size_of::<PagedLoc>()).saturating_sub(len))
                    .max(1)
            } else {
                0
            };
            if self.reservation.is_some() {
                let mut admit = |entries: usize| {
                    let bytes =
                        key_growth.saturating_add(entries.saturating_mul(size_of::<PagedLoc>()));
                    let mut grant = if entries > 1 {
                        let mut optional = self
                            .reservation
                            .as_ref()
                            .unwrap()
                            .sibling("spill_index_entry");
                        optional.try_grow_optional(bytes)?;
                        optional
                    } else {
                        self.reserve_write_scratch("spill_index_entry", bytes)?
                            .unwrap()
                    };
                    self.reservation.as_mut().unwrap().absorb(&mut grant);
                    Ok::<_, Error>(())
                };
                match admit(extra) {
                    Err(Error::MemoryLimitExceeded { .. }) if extra > 1 => {
                        admit(1)?;
                        extra = 1;
                    }
                    result => result?,
                }
                self.index_charge = self
                    .index_charge
                    .saturating_add(key_growth)
                    .saturating_add(extra.saturating_mul(size_of::<PagedLoc>()));
            }
            return Ok(extra);
        }
        let (index_len, index_capacity, entry_bytes) = self.compact_index.as_ref().map_or_else(
            || {
                (
                    self.index.len(),
                    self.index.capacity(),
                    size_of::<BlockIndexEntry>(),
                )
            },
            |index| (index.len(), index.capacity(), size_of::<BlockLocation>()),
        );
        let mut extra_entries = if index_len == index_capacity {
            index_len.max(1)
        } else {
            0
        };
        if self.reservation.is_some() {
            let mut admit = |entries: usize| {
                let bytes = fence_bytes.saturating_add(entries.saturating_mul(entry_bytes));
                let mut index_bytes = if entries > 1 {
                    // A borrowed write workspace covers the required next index entry.
                    // Optional capacity for future blocks must come from free headroom.
                    let mut extra = self
                        .reservation
                        .as_ref()
                        .unwrap()
                        .sibling("spill_index_entry");
                    extra.try_grow_optional(bytes)?;
                    extra
                } else {
                    self.reserve_write_scratch("spill_index_entry", bytes)?
                        .unwrap()
                };
                self.reservation.as_mut().unwrap().absorb(&mut index_bytes);
                Ok::<_, Error>(())
            };
            let admission = admit(extra_entries);
            match admission {
                Err(Error::MemoryLimitExceeded { .. }) if extra_entries > 1 => {
                    // Encoding already holds its scratch reservation. Only one more
                    // index entry is required to publish this block.
                    admit(1)?;
                    extra_entries = 1;
                }
                result => {
                    result?;
                }
            }
        }
        Ok(extra_entries)
    }

    /// Memory to move the location directory to disk, or `None` if it is refused for now. The
    /// inner option is empty for writers without a budget.
    fn location_page_grant(&mut self) -> Result<Option<Option<MemoryReservation>>> {
        match self.reserve_write_scratch("spill_location_page", Locations::PAGE_CHARGE) {
            Ok(grant) => Ok(Some(grant)),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Move the resident full entries to a temporary index file and keep only locations, the
    /// exact previous maximum and budgeted anchors. Funds the new locations before releasing
    /// the old entries, so old and new storage briefly coexist under admission. Does nothing if
    /// that funding is refused.
    fn page_index(&mut self) -> Result<()> {
        let n = self.index.len();
        let locs_bytes = n.saturating_add(1).saturating_mul(size_of::<PagedLoc>());
        let last_max = self.index.last().map_or(0, |entry| entry.max_key.len());
        let new_bytes = locs_bytes.saturating_add(last_max);
        let mut grant = match &self.reservation {
            Some(reservation) => {
                let mut grant = reservation.sibling("spill_index_paging");
                match grant.try_grow(new_bytes) {
                    Ok(_) => Some(grant),
                    // Only this refusal is harmless. The entries have not moved yet.
                    Err(Error::MemoryLimitExceeded { .. }) => return Ok(()),
                    Err(error) => return Err(error),
                }
            }
            None => None,
        };
        let mut spool =
            IndexSpool::create(self.spill_mgr.as_ref(), &self.write_path, &self.fd_pool)?;
        let mut locs = Locations::default();
        locs.reserve_exact(n + 1);
        for entry in &self.index {
            let entry_offset = spool.append(
                entry.file_offset,
                entry.block_len,
                entry.row_count,
                &entry.min_key,
                &entry.max_key,
            )?;
            locs.push(PagedLoc {
                loc: BlockLocation {
                    file_offset: entry.file_offset,
                    block_len: entry.block_len,
                    row_count: entry.row_count,
                },
                entry_offset,
            })?;
        }
        let mut sampler = AnchorSampler::new(self.anchor_budget);
        let old_charge = self.resident_index_charge();
        let entries = std::mem::take(&mut self.index);
        let mut prev_max = Vec::new();
        let last = entries.len().saturating_sub(1);
        for (block, entry) in entries.into_iter().enumerate() {
            let BlockIndexEntry {
                min_key, max_key, ..
            } = entry;
            if block == last {
                prev_max = max_key.clone();
            }
            if self.options.sorted {
                sampler.offer(block, &min_key, &max_key, || {
                    (min_key.clone(), max_key.clone())
                });
            }
        }
        self.resident_key_bytes = 0;
        self.prev_max_key = prev_max;
        let paged = PagedWriterIndex {
            spool,
            locs,
            sampler,
        };
        let live = paged_index_bytes(paged.locs.capacity(), &paged.sampler.anchors)
            .saturating_add(self.prev_max_key.capacity());
        if let (Some(reservation), Some(grant)) = (self.reservation.as_mut(), grant.as_mut()) {
            reservation.absorb(grant);
            let charged = old_charge.saturating_add(new_bytes);
            if charged > live {
                reservation.shrink(charged - live);
            } else {
                reservation.try_grow(live - charged)?;
            }
        }
        self.index_charge = live;
        self.paged = Some(paged);
        Ok(())
    }

    fn write_encoded_block(
        &mut self,
        scratch: Vec<u8>,
        keys: Option<&EncodedKeys>,
        weights: Option<&[i64]>,
        n: usize,
        stats: Option<&AtomicExecutionStats>,
    ) -> Result<()> {
        // On a busy disk the system can hold up each write, so not only once per merged batch.
        stop::check()?;
        let (min_key, max_key) = if let Some(k) = keys {
            let min = k.key_at(0);
            if !keys_are_sorted(k) || self.last_max_key().is_some_and(|prev| prev > min) {
                return Err(Error::InvalidSchema(
                    "RunFileWriter keys must be appended in non-decreasing order".into(),
                ));
            }
            // Enforce Bloom key-policy validation on every sorted block even when Bloom is disabled.
            if !matches!(self.options.bloom_extractor, BloomKeyExtractor::FullKey) {
                for row in 0..n {
                    self.options.bloom_extractor.extract_prefix(k.key_at(row))?;
                }
            }
            (min, k.key_at(n - 1))
        } else {
            (&[][..], &[][..])
        };
        let block_len = u32::try_from(scratch.len())
            .map_err(|_| Error::Unsupported("ColumnarBlock exceeds u32::MAX bytes".into()))?;
        let row_count_u32 = u32::try_from(n)
            .map_err(|_| Error::Unsupported("ColumnarBlock row count exceeds u32::MAX".into()))?;

        let file_offset = self.write_offset;
        let next_offset = self
            .write_offset
            .checked_add(u64::from(block_len))
            .ok_or_else(|| Error::Unsupported("run file offset overflow".into()))?;
        let next_row_count = self
            .row_count
            .checked_add(u64::from(row_count_u32))
            .ok_or_else(|| Error::Unsupported("run file row count overflow".into()))?;
        let fence_bytes = min_key.len().saturating_add(max_key.len());
        let extra_entries = self.admit_index_entry(fence_bytes, max_key.len())?;
        let paged = self.paged.is_some();
        if let Some(index) = &mut self.paged {
            index.locs.reserve_exact(extra_entries);
            self.prev_max_key
                .reserve_exact(max_key.len().saturating_sub(self.prev_max_key.len()));
        } else if let Some(index) = &mut self.compact_index {
            index.reserve_exact(extra_entries);
        } else {
            self.index.reserve_exact(extra_entries);
        }
        let growth = self
            .fd_pool
            .grow_run(self.spill_file.as_ref(), u64::from(block_len))?;
        let write = || match &self.file {
            Some(file) => file.write_all_at(&scratch, file_offset),
            None => (if self.pending_guard.is_some() {
                self.identity.check_path(&self.write_path)
            } else {
                Ok(())
            })
            .and_then(|_| self.writable.as_ref().unwrap().lease(&self.write_path))
            .and_then(|file| file.write_all_at(&scratch, file_offset)),
        };
        #[cfg(not(any(test, feature = "test-hooks")))]
        let write = write();
        #[cfg(any(test, feature = "test-hooks"))]
        RUN_WRITE_PAUSE.with(|pause| {
            if let Some(pause) = &*pause.borrow() {
                pause();
            }
        });
        #[cfg(any(test, feature = "test-hooks"))]
        let write = if self
            .final_path
            .extension()
            .is_some_and(|ext| ext == "spine")
            && READ_ONLY_SPINE_WRITE.replace(false)
        {
            // Exercise the real positional write and cleanup path on a read-only descriptor.
            File::open(&self.write_path).and_then(|f| f.write_all_at(&scratch, file_offset))
        } else {
            injected_run_write().and_then(|()| write())
        };
        drop(growth);
        if let Err(error) = write {
            self.poisoned = true;
            if !paged && let Some(reservation) = self.reservation.as_mut() {
                reservation.shrink(fence_bytes);
            }
            return Err(error.into());
        }
        drop(scratch);
        let entry_offset = match &mut self.paged {
            Some(index) => {
                match index
                    .spool
                    .append(file_offset, block_len, row_count_u32, min_key, max_key)
                {
                    Ok(offset) => Some(offset),
                    Err(error) => {
                        self.poisoned = true;
                        return Err(error);
                    }
                }
            }
            None => None,
        };
        self.write_offset = next_offset;
        self.row_count = next_row_count;
        self.net_weight = (self.net_weight).saturating_add(sum_of_weights(weights, n));
        match keys {
            Some(keys) => {
                // Track exact per-key weight bounds, split pieces, Bloom insertions, and distinct
                // prefixes in one sequential pass over this block's sorted keys.
                let prev_max = if self.row_count == u64::from(row_count_u32) {
                    None
                } else if paged {
                    Some(self.prev_max_key.as_slice())
                } else {
                    self.index.last().map(|entry| entry.max_key.as_slice())
                };
                let mut prev_key: Option<&[u8]> = prev_max;
                let mut prev_prefix: Option<&[u8]> =
                    prev_key.and_then(|pk| self.options.bloom_extractor.extract_prefix(pk).ok());
                let mut distinct = 0u64;
                for row in 0..n {
                    let rk = keys.key_at(row);
                    let abs_w = weights.map_or(1u128, |ws| u128::from(ws[row].unsigned_abs()));
                    self.total_abs_weight = self.total_abs_weight.saturating_add(abs_w);
                    if prev_key == Some(rk) {
                        self.has_split_pieces = true;
                        self.cur_key_abs_weight = self.cur_key_abs_weight.saturating_add(abs_w);
                    } else {
                        self.cur_key_abs_weight = abs_w;
                        prev_key = Some(rk);
                    }
                    self.max_key_abs_weight = self.max_key_abs_weight.max(self.cur_key_abs_weight);

                    let prefix = self.options.bloom_extractor.extract_prefix(rk)?;
                    if prev_prefix != Some(prefix) {
                        if let Some(bloom) = &mut self.bloom {
                            bloom.insert(prefix);
                        }
                        distinct += 1;
                        prev_prefix = Some(prefix);
                    }
                }
                self.distinct_prefixes = self.distinct_prefixes.map(|d| d.saturating_add(distinct));
            }
            None => {
                let batch_abs = weights.map_or(n as u128, |ws| {
                    ws.iter().fold(0u128, |acc, &w| {
                        acc.saturating_add(u128::from(w.unsigned_abs()))
                    })
                });
                self.total_abs_weight = self.total_abs_weight.saturating_add(batch_abs);
                self.max_key_abs_weight = self.total_abs_weight;
                self.distinct_prefixes = None;
            }
        }
        if let Some(index) = &mut self.paged {
            let block = index.locs.len();
            index
                .locs
                .push(PagedLoc {
                    loc: BlockLocation {
                        file_offset,
                        block_len,
                        row_count: row_count_u32,
                    },
                    entry_offset: entry_offset.unwrap(),
                })
                .inspect_err(|_| self.poisoned = true)?;
            self.prev_max_key.clear();
            self.prev_max_key.extend_from_slice(max_key);
            // Anchors are optional: keep one only when its bytes are independently affordable.
            let before = index.sampler.bytes();
            let cost = run_index::anchor_cost(min_key, max_key);
            let funded = self.options.sorted
                && match self.reservation.as_mut() {
                    Some(reservation) => {
                        let mut optional = reservation.sibling("spill_index_anchor");
                        match optional.try_grow_optional(cost) {
                            Ok(_) => {
                                reservation.absorb(&mut optional);
                                true
                            }
                            Err(Error::MemoryLimitExceeded { .. }) => false,
                            Err(error) => return Err(error),
                        }
                    }
                    None => true,
                };
            if funded {
                index.sampler.offer(block, min_key, max_key, || {
                    (min_key.to_vec(), max_key.to_vec())
                });
                let after = index.sampler.bytes();
                // Return the funded cost when the anchor was skipped, and any bytes freed by
                // a density reduction.
                let released = before.saturating_add(cost).saturating_sub(after);
                if let Some(reservation) = self.reservation.as_mut() {
                    reservation.shrink(released);
                }
                self.index_charge = self
                    .index_charge
                    .saturating_add(after)
                    .saturating_sub(before);
            }
        } else if let Some(index) = &mut self.compact_index {
            index.push(BlockLocation {
                file_offset,
                block_len,
                row_count: row_count_u32,
            });
        } else {
            self.resident_key_bytes = self.resident_key_bytes.saturating_add(fence_bytes);
            self.index.push(BlockIndexEntry {
                file_offset,
                block_len,
                row_count: row_count_u32,
                min_key: min_key.to_vec(),
                max_key: max_key.to_vec(),
            });
        }

        if let Some(mgr) = &self.spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(u64::from(block_len), st);
            } else {
                mgr.record_spine_bytes_spilled(u64::from(block_len));
            }
        }
        Ok(())
    }

    /// Finalize the run file (Sparse Block Index, optional Bloom Filter, Footer, patched Header)
    /// and return an immutable, `pread`-based [`RunFileReader`].
    pub fn finish(self, stats: Option<&AtomicExecutionStats>) -> Result<Arc<RunFileReader>> {
        self.finish_with_sync(stats, false)
    }

    /// Finalize the run file and optionally `fdatasync` it (used by view checkpoints).
    pub fn finish_with_sync(
        self,
        stats: Option<&AtomicExecutionStats>,
        sync_data: bool,
    ) -> Result<Arc<RunFileReader>> {
        self.seal(stats, sync_data)
    }

    fn seal(
        mut self,
        stats: Option<&AtomicExecutionStats>,
        sync_data: bool,
    ) -> Result<Arc<RunFileReader>> {
        if self.poisoned {
            return Err(Error::InvalidSchema(
                "RunFileWriter is poisoned after a prior write error".into(),
            ));
        }
        let entries = self.index_len();
        let block_count = u32::try_from(entries)
            .map_err(|_| Error::Unsupported("run file block count exceeds u32::MAX".into()))?;

        if self.writable.is_some() {
            self.identity.check_path(&self.write_path)?;
        }
        // Index count + CRC, fixed entry fields, key fences, optional Bloom and footer.
        // Paged entries coexist with their copied bytes until the spool drops.
        let _growth = {
            let entries = if let Some(paged) = &self.paged {
                paged.spool.len()
            } else {
                24 * u64::from(block_count)
                    + self
                        .index
                        .iter()
                        .map(|e| (e.min_key.len() + e.max_key.len()) as u64)
                        .sum::<u64>()
            };
            let bloom = self.bloom.as_ref().map_or(0, |b| b.encoded_len());
            let bytes = 8 + entries + bloom + RUN_FOOTER_LEN as u64;
            self.fd_pool.grow_run(self.spill_file.as_ref(), bytes)?
        };
        let index_offset = self.write_offset;
        let writable = self.writable.take();
        let write_path = self.write_path.clone();
        let mut file = SealFile {
            standalone: self.file.take(),
            run: writable.as_ref(),
            path: &write_path,
            pos: index_offset,
        };
        let count = block_count.to_le_bytes();
        let mut idx_crc = crc32c(&count);
        file.write_all(&count)?;
        self.write_offset += count.len() as u64;
        if let Some(paged) = &self.paged {
            // Copy the paged entries in their serialized order instead of rebuilding them.
            idx_crc = paged.spool.copy_into(&mut file, idx_crc)?;
            self.write_offset += paged.spool.len();
        }
        let index = self
            .index
            .iter()
            .map(|entry| {
                (
                    entry.file_offset,
                    entry.block_len,
                    entry.row_count,
                    entry.min_key.as_slice(),
                    entry.max_key.as_slice(),
                )
            })
            .chain(self.compact_index.iter().flatten().map(|entry| {
                (
                    entry.file_offset,
                    entry.block_len,
                    entry.row_count,
                    &[][..],
                    &[][..],
                )
            }));
        for (file_offset, block_len, row_count, min_key, max_key) in index {
            let min_len = u32::try_from(min_key.len())
                .map_err(|_| Error::Unsupported("min_key exceeds u32::MAX".into()))?;
            let max_len = u32::try_from(max_key.len())
                .map_err(|_| Error::Unsupported("max_key exceeds u32::MAX".into()))?;
            let mut prefix = [0; 20];
            prefix[..8].copy_from_slice(&file_offset.to_le_bytes());
            prefix[8..12].copy_from_slice(&block_len.to_le_bytes());
            prefix[12..16].copy_from_slice(&row_count.to_le_bytes());
            prefix[16..20].copy_from_slice(&min_len.to_le_bytes());
            for bytes in [prefix.as_slice(), min_key, &max_len.to_le_bytes(), max_key] {
                file.write_all(bytes)?;
                idx_crc = crc32c_update(idx_crc, bytes);
                self.write_offset += bytes.len() as u64;
            }
        }
        file.write_all(&idx_crc.to_le_bytes())?;
        self.write_offset += 4;

        let mut flags = RUN_FLAG_HAS_DESCRIPTOR_CRC;
        if self.options.sorted {
            flags |= RUN_FLAG_SORTED;
        }
        if self.options.has_weights {
            flags |= RUN_FLAG_HAS_WEIGHTS;
        }
        let bloom_offset = if let Some(bloom) = &self.bloom {
            flags |= RUN_FLAG_HAS_BLOOM;
            let off = self.write_offset;
            self.write_offset += bloom.write_to(&mut file)?;
            off
        } else {
            0u64
        };

        // 16-byte checksummed footer
        let mut footer = [0u8; RUN_FOOTER_LEN];
        footer[0..8].copy_from_slice(&index_offset.to_le_bytes());
        footer[8..12].copy_from_slice(&RUN_MAGIC);
        let footer_crc = crc32c(&footer[0..12]);
        footer[12..16].copy_from_slice(&footer_crc.to_le_bytes());
        file.write_all(&footer)?;
        self.write_offset += RUN_FOOTER_LEN as u64;

        let tail_bytes = self.write_offset - index_offset;
        if let Some(mgr) = &self.spill_mgr {
            if let Some(st) = stats {
                mgr.record_bytes_spilled(tail_bytes, st);
            } else {
                mgr.record_spine_bytes_spilled(tail_bytes);
            }
        }

        // Patch the fixed-size run-stats trailer inside the schema descriptor and compute final CRC.
        let run_stats = RunStatsMetadata {
            total_abs_weight: self.total_abs_weight,
            max_key_abs_weight: self.max_key_abs_weight,
            net_weight: self.net_weight,
            has_split_pieces: self.has_split_pieces,
            distinct_prefixes: self.distinct_prefixes,
        };
        let stats_trailer = encode_run_stats_trailer(run_stats);
        let schema_crc32c = crc32c_update(self.schema_prefix_crc, &stats_trailer);
        let trailer_offset =
            RUN_HEADER_LEN as u64 + u64::from(self.schema_len) - RUN_STATS_TRAILER_LEN as u64;
        file.pos = trailer_offset;
        file.write_all(&stats_trailer)?;

        // Patch the 64-byte header at offset 0.
        let mut header = [0u8; RUN_HEADER_LEN];
        header[0..4].copy_from_slice(&RUN_MAGIC);
        header[4..8].copy_from_slice(&RUN_VERSION.to_le_bytes());
        header[8..12].copy_from_slice(&flags.to_le_bytes());
        header[12..16].copy_from_slice(&block_count.to_le_bytes());
        header[16..24].copy_from_slice(&self.row_count.to_le_bytes());
        header[24..32].copy_from_slice(&index_offset.to_le_bytes());
        header[32..40].copy_from_slice(&bloom_offset.to_le_bytes());
        header[40..48].copy_from_slice(&(RUN_HEADER_LEN as u64).to_le_bytes());
        header[48..52].copy_from_slice(&self.schema_len.to_le_bytes());
        header[52..56].copy_from_slice(&schema_crc32c.to_le_bytes());
        // [56..60] reserved zeros
        let header_crc = crc32c(&header[4..60]);
        header[60..64].copy_from_slice(&header_crc.to_le_bytes());

        file.pos = 0;
        file.write_all(&header)?;
        if sync_data {
            file.with(File::sync_data)?;
        }
        if self.standalone_handle && file.with(|file| file.metadata())?.len() != self.write_offset {
            return Err(Error::InvalidSchema(
                "RunFileWriter file length changed while sealing; use an exclusive non-append handle"
                    .into(),
            ));
        }

        // Durable directory spines publish atomically via rename(.tmp -> final) + optional dir sync.
        if let Some(mut guard) = self.pending_guard.take() {
            std::fs::rename(&self.write_path, &self.final_path)?;
            guard.disarm();
            if sync_data {
                sync_parent_dir(&self.final_path, &self.fd_pool)?;
            }
        }

        let old_resident_charge = self.resident_index_charge();
        let mut reservation = self.reservation;
        let run_index = if let Some(paged) = self.paged {
            let body = index_offset + 4;
            let PagedWriterIndex {
                spool,
                mut locs,
                sampler,
            } = paged;
            drop(spool);
            locs.base = body;
            let anchors = sampler.finish();
            let live = paged_index_bytes(locs.capacity(), &anchors);
            if let Some(res) = reservation.as_mut() {
                // `prev_max_key` and spare anchor capacity drop with the writer.
                let charged = self.index_charge;
                if charged > live {
                    res.shrink(charged - live);
                } else {
                    res.try_grow(live - charged)?;
                }
            }
            RunIndex::Paged { locs, anchors }
        } else if let Some(locs) = self.compact_index {
            RunIndex::CompactSampled {
                locs,
                anchors: Vec::new(),
            }
        } else if self.compact_in_memory_fences && self.options.sorted && !self.index.is_empty() {
            // Seal into a paged index rather than CompactSampled so exact O(log B) fences remain
            // available on disk for range and predecessor seeks without retaining O(B) keys in RAM.
            let old_charge = old_resident_charge;
            let mut locs = Locations::default();
            locs.base = index_offset + 4;
            let location_bytes = self.index.len().saturating_mul(size_of::<PagedLoc>());
            if location_bytes > self.index_budget {
                locs.page(self.spill_mgr.as_ref(), &self.final_path, &self.fd_pool)?;
            } else {
                locs.reserve_exact(self.index.len());
            }
            let mut sampler = AnchorSampler::new(self.anchor_budget);
            let mut rel_offset = 0u64;
            for (idx, entry) in self.index.into_iter().enumerate() {
                let entry_len = (run_index::MIN_ENTRY_LEN as u64)
                    + (entry.min_key.len() as u64)
                    + (entry.max_key.len() as u64);
                locs.push(PagedLoc {
                    loc: BlockLocation {
                        file_offset: entry.file_offset,
                        block_len: entry.block_len,
                        row_count: entry.row_count,
                    },
                    entry_offset: rel_offset,
                })?;
                let min_k = entry.min_key;
                let max_k = entry.max_key;
                sampler.offer(idx, &min_k, &max_k, || (min_k.clone(), max_k.clone()));
                rel_offset += entry_len;
            }
            let anchors = sampler.finish();
            let live = paged_index_bytes(locs.capacity(), &anchors);
            if let Some(res) = reservation.as_mut() {
                if old_charge > live {
                    res.shrink(old_charge - live);
                } else if live > old_charge {
                    res.try_grow(live - old_charge)?;
                }
            }
            RunIndex::Paged { locs, anchors }
        } else {
            RunIndex::FullFences(self.index)
        };

        let run_uid = next_run_uid();
        let standalone = file.standalone.take();
        match (standalone, &writable) {
            (Some(file), _) => {
                let permit = self.fd_pool.permit();
                let file = PermittedFile { file, permit };
                self.fd_pool.insert(run_uid, self.identity, file);
            }
            (None, Some(writable)) => writable.rename_to(run_uid),
            (None, None) => unreachable!("a writer has one of the two"),
        }

        Ok(Arc::new(RunFileReader {
            _spill_file: self.spill_file,
            run_uid,
            fd_pool: self.fd_pool,
            path: self.final_path,
            identity: self.identity,
            schema: self.schema,
            sort_dirs: self.options.sort_dirs,
            bloom_extractor: self.options.bloom_extractor,
            flags,
            row_count: self.row_count,
            merge_row_bounds: self
                .options
                .sorted
                .then_some((self.max_merge_row, self.max_merge_key)),
            file_bytes: self.write_offset,
            total_abs_weight: self.total_abs_weight,
            max_key_abs_weight: self.max_key_abs_weight,
            net_weight: self.net_weight,
            has_split_pieces: self.has_split_pieces,
            index: run_index,
            bloom: self.bloom,
            distinct_prefixes: self.distinct_prefixes,
            blocks_decoded: AtomicU64::new(0),
            unlink_on_drop: AtomicBool::new(false),
            remove_dir_on_drop: AtomicBool::new(false),
            lease: OnceLock::new(),
            _reservation: reservation,
        }))
    }
}
