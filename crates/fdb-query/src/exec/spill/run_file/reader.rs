use super::*;

/// Immutable, lock-free (`pread`) reader for a finalized `.run` or `.spine` file.
#[derive(Debug)]
pub struct RunFileReader {
    pub(super) _spill_file: Option<Arc<SpillFile>>,
    pub(super) run_uid: u64,
    pub(super) fd_pool: Arc<RunFdPool>,
    pub(super) path: PathBuf,
    pub(super) identity: FileIdentity,
    pub(super) schema: SchemaRef,
    pub(super) sort_dirs: Vec<SortKeyDir>,
    pub(super) bloom_extractor: BloomKeyExtractor,
    pub(super) flags: u32,
    pub(super) row_count: u64,
    pub(super) merge_row_bounds: Option<(usize, usize)>,
    pub(super) file_bytes: u64,
    pub(super) total_abs_weight: u128,
    pub(super) max_key_abs_weight: u128,
    pub(super) net_weight: i128,
    pub(super) has_split_pieces: bool,
    pub(super) index: RunIndex,
    pub(super) bloom: Option<BlockedBloomFilter>,
    /// Persisted distinct Bloom keys under [`Self::bloom_extractor`] (`None` for unsorted runs).
    pub(super) distinct_prefixes: Option<u64>,
    pub(super) blocks_decoded: AtomicU64,
    pub(super) unlink_on_drop: AtomicBool,
    /// With `unlink_on_drop`, also remove the directory if that leaves it empty.
    pub(super) remove_dir_on_drop: AtomicBool,
    pub(super) lease: OnceLock<Arc<File>>,
    pub(super) _reservation: Option<MemoryReservation>,
}

impl Drop for RunFileReader {
    fn drop(&mut self) {
        // Evict cached descriptor before `_spill_file` drops and unlinks ephemeral runs.
        self.fd_pool.evict(self.run_uid);
        if *self.unlink_on_drop.get_mut() {
            // Best effort: a file left behind is an orphan that the next open removes.
            let _ = std::fs::remove_file(&self.path);
            if *self.remove_dir_on_drop.get_mut()
                && let Some(dir) = self.path.parent()
            {
                let _ = std::fs::remove_dir(dir);
            }
        }
    }
}

pub(crate) struct DecodedRunBlock {
    pub batch: ExecBatch,
    pub keys: Option<EncodedKeys>,
    pub reservation: MemoryReservation,
}

/// Attach an exclusive [`MemoryReservation`] directly to `batch` (zero `unsafe`, zero buffer
/// wrapping overhead, works for 0-column and bufferless batches).
#[cfg(test)]
pub(crate) fn retain_batch_reservation(
    batch: ExecBatch,
    reservation: MemoryReservation,
) -> Result<ExecBatch> {
    Ok(batch.attach_reservation(reservation))
}

#[doc(hidden)]
pub fn batch_reservation_overhead(columns: usize, has_weights: bool) -> usize {
    columns
        .saturating_add(usize::from(has_weights))
        .saturating_mul(512)
}

/// Pin `reservation` inside every Arrow buffer of `batch` AND tag `batch` as
/// [`crate::exec::batch::BatchOwnership::PinnedExternal`].
///
/// Used for immutable `MemSpineRun` and exported CDC aliases whose buffers may outlive
/// `ExecBatch`. Anchoring `reservation` on `ExecBatch` as well ensures 0-column / bufferless
/// batches never drop their charge silently.
#[doc(hidden)]
pub fn retain_shared_batch_reservation(
    batch: ExecBatch,
    reservation: Arc<MemoryReservation>,
) -> Result<ExecBatch> {
    #[derive(Debug)]
    struct Allocation {
        _buffer: Buffer,
        _reservation: Arc<MemoryReservation>,
    }

    fn wrap_array_rec(
        array: &dyn Array,
        reservation: &Arc<MemoryReservation>,
    ) -> Result<arrow_array::ArrayRef> {
        let wrap = |buffer: &Buffer| {
            let owner = Allocation {
                _buffer: buffer.clone(),
                _reservation: Arc::clone(reservation),
            };
            let ptr = std::ptr::NonNull::from(buffer.as_slice()).cast();
            // SAFETY: the owner holds the original Arrow allocation and the exact immutable
            // slice at this address alive for the lifetime of the replacement buffer.
            unsafe { Buffer::from_custom_allocation(ptr, buffer.len(), Arc::new(owner)) }
        };
        let data = array.to_data();
        let buffers = data.buffers().iter().map(&wrap).collect();
        let nulls = data.nulls().map(|nulls| {
            NullBuffer::new(BooleanBuffer::new(
                wrap(nulls.buffer()),
                nulls.offset(),
                nulls.len(),
            ))
        });
        let children = data
            .child_data()
            .iter()
            .map(|child| {
                Ok(wrap_array_rec(make_array(child.clone()).as_ref(), reservation)?.into_data())
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(make_array(
            data.into_builder()
                .buffers(buffers)
                .nulls(nulls)
                .child_data(children)
                .build()?,
        ))
    }
    let wrap_array = |array: &dyn Array| -> Result<_> { wrap_array_rec(array, &reservation) };
    let columns = batch
        .batch
        .columns()
        .iter()
        .map(|column| wrap_array(column.as_ref()))
        .collect::<Result<Vec<_>>>()?;
    let weights = batch
        .weights
        .as_ref()
        .map(|weights| {
            let arr = wrap_array(weights)?;
            Ok::<_, Error>(Int64Array::from(arr.to_data()))
        })
        .transpose()?;
    let record = if columns.is_empty() {
        batch.batch
    } else {
        RecordBatch::try_new(batch.schema(), columns)?
    };
    let wrapped = match weights {
        Some(weights) => ExecBatch::with_weights(record, weights)?,
        None => ExecBatch::new(record),
    };
    Ok(wrapped.into_pinned_external(reservation))
}

impl RunFileReader {
    /// Open and validate an existing `.run` or `.spine` file from disk using the global
    /// bounded [`RunFdPool`].
    pub fn open_path(path: PathBuf) -> Result<Arc<Self>> {
        Self::open_path_in_pool(path, RunFdPool::global())
    }

    /// Open and validate an existing `.run` or `.spine` file sharing an explicit bounded
    /// [`RunFdPool`].
    pub fn open_path_in_pool(path: PathBuf, fd_pool: &Arc<RunFdPool>) -> Result<Arc<Self>> {
        let ((), file) = fd_pool.open_new(|| Ok(((), File::open(&path)?)))?;
        Self::open_inner(None, path, file, None, Arc::clone(fd_pool))
    }

    /// Open and validate an existing `.run` or `.spine` file from disk, reserving its in-memory
    /// sparse index and optional Bloom filter in `memory` before allocating and sharing `fd_pool`.
    pub fn open_managed(
        path: PathBuf,
        memory: &Arc<MemoryManager>,
        fd_pool: &Arc<RunFdPool>,
    ) -> Result<Arc<Self>> {
        let ((), file) = fd_pool.open_new(|| Ok(((), File::open(&path)?)))?;
        Self::open_inner(None, path, file, Some(memory), Arc::clone(fd_pool))
    }

    /// Open and validate a `.run` or `.spine` file from an open `File` handle using the global
    /// bounded [`RunFdPool`].
    pub fn open_file(
        spill_file: Option<Arc<SpillFile>>,
        path: PathBuf,
        file: File,
    ) -> Result<Arc<Self>> {
        let pool = RunFdPool::global();
        let permit = pool.permit();
        let file = PermittedFile { file, permit };
        Self::open_inner(spill_file, path, file, None, Arc::clone(pool))
    }

    fn open_inner(
        spill_file: Option<Arc<SpillFile>>,
        path: PathBuf,
        file: PermittedFile,
        memory: Option<&Arc<MemoryManager>>,
        fd_pool: Arc<RunFdPool>,
    ) -> Result<Arc<Self>> {
        let identity = FileIdentity::of(&file.file)?;
        let file_bytes = file.file.metadata()?.len();
        // Cached from here on, and leased per read: a large index also writes a location file,
        // and holding two handles at once could exhaust the pool.
        let run_uid = next_run_uid();
        fd_pool.insert(run_uid, identity, file);
        let mut guard = OpenGuard {
            pool: &fd_pool,
            uid: run_uid,
            armed: true,
        };
        let lease = || fd_pool.get_or_open(run_uid, &path, identity);
        let min_len = (RUN_HEADER_LEN + RUN_FOOTER_LEN) as u64;
        if file_bytes < min_len {
            return Err(corrupt(
                &path,
                format!("run file too short ({file_bytes} bytes, minimum {min_len})"),
            ));
        }

        // 1. Validate 16B Footer first.
        let footer = read_exact_at(
            &*lease()?,
            &path,
            file_bytes - RUN_FOOTER_LEN as u64,
            RUN_FOOTER_LEN,
        )?;
        if footer[8..12] != RUN_MAGIC {
            return Err(corrupt(
                &path,
                format!("invalid run footer magic: {:?}", &footer[8..12]),
            ));
        }
        let expected_footer_crc = u32::from_le_bytes(footer[12..16].try_into().unwrap());
        let actual_footer_crc = crc32c(&footer[0..12]);
        if actual_footer_crc != expected_footer_crc {
            return Err(corrupt(
                &path,
                format!(
                    "run footer CRC32C mismatch (expected 0x{expected_footer_crc:08x}, got 0x{actual_footer_crc:08x})"
                ),
            ));
        }
        let footer_index_offset = u64::from_le_bytes(footer[0..8].try_into().unwrap());

        // 2. Validate 64B Header.
        let header = read_exact_at(&*lease()?, &path, 0, RUN_HEADER_LEN)?;
        if header[0..4] != RUN_MAGIC {
            return Err(corrupt(
                &path,
                format!("invalid run header magic: {:?}", &header[0..4]),
            ));
        }
        let expected_header_crc = u32::from_le_bytes(header[60..64].try_into().unwrap());
        let actual_header_crc = crc32c(&header[4..60]);
        if actual_header_crc != expected_header_crc {
            return Err(corrupt(
                &path,
                format!(
                    "run header CRC32C mismatch (expected 0x{expected_header_crc:08x}, got 0x{actual_header_crc:08x})"
                ),
            ));
        }
        let version = u32::from_le_bytes(header[4..8].try_into().unwrap());
        if version != RUN_VERSION {
            return Err(corrupt(
                &path,
                format!("unsupported run file version {version} (expected {RUN_VERSION})"),
            ));
        }
        let flags = u32::from_le_bytes(header[8..12].try_into().unwrap());
        if (flags & !KNOWN_RUN_FLAGS) != 0 {
            return Err(corrupt(
                &path,
                format!("unknown run file flags: 0x{flags:08x}"),
            ));
        }
        if (flags & RUN_FLAG_HAS_DESCRIPTOR_CRC) == 0 {
            return Err(corrupt(
                &path,
                "run file missing mandatory RUN_FLAG_HAS_DESCRIPTOR_CRC flag (incompatible pre-Phase 5 layout)",
            ));
        }
        if header[56..60] != [0u8; 4] {
            return Err(corrupt(&path, "non-zero reserved bytes in run header"));
        }
        let expected_schema_crc = u32::from_le_bytes(header[52..56].try_into().unwrap());
        let block_count = u32::from_le_bytes(header[12..16].try_into().unwrap()) as usize;
        let row_count = u64::from_le_bytes(header[16..24].try_into().unwrap());
        let index_offset = u64::from_le_bytes(header[24..32].try_into().unwrap());
        let bloom_offset = u64::from_le_bytes(header[32..40].try_into().unwrap());
        let schema_offset = u64::from_le_bytes(header[40..48].try_into().unwrap());
        let schema_len = u32::from_le_bytes(header[48..52].try_into().unwrap()) as u64;

        if index_offset != footer_index_offset {
            return Err(corrupt(
                &path,
                format!(
                    "header index_offset ({index_offset}) != footer index_offset ({footer_index_offset})"
                ),
            ));
        }
        if schema_offset != RUN_HEADER_LEN as u64 {
            return Err(corrupt(
                &path,
                format!("unexpected schema_offset {schema_offset}"),
            ));
        }
        let data_start = schema_offset
            .checked_add(schema_len)
            .ok_or_else(|| corrupt(&path, "schema_len overflow"))?;
        let footer_start = file_bytes - RUN_FOOTER_LEN as u64;
        if data_start > index_offset || index_offset > footer_start {
            return Err(corrupt(&path, "invalid section offsets in run header"));
        }

        let has_bloom = (flags & RUN_FLAG_HAS_BLOOM) != 0;
        let index_end = if has_bloom {
            if bloom_offset < index_offset || bloom_offset > footer_start {
                return Err(corrupt(&path, "invalid bloom_offset in run header"));
            }
            bloom_offset
        } else {
            if bloom_offset != 0 {
                return Err(corrupt(
                    &path,
                    "bloom_offset must be 0 when RUN_FLAG_HAS_BLOOM is unset",
                ));
            }
            footer_start
        };

        let mut meta_res = memory
            .map(|mem| mem.reserve_with_kind("run_reopen_meta", ReservationKind::Spine, None));
        let mut scratch_res = memory
            .map(|mem| mem.reserve_with_kind("run_reopen_scratch", ReservationKind::Spine, None));

        // 3. Verify checksum & decode Schema, Sort, Bloom Policy & Run-Stats Descriptor.
        let schema_len_usize =
            usize::try_from(schema_len).map_err(|_| corrupt(&path, "schema_len overflow"))?;
        if let Some(ref mut sc) = scratch_res {
            sc.resize(schema_len_usize)?;
        }
        let schema_bytes = read_exact_at(&*lease()?, &path, schema_offset, schema_len_usize)?;
        let actual_schema_crc = crc32c(&schema_bytes);
        if actual_schema_crc != expected_schema_crc {
            return Err(corrupt(
                &path,
                format!(
                    "schema descriptor CRC32C mismatch (expected 0x{expected_schema_crc:08x}, got 0x{actual_schema_crc:08x})"
                ),
            ));
        }
        let (schema, sort_dirs, bloom_extractor, run_stats) =
            decode_schema_descriptor(&schema_bytes, &path)?;
        drop(schema_bytes);
        if let Some(ref mut sc) = scratch_res {
            sc.release_all();
        }
        let sorted = (flags & RUN_FLAG_SORTED) != 0;
        validate_sort_and_bloom_policy(sorted, &sort_dirs, &bloom_extractor)
            .map_err(|e| corrupt(&path, e.to_string()))?;
        if !sorted && run_stats.has_split_pieces {
            return Err(corrupt(
                &path,
                "unsorted run file cannot set has_split_pieces",
            ));
        }
        if row_count == 0
            && (run_stats.total_abs_weight != 0
                || run_stats.max_key_abs_weight != 0
                || run_stats.has_split_pieces)
        {
            return Err(corrupt(
                &path,
                "empty run file has non-zero persisted weight stats",
            ));
        }

        // 4. Stream and validate the Sparse Block Index through bounded scratch, building
        // either full resident fences or a paged representation (locations plus anchors).
        let index_len = usize::try_from(index_end - index_offset)
            .map_err(|_| corrupt(&path, "index section length overflow"))?;
        if index_len < 8 {
            return Err(corrupt(&path, "sparse block index truncated"));
        }
        let body_end = index_end - 4;
        let limit = memory.map(|mem| mem.limit_bytes());
        let chunk = index_len.min(64 * 1024);
        if let Some(ref mut sc) = scratch_res {
            sc.resize(chunk)?;
        }
        // Verify the checksum first in a bounded pass, so damage is reported as a CRC failure
        // before any entry is interpreted.
        let crc_raw = read_exact_at(&*lease()?, &path, body_end, 4)?;
        let expected_idx_crc = u32::from_le_bytes(crc_raw[..4].try_into().unwrap());
        let mut stream = IndexStream::new(&lease, &path, index_offset, body_end, chunk);
        let actual_idx_crc = stream.checksum_rest()?;
        if actual_idx_crc != expected_idx_crc {
            return Err(corrupt(
                &path,
                format!(
                    "sparse block index CRC32C mismatch (expected 0x{expected_idx_crc:08x}, got 0x{actual_idx_crc:08x})"
                ),
            ));
        }
        let mut stream = stream.restart(index_offset);
        let idx_count = stream.read_u32()? as usize;
        if idx_count != block_count {
            return Err(corrupt(
                &path,
                format!("index entry_count ({idx_count}) != header block_count ({block_count})"),
            ));
        }
        if idx_count as u64 > stream.remaining() / run_index::MIN_ENTRY_LEN as u64 {
            return Err(corrupt(
                &path,
                format!("index entry_count {idx_count} exceeds section bounds"),
            ));
        }
        // Same rule as the writer: page once full resident entries would exceed the budget.
        let resident_estimate = idx_count
            .saturating_mul(size_of::<BlockIndexEntry>())
            .saturating_add(
                (stream.remaining() as usize)
                    .saturating_sub(idx_count.saturating_mul(run_index::MIN_ENTRY_LEN)),
            );
        let paged = resident_estimate > resident_index_budget(limit);
        let location_bytes = idx_count.saturating_mul(size_of::<PagedLoc>());
        let disk_locations = location_bytes > resident_index_budget(limit);
        if let Some(ref mut mr) = meta_res {
            let est_index_bytes = if paged {
                (if disk_locations {
                    Locations::PAGE_CHARGE
                } else {
                    location_bytes
                })
                .saturating_add(anchor_budget(limit))
            } else {
                idx_count
                    .saturating_mul(size_of::<BlockIndexEntry>())
                    .saturating_add(
                        (stream.remaining() as usize)
                            .saturating_sub(idx_count.saturating_mul(run_index::MIN_ENTRY_LEN)),
                    )
            }
            .saturating_add(size_of::<RunFileReader>());
            mr.try_grow(est_index_bytes)?;
        }
        let mut index: Vec<BlockIndexEntry> = Vec::new();
        let mut locs = Locations::default();
        if disk_locations {
            locs.page(None, &path, &fd_pool)?;
        } else if paged {
            locs.reserve_exact(idx_count);
        } else {
            index.reserve_exact(idx_count);
        }
        let mut sampler = AnchorSampler::new(anchor_budget(limit));
        let mut min_buf = Vec::new();
        let mut max_buf = Vec::new();
        let mut prev_max = Vec::new();
        let mut total_rows_check = 0u64;
        let mut next_offset = data_start;
        for block in 0..idx_count {
            let entry_offset = stream.position();
            let file_offset = stream.read_u64()?;
            let block_len = stream.read_u32()?;
            let b_rows = stream.read_u32()?;
            let min_len = stream.read_u32()? as usize;
            stream.read_key(min_len, &mut min_buf, scratch_res.as_mut())?;
            let max_len = stream.read_u32()? as usize;
            stream.read_key(max_len, &mut max_buf, scratch_res.as_mut())?;
            next_offset = validate_index_fields(
                (file_offset, block_len, b_rows),
                &min_buf,
                &max_buf,
                next_offset,
                index_offset,
                (block > 0).then_some(prev_max.as_slice()),
                sorted,
                &path,
            )?;
            total_rows_check = total_rows_check
                .checked_add(u64::from(b_rows))
                .ok_or_else(|| corrupt(&path, "row count sum overflow"))?;
            if paged {
                locs.push(PagedLoc {
                    loc: BlockLocation {
                        file_offset,
                        block_len,
                        row_count: b_rows,
                    },
                    entry_offset,
                })?;
                if sorted {
                    sampler.offer(block, &min_buf, &max_buf, || {
                        (min_buf.clone(), max_buf.clone())
                    });
                }
            } else {
                index.push(BlockIndexEntry {
                    file_offset,
                    block_len,
                    row_count: b_rows,
                    min_key: min_buf.clone(),
                    max_key: max_buf.clone(),
                });
            }
            std::mem::swap(&mut prev_max, &mut max_buf);
        }
        if stream.remaining() != 0 {
            return Err(corrupt(
                &path,
                format!(
                    "sparse block index has {} trailing bytes",
                    stream.remaining()
                ),
            ));
        }
        debug_assert_eq!(stream.crc(), expected_idx_crc);
        drop(stream);
        drop((min_buf, max_buf, prev_max));
        if let Some(ref mut sc) = scratch_res {
            sc.release_all();
        }
        if total_rows_check != row_count {
            return Err(corrupt(
                &path,
                format!("header row_count ({row_count}) != index sum ({total_rows_check})"),
            ));
        }
        if next_offset != index_offset {
            return Err(corrupt(
                &path,
                "indexed blocks do not fill the run data section",
            ));
        }
        let run_index = if paged {
            RunIndex::Paged {
                locs,
                anchors: sampler.finish(),
            }
        } else {
            RunIndex::FullFences(index)
        };

        // 5. Optional Blocked Bloom Filter (admitting before reading/allocating).
        let bloom = if has_bloom {
            let bloom_len = usize::try_from(footer_start - bloom_offset)
                .map_err(|_| corrupt(&path, "bloom section length overflow"))?;
            if let Some(ref mut sc) = scratch_res {
                sc.resize(bloom_len)?;
            }
            if let Some(ref mut mr) = meta_res {
                mr.try_grow(bloom_len)?;
            }
            let bloom_raw = read_exact_at(&*lease()?, &path, bloom_offset, bloom_len)?;
            let decoded = BlockedBloomFilter::decode(&bloom_raw, &path)?;
            drop(bloom_raw);
            if let Some(ref mut sc) = scratch_res {
                sc.release_all();
            }
            Some(decoded)
        } else {
            None
        };
        drop(scratch_res);

        // Shrink `meta_res` to exact live retained metadata footprint.
        if let Some(ref mut mr) = meta_res {
            let index_live = match &run_index {
                RunIndex::FullFences(index) => index
                    .capacity()
                    .saturating_mul(size_of::<BlockIndexEntry>())
                    .saturating_add(index.iter().fold(0usize, |acc, e| {
                        acc.saturating_add(e.min_key.capacity())
                            .saturating_add(e.max_key.capacity())
                    })),
                RunIndex::Paged { locs, anchors } => paged_index_bytes(locs.capacity(), anchors),
                RunIndex::CompactSampled { .. } => 0,
            };
            let bloom_live = bloom.as_ref().map_or(0, |b| b.data.capacity());
            let live = index_live
                .saturating_add(bloom_live)
                .saturating_add(size_of::<RunFileReader>());
            mr.resize(live)?;
        }

        guard.armed = false;
        drop(guard);
        Ok(Arc::new(Self {
            _spill_file: spill_file,
            run_uid,
            fd_pool,
            path,
            identity,
            schema,
            sort_dirs,
            bloom_extractor,
            flags,
            row_count,
            file_bytes,
            total_abs_weight: run_stats.total_abs_weight,
            max_key_abs_weight: run_stats.max_key_abs_weight,
            net_weight: run_stats.net_weight,
            has_split_pieces: run_stats.has_split_pieces,
            index: run_index,
            bloom,
            distinct_prefixes: run_stats.distinct_prefixes,
            merge_row_bounds: None,
            blocks_decoded: AtomicU64::new(0),
            unlink_on_drop: AtomicBool::new(false),
            remove_dir_on_drop: AtomicBool::new(false),
            lease: OnceLock::new(),
            _reservation: meta_res,
        }))
    }

    /// Delete the file when the last owner of this reader lets go. For durable runs that no
    /// manifest names any more: the descriptor pool reopens runs by path, so the file has to
    /// outlive every snapshot and cursor that may still read it.
    #[doc(hidden)]
    pub fn unlink_on_drop(&self) {
        self.unlink_on_drop.store(true, Ordering::Release);
    }

    /// Keep `lease` open until this reader and everything that shares it is dropped.
    #[doc(hidden)]
    pub fn hold_lease(&self, lease: Arc<File>) {
        let _ = self.lease.set(lease);
    }

    /// [`Self::unlink_on_drop`] for a dropped view, whose directory goes with its last run.
    #[doc(hidden)]
    pub fn unlink_with_dir_on_drop(&self) {
        self.remove_dir_on_drop.store(true, Ordering::Release);
        self.unlink_on_drop();
    }

    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[inline]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    #[inline]
    pub fn sort_dirs(&self) -> &[SortKeyDir] {
        &self.sort_dirs
    }

    #[inline]
    pub fn bloom_extractor(&self) -> &BloomKeyExtractor {
        &self.bloom_extractor
    }

    /// Number of 64-byte blocks in this run's Bloom filter, or `None` when the run has no filter
    /// (Bloom disabled, or not admitted under memory pressure; readers then rely on fences only).
    pub fn bloom_block_count(&self) -> Option<u32> {
        self.bloom.as_ref().map(|b| b.num_blocks)
    }

    /// Persisted count of distinct Bloom keys (prefixes under [`Self::bloom_extractor`]) in this
    /// sorted run, or `None` for unsorted runs.
    pub fn distinct_prefix_count(&self) -> Option<u64> {
        self.distinct_prefixes
    }

    /// True if this reader currently holds a live descriptor entry in its [`RunFdPool`].
    #[inline]
    pub fn has_retained_fd(&self) -> bool {
        self.fd_pool.contains(self.run_uid)
    }

    /// Number of blocks decoded through this reader instance.
    #[inline]
    pub fn blocks_decoded(&self) -> u64 {
        self.blocks_decoded.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn is_sorted(&self) -> bool {
        (self.flags & RUN_FLAG_SORTED) != 0
    }

    #[inline]
    pub fn has_weights(&self) -> bool {
        (self.flags & RUN_FLAG_HAS_WEIGHTS) != 0
    }

    #[inline]
    pub fn block_count(&self) -> usize {
        self.index.len()
    }

    #[inline]
    pub fn block_row_count(&self, block_idx: usize) -> Result<Option<u32>> {
        Ok(self.index.loc(block_idx)?.map(|loc| loc.row_count))
    }

    #[inline]
    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    /// Persisted sum of `|weight|` across all rows in this run (saturating `u128`).
    #[inline]
    pub fn total_abs_weight(&self) -> u128 {
        self.total_abs_weight
    }

    /// Persisted sum of the weights of all rows in this run: how many rows it adds or removes.
    #[inline]
    pub fn net_weight(&self) -> i128 {
        self.net_weight
    }

    /// Persisted upper bound on the absolute combined weight of any single key in this run.
    #[inline]
    pub fn key_weight_bound(&self) -> u128 {
        self.max_key_abs_weight
    }

    /// True if any key in this sorted run was written across multiple adjacent rows (split pieces).
    #[inline]
    pub fn has_split_pieces(&self) -> bool {
        self.has_split_pieces
    }

    #[inline]
    pub fn file_bytes(&self) -> u64 {
        self.file_bytes
    }

    /// Bytes reserved in `MemoryManager` for this reader's in-memory index and Bloom metadata.
    #[inline]
    pub(crate) fn reserved_metadata_bytes(&self) -> usize {
        self._reservation
            .as_ref()
            .map_or(0, MemoryReservation::reserved)
    }

    /// Location of block `block_idx`: `(file_offset, block_len, row_count)`.
    #[inline]
    pub fn block_location(&self, block_idx: usize) -> Result<Option<(u64, u32, u32)>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| (loc.file_offset, loc.block_len, loc.row_count)))
    }

    /// Whether the block index is paged (exact fences read from the sealed index on demand).
    #[inline]
    pub fn has_paged_index(&self) -> bool {
        matches!(self.index, RunIndex::Paged { .. })
    }

    /// Whether this reader has exact per-block fences (`FullFences` or `Paged`) for O(log B)
    /// bounded range and predecessor seeks.
    #[inline]
    pub fn has_exact_fences(&self) -> bool {
        matches!(self.index, RunIndex::FullFences(_) | RunIndex::Paged { .. })
    }

    /// Number of fence anchors kept resident for a compact or paged index.
    #[inline]
    pub fn resident_anchor_count(&self) -> usize {
        self.index.anchors().len()
    }

    /// Read block `block_idx`'s exact index entry. Resident indexes answer from memory; paged
    /// ones read the sealed index; compact indexes without retained fences return `None`.
    pub fn block_index_entry(&self, block_idx: usize) -> Result<Option<BlockIndexEntry>> {
        self.read_index_entry(block_idx, None)
    }

    /// Check exact resident fences in place. Paged keys are admitted before reading.
    pub(crate) fn skip_block(
        &self,
        idx: usize,
        charge: &MemoryReservation,
        expired: impl Fn(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<bool> {
        if let RunIndex::FullFences(v) = &self.index {
            return match v.get(idx) {
                Some(e) => expired(&e.min_key, &e.max_key),
                None => Ok(false),
            };
        }
        let mut scratch = charge.sibling("merge_fences");
        match self.read_index_entry(idx, Some(&mut scratch))? {
            Some(e) => expired(&e.min_key, &e.max_key),
            None => Ok(false),
        }
    }

    fn read_index_entry(
        &self,
        block_idx: usize,
        scratch: Option<&mut MemoryReservation>,
    ) -> Result<Option<BlockIndexEntry>> {
        match &self.index {
            RunIndex::FullFences(v) => Ok(v.get(block_idx).cloned()),
            RunIndex::CompactSampled { .. } => Ok(None),
            RunIndex::Paged { locs, .. } => {
                let Some(paged) = locs.get(block_idx)? else {
                    return Ok(None);
                };
                let file = self
                    .fd_pool
                    .get_or_open(self.run_uid, &self.path, self.identity)?;
                let max_end = self.file_bytes.saturating_sub(RUN_FOOTER_LEN as u64 + 4);
                let (min_at, min_len) = run_index::fence_span(
                    &file,
                    &self.path,
                    paged.entry_offset,
                    max_end,
                    Fence::Min,
                )?;
                let (max_at, max_len) = run_index::fence_span(
                    &file,
                    &self.path,
                    paged.entry_offset,
                    max_end,
                    Fence::Max,
                )?;
                if let Some(charge) = scratch {
                    charge.try_grow(min_len.saturating_add(max_len))?;
                }
                Ok(Some(BlockIndexEntry {
                    file_offset: paged.loc.file_offset,
                    block_len: paged.loc.block_len,
                    row_count: paged.loc.row_count,
                    min_key: read_exact_at(&file, &self.path, min_at, min_len)?,
                    max_key: read_exact_at(&file, &self.path, max_at, max_len)?,
                }))
            }
        }
    }

    /// Compare block `block_idx`'s exact fence with `key` from the sealed index.
    fn paged_fence_cmp(
        &self,
        locs: &Locations,
        block_idx: usize,
        fence: Fence,
        key: &[u8],
    ) -> Result<std::cmp::Ordering> {
        // Release the location lease before acquiring the run, even for
        // a single-descriptor pool.
        let entry = locs
            .get(block_idx)?
            .ok_or_else(|| corrupt(&self.path, "missing location"))?;
        let file = self
            .fd_pool
            .get_or_open(self.run_uid, &self.path, self.identity)?;
        let max_end = self.file_bytes.saturating_sub(RUN_FOOTER_LEN as u64 + 4);
        compare_fence(&file, &self.path, entry.entry_offset, max_end, fence, key)
    }

    /// True when block `block_idx` is provably wholly `>= hi`. Paged indexes consult the exact
    /// fence on disk; a read failure only loses the proof.
    #[inline]
    pub(crate) fn block_min_key_ge(&self, block_idx: usize, hi: &[u8]) -> bool {
        if self.index.block_min_key_ge(block_idx, hi) {
            return true;
        }
        match &self.index {
            RunIndex::Paged { locs, .. } if block_idx < locs.len() => self
                .paged_fence_cmp(locs, block_idx, Fence::Min, hi)
                .is_ok_and(|ord| ord != std::cmp::Ordering::Less),
            _ => false,
        }
    }

    /// True when block `block_idx` is provably wholly `> key`.
    #[inline]
    pub(crate) fn block_min_key_gt(&self, block_idx: usize, key: &[u8]) -> bool {
        if self.index.block_min_key_gt(block_idx, key) {
            return true;
        }
        match &self.index {
            RunIndex::Paged { locs, .. } if block_idx < locs.len() => self
                .paged_fence_cmp(locs, block_idx, Fence::Min, key)
                .is_ok_and(|ord| ord == std::cmp::Ordering::Greater),
            _ => false,
        }
    }

    /// True when block `block_idx` is provably wholly `< lo`. Paged indexes consult the exact
    /// fence on disk; a read failure only loses the proof.
    #[inline]
    pub(crate) fn block_max_key_lt(&self, block_idx: usize, lo: &[u8]) -> bool {
        if self.index.block_max_key_lt(block_idx, lo) {
            return true;
        }
        match &self.index {
            RunIndex::Paged { locs, .. } if block_idx < locs.len() => self
                .paged_fence_cmp(locs, block_idx, Fence::Max, lo)
                .is_ok_and(|ord| ord == std::cmp::Ordering::Less),
            _ => false,
        }
    }

    #[inline]
    pub fn min_key(&self) -> Option<&[u8]> {
        self.index.min_key()
    }

    #[inline]
    pub fn max_key(&self) -> Option<&[u8]> {
        self.index.max_key()
    }

    /// Largest encoded block length in bytes.
    pub fn max_block_bytes(&self) -> usize {
        self.index.max_loc_metric(|loc| loc.block_len as usize)
    }

    pub(crate) fn max_decoded_block_bytes(&self) -> usize {
        self.index
            .max_loc_metric(|loc| self.decoded_block_bound(loc))
    }

    /// Writers supply exact in-process row bounds. Reopened runs use the physical block bound.
    pub(crate) fn merge_row_bounds(&self) -> (usize, usize) {
        self.merge_row_bounds.unwrap_or_else(|| {
            let block_bytes = self.max_block_bytes();
            (
                spill_gather_row_base_bytes(self.schema.fields().len()).saturating_add(block_bytes),
                block_bytes,
            )
        })
    }

    fn decoded_block_bound(&self, loc: BlockLocation) -> usize {
        // Fixed-width values, encoded keys, and exact-size view data total at most the encoded
        // length. Each view also builds 16 bytes per row and a validity bitmap. Arrow rounds
        // bitmap allocations, and each column has array and shared-buffer metadata.
        let rows = loc.row_count as usize;
        let mut view_columns = 0usize;
        let mut list_levels = 0usize;
        let mut has_list_of_views = false;
        for f in self.schema.fields() {
            let mut cur = f.data_type();
            let mut depth = 0usize;
            while let ArrowDataType::List(inner) = cur {
                depth += 1;
                cur = inner.data_type();
            }
            if depth > 0 {
                list_levels = list_levels.saturating_add(depth);
                if matches!(cur, ArrowDataType::Utf8View | ArrowDataType::BinaryView) {
                    has_list_of_views = true;
                }
            } else if matches!(cur, ArrowDataType::Utf8View | ArrowDataType::BinaryView) {
                view_columns += 1;
            }
        }
        let views = rows
            .saturating_mul(16)
            .saturating_add(rows.div_ceil(8))
            .saturating_mul(view_columns);
        let list_view_expansion = if has_list_of_views {
            (loc.block_len as usize).saturating_mul(4)
        } else {
            0
        };
        let metadata = self
            .schema
            .fields()
            .len()
            .saturating_add(list_levels)
            .saturating_add(usize::from(self.has_weights()))
            .saturating_mul(384);
        let zero_col_estimate = if self.schema.fields().is_empty() {
            rows.saturating_mul(8).max(64)
        } else {
            0
        };
        (loc.block_len as usize)
            .saturating_add(views)
            .saturating_add(list_view_expansion)
            .saturating_add(metadata)
            .saturating_add(zero_col_estimate)
    }

    pub(crate) fn max_block_read_bytes(&self) -> usize {
        self.index.max_loc_metric(|loc| self.block_read_bound(loc))
    }

    pub(crate) fn max_retained_block_read_bytes(&self) -> usize {
        self.index
            .max_loc_metric(|loc| self.retained_block_headroom_loc(loc, 0))
    }

    pub(crate) fn retained_block_read_bytes(&self, block_idx: usize) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.retained_block_headroom_loc(loc, 0)))
    }

    pub(crate) fn retained_block_headroom_at(
        &self,
        block_idx: usize,
        after_read: usize,
    ) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.retained_block_headroom_loc(loc, after_read)))
    }

    fn retained_block_headroom_loc(&self, loc: BlockLocation, after_read: usize) -> usize {
        // OLAP retained reads attach `MemoryReservation` directly onto `ExecBatch` with zero
        // Arrow buffer-wrapper overhead (F-018). The serialized buffer is released before
        // downstream gather/write scratch runs, so peak is `decoded + max(serialized, after_read)`.
        self.decoded_block_bound(loc)
            .saturating_add((loc.block_len as usize).max(after_read))
    }

    pub(crate) fn block_gather_row_bound_at(&self, block_idx: usize) -> Result<Option<usize>> {
        Ok(self
            .index
            .loc(block_idx)?
            .map(|loc| self.block_gather_row_bound_loc(loc)))
    }

    fn block_gather_row_bound_loc(&self, loc: BlockLocation) -> usize {
        let payload = if self.schema.fields().iter().any(|field| {
            matches!(
                field.data_type(),
                ArrowDataType::Utf8View | ArrowDataType::BinaryView
            )
        }) {
            // A row's byte-view payload is at most the encoded size of the whole block.
            loc.block_len as usize
        } else {
            0
        };
        spill_gather_row_base_bytes(self.schema.fields().len()).saturating_add(payload)
    }

    fn block_read_bound(&self, loc: BlockLocation) -> usize {
        self.decoded_block_bound(loc)
            .saturating_add(loc.block_len as usize)
    }

    pub(crate) fn read_block_reserved(
        &self,
        block_idx: usize,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let loc = self.block_loc(block_idx)?;
        reservation.try_grow(self.block_read_bound(loc))?;
        self.read_admitted_block(block_idx, loc, reservation)
    }

    pub(crate) fn read_merge_head(
        &self,
        block_idx: usize,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let loc = self.block_loc(block_idx)?;
        reservation.try_grow_protected(self.block_read_bound(loc))?;
        self.read_admitted_block(block_idx, loc, reservation)
    }

    fn read_admitted_block(
        &self,
        block_idx: usize,
        loc: BlockLocation,
        mut reservation: MemoryReservation,
    ) -> Result<DecodedRunBlock> {
        let (batch, keys) = self.read_block_loc(block_idx, loc)?;
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::count("decoded_blocks", 1);

        let live = exec_batch_memory_bytes(&batch)
            .saturating_add(keys.as_ref().map_or(0, EncodedKeys::memory_bytes));
        reservation.resize(live)?;
        Ok(DecodedRunBlock {
            batch,
            keys,
            reservation,
        })
    }

    pub(crate) fn read_batch_retained(
        &self,
        block_idx: usize,
        reservation: MemoryReservation,
    ) -> Result<ExecBatch> {
        let DecodedRunBlock {
            batch,
            keys,
            mut reservation,
        } = self.read_block_reserved(block_idx, reservation)?;
        drop(keys);
        reservation.resize(exec_batch_memory_bytes(&batch))?;
        Ok(batch.attach_reservation(reservation))
    }

    /// Read and CRC-verify block `block_idx` via lock-free positional `pread`.
    pub fn read_block(&self, block_idx: usize) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let loc = self.block_loc(block_idx)?;
        self.read_block_loc(block_idx, loc)
    }

    fn read_block_loc(
        &self,
        block_idx: usize,
        loc: BlockLocation,
    ) -> Result<(ExecBatch, Option<EncodedKeys>)> {
        let file = self
            .fd_pool
            .get_or_open(self.run_uid, &self.path, self.identity)?;
        let raw = read_exact_at(&file, &self.path, loc.file_offset, loc.block_len as usize)?;
        self.blocks_decoded.fetch_add(1, Ordering::Relaxed);
        self.fd_pool.record_block_decoded();
        // The index was validated on open. Reject a disagreeing row count before the decoder
        // allocates buffers sized using the block header.
        if raw[4..8] != loc.row_count.to_le_bytes() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} row_count disagrees with index"),
            ));
        }
        let mut slice = raw.as_slice();
        let (batch, keys) = decode_keyed_exec_batch(&mut slice, Some(&self.schema))
            .map_err(|e| corrupt(&self.path, format!("block {block_idx} decode failed: {e}")))?;
        if !slice.is_empty() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} had {} trailing bytes", slice.len()),
            ));
        }
        if batch.num_rows() != loc.row_count as usize {
            return Err(corrupt(
                &self.path,
                format!(
                    "block {block_idx} row_count {} != index {}",
                    batch.num_rows(),
                    loc.row_count
                ),
            ));
        }
        self.index
            .validate_block_keys(block_idx, keys.as_ref(), self.is_sorted(), &self.path)?;
        if self.has_weights() != batch.weights.is_some() {
            return Err(corrupt(
                &self.path,
                format!("block {block_idx} weights presence disagrees with run header"),
            ));
        }
        Ok((batch, keys))
    }

    fn block_loc(&self, block_idx: usize) -> Result<BlockLocation> {
        self.index.loc(block_idx)?.ok_or_else(|| {
            corrupt(
                &self.path,
                format!(
                    "block_idx {block_idx} out of range (block_count={})",
                    self.index.len()
                ),
            )
        })
    }

    /// Fast O(1) exact full-key absence check using global fence keys and optional
    /// `BlockedBloomFilter` (deriving the indexed prefix when the run uses a prefix filter).
    pub fn may_contain_key(&self, encoded_key: &[u8]) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        // Compact and paged indexes may not retain the global fences; skip that test then.
        if self.min_key().is_some_and(|min_k| encoded_key < min_k)
            || self.max_key().is_some_and(|max_k| encoded_key > max_k)
        {
            return false;
        }
        match &self.bloom {
            Some(b) => match self.bloom_extractor.extract_prefix(encoded_key) {
                Ok(prefix) => b.may_contain(prefix),
                Err(_) => true,
            },
            None => true,
        }
    }

    /// Fast O(1) prefix-absence check using global fence keys and optional prefix
    /// `BlockedBloomFilter` (consulting Bloom only when `prefix` matches the indexed prefix layout).
    pub fn may_contain_prefix(&self, prefix: &[u8]) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        if self.max_key().is_some_and(|max_k| max_k < prefix) {
            return false;
        }
        if let Some(succ) = prefix_successor(prefix)
            && self.min_key().is_some_and(|min_k| min_k >= succ.as_slice())
        {
            return false;
        }
        let Some(bloom) = &self.bloom else {
            return true;
        };
        match &self.bloom_extractor {
            BloomKeyExtractor::FullKey => true,
            BloomKeyExtractor::SortPrefix(_) | BloomKeyExtractor::JoinPrefix(_) => {
                match self.bloom_extractor.extract_prefix(prefix) {
                    Ok(extracted) if extracted.len() == prefix.len() => {
                        bloom.may_contain(extracted)
                    }
                    _ => true,
                }
            }
        }
    }

    /// Fast O(1) interval-overlap check for `[lo, hi)` using global fence keys and optional
    /// descriptor-compatible prefix Bloom filter. A missing global lower/upper fence never rules
    /// out the interval.
    pub fn may_overlap_range(
        &self,
        lo: &[u8],
        hi: Option<&[u8]>,
        bloom_prefix: Option<&[u8]>,
    ) -> bool {
        if !self.is_sorted() || self.index.is_empty() {
            return false;
        }
        if let Some(hi) = hi
            && lo >= hi
        {
            return false;
        }
        if self.max_key().is_some_and(|max_k| max_k < lo) {
            return false;
        }
        if let Some(hi) = hi
            && self.min_key().is_some_and(|min_k| min_k >= hi)
        {
            return false;
        }
        if let (Some(pfx), Some(bloom)) = (bloom_prefix, &self.bloom) {
            match &self.bloom_extractor {
                BloomKeyExtractor::FullKey => {}
                BloomKeyExtractor::SortPrefix(_) | BloomKeyExtractor::JoinPrefix(_) => {
                    if let Ok(extracted) = self.bloom_extractor.extract_prefix(pfx)
                        && extracted.len() == pfx.len()
                        && !bloom.may_contain(extracted)
                    {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Find the first block whose `max_key >= encoded_key`, including duplicates that span
    /// blocks. Paged indexes narrow the search with anchors, then binary search the exact fences
    /// in the sealed index; I/O and corruption errors are returned, distinct from `Ok(None)`.
    pub fn seek_block(&self, encoded_key: &[u8]) -> Result<Option<usize>> {
        if !self.is_sorted() || self.index.is_empty() {
            return Ok(None);
        }
        let RunIndex::Paged { locs, .. } = &self.index else {
            return Ok(self.index.seek_block(encoded_key));
        };
        let (mut lo, mut hi) = self.index.anchor_seek_range(encoded_key);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.paged_fence_cmp(locs, mid, Fence::Max, encoded_key)? == std::cmp::Ordering::Less
            {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok((lo < locs.len()).then_some(lo))
    }

    /// Find the last block whose `min_key < hi_key` (or the final block if `hi_key` is `None`).
    ///
    /// Used by reverse predecessor seeks (`seek_le`) to jump straight to the last candidate block
    /// in O(log B) without decoding trailing blocks wholly `>= hi_key`.
    pub fn seek_last_block_lt(&self, hi_key: Option<&[u8]>) -> Result<Option<usize>> {
        if !self.is_sorted() || self.index.is_empty() {
            return Ok(None);
        }
        let Some(hi_key) = hi_key else {
            return Ok(Some(self.index.len() - 1));
        };
        let RunIndex::Paged { locs, .. } = &self.index else {
            return Ok(self.index.seek_last_block_lt(hi_key));
        };
        let (mut lo, mut hi) = self.index.anchor_rev_seek_range(hi_key);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.paged_fence_cmp(locs, mid, Fence::Min, hi_key)? == std::cmp::Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(lo.checked_sub(1))
    }
}
