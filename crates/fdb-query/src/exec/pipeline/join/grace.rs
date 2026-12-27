use super::*;

pub(super) struct GracePartitionTask {
    pub(super) depth: u32,
    pub(super) hasher: PartitionHasher,
    pub(super) build_reader: Arc<RunFileReader>,
    pub(super) probe_reader: Arc<RunFileReader>,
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
pub(super) struct GraceProbeInput {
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

    pub(super) fn next_with(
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
pub(super) enum GraceLookup {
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
pub(super) struct GraceProbeTile {
    pub(super) batch: ExecBatch,
    pub(super) row_offset: usize,
    pub(super) rows: GraceProbeRows,
    pub(super) acc: JoinAccumulator,
}

pub(super) struct GraceProbeRows {
    keys: Arc<[ColumnarValue]>,
    pub(super) row: u32,
    pub(super) num_rows: u32,
    matches: Option<GraceMatchCursor>,
    key_bytes: Vec<u8>,
    key_families: Vec<Option<KeyFamily>>,
}

pub(super) enum GraceProbeEvent {
    StartRow(u32),
    Match(u32, u32),
}

impl GraceProbeRows {
    pub(super) fn new(keys: Arc<[ColumnarValue]>, num_rows: u32) -> Self {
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

    pub(super) fn step(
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

    pub(super) fn done(&self) -> bool {
        self.row == self.num_rows
    }
}

#[derive(Default)]
struct GraceTableProbe {
    input: GraceProbeInput,
    tile: Option<GraceProbeTile>,
}

pub(super) struct GraceRepartition {
    pub(super) depth: u32,
    pub(super) hasher: PartitionHasher,
    pub(super) child_builds: Vec<Option<Arc<RunFileReader>>>,
    pub(super) probe_reader: Arc<RunFileReader>,
    pub(super) probe_writer: RadixPartitionWriter,
    pub(super) next_probe_block: usize,
    pub(super) block: Option<GraceRepartitionBlock>,
}

pub(super) struct GraceRepartitionBlock {
    pub(super) batch: ExecBatch,
    pub(super) workspace: SpillWorkspace,
    pub(super) _routing: MemoryReservation,
    pub(super) partitions: Vec<u16>,
    pub(super) unmatched: Vec<u32>,
    pub(super) next_unmatched: usize,
}

pub(super) struct GraceFallback {
    pub(super) workspace: Option<SpillWorkspace>,
    pub(super) build_reader: Arc<RunFileReader>,
    pub(super) probe_reader: Arc<RunFileReader>,
    pub(super) input: GraceProbeInput,
    pub(super) tile: Option<Box<GraceFallbackTile>>,
    /// For `JoinKind::Full`: 1 bit per row in `build_reader` across all blocks.
    pub(super) matched_build: Vec<u8>,
    pub(super) _matched_build_res: Option<MemoryReservation>,
    /// Starting global row offset in `matched_build` for each block of `build_reader`.
    pub(super) build_block_offsets: Vec<usize>,
    /// Active tail phase emitting unmatched rows of `build_reader`:
    /// `(next_block, current_batch_and_cursor)`.
    pub(super) unmatched_build: Option<(usize, Option<(ExecBatch, usize)>)>,
}

#[derive(Clone, Copy)]
pub(super) struct GraceFallbackMatch {
    pub(super) block: usize,
    pub(super) row: u32,
}

pub(super) struct GraceFallbackTile {
    pub(super) left: ExecBatch,
    pub(super) left_keys: Arc<[ColumnarValue]>,
    pub(super) left_row: u32,
    pub(super) probe_values: Vec<Value>,
    pub(super) build_block: usize,
    pub(super) build_row: u32,
    pub(super) build: Option<GraceFallbackBuildBlock>,
    pub(super) candidates: Vec<(u32, GraceFallbackMatch)>,
    pub(super) acc: JoinAccumulator,
    /// For Single, the physical block corresponding to each matched accumulator row.
    pub(super) single_match_blocks: Vec<Option<usize>>,
    pub(super) final_row: usize,
    pub(super) _reservation: MemoryReservation,
}

pub(super) struct GraceFallbackBuildBlock {
    pub(super) index: usize,
    pub(super) batch: ExecBatch,
    pub(super) keys: Vec<ColumnarValue>,
}

impl GraceFallbackTile {
    pub(super) fn advance_left(&mut self) {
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
    matched_right: Vec<u8>,
    _matched_right_res: Option<MemoryReservation>,
    unmatched_right_cursor: Option<usize>,
}

pub(super) struct GraceSkewSingle {
    pub(super) build_reader: Arc<RunFileReader>,
    pub(super) probe_reader: Arc<RunFileReader>,
    pub(super) input: GraceProbeInput,
    pub(super) tile: Option<Box<GraceSkewSingleTile>>,
}

pub(super) struct GraceSkewSingleTile {
    pub(super) left: ExecBatch,
    pub(super) rows: GraceProbeRows,
    pub(super) matches: SpilledSingleMatches,
    pub(super) next_build: GraceBuildPosition,
    pub(super) chunk: Option<GraceSkewSingleChunk>,
}

pub(super) struct GraceSkewSingleChunk {
    pub(super) table: HashJoinTable,
    pub(super) _table_res: MemoryReservation,
    pub(super) first: GraceBuildPosition,
}

#[derive(Clone, Copy, Default)]
pub(super) struct GraceBuildPosition {
    pub(super) block: usize,
    row: usize,
}

impl GraceSkewSingleChunk {
    pub(super) fn locate(&self, row: u32, reader: &RunFileReader) -> Result<SpilledSingleMatch> {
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
        table: Box<HashJoinTable>,
        _table_res: MemoryReservation,
        probe_reader: Arc<RunFileReader>,
        probe: GraceTableProbe,
        matched_right: Vec<u8>,
        _matched_right_res: Option<MemoryReservation>,
        unmatched_right_cursor: Option<usize>,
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
    /// For `JoinKind::Full`: emit all rows from an unmatched build run padded with NULL left columns.
    EmitUnmatchedBuild {
        reader: Arc<RunFileReader>,
        next_block: usize,
        current: Option<(ExecBatch, usize)>,
    },
}

#[inline]
pub(super) fn bit_get(bits: &[u8], idx: usize) -> bool {
    (bits[idx >> 3] & (1u8 << (idx & 7))) != 0
}

#[inline]
pub(super) fn bit_set(bits: &mut [u8], idx: usize) {
    bits[idx >> 3] |= 1u8 << (idx & 7);
}

pub(super) struct GraceProbeState {
    pub(super) write_workspace: Option<SpillWorkspace>,
    pub(super) fallback_workspace: Option<SpillWorkspace>,
    pub(super) build_readers: Option<GraceBuildReaders>,
    pub(super) probe_partitioner: Option<RadixPartitionWriter>,
    pub(super) fallback_probe_writer: Option<RunFileWriter>,
    pending_tasks: Vec<GracePartitionTask>,
    unmatched_build_runs: Vec<Arc<RunFileReader>>,
    active_task: Option<ActiveGraceTask>,
    fallback_task: Option<ActiveGraceTask>,
}

impl GraceProbeState {
    pub(super) fn new(build_readers: GraceBuildReaders) -> Self {
        Self {
            write_workspace: None,
            fallback_workspace: None,
            build_readers: Some(build_readers),
            probe_partitioner: None,
            fallback_probe_writer: None,
            pending_tasks: Vec::new(),
            unmatched_build_runs: Vec::new(),
            active_task: None,
            fallback_task: None,
        }
    }

    pub(super) fn clear_all(&mut self) {
        self.write_workspace = None;
        self.fallback_workspace = None;
        self.build_readers = None;
        self.probe_partitioner = None;
        self.fallback_probe_writer = None;
        self.pending_tasks.clear();
        self.unmatched_build_runs.clear();
        self.active_task = None;
        self.fallback_task = None;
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
                    scope: ctx.memory_manager().scope(),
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
                        scope: ctx.memory_manager().scope(),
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

    pub(super) fn load_skew_chunk(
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

    pub(super) fn step_grace(
        &self,
        grace: &mut GraceProbeState,
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<FlushStatus> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let HashJoinMode::Spilled {
            hasher,
            mixed_families,
            ..
        } = self.state.mode()?
        else {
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
            if self.kind == JoinKind::Full
                && let Some(null_rows) = build_readers.null_key_rows
                && null_rows.row_count() > 0
            {
                grace.unmatched_build_runs.push(null_rows);
            }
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
                let (mb_bytes, bit_len, block_offsets) = if self.kind == JoinKind::Full {
                    let mut offsets = Vec::with_capacity(build_reader.block_count());
                    let mut total = 0usize;
                    for b in 0..build_reader.block_count() {
                        offsets.push(total);
                        total = total.saturating_add(
                            build_reader.block_row_count(b)?.unwrap_or_default() as usize,
                        );
                    }
                    let bit_len = total.div_ceil(8);
                    let bytes =
                        bit_len.saturating_add(offsets.len().saturating_mul(size_of::<usize>()));
                    (bytes, bit_len, offsets)
                } else {
                    (0, 0, Vec::new())
                };
                let required = build_reader
                    .max_retained_block_read_bytes()
                    .saturating_add(probe_reader.max_retained_block_read_bytes())
                    .saturating_add(mb_bytes)
                    .saturating_add(4096);
                if workspace.required_bytes() < required && !workspace.ensure(required)? {
                    return Err(grace_workspace_refusal(workspace.shortfall(required), ctx));
                }
                let (matched_build, matched_build_res) = if mb_bytes > 0 {
                    let res = workspace.drain_for(&["hash_join_fallback_matched_build"], || {
                        let mut res = ctx.reserve_memory("hash_join_fallback_matched_build");
                        res.try_grow(mb_bytes)?;
                        Ok::<_, Error>(res)
                    })?;
                    (vec![0u8; bit_len], Some(res))
                } else {
                    (Vec::new(), None)
                };
                grace.fallback_task = Some(ActiveGraceTask::CrossFamilyFallback(GraceFallback {
                    workspace: Some(workspace),
                    build_reader,
                    probe_reader,
                    input: GraceProbeInput::default(),
                    tile: None,
                    matched_build,
                    _matched_build_res: matched_build_res,
                    build_block_offsets: block_offsets,
                    unmatched_build: None,
                }));
            } else if self.kind == JoinKind::Full
                && *mixed_families
                && let Some(fallback_build) = build_readers.fallback_all_rows
                && fallback_build.row_count() > 0
            {
                grace.unmatched_build_runs.push(fallback_build);
            }
            if let Some(probe_parts) = probe_parts {
                for (b_opt, p_opt) in build_readers.partitions.into_iter().zip(probe_parts).rev() {
                    match (b_opt, p_opt) {
                        (Some(build_reader), Some(probe_reader)) => {
                            grace.pending_tasks.push(GracePartitionTask {
                                depth: 0,
                                hasher: *hasher,
                                build_reader,
                                probe_reader,
                            });
                        }
                        (Some(build_reader), None)
                            if self.kind == JoinKind::Full && build_reader.row_count() > 0 =>
                        {
                            grace.unmatched_build_runs.push(build_reader);
                        }
                        _ => {}
                    }
                }
            } else if self.kind == JoinKind::Full {
                for b_opt in build_readers.partitions.into_iter().rev() {
                    if let Some(build_reader) = b_opt
                        && build_reader.row_count() > 0
                    {
                        grace.unmatched_build_runs.push(build_reader);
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
                    let load_in_mem = || -> Result<_> {
                        let (table, table_res) = self.load_grace_table(
                            &task.build_reader,
                            0,
                            task.build_reader.block_count(),
                            Some(part_budget),
                            Some(&task.probe_reader),
                            ctx,
                        )?;
                        let (matched_right, mr_res) = if self.kind == JoinKind::Full {
                            let bit_len = table.right_batch.num_rows().div_ceil(8);
                            if bit_len > 0 {
                                let mut res = ctx.reserve_memory("grace_matched_right");
                                res.try_grow(bit_len)?;
                                (vec![0u8; bit_len], Some(res))
                            } else {
                                (Vec::new(), None)
                            }
                        } else {
                            (Vec::new(), None)
                        };
                        Ok((table, table_res, matched_right, mr_res))
                    };
                    match load_in_mem() {
                        Ok((table, table_res, matched_right, mr_res)) => {
                            grace.active_task = Some(ActiveGraceTask::InMemoryBuild {
                                table: Box::new(table),
                                _table_res: table_res,
                                probe_reader: Arc::clone(&task.probe_reader),
                                probe: GraceTableProbe::default(),
                                matched_right,
                                _matched_right_res: mr_res,
                                unmatched_right_cursor: None,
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
            if grace.active_task.is_none()
                && let Some(reader) = grace.unmatched_build_runs.pop()
            {
                grace.active_task = Some(ActiveGraceTask::EmitUnmatchedBuild {
                    reader,
                    next_block: 0,
                    current: None,
                });
            }
        }

        // Each task advances one output quantum. More also covers steps that do
        // work without emitting a batch, such as loading a build chunk.
        let chunk_size = ctx.target_batch_size().max(1);
        let left_width = self
            .output_schema
            .fields()
            .len()
            .saturating_sub(self.state.right_schema.fields().len());
        let Some(active) = grace.active_task.as_mut() else {
            return Ok(FlushStatus::Done);
        };

        match active {
            ActiveGraceTask::InMemoryBuild {
                table,
                probe_reader,
                probe,
                matched_right,
                unmatched_right_cursor,
                ..
            } => {
                if let Some(cursor) = unmatched_right_cursor.as_mut() {
                    match step_unmatched_right_batch(
                        &table.right_exec,
                        matched_right,
                        0,
                        cursor,
                        left_width,
                        &self.output_schema,
                        chunk_size,
                        ctx,
                        emit,
                    )? {
                        FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                        FlushStatus::Done => grace.active_task = None,
                        FlushStatus::More => {}
                    }
                    return Ok(FlushStatus::More);
                }
                if probe.tile.is_none() {
                    let Some((batch, offset)) = probe.input.next(probe_reader, chunk_size, ctx)?
                    else {
                        if self.kind == JoinKind::Full {
                            *unmatched_right_cursor = Some(0);
                        } else {
                            grace.active_task = None;
                        }
                        return Ok(FlushStatus::More);
                    };
                    probe.tile = Some(self.new_grace_tile(batch, offset, self.kind, ctx)?);
                }
                let tile = probe.tile.as_mut().expect("probe tile loaded");
                let mr = (!matched_right.is_empty()).then_some(matched_right.as_mut_slice());
                match self.step_grace_tile(
                    tile,
                    table,
                    GraceLookup::DetectFamily,
                    self.kind,
                    mr,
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
                    let (matched_right, mr_res) = if self.kind == JoinKind::Full {
                        let bit_len = table.right_batch.num_rows().div_ceil(8);
                        if bit_len > 0 {
                            let mut res = table_res.sibling("grace_skew_matched_right");
                            res.try_grow(bit_len)?;
                            (vec![0u8; bit_len], Some(res))
                        } else {
                            (Vec::new(), None)
                        }
                    } else {
                        (Vec::new(), None)
                    };
                    *phase = SkewPhase::ProbingChunk(Box::new(GraceSkewChunk {
                        table,
                        _table_res: table_res,
                        probe: GraceTableProbe::default(),
                        matched_right,
                        _matched_right_res: mr_res,
                        unmatched_right_cursor: None,
                    }));
                    Ok(FlushStatus::More)
                }
                SkewPhase::ProbingChunk(chunk) => {
                    let GraceSkewChunk {
                        table,
                        probe,
                        matched_right,
                        unmatched_right_cursor,
                        ..
                    } = chunk.as_mut();
                    if let Some(cursor) = unmatched_right_cursor.as_mut() {
                        match step_unmatched_right_batch(
                            &table.right_exec,
                            matched_right,
                            0,
                            cursor,
                            left_width,
                            &self.output_schema,
                            chunk_size,
                            ctx,
                            emit,
                        )? {
                            FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                            FlushStatus::Done => *phase = SkewPhase::LoadNextBuildChunk,
                            FlushStatus::More => {}
                        }
                        return Ok(FlushStatus::More);
                    }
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
                            if self.kind == JoinKind::Full {
                                *unmatched_right_cursor = Some(0);
                            } else {
                                *phase = SkewPhase::LoadNextBuildChunk;
                            }
                            return Ok(FlushStatus::More);
                        };
                        probe.tile =
                            Some(self.new_grace_tile(batch, offset, JoinKind::Inner, ctx)?);
                    }
                    let tile = probe.tile.as_mut().expect("skew probe tile loaded");
                    let mr = (!matched_right.is_empty()).then_some(matched_right.as_mut_slice());
                    let status = if emits_only_matches {
                        self.step_grace_tile(
                            tile,
                            table,
                            GraceLookup::DetectFamily,
                            self.kind,
                            None,
                            ctx,
                            emit,
                        )?
                    } else {
                        self.step_skew_tile(
                            tile,
                            table,
                            matched_bits,
                            saw_null_bits,
                            mr,
                            ctx,
                            emit,
                        )?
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
                    match (build, probe) {
                        (Some(build_reader), Some(probe_reader)) => {
                            grace.pending_tasks.push(GracePartitionTask {
                                depth: task.depth,
                                hasher: task.hasher,
                                build_reader,
                                probe_reader,
                            });
                        }
                        (Some(build_reader), None)
                            if self.kind == JoinKind::Full && build_reader.row_count() > 0 =>
                        {
                            grace.unmatched_build_runs.push(build_reader);
                        }
                        _ => {}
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
            ActiveGraceTask::EmitUnmatchedBuild {
                reader,
                next_block,
                current,
            } => {
                if current.is_none() {
                    if *next_block == reader.block_count() {
                        grace.active_task = None;
                        return Ok(FlushStatus::More);
                    }
                    let batch = read_block_with_relief(
                        reader,
                        *next_block,
                        "grace_unmatched_build_read",
                        ctx,
                    )?;
                    *next_block += 1;
                    *current = Some((batch, 0));
                }
                let (batch, cursor) = current.as_mut().expect("unmatched build block loaded");
                match step_unmatched_right_batch(
                    batch,
                    &[],
                    0,
                    cursor,
                    left_width,
                    &self.output_schema,
                    chunk_size,
                    ctx,
                    emit,
                )? {
                    FlushStatus::Stopped => return Ok(FlushStatus::Stopped),
                    FlushStatus::Done => *current = None,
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
