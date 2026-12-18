use super::*;

pub(super) const MAX_AGG_SPILL_DEPTH: u32 = 4;
pub(super) const AGG_SPILL_CANCEL_ROWS: usize = 1024;
/// Base DISTINCT progress credit funded at `init_local` (hash buckets, accumulator slots, key
/// framing and the radix writer's first entry): `limit / 64`, clamped to 2–16 KiB. A batch
/// whose widest row needs more (`4 x row + 1 KiB`) tops it up first. Measured single-row
/// admissions in the A1.2.4 stress failures were 0.8–1.7 KiB.
pub(super) fn distinct_progress_base_bytes(ctx: &ExecContext<'_>) -> usize {
    (ctx.memory_manager().limit_bytes() / 64).clamp(2 * 1024, 16 * 1024)
}

pub(super) fn init_distinct_progress(
    template: &MemoryReservation,
    label: &'static str,
    minimum: usize,
    ctx: &ExecContext<'_>,
) -> Result<SpillWorkspace> {
    let _phase = crate::exec::spill::workspace::phase_scope("distinct_progress_init");
    let mut progress = SpillWorkspace::new(template, label);
    let base = distinct_progress_base_bytes(ctx).max(minimum);
    if !progress.ensure(base)? {
        return Err(distinct_progress_refusal(label, base, ctx));
    }
    Ok(progress)
}

pub(super) fn distinct_progress_refusal(
    label: &'static str,
    bytes: usize,
    ctx: &ExecContext<'_>,
) -> Error {
    let manager = ctx.memory_manager();
    manager.trace().record(
        label,
        ReservationKind::Olap,
        bytes,
        manager.used_bytes(),
        manager.limit_bytes(),
        manager.limit_bytes(),
        AdmissionOutcome::Terminal,
        RefusalCause::HardLimit,
    );
    Error::MemoryLimitExceeded {
        requested: manager.used_bytes().saturating_add(bytes),
        limit: manager.limit_bytes(),
    }
}

/// Keep whichever credit protects more bytes. Dropping the other releases it.
pub(super) fn keep_larger_progress(
    slot: &mut Option<SpillWorkspace>,
    progress: Option<SpillWorkspace>,
) {
    if let Some(progress) = progress
        && slot
            .as_ref()
            .is_none_or(|held| held.required_bytes() < progress.required_bytes())
    {
        *slot = Some(progress);
    }
}

pub(super) fn use_distinct_progress<T>(
    progress: &mut SpillWorkspace,
    label: &'static str,
    ctx: &ExecContext<'_>,
    step: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let manager = ctx.memory_manager();
    let loaned = manager.admission_outcome_count(AdmissionOutcome::Loaned);
    let result = progress.drain(step);
    if result.is_ok() && manager.admission_outcome_count(AdmissionOutcome::Loaned) > loaned {
        manager.trace().record(
            label,
            ReservationKind::Olap,
            0,
            manager.used_bytes(),
            manager.limit_bytes(),
            manager.limit_bytes(),
            AdmissionOutcome::FallbackSucceeded,
            RefusalCause::HardLimit,
        );
    }
    let _ = progress.restore();
    result
}

pub(super) const AGG_REPLAY_ROWS: usize = 64;
/// Most rows [`DistinctSink`] admits, or gathers for a drain, in one step. Bytes bound both first.
pub(super) const DISTINCT_STEP_ROWS: usize = 4096;

pub(super) fn check_aggregate_spill_cancellation(ctx: &ExecContext<'_>) -> Result<()> {
    if ctx.is_cancelled() {
        return Err(Error::Cancelled);
    }
    Ok(())
}

pub(super) fn aggregate_spill_blocks<'a>(
    reader: &'a RunFileReader,
    start: usize,
    ctx: &'a ExecContext<'_>,
) -> impl Iterator<Item = Result<DecodedRunBlock>> + 'a {
    (start..reader.block_count()).map(move |block| {
        check_aggregate_spill_cancellation(ctx)?;
        reader.read_block_reserved(block, ctx.reserve_memory("aggregate_spill_read"))
    })
}

pub(super) fn write_aggregate_spill_batch(
    writer: &mut RadixPartitionWriter,
    batch: &ExecBatch,
    partition_ids: &[u16],
    ctx: &ExecContext<'_>,
) -> Result<()> {
    check_aggregate_spill_cancellation(ctx)?;
    writer.write_batch_by_partitions(batch, partition_ids, ctx.stats)
}

pub(super) fn spill_view_value(column: &dyn Array, row: usize) -> &[u8] {
    if column.is_null(row) {
        &[]
    } else if let Some(column) = column.as_any().downcast_ref::<StringViewArray>() {
        column.value(row).as_bytes()
    } else if let Some(column) = column.as_any().downcast_ref::<BinaryViewArray>() {
        column.value(row)
    } else {
        &[]
    }
}

/// Keys of the first `key_columns` columns and the scratch that covers them.
pub(super) fn replay_row_keys(
    batch: &RecordBatch,
    key_columns: usize,
    kind: KeyKind,
    ctx: &ExecContext<'_>,
) -> Result<(BatchKeys, MemoryReservation)> {
    let columns = &batch.columns()[..key_columns];
    let rows = batch.num_rows();
    // Row offsets and cursors of the flat encoding, planning set entries and row ids.
    let mut workspace = ctx.reserve_memory("aggregate_replay_keys");
    workspace.try_grow(rows.saturating_mul(96))?;
    if kind == KeyKind::Bytes {
        let mut bytes = 0usize;
        for column in columns {
            bytes = bytes.saturating_add(encoded_sort_key_column_total_bytes(
                column.as_ref(),
                0,
                rows,
            )?);
        }
        workspace.try_grow(bytes)?;
        check_aggregate_spill_cancellation(ctx)?;
    }
    Ok((BatchKeys::new(kind, columns, rows)?, workspace))
}

pub(super) fn aggregate_replay_chunks(
    batch: &ExecBatch,
    ctx: &ExecContext<'_>,
    mut apply: impl FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let mut start = 0;
    let mut chunk = AGG_REPLAY_ROWS;
    while start < batch.num_rows() {
        check_aggregate_spill_cancellation(ctx)?;
        let rows = chunk.min(batch.num_rows() - start);
        match apply(batch.slice(start, rows)) {
            Ok(()) => start += rows,
            Err(Error::MemoryLimitExceeded { .. }) if rows > 1 => chunk = rows.div_ceil(2),
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub(super) enum AggregateSpillKey {
    Columns(usize),
    EncodedValue,
}

#[derive(Clone, Copy)]
pub(super) enum AggregateSpillDepth {
    Radix(u32),
    SingleKey,
}

impl AggregateSpillDepth {
    fn can_split_radix(self) -> bool {
        matches!(self, Self::Radix(depth) if depth < MAX_AGG_SPILL_DEPTH)
    }
}

type AggregateSpillPartition = (AggregateSpillDepth, Arc<RunFileReader>);

pub(super) enum AggregateReplay {
    Complete,
    Split(Option<Error>),
}

pub(super) fn replay_aggregate_partition(
    reader: &RunFileReader,
    depth: AggregateSpillDepth,
    ctx: &ExecContext<'_>,
    mut apply: impl FnMut(&ExecBatch) -> Result<(usize, usize)>,
) -> Result<AggregateReplay> {
    let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "replay");
    let _partition = crate::exec::spill::workspace::partition_scope(
        reader.row_count(),
        match depth {
            AggregateSpillDepth::Radix(depth) => depth,
            AggregateSpillDepth::SingleKey => u32::MAX,
        },
    );
    let target = ctx.memory_manager().spill_trigger_bytes() / 2;
    for (block, decoded) in aggregate_spill_blocks(reader, 0, ctx).enumerate() {
        let result = decoded.and_then(|decoded| apply(&decoded.batch));
        match result {
            Ok((entries, reserved)) => {
                if depth.can_split_radix()
                    && entries > 1
                    && block + 1 < reader.block_count()
                    && (reserved >= target || ctx.memory_manager().should_spill())
                {
                    return Ok(AggregateReplay::Split(None));
                }
            }
            Err(error @ Error::MemoryLimitExceeded { .. }) => {
                return Ok(AggregateReplay::Split(Some(error)));
            }
            Err(error) => return Err(error),
        }
    }
    Ok(AggregateReplay::Complete)
}

/// Bytes a replay split needs to make progress: read its largest block, keep that block's
/// partition ids, route one row (its key, and the pivot at the depth cap), and gather and
/// write that row into a newly opened child partition.
fn aggregate_split_bytes(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    partitions: usize,
) -> Result<usize> {
    let mut rows = 0;
    let mut row = 0;
    for block in 0..reader.block_count() {
        rows = rows.max(reader.block_row_count(block)?.unwrap_or_default() as usize);
        row = row.max(reader.block_gather_row_bound_at(block)?.unwrap_or_default());
    }
    let row = row.saturating_add(8);
    let key_columns = match key_kind {
        AggregateSpillKey::Columns(columns) => columns,
        AggregateSpillKey::EncodedValue => 1,
    };
    // `replay_row_keys` charges 96 bytes per row, 10 per key column, and at most twice the
    // payload once zero bytes are escaped.
    let key = key_columns
        .saturating_mul(10)
        .saturating_add(row.saturating_mul(2))
        .saturating_add(96);
    let columns = schema.fields().len();
    Ok(reader
        .max_block_read_bytes()
        .saturating_add(rows.saturating_mul(size_of::<u16>()))
        .saturating_add(key.saturating_mul(2))
        .saturating_add(row)
        .saturating_add(spill_write_row_headroom(columns, row))
        .saturating_add(columns.saturating_add(1).saturating_mul(384))
        .saturating_add(spill_schema_bytes(schema))
        .saturating_add(
            partitions.saturating_mul(size_of::<BlockIndexEntry>() + size_of::<Vec<u32>>() + 16),
        )
        .saturating_add(1024))
}

/// Points in a replay split where a test can change memory pressure.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SplitPoint {
    /// The replay table is dropped and its charge funds the split; nothing is read yet.
    Funded,
}

#[cfg(test)]
type SplitHook = Box<dyn FnMut(SplitPoint)>;

#[cfg(test)]
std::thread_local! {
    pub(super) static SPLIT_HOOK: std::cell::RefCell<Option<SplitHook>> =
        const { std::cell::RefCell::new(None) };
    /// Negative control: release the replay table's charge and fund nothing.
    pub(super) static WITHHOLD_SPLIT_FUNDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Split a replay partition into children, funded by `table_memory`: the charge of the replay
/// table that has just been dropped. The charge moves into the split's workspace with no global
/// churn, so a competitor cannot claim it between the drop and the first read.
#[allow(clippy::too_many_arguments)]
pub(super) fn aggregate_spill_children(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    hasher: PartitionHasher,
    depth: AggregateSpillDepth,
    admission_error: Option<Error>,
    mut table_memory: MemoryReservation,
    ctx: &ExecContext<'_>,
) -> Result<Vec<AggregateSpillPartition>> {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let (radix, partitions, next_depth) = match depth {
        AggregateSpillDepth::Radix(d) if depth.can_split_radix() => (
            Some(hasher.next_depth(d + 1)),
            choose_partition_count(trigger),
            AggregateSpillDepth::Radix(d + 1),
        ),
        AggregateSpillDepth::Radix(_) => (None, 2, depth),
        AggregateSpillDepth::SingleKey => {
            return Err(admission_error.expect("single-key replay failed admission"));
        }
    };
    let _phase = crate::exec::spill::workspace::phase_scope("replay_split");
    let required = aggregate_split_bytes(reader, schema, key_kind, partitions)?;
    let mut workspace = SpillWorkspace::new(&table_memory, "aggregate_split_workspace");
    #[cfg(test)]
    let required = if WITHHOLD_SPLIT_FUNDING.with(std::cell::Cell::get) {
        0
    } else {
        required
    };
    // Short of the bound, the funded bytes still protect the split: every admission inside it
    // tries free memory first and borrows from the workspace only when refused.
    workspace.fund_from(&mut table_memory, required)?;
    drop(table_memory);
    #[cfg(test)]
    SPLIT_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook(SplitPoint::Funded);
        }
    });
    let children = workspace.drain(|| {
        split_aggregate_partition(
            reader,
            schema,
            key_kind,
            radix,
            partitions,
            next_depth,
            admission_error,
            ctx,
        )
    });
    // Child readers may still hold bytes lent for their indexes; they repay the manager.
    workspace.release();
    children
}

#[allow(clippy::too_many_arguments)]
fn split_aggregate_partition(
    reader: &RunFileReader,
    schema: &SchemaRef,
    key_kind: AggregateSpillKey,
    radix: Option<PartitionHasher>,
    partitions: usize,
    next_depth: AggregateSpillDepth,
    admission_error: Option<Error>,
    ctx: &ExecContext<'_>,
) -> Result<Vec<AggregateSpillPartition>> {
    let trigger = ctx.memory_manager().spill_trigger_bytes();
    let mut pivot = None::<Vec<u8>>;
    let mut pivot_memory = ctx.reserve_memory("aggregate_replay_pivot");
    let mut saw_other_key = false;
    let mut writer = RadixPartitionWriter::new(
        Arc::clone(schema),
        reader.has_weights(),
        partitions,
        ctx.query_id(),
        Arc::clone(ctx.spill_manager()),
        ctx.reserve_memory("aggregate_subpartition"),
        trigger / 2,
    )
    .with_compact_index();
    // Restart at block zero. The discarded table may contain only part of the block that
    // failed admission, and every original contribution must reach exactly one child.
    for decoded in aggregate_spill_blocks(reader, 0, ctx) {
        let decoded = decoded?;
        let mut ids = ctx.reserve_memory("aggregate_replay_partition_ids");
        ids.try_grow(decoded.batch.num_rows().saturating_mul(size_of::<u16>()))?;
        let mut pids = Vec::with_capacity(decoded.batch.num_rows());
        aggregate_replay_chunks(&decoded.batch, ctx, |chunk| {
            let mut route = |key: &[u8]| -> Result<u16> {
                if let Some(radix) = radix {
                    return Ok(radix.partition_of(key, partitions) as u16);
                }
                // At the radix cap, isolate the first key. A remaining partition has
                // strictly fewer keys, and an isolated key is never repartitioned again.
                if let Some(pivot) = &pivot {
                    let other_key = pivot.as_slice() != key;
                    saw_other_key |= other_key;
                    Ok(u16::from(other_key))
                } else {
                    pivot_memory.try_grow(key.len())?;
                    pivot = Some(key.to_vec());
                    Ok(0)
                }
            };
            match key_kind {
                AggregateSpillKey::Columns(columns) => {
                    let (keys, _workspace) =
                        replay_row_keys(&chunk.batch, columns, KeyKind::Bytes, ctx)?;
                    for row in 0..keys.len() {
                        let KeyRef::Bytes(key) = keys.key(row) else {
                            unreachable!("partition routing encodes its keys")
                        };
                        pids.push(route(key)?);
                    }
                }
                AggregateSpillKey::EncodedValue => {
                    let values = chunk
                        .batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<BinaryViewArray>()
                        .unwrap();
                    for row in 0..chunk.num_rows() {
                        pids.push(route(values.value(row))?);
                    }
                }
            }
            Ok(())
        })?;
        write_aggregate_spill_batch(&mut writer, &decoded.batch, &pids, ctx)?;
    }
    if radix.is_none() && !saw_other_key {
        return Err(admission_error.expect("depth-cap replay failed admission"));
    }
    drop(pivot);
    drop(pivot_memory);
    check_aggregate_spill_cancellation(ctx)?;
    let children = writer.finish(ctx.stats)?;
    Ok(children
        .into_iter()
        .enumerate()
        .rev()
        .filter_map(|(id, child)| {
            child.map(|reader| {
                let depth = if radix.is_none() && id == 0 {
                    AggregateSpillDepth::SingleKey
                } else {
                    next_depth
                };
                (depth, reader)
            })
        })
        .collect())
}
