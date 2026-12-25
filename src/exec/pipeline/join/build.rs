use super::*;

struct HashJoinBuildSpill {
    partitioner: Option<RadixPartitionWriter>,
    right_families: Vec<Option<KeyFamily>>,
    mixed_families: bool,
    fallback_all_writer: Option<RunFileWriter>,
    /// For `FULL OUTER JOIN`: build rows whose join key contains a non-null-safe NULL.
    null_key_writer: Option<RunFileWriter>,
}

#[derive(Clone, Default)]
pub(super) struct GraceBuildReaders {
    pub(super) partitions: Vec<Option<Arc<RunFileReader>>>,
    pub(super) fallback_all_rows: Option<Arc<RunFileReader>>,
    pub(super) null_key_rows: Option<Arc<RunFileReader>>,
}

pub(super) enum GraceBuildReaderStorage {
    Reusable(GraceBuildReaders),
    Planned(Mutex<PlannedGraceBuildReaders>),
}

pub(super) struct PlannedGraceBuildReaders {
    pending_probes: usize,
    readers: GraceBuildReaders,
}

impl GraceBuildReaderStorage {
    fn new(readers: GraceBuildReaders, planned_probes: Option<usize>) -> Self {
        match planned_probes {
            Some(pending_probes) => Self::Planned(Mutex::new(PlannedGraceBuildReaders {
                pending_probes,
                readers,
            })),
            None => Self::Reusable(readers),
        }
    }

    pub(super) fn acquire(&self) -> Result<GraceBuildReaders> {
        match self {
            Self::Reusable(readers) => Ok(readers.clone()),
            Self::Planned(build) => {
                let mut build = lock_staged(build, "Grace build readers")?;
                let Some(remaining) = build.pending_probes.checked_sub(1) else {
                    return Err(Error::SqlExec("Grace build readers already claimed".into()));
                };
                build.pending_probes = remaining;
                if remaining == 0 {
                    Ok(std::mem::take(&mut build.readers))
                } else {
                    Ok(build.readers.clone())
                }
            }
        }
    }
}

pub(super) enum HashJoinMode {
    InMemory {
        table: Box<HashJoinTable>,
        probe: SpillWorkspace,
        parallel: bool,
        _reservation: MemoryReservation,
    },
    Spilled {
        hasher: PartitionHasher,
        readers: GraceBuildReaderStorage,
        right_families: Vec<Option<KeyFamily>>,
        mixed_families: bool,
    },
}

/// A grace scatter needs routing scratch, one compacted row, its encoder, and the first
/// index entry per partition. The ordered fallback writes its row in the same drain.
pub(in crate::exec::pipeline) fn grace_write_bytes(
    batch: &RecordBatch,
    keys: usize,
    partitions: usize,
) -> usize {
    let row = spill_gather_max_row_bytes(batch);
    spill_write_row_headroom(batch.num_columns(), row)
        .saturating_add(row.saturating_mul(2))
        .saturating_add(keys.saturating_mul(96))
        .saturating_add(batch.num_columns().saturating_add(1).saturating_mul(384))
        .saturating_add(spill_schema_bytes(batch.schema_ref()))
        .saturating_add(partitions.saturating_mul(size_of::<BlockIndexEntry>()))
        .saturating_add(1024)
}

/// Shared state connecting `HashJoinBuildSink` (build pipeline) and `HashJoinProbeOp` (probe pipeline).
pub struct HashJoinState {
    #[cfg(any(test, feature = "test-hooks"))]
    pub(in crate::exec::pipeline) recursive_build: bool,
    pub(in crate::exec::pipeline) strategy: JoinKeys,
    pub(super) right_schema: SchemaRef,
    pub(super) right_keys: Vec<VecExpr>,
    pub(super) null_safe: Vec<bool>,
    pub(super) hasher: PartitionHasher,
    /// Build batches staged by every worker, each holding its exact admitted reservation
    /// (`F-005`). They are shared so whichever worker starts spilling can release them all.
    pub(super) staged: Mutex<StagedBuild>,
    pub(super) spilled_flag: AtomicBool,
    build_spill: Mutex<Option<HashJoinBuildSpill>>,
    pub(super) mode: OnceLock<HashJoinMode>,
}

/// Staged build batches with their running totals.
#[derive(Default)]
pub(super) struct StagedBuild {
    pub(super) batches: Vec<StagedBatch>,
    workspace: Option<SpillWorkspace>,
    pub(super) bytes: usize,
    pub(super) rows: usize,
}

impl StagedBuild {
    fn push(&mut self, staged: StagedBatch) {
        self.bytes = self.bytes.saturating_add(staged.reserved_bytes());
        self.rows = self.rows.saturating_add(staged.num_rows());
        self.batches.push(staged);
    }

    fn take(&mut self) -> Vec<StagedBatch> {
        self.bytes = 0;
        self.rows = 0;
        std::mem::take(&mut self.batches)
    }

    fn clear(&mut self) {
        drop(self.take());
    }
}

impl HashJoinState {
    /// Only mandatory operations can draw on the handoff. Optional staging
    /// and unrelated queries cannot consume the grant. Loans follow outputs.
    pub(in crate::exec::pipeline) fn with_probe_credit<T>(&self, f: impl FnOnce() -> T) -> T {
        if let Some(HashJoinMode::InMemory { probe, .. }) = self.mode.get() {
            probe.drain_for(
                &[
                    "spool_read_block",
                    "selection_mask",
                    "selection",
                    "project_output",
                    "join_output",
                    "join_mark_output",
                    "join_single_output",
                    "join_left_padded_output",
                    "join_right_padded_output",
                    "join_matched_right",
                    "result_buffer",
                    "stage_stepper_queue",
                    "stage_stepper_pending_input",
                ],
                f,
            )
        } else {
            f()
        }
    }

    /// Hand one consumer its share of the probe grant. A lazy sorted merge keeps its heads, and
    /// a stage queue its write workspace, for the whole probe, so they own these bytes instead
    /// of borrowing them pull by pull.
    pub(in crate::exec::pipeline) fn split_probe_grant(
        &self,
        bytes: usize,
        label: &'static str,
    ) -> Option<SpillWorkspace> {
        match self.mode.get() {
            Some(HashJoinMode::InMemory { probe, .. }) => probe.split_off(bytes, label),
            _ => None,
        }
    }

    fn ram_bytes(&self, raw: usize, rows: usize, batches: usize) -> usize {
        match self.strategy {
            JoinKeys::Encoded => estimate_hash_table_bytes(raw, rows, self.right_keys.len()),
            JoinKeys::Fixed { .. } => {
                let cap = rows
                    .saturating_mul(2)
                    .max(16)
                    .checked_next_power_of_two()
                    .unwrap_or(usize::MAX);
                raw.saturating_add(cap.saturating_mul(8))
                    .saturating_add(rows.saturating_mul(4))
                    .saturating_add(batches.saturating_mul(size_of::<RecordBatch>()))
            }
        }
    }
    pub fn new(right_schema: SchemaRef, right_keys: Vec<VecExpr>, null_safe: Vec<bool>) -> Self {
        Self {
            #[cfg(any(test, feature = "test-hooks"))]
            recursive_build: false,
            strategy: JoinKeys::Encoded,
            right_schema,
            right_keys,
            null_safe,
            hasher: PartitionHasher::random(),
            staged: Mutex::new(StagedBuild::default()),
            spilled_flag: AtomicBool::new(false),
            build_spill: Mutex::new(None),
            mode: OnceLock::new(),
        }
    }

    #[inline]
    pub fn is_spilled(&self) -> bool {
        matches!(self.mode.get(), Some(HashJoinMode::Spilled { .. }))
    }

    #[inline]
    pub(super) fn validate_build_keys(&self) -> Result<()> {
        if self.right_keys.len() != self.null_safe.len() {
            return Err(Error::InvalidSchema(format!(
                "hash join right_keys length ({}) does not match null_safe length ({})",
                self.right_keys.len(),
                self.null_safe.len()
            )));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn mode(&self) -> Result<&HashJoinMode> {
        self.mode.get().ok_or_else(|| {
            Error::SqlExec("HashJoinBuildSink::finalize must run before HashJoinProbeOp".into())
        })
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn table(&self) -> Result<&HashJoinTable> {
        match self.mode()? {
            HashJoinMode::InMemory { table, .. } => Ok(table),
            HashJoinMode::Spilled { .. } => Err(Error::SqlExec(
                "HashJoinState spilled to Grace Hash Join partitions".into(),
            )),
        }
    }

    pub(in crate::exec::pipeline) fn has_fixed_compatible_keys(
        &self,
        left_keys: &[VecExpr],
    ) -> bool {
        left_keys.len() == self.right_keys.len()
            && left_keys
                .iter()
                .zip(&self.right_keys)
                .all(|(left, right)| left.has_same_fixed_family(right))
    }

    #[cfg(test)]
    pub(in crate::exec::pipeline) fn has_ordered_build_run(&self) -> bool {
        match self.mode().unwrap() {
            HashJoinMode::Spilled { readers, .. } => match readers {
                GraceBuildReaderStorage::Reusable(build) => build.fallback_all_rows.is_some(),
                GraceBuildReaderStorage::Planned(build) => {
                    build.lock().unwrap().readers.fallback_all_rows.is_some()
                }
            },
            HashJoinMode::InMemory { .. } => false,
        }
    }

    pub(super) fn spill_build_batches(
        &self,
        batches: &[RecordBatch],
        keep_build_order: bool,
        preserve_unmatched_build: bool,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        let mut guard = lock_staged(&self.build_spill, "HashJoinState::build_spill")?;
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        // When both FULL OUTER preservation and cross-family fallback are possible, route the
        // entire build side through `fallback_all_writer` so every build row is tracked once.
        let force_fallback = preserve_unmatched_build && keep_build_order;
        let sp = guard.get_or_insert_with(|| HashJoinBuildSpill {
            partitioner: (!force_fallback).then(|| {
                RadixPartitionWriter::new(
                    Arc::clone(&self.right_schema),
                    false,
                    num_parts,
                    ctx.query_id(),
                    Arc::clone(ctx.spill_manager()),
                    ctx.reserve_memory("hash_join_build_part"),
                    budget / 2,
                )
            }),
            right_families: vec![None; self.right_keys.len()],
            mixed_families: force_fallback,
            fallback_all_writer: None,
            null_key_writer: None,
        });
        let mut key_cols = Vec::with_capacity(self.right_keys.len());
        let mut tmp_key = Vec::with_capacity(self.right_keys.len().saturating_mul(10));
        let mut row_fams = Vec::with_capacity(self.right_keys.len());

        for rb in batches {
            let mut start = 0;
            let mut route = ctx.reserve_memory("hash_join_build_route");
            let mut route_rows = 4096.min(rb.num_rows()).max(1);
            let max_row = spill_gather_max_row_bytes(rb);
            while start < rb.num_rows() {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let n = route_rows.min(rb.num_rows() - start);
                let per_row_route = size_of::<u16>()
                    + if preserve_unmatched_build {
                        size_of::<u32>()
                    } else {
                        0
                    };
                let bytes = max_row
                    .saturating_mul(2)
                    .saturating_add(self.right_keys.len().saturating_mul(96))
                    .saturating_add(n.saturating_mul(per_row_route));
                let additional = bytes.saturating_sub(route.reserved());
                let admission = if n > 1 {
                    route.try_grow_optional(additional)
                } else {
                    route.try_grow(additional)
                };
                if let Err(error) = admission {
                    if n > 1 && matches!(error, Error::MemoryLimitExceeded { .. }) {
                        route_rows = n.div_ceil(2);
                        continue;
                    }
                    return Err(error);
                }
                let rb = rb.slice(start, n);
                key_cols.clear();
                for k in &self.right_keys {
                    key_cols.push(k.eval(&rb, ctx.params)?);
                }
                let mut part_ids = if sp.mixed_families {
                    Vec::new()
                } else {
                    vec![u16::MAX; n]
                };
                let mut null_key_indices: Vec<u32> = Vec::new();
                let mut encoder = JoinRowEncoder::new(&key_cols, &self.null_safe, &mut tmp_key);
                for (r_idx, pid) in part_ids.iter_mut().enumerate().take(n) {
                    row_fams.clear();
                    let Some(key) = encoder.encode(r_idx, Some(&mut row_fams))? else {
                        if preserve_unmatched_build {
                            null_key_indices.push(r_idx as u32);
                        }
                        continue;
                    };
                    for (slot, fam_opt) in row_fams.iter().enumerate() {
                        if let Some(fam) = *fam_opt {
                            match sp.right_families[slot] {
                                None => sp.right_families[slot] = Some(fam),
                                Some(prev) if prev != fam => sp.mixed_families = true,
                                _ => {}
                            }
                        }
                    }
                    if sp.mixed_families {
                        break;
                    }
                    *pid = self.hasher.partition_of(key, num_parts) as u16;
                }
                let eb = ExecBatch::new(rb);
                if sp.mixed_families {
                    // Every eligible probe row now uses comparison in build input order.
                    sp.partitioner = None;
                    sp.null_key_writer = None;
                }
                if keep_build_order {
                    if sp.fallback_all_writer.is_none() {
                        sp.fallback_all_writer = Some(RunFileWriter::create_budgeted_spill(
                            ctx.spill_manager(),
                            ctx.query_id(),
                            Arc::clone(&self.right_schema),
                            RunWriteOptions::unsorted(false),
                            ctx.stats,
                            ctx.reserve_memory("hash_join_build_fallback_run"),
                        )?);
                    }
                    sp.fallback_all_writer
                        .as_mut()
                        .unwrap()
                        .append_spool_batch(&eb, ctx.stats)?;
                } else if sp.mixed_families {
                    return Err(Error::InvalidSchema(
                        "hash join build key evaluated outside its fixed family".into(),
                    ));
                }
                if let Some(partitioner) = &mut sp.partitioner {
                    partitioner.write_batch_by_partitions(&eb, &part_ids, ctx.stats)?;
                    if !null_key_indices.is_empty() {
                        if sp.null_key_writer.is_none() {
                            sp.null_key_writer = Some(RunFileWriter::create_budgeted_spill(
                                ctx.spill_manager(),
                                ctx.query_id(),
                                Arc::clone(&self.right_schema),
                                RunWriteOptions::unsorted(false),
                                ctx.stats,
                                ctx.reserve_memory("hash_join_build_null_keys"),
                            )?);
                        }
                        let writer = sp.null_key_writer.as_mut().unwrap();
                        if null_key_indices.len() == n {
                            writer.append_spool_batch(&eb, ctx.stats)?;
                        } else {
                            let mut write = ctx.reserve_memory("hash_join_build_null_key_row");
                            for row in null_key_indices {
                                if ctx.is_cancelled() {
                                    return Err(Error::Cancelled);
                                }
                                writer.append_borrowed_row(
                                    &eb,
                                    row as usize,
                                    ctx.stats,
                                    &mut write,
                                )?;
                            }
                        }
                    }
                }
                start += n;
            }
        }
        self.spilled_flag.store(true, AtomicOrdering::Release);
        Ok(())
    }
}

pub struct HashJoinBuildLocal {
    /// Destination manager/label template for [`StagedBatch::prepare`].
    pub(super) template: MemoryReservation,
}

/// Build-side breaker sink for `HashJoin` with automatic spill to Grace radix partitions.
pub struct HashJoinBuildSink {
    state: Arc<HashJoinState>,
    planned_probes: Option<usize>,
    keep_build_order: bool,
    preserve_unmatched_build: bool,
    probe_bytes: usize,
    /// No probe source can feed more than one worker, so one grant is enough.
    serial_probe: bool,
}

impl HashJoinBuildSink {
    pub fn new(state: Arc<HashJoinState>) -> Self {
        Self {
            state,
            planned_probes: None,
            probe_bytes: 0,
            serial_probe: false,
            keep_build_order: true,
            preserve_unmatched_build: false,
        }
    }

    pub(in crate::exec::pipeline) fn new_for_plan(
        state: Arc<HashJoinState>,
        probe_count: usize,
        keep_build_order: bool,
    ) -> Self {
        Self {
            state,
            planned_probes: Some(probe_count),
            probe_bytes: 0,
            serial_probe: false,
            keep_build_order,
            preserve_unmatched_build: false,
        }
    }

    pub(in crate::exec::pipeline) fn reusable(mut self, reuse: bool) -> Self {
        if reuse {
            self.planned_probes = None;
        }
        self
    }

    pub fn with_preserve_unmatched_build(mut self, preserve: bool) -> Self {
        self.preserve_unmatched_build = preserve;
        self
    }

    pub(in crate::exec::pipeline) fn with_probe_bytes(
        mut self,
        bytes: usize,
        serial: bool,
    ) -> Self {
        self.probe_bytes = bytes;
        self.serial_probe = serial;
        self
    }

    pub(super) fn spill_build_batches(
        &self,
        batches: &[RecordBatch],
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.state.spill_build_batches(
            batches,
            self.keep_build_order,
            self.preserve_unmatched_build,
            ctx,
        )
    }

    /// Spill staged batches one at a time, dropping each (and its exact reservation) only after
    /// it has been written, so no live build buffer is ever uncharged.
    fn spill_staged(
        &self,
        shared: &mut StagedBuild,
        incoming: Option<&RecordBatch>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let staged = shared.take();
        if staged.is_empty() && incoming.is_none() {
            return Ok(());
        }
        let workspace = shared.workspace.as_mut().expect("build workspace funded");
        let result = workspace.drain(|| {
            for existing in staged {
                self.spill_build_batches(std::slice::from_ref(&existing.batch().batch), ctx)?;
                drop(existing);
            }
            if let Some(incoming) = incoming {
                self.spill_build_batches(std::slice::from_ref(incoming), ctx)?;
            }
            Ok(())
        });
        let _ = workspace.restore()?;
        result
    }

    fn fund_build(
        &self,
        shared: &mut StagedBuild,
        batch: &RecordBatch,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let required = grace_write_bytes(
            batch,
            self.state.right_keys.len(),
            choose_partition_count(ctx.memory_manager().spill_trigger_bytes())
                + usize::from(self.preserve_unmatched_build),
        );
        let workspace = shared.workspace.get_or_insert_with(|| {
            SpillWorkspace::new(
                &ctx.reserve_memory("hash_join_build_workspace"),
                "hash_join_build_workspace",
            )
        });
        let target = required.max(workspace.required_bytes());
        if workspace.ensure(target)? {
            return Ok(());
        }
        self.spill_staged(shared, None, ctx)?;
        let workspace = shared.workspace.as_mut().unwrap();
        if workspace.ensure(target)? {
            Ok(())
        } else {
            Err(grace_workspace_refusal(workspace.shortfall(target), ctx))
        }
    }
}

impl PipelineSink for HashJoinBuildSink {
    type LocalState = HashJoinBuildLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.state.validate_build_keys()?;
        // Staging stops at the spill trigger, atomically across workers: the radix partition
        // writers that spill the build need the headroom above it.
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        Ok(HashJoinBuildLocal {
            template: ctx
                .reserve_memory("hash_join_build_local")
                .with_admission_ceiling(trigger),
        })
    }

    fn consume(
        &self,
        batch: ExecBatch,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if self.state.recursive_build {
            crate::exec::profile::count("recursive_build_rows", batch.num_rows());
        }
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashJoinBuildSink does not support weighted Z-set batches".into(),
            ));
        }
        if batch.is_empty() {
            return Ok(true);
        }
        let _scope = admission_scope("hash_join", "build");
        let mut shared = lock_staged(&self.state.staged, "HashJoinState::staged")?;
        self.fund_build(&mut shared, &batch.batch, ctx)?;
        if self.state.spilled_flag.load(AtomicOrdering::Acquire) {
            self.spill_staged(&mut shared, Some(&batch.batch), ctx)?;
            return Ok(true);
        }
        let trigger = ctx.memory_manager().spill_trigger_bytes();
        let incoming = record_batch_memory_bytes(&batch.batch);
        if ctx.memory_manager().used_bytes().saturating_add(incoming) > trigger {
            self.spill_staged(&mut shared, Some(&batch.batch), ctx)?;
            return Ok(true);
        }
        let pending_batch =
            match StagedBatch::prepare(batch, &local.template, shared.bytes, Some(trigger))? {
                PrepareStage::Ready { staged, pressure } => {
                    let next_bytes = shared.bytes.saturating_add(staged.reserved_bytes());
                    let next_rows = shared.rows.saturating_add(staged.num_rows());
                    let est_ht =
                        self.state
                            .ram_bytes(next_bytes, next_rows, shared.batches.len() + 1);
                    if pressure == MemoryPressure::Ok
                        && est_ht.saturating_sub(next_bytes) <= local.template.available_bytes()
                    {
                        shared.push(staged);
                        return Ok(true);
                    }
                    staged.into_charged_batch()
                }
                PrepareStage::NeedCapacity { batch, .. } => batch,
            };
        self.spill_staged(&mut shared, Some(&pending_batch.batch), ctx)?;
        Ok(true)
    }

    fn combine(&self, _local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "HashJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        // Workers stage straight into the shared state, so there is nothing to merge; this
        // still reports a poisoned staging lock.
        drop(lock_staged(&self.state.staged, "HashJoinState::staged")?);
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        if ctx.is_cancelled() {
            lock_staged(&self.state.staged, "HashJoinState::staged")?.clear();
            return Err(Error::Cancelled);
        }
        self.state.validate_build_keys()?;
        if self.state.mode.get().is_some() {
            return Err(Error::SqlExec("HashJoinState already finalized".into()));
        }

        let _scope = admission_scope("hash_join", "build_finalize");
        let mut shared = lock_staged(&self.state.staged, "HashJoinState::staged")?;
        let staged = &shared.batches;

        let total_rows: usize = staged.iter().map(StagedBatch::num_rows).sum();
        let raw_bytes: usize = staged.iter().map(StagedBatch::reserved_bytes).sum();
        let est_ht = self.state.ram_bytes(raw_bytes, total_rows, staged.len());
        let already_spilled = self.state.spilled_flag.load(AtomicOrdering::Acquire);
        // A concatenation and its input can coexist. Keep the originals and the build
        // drain funded until the accounted table construction succeeds.
        let concat_bytes = if staged.len() > 1 { raw_bytes } else { 0 };
        let additional = est_ht
            .saturating_sub(raw_bytes)
            .saturating_add(concat_bytes);
        let protected = shared
            .workspace
            .as_ref()
            .map_or(0, SpillWorkspace::protected_bytes);
        let manager = ctx.memory_manager();
        if !already_spilled
            && total_rows < EMPTY_SLOT as usize
            && (total_rows == 0
                || manager
                    .used_bytes()
                    .saturating_sub(protected)
                    .saturating_add(additional)
                    <= manager.spill_trigger_bytes())
        {
            let mut table_res = ctx.reserve_memory("hash_join_table");
            let mut grant = SpillWorkspace::new(&table_res, "hash_join_table_workspace");
            if grant.ensure(additional)? {
                let mut concat_res = table_res.sibling("hash_join_build_concat");
                let table = grant.drain_for(&["hash_join_table", "hash_join_build_concat"], || {
                    concat_res.try_grow_protected(concat_bytes)?;
                    let mut batch_list = table_res.sibling("hash_join_table");
                    batch_list.try_grow_protected(
                        staged.len().saturating_mul(size_of::<RecordBatch>()),
                    )?;
                    let batches = staged.iter().map(|s| s.batch().batch.clone()).collect();
                    let table = HashJoinTable::build_with_workspace(
                        &self.state.right_schema,
                        batches,
                        &self.state.right_keys,
                        &self.state.null_safe,
                        ctx,
                        Some(&mut table_res),
                        self.state.strategy,
                    )?;
                    if concat_bytes > 0 {
                        concat_res.resize(record_batch_memory_bytes(&table.right_batch))?;
                    }
                    Ok::<_, Error>(table)
                });
                drop(grant);
                // Grow the existing drain in place after actual table growth. A
                // refused grow leaves the staged input and drain intact for Grace.
                let mut parallel = false;
                let table = table.and_then(|table| {
                    let probe = shared.workspace.get_or_insert_with(|| {
                        SpillWorkspace::new(&table_res, "hash_join_probe_handoff")
                    });
                    parallel = !self.serial_probe
                        && probe.ensure(self.probe_bytes.saturating_mul(ctx.worker_threads()))?;
                    if !parallel && !probe.ensure(self.probe_bytes)? {
                        return Err(grace_workspace_refusal(self.probe_bytes, ctx));
                    }
                    Ok(table)
                });
                match table {
                    Ok(mut table) => {
                        let staged = shared.take();
                        let probe = shared.workspace.take().unwrap();
                        if concat_bytes == 0 {
                            for batch in staged {
                                batch.absorb_into(&mut table_res);
                            }
                        } else {
                            drop(staged);
                            table_res.absorb(&mut concat_res);
                        }
                        if ctx.is_cancelled() {
                            return Err(Error::Cancelled);
                        }
                        table.attach_right_reservation(&mut table_res);
                        self.state
                            .mode
                            .set(HashJoinMode::InMemory {
                                table: Box::new(table),
                                parallel,
                                probe,
                                _reservation: table_res,
                            })
                            .map_err(|_| {
                                Error::SqlExec("HashJoinState already finalized".into())
                            })?;
                        ctx.stats.record_hash_build(false);
                        return Ok(());
                    }
                    Err(Error::MemoryLimitExceeded { .. }) => {}
                    Err(error) => return Err(error),
                }
            }
        }

        // Grace Hash Join spilled build path: keep each batch charged until written & dropped.
        self.spill_staged(&mut shared, None, ctx)?;
        let workspace = shared.workspace.take();
        let sp = lock_staged(&self.state.build_spill, "HashJoinState::build_spill")?.take();
        let finish = || -> Result<HashJoinMode> {
            Ok(match sp {
                Some(s) => {
                    let fallback_all_rows = match s.fallback_all_writer {
                        Some(w) => Some(w.finish(Some(ctx.stats))?),
                        None => None,
                    };
                    let null_key_rows = match s.null_key_writer {
                        Some(w) => Some(w.finish(Some(ctx.stats))?),
                        None => None,
                    };
                    let partitions = s
                        .partitioner
                        .map(|writer| writer.finish(ctx.stats))
                        .transpose()?
                        .unwrap_or_default();
                    HashJoinMode::Spilled {
                        hasher: self.state.hasher,
                        readers: GraceBuildReaderStorage::new(
                            GraceBuildReaders {
                                partitions,
                                fallback_all_rows,
                                null_key_rows,
                            },
                            self.planned_probes,
                        ),
                        right_families: s.right_families,
                        mixed_families: s.mixed_families,
                    }
                }
                None => HashJoinMode::Spilled {
                    hasher: self.state.hasher,
                    readers: GraceBuildReaderStorage::new(
                        GraceBuildReaders {
                            partitions: vec![None, None],
                            fallback_all_rows: None,
                            null_key_rows: None,
                        },
                        self.planned_probes,
                    ),
                    right_families: vec![None; self.state.right_keys.len()],
                    mixed_families: false,
                },
            })
        };
        let mode = match workspace {
            Some(workspace) => workspace.drain(finish)?,
            None => finish()?,
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        self.state
            .mode
            .set(mode)
            .map_err(|_| Error::SqlExec("HashJoinState already finalized".into()))?;
        ctx.stats.record_hash_build(true);
        Ok(())
    }
}
