use super::*;

/// Mandatory admissions inside a merge. Optional rows and index growth are admitted
/// against unprotected bytes by their existing callers.
pub(super) const MERGE_PASS_LABELS: &[&str] = &[
    "merge_reduce",
    "spool_sorted_merge",
    "sort_validate_merge",
    "merge_sources",
    "merge_disk_block",
    "merge_output",
    "merge_spine_output",
    "merge_spine_key",
    "merge_zset_output",
    "merge_zset_key",
    "merge_zset_window",
    "merge_zset_identity",
    "merge_run_index",
    "spill_encode",
    "spill_write_slice",
    "spill_index_entry",
    "spill_index_paging",
    "spill_schema",
];

#[derive(Clone, Copy, Default)]
pub(super) struct MergePassBudget {
    runs: usize,
    heads: usize,
    io: usize,
    row: usize,
    key: usize,
    weighted: bool,
}

impl MergePassBudget {
    pub(super) fn for_readers(readers: &[Arc<RunFileReader>]) -> Self {
        let mut budget = Self::default();
        for reader in readers {
            budget.include(reader);
        }
        budget
    }

    fn include(&mut self, run: &RunFileReader) {
        let (row, key) = run.merge_row_bounds();
        self.runs += 1;
        self.heads = self.heads.saturating_add(run.max_decoded_block_bytes());
        self.io = self.io.max(run.max_block_bytes());
        self.row = self.row.max(row);
        self.key = self.key.max(key);
        self.weighted |= run.has_weights();
    }

    pub(super) fn required(self, schema: &SchemaRef, keyed: bool, write: bool) -> usize {
        let gather = schema
            .fields()
            .len()
            .saturating_mul(384)
            .saturating_add(self.runs.saturating_mul(128))
            .saturating_add(384)
            .saturating_add(self.row)
            .saturating_add(if keyed { self.key.saturating_mul(2) } else { 0 });
        let writer = if write {
            spill_write_row_headroom(schema.fields().len(), self.row.saturating_add(self.key))
                .saturating_add(self.key.saturating_mul(3))
                .saturating_add(spill_schema_bytes(schema))
                .saturating_add(RUN_FIXED_BYTES)
                .saturating_add(2048)
        } else {
            0
        };
        self.heads
            .saturating_add(MergeCursor::run_overhead_bytes(self.runs))
            .saturating_add(self.runs.saturating_mul(size_of::<MergeRunSource>()))
            .saturating_add(self.io.max(gather.saturating_add(writer)))
    }
}

/// Bytes a raw disk merge over `readers` needs to produce its first row: one decoded head per
/// run, the cursor's own bookkeeping and the larger of one block read and one output row.
pub(crate) fn raw_merge_read_bytes(readers: &[Arc<RunFileReader>], schema: &SchemaRef) -> usize {
    MergePassBudget::for_readers(readers).required(schema, false, false)
}

/// Points in [`reduce_sorted_runs`] where a test can change memory pressure and
/// observe fan-in selection.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MergeGroupEvent {
    /// A reduction pass starts with `runs` inputs, before the final-read check.
    PassStart { pass: usize, runs: usize },
    /// Fan-in selection for one intermediate group is about to begin.
    GroupStart { pass: usize, group: usize },
    /// `runs` inputs were selected and their workspace is funded; the drain follows.
    GroupSelected {
        pass: usize,
        group: usize,
        runs: usize,
    },
}

#[cfg(test)]
type MergeGroupHook = Box<dyn FnMut(MergeGroupEvent)>;

#[cfg(test)]
thread_local! {
    pub(super) static MERGE_GROUP_HOOK: std::cell::RefCell<Option<MergeGroupHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn observe_merge_groups<T>(
    hook: impl FnMut(MergeGroupEvent) + 'static,
    run: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<MergeGroupHook>);

    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            MERGE_GROUP_HOOK.with(|slot| *slot.borrow_mut() = previous);
        }
    }

    let previous = MERGE_GROUP_HOOK.with(|slot| slot.borrow_mut().replace(Box::new(hook)));
    let _restore = Restore(previous);
    run()
}

#[cfg(test)]
fn merge_group_hook(event: MergeGroupEvent) {
    MERGE_GROUP_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().as_mut() {
            hook(event);
        }
    });
}

/// Report a fan-in selection point to the test hook. Compiles to nothing outside tests.
macro_rules! merge_group_event {
    ($event:expr) => {
        #[cfg(test)]
        merge_group_hook($event);
    };
}

pub(super) fn merge_refusal(reservation: &MemoryReservation, bytes: usize) -> Error {
    Error::MemoryLimitExceeded {
        requested: reservation.manager().used_bytes().saturating_add(bytes),
        limit: reservation.limit_bytes(),
    }
}

/// Multi-pass fan-in reduction: repeatedly merges groups of at most `max_fanin` sorted runs
/// into new sorted `.run` files (dropping consumed child runs immediately) until
/// `runs.len() <= max_fanin`.
#[allow(clippy::too_many_arguments)]
pub fn reduce_sorted_runs(
    mut runs: Vec<Arc<RunFileReader>>,
    schema: &SchemaRef,
    sort_dirs: &[SortKeyDir],
    mode: MergeMode,
    max_fanin: usize,
    target_batch_size: usize,
    query_id: u64,
    memory: &Arc<MemoryManager>,
    spill: &Arc<SpillManager>,
    stats: &AtomicExecutionStats,
    cancelled: &AtomicBool,
) -> Result<Vec<Arc<RunFileReader>>> {
    let fanin = max_fanin.clamp(2, 64);
    let _scope = admission_scope("merge", "reduce");
    let template = memory.reserve(
        "merge_reduce",
        Some(Arc::clone(stats.query_memory_account())),
    );
    let pass_mode = match mode {
        MergeMode::SpineConsolidate { .. } => MergeMode::SpineConsolidate {
            split_overflow_pieces: true,
        },
        other => other,
    };
    let mut _pass = 0usize;
    while runs.len() > 1 {
        if cancelled.load(AtomicOrdering::Relaxed) {
            return Err(Error::Cancelled);
        }
        merge_group_event!(MergeGroupEvent::PassStart {
            pass: _pass,
            runs: runs.len(),
        });
        // Verify the minimum final read budget by admission before returning a group for the
        // downstream cursor. The raw spool acquires its own credit before opening the heads.
        if runs.len() <= fanin {
            let budget = MergePassBudget::for_readers(&runs);
            let mut final_read = SpillWorkspace::new(&template, "merge_final_read");
            let required = budget.required(schema, mode != MergeMode::RawSort, false);
            // The final consumer needs space for its own state alongside the merge.
            // Admit both shares for a larger final group. With only two runs, allow the
            // minimum read footprint if the downstream share cannot fit.
            if final_read.ensure(required.saturating_mul(2))?
                || (runs.len() == 2 && final_read.ensure(required)?)
            {
                break;
            }
        }
        let mut next_level = Vec::with_capacity(runs.len().div_ceil(fanin));
        let mut iter = runs.into_iter().peekable();
        let mut _group = 0usize;
        while let Some(first) = iter.next() {
            if iter.peek().is_none() {
                next_level.push(first);
                break;
            }
            if cancelled.load(AtomicOrdering::Relaxed) {
                return Err(Error::Cancelled);
            }
            merge_group_event!(MergeGroupEvent::GroupStart {
                pass: _pass,
                group: _group,
            });
            let mut workspace = SpillWorkspace::new(&template, "merge_pass_workspace");
            let mut budget = MergePassBudget::default();
            budget.include(&first);
            let mut chunk = vec![first];
            while chunk.len() < fanin {
                let Some(next) = iter.peek() else { break };
                let mut candidate = budget;
                candidate.include(next);
                let required = candidate.required(schema, true, true);
                // Keep an ordinary batch budget next to a larger merge. A greedy group
                // can fit its heads and still leave room only for singleton blocks, whose
                // persistent index would choke the next group. Verify the extra room
                // with a real reservation, then leave it free for the optional rows.
                let mut batch_budget = template.sibling("merge_pass_batch_budget");
                if chunk.len() > 1 && batch_budget.try_grow_optional(required).is_err() {
                    break;
                }
                if !workspace.ensure(required)? {
                    if chunk.len() == 1 {
                        return Err(merge_refusal(&template, workspace.shortfall(required)));
                    }
                    break;
                }
                chunk.push(iter.next().unwrap());
                budget = candidate;
            }
            merge_group_event!(MergeGroupEvent::GroupSelected {
                pass: _pass,
                group: _group,
                runs: chunk.len(),
            });
            _group += 1;
            let merged = workspace.drain_for(MERGE_PASS_LABELS, || {
                let sources = chunk.into_iter().map(MergeRunSource::OnDisk).collect();
                let mut cursor = MergeCursor::new(
                    Arc::clone(schema),
                    sources,
                    pass_mode,
                    target_batch_size,
                    template.sibling("merge_reduce"),
                )?;
                // Intermediate consolidations can split i128 totals. Downstream runs may
                // contain canceling weights for the same key.
                cursor.split_zset_overflow = matches!(mode, MergeMode::ZSetConsolidate);
                let weighted = budget.weighted || mode != MergeMode::RawSort;
                let mut metadata = template.sibling("merge_run_index");
                metadata.try_grow(RUN_FIXED_BYTES)?;
                let mut writer = RunFileWriter::create_budgeted_spill(
                    spill,
                    query_id,
                    Arc::clone(schema),
                    RunWriteOptions::sorted(sort_dirs.to_vec(), weighted),
                    stats,
                    metadata,
                )?;
                loop {
                    cursor.load_pending_run(cancelled)?;
                    let available = memory.available_bytes();
                    cursor.set_output_limit(available / 3);
                    let Some((batch, keys)) = cursor.next_batch(cancelled)? else {
                        break;
                    };
                    writer.append_bounded(&batch, Some(&keys), stats)?;
                }
                drop(cursor);
                writer.finish(Some(stats))
            })?;
            if merged.row_count() > 0 {
                next_level.push(merged);
            }
        }
        runs = next_level;
        _pass += 1;
    }
    Ok(runs)
}
