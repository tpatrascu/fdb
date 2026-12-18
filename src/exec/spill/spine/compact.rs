use super::*;

impl ColumnarSpine {
    /// Upper bound on the distinct Bloom keys in `runs`, used to size a replacement run's
    /// filter. Many rows sharing one join/sort prefix need only one filter entry, so sizing by
    /// row count would demand filter memory far beyond what pruning can use.
    fn bloom_key_bound(&self, runs: &[SpineRun]) -> usize {
        runs.iter()
            .map(|run| match run {
                SpineRun::InMemory(m) => self.mem_run_bloom_keys(m),
                SpineRun::OnDisk(r) => {
                    let rows = usize::try_from(r.row_count()).unwrap_or(usize::MAX);
                    r.distinct_prefix_count()
                        .map_or(rows, |d| usize::try_from(d).unwrap_or(usize::MAX))
                }
            })
            .fold(0, usize::saturating_add)
    }

    /// Distinct Bloom keys in a sorted in-memory run (its row count when Bloom is off or a key
    /// does not decode under the extractor).
    fn mem_run_bloom_keys(&self, run: &MemSpineRun) -> usize {
        let rows = run.row_count();
        if !self.enable_bloom {
            return rows;
        }
        let extractor = self.key_spec.bloom_extractor();
        let keys = run.keys.as_ref();
        let mut prev: Option<&[u8]> = None;
        let mut distinct = 0usize;
        for i in 0..keys.len() {
            let Ok(prefix) = extractor.extract_prefix(keys.key_at(i)) else {
                return rows;
            };
            if prev != Some(prefix) {
                distinct += 1;
                prev = Some(prefix);
            }
        }
        distinct
    }

    fn max_disk_block_bytes(&self) -> usize {
        (self.memory.limit_bytes() / 32).clamp(64 * 1024, 256 * 1024)
    }

    pub(super) fn write_single_mem_run_to_disk(
        &self,
        mem_run: Arc<MemSpineRun>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = self.mem_run_bloom_keys(&mem_run);
        opts.bloom_extractor = self.key_spec.bloom_extractor();
        let mut writer = self.backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory
                .reserve_with_kind("spine_disk_run_meta", ReservationKind::Spine, None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }
        let n = mem_run.row_count();
        let max_block = self.max_disk_block_bytes();
        let sizer = BatchRowSizer::from_exec_batch(&mem_run.batch);
        let mut off = 0usize;
        while off < n {
            let mut len = 0usize;
            let mut acc_bytes = 0usize;
            while off + len < n && len < self.target_batch_size {
                let r = off + len;
                let rb = sizer
                    .row_bytes(r)
                    .saturating_add(mem_run.keys.key_at(r).len())
                    .saturating_add(size_of::<u32>());
                if len > 0 && acc_bytes.saturating_add(rb) > max_block {
                    break;
                }
                acc_bytes = acc_bytes.saturating_add(rb);
                len += 1;
            }
            writer.append_bounded_range(&mem_run.batch, Some(&mem_run.keys), off, len, None)?;
            off += len;
        }
        drop(mem_run);
        let reader = writer.finish_with_sync(None, false)?;
        Ok((reader.row_count() > 0).then_some(reader))
    }

    /// Stage an oversized batch in admitted chunks, spilling each chunk, and merge the results.
    ///
    /// Pre-admits exact per-range encoding and consolidation workspace BEFORE slicing or encoding
    /// any rows; a refused single-row chunk returns `Err(MemoryLimitExceeded)` immediately with
    /// zero allocations (`F-008`).
    pub(super) fn spill_oversized_batch(
        &self,
        batch: &ExecBatch,
        keys: ChunkKeys<'_>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        #[cfg(test)]
        TEST_BEFORE_SPINE_SPILL_RETRY_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook();
            }
        });
        let total = batch.num_rows();
        if total == 0 {
            return Ok(None);
        }
        let mut chunk_runs: Vec<SpineRun> = Vec::new();
        let mut offset = 0usize;
        let sizer = BatchRowSizer::from_exec_batch(batch);
        let weights = batch.weights_slice();

        while offset < total {
            let avail_budget = (self.memory.available_bytes() / 4).max(1);
            let (mut len, _) = sizer.next_chunk(offset, self.target_batch_size, avail_budget);
            len = len.max(1);
            let mem_run = loop {
                let non_zero_count = match weights {
                    Some(ws) => ws[offset..offset + len].iter().filter(|&&w| w != 0).count(),
                    None => len,
                };
                if non_zero_count == 0 {
                    break None;
                }
                match keys {
                    ChunkKeys::Encoded(all_keys) => {
                        let range_key_payload_bytes = (all_keys.offsets[offset + len] as usize)
                            .saturating_sub(all_keys.offsets[offset] as usize);
                        let mut max_key_len = 0usize;
                        for i in 0..len {
                            let klen = (all_keys.offsets[offset + i + 1] as usize)
                                .saturating_sub(all_keys.offsets[offset + i] as usize);
                            if klen > max_key_len {
                                max_key_len = klen;
                            }
                        }
                        let need = estimate_build_mem_run_range_bytes(
                            batch,
                            offset,
                            len,
                            non_zero_count,
                            range_key_payload_bytes,
                            max_key_len,
                        );
                        let mut build_res = self.memory.reserve_with_kind(
                            "spine_oversized_chunk",
                            ReservationKind::Spine,
                            None,
                        );
                        if let Err(err) = build_res.try_grow(need) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) && len > 1 {
                                len = (len / 2).max(1);
                                continue;
                            }
                            return Err(err);
                        }
                        match build_mem_run_keyed_range(
                            &self.schema,
                            batch,
                            offset,
                            len,
                            all_keys,
                            offset,
                            true,
                            build_res,
                        ) {
                            Ok(opt) => break opt,
                            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                                len = (len / 2).max(1);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    ChunkKeys::Encode(spec) => {
                        let key_est =
                            spec.estimate_encoded_keys_bytes(&batch.batch, offset, len)?;
                        let range_key_payload_bytes = key_est
                            .packed_bytes
                            .saturating_sub(size_of::<EncodedKeys>())
                            .saturating_sub(len.saturating_add(1).saturating_mul(size_of::<u32>()));
                        let build_est = estimate_build_mem_run_range_bytes(
                            batch,
                            offset,
                            len,
                            non_zero_count,
                            range_key_payload_bytes,
                            range_key_payload_bytes,
                        );
                        let total_peak = key_est
                            .peak_encode_bytes
                            .max(key_est.packed_bytes.saturating_add(build_est));
                        let mut chunk_res = self.memory.reserve_with_kind(
                            "spine_oversized_chunk",
                            ReservationKind::Spine,
                            None,
                        );
                        if let Err(err) = chunk_res.try_grow(total_peak) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) && len > 1 {
                                len = (len / 2).max(1);
                                continue;
                            }
                            // Hard refusal for a single row: return immediately with ZERO allocations.
                            return Err(err);
                        }
                        let sub_keys = spec.encode_keys_range(&batch.batch, offset, len)?;
                        let sub_key_bytes = sub_keys.memory_bytes();
                        let sub_key_res =
                            chunk_res.try_split_off(sub_key_bytes, "spine_oversized_chunk_keys");
                        let owned_sub_keys =
                            OwnedEncodedKeys::with_reservation(sub_keys, sub_key_res);
                        match build_mem_run_keyed_range(
                            &self.schema,
                            batch,
                            offset,
                            len,
                            &owned_sub_keys,
                            0,
                            true,
                            chunk_res,
                        ) {
                            Ok(opt) => break opt,
                            Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                                len = (len / 2).max(1);
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
            };
            offset += len;
            if let Some(mem_run) = mem_run
                && let Some(disk_run) = self.write_single_mem_run_to_disk(mem_run)?
            {
                chunk_runs.push(SpineRun::OnDisk(disk_run));
            }
        }

        if chunk_runs.is_empty() {
            return Ok(None);
        }
        if chunk_runs.len() == 1
            && let SpineRun::OnDisk(reader) = chunk_runs.pop().unwrap()
        {
            return Ok(Some(reader));
        }
        self.compact_runs_to_disk(chunk_runs, false)
    }

    pub(super) fn compact_runs_to_mem(
        &self,
        runs: &[SpineRun],
    ) -> Result<Option<Arc<MemSpineRun>>> {
        let sources: Vec<MergeRunSource> = runs
            .iter()
            .filter(|r| !r.is_empty())
            .map(SpineRun::to_merge_source)
            .collect();
        if sources.is_empty() {
            return Ok(None);
        }
        let cancelled = Arc::clone(&self.cancel);
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces: true,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("spine_l0_compact_merge", ReservationKind::Spine, None),
        )?;

        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut weights: Vec<i64> = Vec::new();
        let mut out_keys = EncodedKeys::new();
        let mut acc_res =
            self.memory
                .reserve_with_kind("spine_l1_mem_run", ReservationKind::Spine, None);
        let mut has_split_pieces = false;
        let mut last_key: Option<Vec<u8>> = None;

        while let Some((eb, keys)) = cursor.next_batch(&cancelled)? {
            if eb.is_empty() {
                continue;
            }
            // Zero-copy stage `eb` transactionally and absorb into `acc_res`.
            let (staged, pressure) = match StagedBatch::prepare(
                eb,
                &acc_res,
                acc_res.reserved(),
                Some(self.mem_budget_bytes),
            )? {
                PrepareStage::Ready { staged, pressure } => (staged, pressure),
                PrepareStage::NeedCapacity { needed, .. } => {
                    return Err(Error::MemoryLimitExceeded {
                        requested: acc_res.reserved().saturating_add(needed),
                        limit: self.mem_budget_bytes.min(self.memory.limit_bytes()),
                    });
                }
            };
            let (staged_eb, _) = staged.absorb_into(&mut acc_res);
            if pressure == MemoryPressure::ShouldSpill {
                return Err(Error::MemoryLimitExceeded {
                    requested: self.memory.used_bytes(),
                    limit: self.memory.spill_trigger_bytes(),
                });
            }
            let key_bytes = keys.memory_bytes();
            if acc_res.reserved().saturating_add(key_bytes) > self.mem_budget_bytes {
                return Err(Error::MemoryLimitExceeded {
                    requested: acc_res.reserved().saturating_add(key_bytes),
                    limit: self.mem_budget_bytes,
                });
            }
            let key_pressure = acc_res.try_grow(key_bytes)?;
            if key_pressure == MemoryPressure::ShouldSpill {
                return Err(Error::MemoryLimitExceeded {
                    requested: self.memory.used_bytes(),
                    limit: self.memory.spill_trigger_bytes(),
                });
            }
            for row in 0..keys.len() {
                let k = keys.key_at(row);
                let prev_eq = if row == 0 {
                    last_key.as_deref() == Some(k)
                } else {
                    keys.key_at(row - 1) == k
                };
                if prev_eq {
                    has_split_pieces = true;
                }
                out_keys.push_key(k)?;
            }
            if !keys.is_empty() {
                last_key = Some(keys.key_at(keys.len() - 1).to_vec());
            }
            drop(keys);
            if let Some(ws) = staged_eb.weights_slice() {
                weights.extend_from_slice(ws);
            } else {
                weights.extend(std::iter::repeat_n(1i64, staged_eb.num_rows()));
            }
            batches.push(staged_eb.batch);
        }
        drop(cursor);

        if batches.is_empty() {
            return Ok(None);
        }
        let total_rows = weights.len();
        let combined = if self.schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(&self.schema), total_rows)?
        } else if batches.len() == 1 {
            batches.pop().unwrap()
        } else {
            let batches_bytes = batches.iter().fold(0usize, |acc, rb| {
                acc.saturating_add(crate::exec::spill::record_batch_memory_bytes(rb))
            });
            let mut concat_res =
                self.memory
                    .reserve_with_kind("spine_l1_concat", ReservationKind::Spine, None);
            concat_res.try_grow(batches_bytes)?;
            let concat = arrow_select::concat::concat_batches(&self.schema, &batches)?;
            let compacted = compact_owned_byte_view_record_batch(concat)?;
            drop(batches);
            acc_res.shrink(batches_bytes);
            acc_res.absorb(&mut concat_res);
            compacted
        };

        let out_eb = ExecBatch::with_weights(combined, Int64Array::from(weights))?;
        MemSpineRun::new_charged(out_eb, out_keys, has_split_pieces, acc_res).map(Some)
    }

    /// Consume a temporary spine and consolidate all of its runs into at most one on-disk
    /// `.spine` run using multi-pass fan-in reduction and bounded write headroom.
    pub(crate) fn compact_into_single_disk_run(
        mut self,
        split_overflow_pieces: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let mut all_runs = Vec::new();
        for lvl in &mut self.levels {
            all_runs.append(lvl);
        }
        self.published_runs = Arc::new(SpineRuns::default());
        self.total_mem_bytes = 0;
        self.compact_runs_to_disk_inner(all_runs, false, split_overflow_pieces, None)
    }

    pub(crate) fn compact_runs_to_disk(
        &self,
        runs: Vec<SpineRun>,
        sync_data: bool,
    ) -> Result<Option<Arc<RunFileReader>>> {
        self.compact_runs_to_disk_inner(runs, sync_data, true, None)
    }

    /// `final_backing` receives the last pass only; earlier passes stay in this spine's backing.
    pub(super) fn compact_runs_to_disk_inner(
        &self,
        mut runs: Vec<SpineRun>,
        sync_data: bool,
        split_overflow_pieces: bool,
        final_backing: Option<&SpineBacking>,
    ) -> Result<Option<Arc<RunFileReader>>> {
        runs.retain(|r| !r.is_empty());
        if runs.is_empty() {
            return Ok(None);
        }
        let cancelled = Arc::clone(&self.cancel);

        // Multi-pass fan-in reduction if simultaneous disk block reads would exceed available budget.
        let read_budget = |run: &SpineRun| match run {
            SpineRun::InMemory(_) => MergeCursor::run_overhead_bytes(1),
            SpineRun::OnDisk(r) => r
                .max_retained_block_read_bytes()
                .saturating_add(MergeCursor::run_overhead_bytes(1)),
        };

        while runs.len() > 2 {
            let total_read: usize = runs.iter().map(read_budget).fold(0, usize::saturating_add);
            if total_read <= self.memory.available_bytes() / 4 {
                break;
            }
            let prev_len = runs.len();
            let mut next_runs = Vec::with_capacity(runs.len().div_ceil(2));
            let mut iter = runs.into_iter().peekable();
            while let Some(first) = iter.next() {
                let avail = self.memory.available_bytes();
                let mut chunk_read = read_budget(&first);
                let mut chunk = vec![first];
                while let Some(next) = iter.peek() {
                    let with_next = chunk_read.saturating_add(read_budget(next));
                    if chunk.len() >= 2 && with_next > avail / 4 {
                        break;
                    }
                    if chunk.len() == 1 && with_next > avail && prev_len == 2 {
                        break;
                    }
                    chunk_read = with_next;
                    chunk.push(iter.next().unwrap());
                }
                if chunk.len() == 1 {
                    next_runs.push(chunk.pop().unwrap());
                } else if let Some(merged) =
                    self.merge_chunk_to_disk(chunk, false, &cancelled, true, &self.backing)?
                {
                    next_runs.push(SpineRun::OnDisk(merged));
                }
            }
            if next_runs.len() == prev_len {
                runs = next_runs;
                break;
            }
            runs = next_runs;
        }

        if runs.is_empty() {
            return Ok(None);
        }
        self.merge_chunk_to_disk(
            runs,
            sync_data,
            &cancelled,
            split_overflow_pieces,
            final_backing.unwrap_or(&self.backing),
        )
    }

    fn merge_chunk_to_disk(
        &self,
        runs: Vec<SpineRun>,
        sync_data: bool,
        cancelled: &AtomicBool,
        split_overflow_pieces: bool,
        backing: &SpineBacking,
    ) -> Result<Option<Arc<RunFileReader>>> {
        let est_keys = self.bloom_key_bound(&runs);
        let sources: Vec<MergeRunSource> = runs.iter().map(SpineRun::to_merge_source).collect();
        let mut cursor = MergeCursor::new(
            Arc::clone(&self.schema),
            sources,
            MergeMode::SpineConsolidate {
                split_overflow_pieces,
            },
            self.target_batch_size,
            self.memory
                .reserve_with_kind("spine_disk_compact_merge", ReservationKind::Spine, None),
        )?;

        let mut opts = RunWriteOptions::sorted(self.key_spec.sort_dirs(&self.schema), true);
        opts.enable_bloom = self.enable_bloom;
        opts.expected_rows = est_keys;
        opts.bloom_extractor = self.key_spec.bloom_extractor();

        let mut writer = backing.create_writer(
            Arc::clone(&self.schema),
            opts,
            self.memory
                .reserve_with_kind("spine_disk_run_meta", ReservationKind::Spine, None),
        )?;
        if !self.enable_bloom {
            writer.set_compact_in_memory_fences();
        }

        let max_block = self.max_disk_block_bytes();
        let max_read_block: usize = runs
            .iter()
            .filter_map(|r| match r {
                SpineRun::OnDisk(reader) => Some(reader.max_retained_block_read_bytes()),
                SpineRun::InMemory(_) => None,
            })
            .max()
            .unwrap_or(0);
        // Protect the next disk-block refill for the whole pass: output batches and writer
        // scratch may take every free byte, but the refill borrows from this workspace and
        // returns it when the block is consumed. A pass whose refill cannot be funded up front
        // must not start.
        let mut refill_workspace = SpillWorkspace::new(
            &self
                .memory
                .reserve_with_kind("spine_merge_refill", ReservationKind::Spine, None),
            "spine_merge_refill",
        );
        if !refill_workspace.ensure(max_read_block)? {
            return Err(Error::MemoryLimitExceeded {
                requested: self.memory.used_bytes().saturating_add(max_read_block),
                limit: self.memory.limit_bytes(),
            });
        }
        let _scope = crate::exec::spill::workspace::admission_scope("spine", "merge");
        loop {
            let step = refill_workspace.drain_for(MERGE_REFILL_LABELS, || {
                // Refill any exhausted run block BEFORE sizing writer headroom so the
                // positional read never overlaps with `write_headroom` or the prior output.
                cursor.load_pending_run(cancelled)?;
                let avail = self.memory.available_bytes();
                let batch_cap = (avail / 4).min(max_block).max(1);
                let mut write_headroom = self.memory.reserve_with_kind(
                    "spine_write_headroom",
                    ReservationKind::Spine,
                    None,
                );
                // Optional: a larger output batch and its encoding scratch. The writer and
                // the cursor fall back to smaller units when it is refused.
                let _ =
                    write_headroom.try_grow_optional(batch_cap.saturating_mul(2).min(avail / 3));
                cursor.set_output_limit(batch_cap.saturating_mul(2).min(avail / 3).max(1));
                let Some((batch, keys)) = cursor.next_batch(cancelled)? else {
                    return Ok(false);
                };
                writer.with_workspace(&mut write_headroom, |w| {
                    w.append_bounded_opt(&batch, Some(&keys), None)
                })?;
                Ok::<_, Error>(true)
            })?;
            if !step {
                break;
            }
        }
        drop(refill_workspace);
        drop(cursor);
        drop(runs);
        let reader = writer.finish_with_sync(None, sync_data)?;
        if reader.row_count() == 0 {
            // An ephemeral file goes with its reader; a directory run needs telling.
            if matches!(backing, SpineBacking::Directory { .. }) {
                reader.unlink_on_drop();
            }
            return Ok(None);
        }
        Ok(Some(reader))
    }
}

/// Reservations a spine merge pass may fund from its protected workspace: the next disk-block
/// refill and the mandatory part of an output batch (its wrappers, first row and final
/// assembly). Optional output growth never borrows (see `MergeCursor`), so the refill stays
/// covered whenever it is not itself held.
const MERGE_REFILL_LABELS: &[&str] = &["merge_disk_block", "merge_spine_output"];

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
