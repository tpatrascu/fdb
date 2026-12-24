use super::*;

impl MergeCursor {
    pub(super) fn next_batch_spine_consolidate_keyed(
        &mut self,
        split_overflow_pieces: bool,
        check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let mut keys = EncodedKeys::new();
        let Some((batch, keys_res)) = self.next_batch_spine_consolidate(
            split_overflow_pieces,
            Some(&mut keys),
            check_cancelled,
        )?
        else {
            return Ok(None);
        };
        let owned_keys = match keys_res {
            Some(res) => OwnedEncodedKeys::with_reservation(keys, res),
            None => OwnedEncodedKeys::new(keys),
        };
        Ok(Some((batch, owned_keys)))
    }

    pub(super) fn next_batch_spine_consolidate(
        &mut self,
        split_overflow_pieces: bool,
        out_keys: Option<&mut EncodedKeys>,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        let result =
            self.assemble_spine_batch(split_overflow_pieces, out_keys, &mut check_cancelled);
        if result.is_err() {
            self.spine_pending = None;
            self.clear_position();
        }
        result
    }

    fn materialize_pending_spine_key(
        &self,
        src_batch: &RecordBatch,
        src_row: usize,
        key: &[u8],
        acc: i128,
        sum_complete: bool,
        mut key_mem: MemoryReservation,
    ) -> Result<Box<PendingSpineKey>> {
        let gather_bytes = self
            .raw_gather_metadata_bytes()
            .saturating_add(spill_gather_row_bytes(src_batch, src_row))
            .saturating_add(RAW_GATHER_ROW_OVERHEAD)
            .saturating_add(view_selection_scratch(src_batch));
        let admit_bytes = key
            .len()
            .saturating_add(size_of::<PendingSpineKey>())
            .saturating_add(gather_bytes);
        if admit_bytes > key_mem.reserved() {
            key_mem.try_grow(admit_bytes - key_mem.reserved())?;
        }
        let rep_batch = gather_interleaved(
            &self.schema,
            std::slice::from_ref(src_batch),
            &[(0, src_row)],
        )?;
        let key_box: Box<[u8]> = key.into();
        let rep_live = key_box
            .len()
            .saturating_add(size_of::<PendingSpineKey>())
            .saturating_add(record_batch_memory_bytes(&rep_batch))
            .saturating_add(
                rep_batch
                    .num_columns()
                    .saturating_mul(size_of::<Arc<dyn Array>>()),
            );
        key_mem.resize(rep_live)?;
        Ok(Box::new(PendingSpineKey {
            key: key_box,
            rep_batch,
            acc,
            sum_complete,
            memory: key_mem,
        }))
    }

    fn assemble_spine_batch(
        &mut self,
        split_overflow_pieces: bool,
        mut out_keys: Option<&mut EncodedKeys>,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        check_cancelled()?;
        if self.spine_pending.is_none() {
            self.refill_pending_run()?;
            if self.heap.is_empty() {
                return Ok(None);
            }
        }
        let num_runs = self.runs.len();
        let mut output_memory = self.reservation.sibling("merge_spine_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut active_slot: Vec<Option<usize>> = vec![None; num_runs];
        let mut src_batches: Vec<RecordBatch> = Vec::new();
        let mut src_charges: Vec<Option<Arc<MemoryReservation>>> = Vec::new();
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut done_chunks: Vec<RecordBatch> = Vec::new();
        let mut done_chunk_bytes: usize = 0;
        let mut weights: Vec<i64> = Vec::new();

        let schema = Arc::clone(&self.schema);
        let flush_picks_to_chunks = |picks: &mut Vec<(usize, usize)>,
                                     src_batches: &mut Vec<RecordBatch>,
                                     src_charges: &mut Vec<Option<Arc<MemoryReservation>>>,
                                     active_slot: &mut [Option<usize>],
                                     done_chunks: &mut Vec<RecordBatch>,
                                     done_chunk_bytes: &mut usize,
                                     weights: &[i64],
                                     out_keys: &Option<&mut EncodedKeys>,
                                     output_memory: &mut MemoryReservation|
         -> Result<()> {
            if picks.is_empty() {
                src_batches.clear();
                src_charges.clear();
                active_slot.fill(None);
                return Ok(());
            }
            let chunk = gather_interleaved(&schema, src_batches, picks)?;
            *done_chunk_bytes = done_chunk_bytes.saturating_add(record_batch_memory_bytes(&chunk));
            done_chunks.push(chunk);
            picks.clear();
            src_batches.clear();
            src_charges.clear();
            active_slot.fill(None);
            let live_keys = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
            let live_weights = weights.len().saturating_mul(size_of::<i64>());
            let target_res = (*done_chunk_bytes)
                .saturating_add(live_keys)
                .saturating_add(live_weights)
                .saturating_add(256);
            if output_memory.reserved() > target_res {
                output_memory.shrink(output_memory.reserved() - target_res);
            }
            Ok(())
        };

        'outer: while weights.len() < self.target_batch_size {
            check_cancelled()?;
            let have_rows = !weights.is_empty();

            // Slow path: continue a pending key carried across a batch or disk-block boundary.
            if let Some(mut pending) = self.spine_pending.take() {
                let mut paused_on_mem = false;
                while !pending.sum_complete {
                    check_cancelled()?;
                    if let Some(pr) = self.pending_run {
                        if !picks.is_empty() && active_slot[pr].is_some() {
                            flush_picks_to_chunks(
                                &mut picks,
                                &mut src_batches,
                                &mut src_charges,
                                &mut active_slot,
                                &mut done_chunks,
                                &mut done_chunk_bytes,
                                &weights,
                                &out_keys,
                                &mut output_memory,
                            )?;
                        }
                        match self.refill_pending_run() {
                            Ok(()) => active_slot[pr] = None,
                            Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => {
                                paused_on_mem = true;
                                break;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    let matches = self
                        .heap
                        .peek()
                        .is_some_and(|r| self.runs[r].current_key() == pending.key.as_ref());
                    if !matches {
                        pending.sum_complete = true;
                        break;
                    }
                    let r = self.heap.peek().unwrap();
                    let w = i128::from(self.runs[r].current_weight());
                    pending.acc = pending.acc.checked_add(w).ok_or_else(|| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    self.advance_heap_top();
                }
                if paused_on_mem {
                    self.spine_pending = Some(pending);
                    break;
                }
                if pending.acc == 0 {
                    self.skipped_cancelled_keys += 1;
                    continue;
                }
                let key_len = if out_keys.is_some() {
                    pending.key.len()
                } else {
                    0
                };
                if !split_overflow_pieces {
                    let w = i64::try_from(pending.acc).map_err(|_| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                        .saturating_add(key_len)
                        .saturating_add(64);
                    let total_row_bytes =
                        gather_copy_bytes.saturating_add(pending.memory.reserved());
                    if have_rows
                        && (output_memory.reserved().saturating_add(total_row_bytes)
                            > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(pending.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.spine_pending = Some(pending);
                        break;
                    }
                    let grown = if have_rows {
                        output_memory.try_grow_optional(gather_copy_bytes)
                    } else {
                        output_memory.try_grow(gather_copy_bytes)
                    };
                    if let Err(err) = grown {
                        if matches!(err, Error::MemoryLimitExceeded { .. }) && have_rows {
                            self.spine_pending = Some(pending);
                            break;
                        }
                        return Err(err);
                    }
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(&pending.key)?;
                    }
                    let slot = src_batches.len();
                    src_batches.push(pending.rep_batch);
                    src_charges.push(None);
                    picks.push((slot, 0));
                    weights.push(w);
                    output_memory.absorb(&mut pending.memory);
                } else {
                    let gather_copy_bytes = record_batch_memory_bytes(&pending.rep_batch)
                        .saturating_add(key_len)
                        .saturating_add(64);
                    let slot = src_batches.len();
                    let mut pushed_slot = false;
                    while pending.acc != 0 && weights.len() < self.target_batch_size {
                        if !weights.is_empty()
                            && (output_memory.reserved().saturating_add(gather_copy_bytes)
                                > self.output_limit
                                || out_keys.as_ref().is_some_and(|k| {
                                    k.bytes.len().saturating_add(pending.key.len())
                                        > u32::MAX as usize
                                }))
                        {
                            break;
                        }
                        let grown = if weights.is_empty() {
                            output_memory.try_grow(gather_copy_bytes)
                        } else {
                            output_memory.try_grow_optional(gather_copy_bytes)
                        };
                        if let Err(err) = grown {
                            if matches!(err, Error::MemoryLimitExceeded { .. })
                                && !weights.is_empty()
                            {
                                break;
                            }
                            return Err(err);
                        }
                        if !pushed_slot {
                            src_batches.push(pending.rep_batch.clone());
                            src_charges.push(None);
                            pushed_slot = true;
                        }
                        let piece = if pending.acc > i128::from(i64::MAX) {
                            i64::MAX
                        } else if pending.acc < i128::from(i64::MIN) {
                            i64::MIN
                        } else {
                            pending.acc as i64
                        };
                        pending.acc -= i128::from(piece);
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&pending.key)?;
                        }
                        picks.push((slot, 0));
                        weights.push(piece);
                    }
                    if pending.acc != 0 {
                        self.spine_pending = Some(pending);
                        break;
                    }
                    output_memory.absorb(&mut pending.memory);
                }
                continue;
            }

            // Fast path: single-pass gather referencing source blocks directly (zero per-key
            // `interleave`, zero per-key `.gc()`, zero allocations for cancelled keys).
            if let Some(pr) = self.pending_run {
                if !picks.is_empty() && active_slot[pr].is_some() {
                    if output_memory.reserved() >= self.output_limit / 2 {
                        break;
                    }
                    flush_picks_to_chunks(
                        &mut picks,
                        &mut src_batches,
                        &mut src_charges,
                        &mut active_slot,
                        &mut done_chunks,
                        &mut done_chunk_bytes,
                        &weights,
                        &out_keys,
                        &mut output_memory,
                    )?;
                }
                match self.refill_pending_run() {
                    Ok(()) => active_slot[pr] = None,
                    Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => break,
                    Err(err) => return Err(err),
                }
            }
            let Some(top_run) = self.heap.peek() else {
                break;
            };
            let rep_row = self.runs[top_run].row_idx;
            let key_len = self.runs[top_run].current_key().len();
            let row_payload_bytes = spill_gather_row_bytes(
                &self.runs[top_run]
                    .current_batch
                    .as_ref()
                    .expect("heap item references loaded run batch")
                    .batch,
                rep_row,
            );
            let emit_row_bytes = row_payload_bytes
                .saturating_add(if out_keys.is_some() { key_len + 4 } else { 0 })
                .saturating_add(RAW_GATHER_ROW_OVERHEAD);
            if have_rows
                && (output_memory.reserved().saturating_add(emit_row_bytes) > self.output_limit
                    || out_keys
                        .as_ref()
                        .is_some_and(|k| k.bytes.len().saturating_add(key_len) > u32::MAX as usize))
            {
                break;
            }
            let grown = if have_rows {
                output_memory.try_grow_optional(emit_row_bytes)
            } else {
                output_memory.try_grow(emit_row_bytes)
            };
            if let Err(err) = grown {
                if matches!(err, Error::MemoryLimitExceeded { .. }) && have_rows {
                    break;
                }
                return Err(err);
            }

            let rep_keys = Arc::clone(self.runs[top_run].current_keys.as_ref().unwrap());
            let rep_batch = self.runs[top_run]
                .current_batch
                .as_ref()
                .unwrap()
                .batch
                .clone();
            let rep_charge = self.runs[top_run].block_reservation.clone();
            let rep_key: &[u8] = rep_keys.key_at(rep_row);
            let mut acc = i128::from(self.runs[top_run].current_weight());
            self.advance_heap_top();

            let mut exhausted_after_emit = false;
            loop {
                while let Some(r) = self.heap.peek() {
                    if self.runs[r].current_key() != rep_key {
                        break;
                    }
                    // If one run already hit end-of-block, do not overwrite `self.pending_run`
                    // before handling it.
                    if self.pending_run.is_some() && self.is_on_disk_block_tail(r) {
                        break;
                    }
                    let w = i128::from(self.runs[r].current_weight());
                    acc = acc.checked_add(w).ok_or_else(|| {
                        Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                    })?;
                    self.advance_heap_top();
                }
                let Some(pr) = self.pending_run else {
                    break;
                };
                // If `pr` cannot repeat `rep_key` in its next disk block (standard consolidated
                // run without split pieces across the boundary) and no other run in the heap
                // still holds `rep_key`, `rep_key` is already complete!
                let heap_still_matches = self
                    .heap
                    .peek()
                    .is_some_and(|r| self.runs[r].current_key() == rep_key);
                if !heap_still_matches && !self.runs[pr].next_disk_block_may_repeat_key(rep_key) {
                    exhausted_after_emit = true;
                    break;
                }
                // Otherwise a split-piece key or simultaneous block tail needs `pr` refilled.
                if pr != top_run && active_slot[pr].is_none() {
                    match self.refill_pending_run() {
                        Ok(()) => continue,
                        Err(Error::MemoryLimitExceeded { .. }) if !weights.is_empty() => {}
                        Err(err) => return Err(err),
                    }
                }
                let key_mem = output_memory.try_split_off(emit_row_bytes, "merge_spine_key");
                let pending = self.materialize_pending_spine_key(
                    &rep_batch, rep_row, rep_key, acc, false, key_mem,
                )?;
                drop((rep_batch, rep_keys, rep_charge));
                self.spine_pending = Some(pending);
                if !weights.is_empty() {
                    break 'outer;
                }
                continue 'outer;
            }

            if acc == 0 {
                self.skipped_cancelled_keys += 1;
                output_memory.shrink(emit_row_bytes);
                continue;
            }

            let slot = match active_slot[top_run] {
                Some(s) => s,
                None => {
                    let s = src_batches.len();
                    src_batches.push(rep_batch.clone());
                    src_charges.push(rep_charge.clone());
                    active_slot[top_run] = Some(s);
                    s
                }
            };

            if !split_overflow_pieces {
                let w = i64::try_from(acc).map_err(|_| {
                    Error::SqlExec("Z-set weight overflow during spine consolidation".into())
                })?;
                if let Some(keys) = &mut out_keys {
                    keys.push_key(rep_key)?;
                }
                picks.push((slot, rep_row));
                weights.push(w);
            } else if let Ok(w) = i64::try_from(acc) {
                if let Some(keys) = &mut out_keys {
                    keys.push_key(rep_key)?;
                }
                picks.push((slot, rep_row));
                weights.push(w);
            } else {
                // Rare: `|acc| > i64::MAX` split across signed `i64` pieces referencing `(slot, rep_row)`.
                let mut first_piece = true;
                while acc != 0 && weights.len() < self.target_batch_size {
                    if !first_piece {
                        if output_memory.reserved().saturating_add(emit_row_bytes)
                            > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(rep_key.len()) > u32::MAX as usize
                            })
                        {
                            break;
                        }
                        // Optional: this branch only runs once rows are collected.
                        if let Err(err) = output_memory.try_grow_optional(emit_row_bytes) {
                            if matches!(err, Error::MemoryLimitExceeded { .. }) {
                                break;
                            }
                            return Err(err);
                        }
                    }
                    first_piece = false;
                    let piece = if acc > i128::from(i64::MAX) {
                        i64::MAX
                    } else if acc < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        acc as i64
                    };
                    acc -= i128::from(piece);
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(rep_key)?;
                    }
                    picks.push((slot, rep_row));
                    weights.push(piece);
                }
                if acc != 0 {
                    let key_mem = self.reservation.sibling("merge_spine_key");
                    let pending = self.materialize_pending_spine_key(
                        &rep_batch, rep_row, rep_key, acc, true, key_mem,
                    )?;
                    self.spine_pending = Some(pending);
                    break;
                }
            }
            if exhausted_after_emit && output_memory.reserved() >= self.output_limit / 2 {
                break;
            }
        }

        if weights.is_empty() {
            return Ok(None);
        }
        check_cancelled()?;
        let rb = if done_chunks.is_empty() {
            let gathered = gather_interleaved(&self.schema, &src_batches, &picks)?;
            drop(picks);
            drop(src_batches);
            drop(src_charges);
            drop(active_slot);
            gathered
        } else {
            if !picks.is_empty() {
                done_chunks.push(gather_interleaved(&self.schema, &src_batches, &picks)?);
            }
            drop(picks);
            drop(src_batches);
            drop(src_charges);
            drop(active_slot);
            if done_chunks.len() == 1 {
                done_chunks.pop().unwrap()
            } else if self.schema.fields().is_empty() {
                zero_col_record_batch(Arc::clone(&self.schema), weights.len())?
            } else {
                let c = arrow_select::concat::concat_batches(&self.schema, &done_chunks)?;
                compact_owned_byte_view_record_batch(c)?
            }
        };
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        let batch_bytes = exec_batch_memory_bytes(&batch);
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
        if out_keys.as_deref().is_some_and(|k| !k.is_empty()) {
            crate::exec::block::note_scan_output_key_built();
        }
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = out_keys
            .is_some()
            .then(|| output_memory.try_split_off(keys_bytes, "merge_spine_output_keys"));
        Ok(Some((batch.attach_reservation(output_memory), keys_res)))
    }

    pub(super) fn next_batch_consolidate_keyed(
        &mut self,
        check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let mut keys = EncodedKeys::new();
        let Some((batch, keys_res)) =
            self.next_batch_consolidate(Some(&mut keys), check_cancelled)?
        else {
            return Ok(None);
        };
        let owned_keys = match keys_res {
            Some(res) => OwnedEncodedKeys::with_reservation(keys, res),
            None => OwnedEncodedKeys::new(keys),
        };
        Ok(Some((batch, owned_keys)))
    }

    pub(super) fn next_batch_consolidate(
        &mut self,
        out_keys: Option<&mut EncodedKeys>,
        mut check_cancelled: impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        let result = self.assemble_zset_batch(out_keys, &mut check_cancelled);
        if result.is_err() {
            self.zset_group = None;
            self.clear_position();
        }
        result
    }

    fn assemble_zset_batch(
        &mut self,
        mut out_keys: Option<&mut EncodedKeys>,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<(ExecBatch, Option<MemoryReservation>)>> {
        check_cancelled()?;
        self.refill_pending_run()?;
        if self.zset_group.is_none() && self.heap.is_empty() {
            return Ok(None);
        }
        let mut output_memory = self.reservation.sibling("merge_zset_output");
        output_memory.try_grow(self.raw_gather_metadata_bytes())?;
        let mut batches = Vec::new();
        let mut picks = Vec::new();
        let mut weights = Vec::new();

        while batches.len() < self.target_batch_size {
            check_cancelled()?;
            let mut group = match self.zset_group.take() {
                Some(group) => group,
                None => {
                    let Some(r) = self.heap.peek() else { break };
                    let key_bytes = self.runs[r].current_key();
                    let mut key_memory = self.reservation.sibling("merge_zset_key");
                    let group_bytes = size_of::<ZSetGroup>().saturating_add(key_bytes.len());
                    if let Err(error) = key_memory.try_grow(group_bytes) {
                        if batches.is_empty() {
                            return Err(error);
                        }
                        break;
                    }
                    Box::new(ZSetGroup {
                        key: key_bytes.into(),
                        _key_memory: key_memory,
                        next_window_start: Some(0),
                        window: None,
                        rewind: false,
                    })
                }
            };
            if group.window.is_none()
                && let Err(error) = self.prepare_zset_window(&mut group, check_cancelled)
            {
                if matches!(error, Error::MemoryLimitExceeded { .. }) && !batches.is_empty() {
                    // Finish the admitted output. Revisit this key without the previous batch's
                    // allocations when the consumer asks for more rows.
                    self.clear_position();
                    self.zset_group = Some(group);
                    break;
                }
                return Err(error);
            }
            let window = group.window.as_mut().expect("prepared Z-set window");
            if let Some(row) = window.rows.last_mut() {
                if row.weight == 0 {
                    let row = window.rows.pop().unwrap();
                    drop(row.batch);
                    window.memory.shrink(row.bytes);
                } else if !self.split_zset_overflow {
                    let w = i64::try_from(row.weight).map_err(|_| {
                        Error::SqlExec(
                            "Z-set weight overflow during MergeCursor consolidation".into(),
                        )
                    })?;
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(row.bytes) > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(group.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.zset_group = Some(group);
                        break;
                    }
                    let row = window.rows.pop().unwrap();
                    output_memory.absorb(&mut window.memory.split_off(row.bytes));
                    if let Some(keys) = &mut out_keys {
                        keys.push_key(&group.key)?;
                    }
                    picks.push((batches.len(), 0));
                    batches.push(row.batch);
                    weights.push(w);
                } else {
                    // Intermediate `reduce_sorted_runs` split emission for `ZSetConsolidate`.
                    if !batches.is_empty()
                        && (output_memory.reserved().saturating_add(row.bytes) > self.output_limit
                            || out_keys.as_ref().is_some_and(|k| {
                                k.bytes.len().saturating_add(group.key.len()) > u32::MAX as usize
                            }))
                    {
                        self.zset_group = Some(group);
                        break;
                    }
                    let piece = if row.weight > i128::from(i64::MAX) {
                        i64::MAX
                    } else if row.weight < i128::from(i64::MIN) {
                        i64::MIN
                    } else {
                        row.weight as i64
                    };
                    row.weight -= i128::from(piece);
                    if row.weight == 0 {
                        let row = window.rows.pop().unwrap();
                        output_memory.absorb(&mut window.memory.split_off(row.bytes));
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&group.key)?;
                        }
                        picks.push((batches.len(), 0));
                        batches.push(row.batch);
                        weights.push(piece);
                    } else {
                        let grown = if batches.is_empty() {
                            output_memory.try_grow(row.bytes)
                        } else {
                            output_memory.try_grow_optional(row.bytes)
                        };
                        if let Err(err) = grown {
                            row.weight += i128::from(piece);
                            if matches!(err, Error::MemoryLimitExceeded { .. })
                                && !batches.is_empty()
                            {
                                self.zset_group = Some(group);
                                break;
                            }
                            return Err(err);
                        }
                        if let Some(keys) = &mut out_keys {
                            keys.push_key(&group.key)?;
                        }
                        picks.push((batches.len(), 0));
                        batches.push(row.batch.clone());
                        weights.push(piece);
                    }
                }
            }
            if window.rows.is_empty() {
                group.window = None;
            }
            if group.next_window_start.is_some() || group.window.is_some() {
                self.zset_group = Some(group);
            }
        }
        if batches.is_empty() {
            return Ok(None);
        }
        check_cancelled()?;
        let rb = gather_interleaved(&self.schema, &batches, &picks)?;
        let batch = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
        drop(picks);
        drop(batches);
        let batch_bytes = exec_batch_memory_bytes(&batch);
        let keys_bytes = out_keys.as_deref().map_or(0, EncodedKeys::memory_bytes);
        if out_keys.as_deref().is_some_and(|k| !k.is_empty()) {
            crate::exec::block::note_scan_output_key_built();
        }
        output_memory.resize(batch_bytes.saturating_add(keys_bytes))?;
        let keys_res = out_keys
            .is_some()
            .then(|| output_memory.try_split_off(keys_bytes, "merge_zset_output_keys"));
        Ok(Some((batch.attach_reservation(output_memory), keys_res)))
    }

    fn prepare_zset_window(
        &mut self,
        group: &mut ZSetGroup,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut candidate_limit = usize::MAX;
        loop {
            if group.rewind {
                self.seek_runs(&group.key, None, false, check_cancelled)?;
            }
            group.rewind = true;
            let mut candidates = ZSetCandidates {
                index: HashMap::new(),
                window: ZSetWindow {
                    rows: Vec::new(),
                    memory: self.reservation.sibling("merge_zset_window"),
                },
            };
            match self.scan_zset_window(group, &mut candidates, candidate_limit, check_cancelled) {
                Ok(next) => {
                    group.window = Some(candidates.finish()?);
                    group.next_window_start = next;
                    return Ok(());
                }
                // A later block or payload can need more scratch than the heads used to choose
                // this window. Release all candidates before replaying a smaller window.
                Err(Error::MemoryLimitExceeded { .. }) if candidates.window.rows.len() > 1 => {
                    candidate_limit = candidates.window.rows.len() / 2;
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn scan_zset_window(
        &mut self,
        group: &ZSetGroup,
        candidates: &mut ZSetCandidates,
        candidate_limit: usize,
        check_cancelled: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<usize>> {
        let start = group.next_window_start.expect("unfinished Z-set group");
        let mut singleton_error = None;
        let boundary =
            self.scan_zset_group(&group.key, 0, check_cancelled, |cursor, run_idx, pos| {
                if pos < start {
                    return Ok(true);
                }
                if let Some(error) = singleton_error.take() {
                    return Err(error);
                }
                let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                let identity = match cursor.zset_identity(run_idx, &mut scratch) {
                    Ok(identity) => identity,
                    Err(error @ Error::Unsupported(_)) if pos == 0 => {
                        // An isolated key can pass through any Arrow payload supported by
                        // gathering. Require identity encoding only if another row shares it.
                        singleton_error = Some(error);
                        if cursor.runs[run_idx].current_weight() == 0 {
                            return Ok(true);
                        }
                        return cursor.admit_zset_candidate(candidates, None, run_idx, true);
                    }
                    Err(error) => return Err(error),
                };
                if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                    if start == 0 {
                        let weight = cursor.runs[run_idx].current_weight();
                        add_zset_weight(&mut candidates.window.rows[idx].weight, weight)?;
                    }
                    return Ok(true);
                }
                if candidates.window.rows.len() == candidate_limit {
                    return Ok(false);
                }
                cursor.admit_zset_candidate(candidates, Some(identity), run_idx, start == 0)
            })?;

        // The normal case reduces each group in one pass. A group that exceeds the budget
        // uses contiguous windows of input ordinals. Replay skips identities already seen
        // before the current window and sums selected identities through the end of the key.
        // This takes extra passes only for hot keys and preserves first-seen order.
        let reduction_start = if start == 0 {
            boundary
        } else {
            self.seek_runs(&group.key, None, false, check_cancelled)?;
            Some(0)
        };
        if let Some(reduction_start) = reduction_start {
            self.scan_zset_group(
                &group.key,
                reduction_start,
                check_cancelled,
                |cursor, run_idx, pos| {
                    if !candidates.index.is_empty() {
                        let mut scratch = cursor.reservation.sibling("merge_zset_identity");
                        let identity = cursor.zset_identity(run_idx, &mut scratch)?;
                        if pos < start {
                            candidates.index.remove(identity.as_slice());
                        } else if let Some(&idx) = candidates.index.get(identity.as_slice()) {
                            let weight = cursor.runs[run_idx].current_weight();
                            add_zset_weight(&mut candidates.window.rows[idx].weight, weight)?;
                        }
                    }
                    Ok(true)
                },
            )?;
        }
        Ok(boundary)
    }

    fn scan_zset_group(
        &mut self,
        key: &[u8],
        mut ordinal: usize,
        check_cancelled: &mut impl FnMut() -> Result<()>,
        mut visit: impl FnMut(&mut Self, usize, usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        loop {
            check_cancelled()?;
            self.refill_pending_run()?;
            let Some(run_idx) = self
                .heap
                .peek()
                .filter(|&r| self.runs[r].current_key() == key)
            else {
                return Ok(None);
            };
            if !visit(self, run_idx, ordinal)? {
                return Ok(Some(ordinal));
            }
            self.advance_heap_top();
            ordinal += 1;
        }
    }

    fn zset_identity(
        &mut self,
        run_idx: usize,
        scratch: &mut MemoryReservation,
    ) -> Result<Vec<u8>> {
        let row_idx = self.runs[run_idx].row_idx;
        let row_bytes = {
            let batch = &self.runs[run_idx].current_batch.as_ref().unwrap().batch;
            spill_gather_row_bytes(batch, row_idx)
        };
        // Byte escaping can double the encoded width.
        scratch.try_grow(row_bytes.saturating_mul(3))?;
        let mut identity = Vec::with_capacity(row_bytes.saturating_mul(2));
        self.runs[run_idx].encode_current_row_payload(&mut identity)?;
        Ok(identity)
    }

    fn admit_zset_candidate(
        &self,
        candidates: &mut ZSetCandidates,
        identity: Option<Vec<u8>>,
        run_idx: usize,
        accumulate: bool,
    ) -> Result<bool> {
        let row_idx = self.runs[run_idx].row_idx;
        let batch = &self.runs[run_idx].current_batch.as_ref().unwrap().batch;
        // Cover table and row-vector growth, including the old allocations during a resize.
        let entry_bytes = 4 * (size_of::<(Box<[u8]>, usize)>() + size_of::<ZSetRow>() + 1);
        let entry_bytes = entry_bytes.saturating_add(identity.as_ref().map_or(0, Vec::len));
        // For a passthrough column that can exceed the standard per-row bound, use its
        // whole-array size as a conservative bound before asking Arrow to gather the row.
        let passthrough_bytes = if identity.is_none() {
            batch.columns().iter().fold(0usize, |bytes, column| {
                if column
                    .data_type()
                    .primitive_width()
                    .is_none_or(|width| width > 32)
                    && ColumnReader::from_array(column.as_ref()).is_err()
                {
                    bytes.saturating_add(column.get_array_memory_size())
                } else {
                    bytes
                }
            })
        } else {
            0
        };
        let output_bytes = self
            .raw_gather_row_bytes_for(run_idx, row_idx, true)
            .saturating_add(256)
            .saturating_add(passthrough_bytes);
        let gather_bytes = self
            .raw_gather_metadata_bytes()
            .saturating_add(output_bytes)
            .saturating_add(view_selection_scratch(batch));
        let memory = &mut candidates.window.memory;
        let before = memory.reserved();
        if let Err(error) = memory.try_grow(
            entry_bytes
                .saturating_add(output_bytes)
                .saturating_add(gather_bytes),
        ) {
            if candidates.window.rows.is_empty() {
                return Err(error);
            }
            return Ok(false);
        }
        let compact =
            gather_interleaved(&self.schema, std::slice::from_ref(batch), &[(0, row_idx)])?;
        let bytes = record_batch_memory_bytes(&compact)
            .saturating_add(
                compact
                    .num_columns()
                    .saturating_mul(size_of::<Arc<dyn Array>>()),
            )
            .saturating_add(output_bytes);
        memory.resize(before.saturating_add(entry_bytes).saturating_add(bytes))?;
        let weight = if accumulate {
            i128::from(self.runs[run_idx].current_weight())
        } else {
            0i128
        };
        if let Some(identity) = identity {
            candidates
                .index
                .insert(identity.into_boxed_slice(), candidates.window.rows.len());
        }
        candidates.window.rows.push(ZSetRow {
            batch: compact,
            weight,
            bytes,
        });
        Ok(true)
    }
}
