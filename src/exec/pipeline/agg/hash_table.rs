use super::*;

/// Per-worker / global columnar hash-aggregate table.
pub struct HashAggTable {
    /// Group ids by key. Empty for an aggregate without GROUP BY, whose only group is 0.
    pub(super) index: GroupIndex,
    pub(super) group_cols: Vec<GroupKeyCol>,
    /// Heap bytes of the strings in `group_cols`.
    group_payload: usize,
    pub(super) accs: Vec<ColAggAcc>,
    pub(super) num_groups: usize,
    pub(super) distinct: DistinctAggregateKeys,
    pub(super) needs_distinct_group_presence: bool,
}

pub(super) struct DistinctReductionMemory<'a> {
    pub(super) table: &'a mut MemoryReservation,
    pub(super) key: &'a mut MemoryReservation,
    pub(super) partial_columns: usize,
}

pub(super) struct AggBatchEval {
    /// Evaluated argument columns (length = `active_rows.len()` if filtered, else input batch len).
    pub(super) args: Vec<ColumnarValue>,
    /// Evaluated `ORDER BY` expressions for `ARRAY_AGG` / `STRING_AGG`.
    pub(super) order_vals: Vec<ColumnarValue>,
    /// Active input row indices passing `FILTER`, or `None` when all input rows are active.
    pub(super) active_rows: Option<Vec<usize>>,
}

impl AggBatchEval {
    pub(super) fn active_len(&self, total_rows: usize) -> usize {
        self.active_rows.as_ref().map_or(total_rows, Vec::len)
    }
}

impl HashAggTable {
    pub(super) fn new(group_types: &[DataType], aggs: &[VecAggSpec]) -> Self {
        Self {
            index: GroupIndex::new(KeyKind::for_types(group_types)),
            group_payload: 0,
            group_cols: group_types.iter().map(|&dt| GroupKeyCol::new(dt)).collect(),
            accs: aggs.iter().map(ColAggAcc::new).collect(),
            num_groups: 0,
            distinct: DistinctAggregateKeys::default(),
            needs_distinct_group_presence: false,
        }
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        let columns = self
            .group_cols
            .iter()
            .map(GroupKeyCol::fixed_memory_bytes)
            .chain(self.accs.iter().map(ColAggAcc::estimated_memory_bytes))
            .fold(0usize, usize::saturating_add);
        self.index
            .memory_bytes()
            .saturating_add(self.group_payload)
            .saturating_add(columns)
    }

    /// The group of `key`, if it has one.
    fn group_of(&self, key: KeyRef<'_>) -> Option<usize> {
        if self.group_cols.is_empty() {
            (self.num_groups != 0).then_some(0)
        } else {
            self.index.get(key)
        }
    }

    /// Group id of every row of `keys`, adding the missing groups with the values of `columns`.
    /// The caller has admitted the growth, or charges the table afterwards.
    pub(super) fn assign_groups(
        &mut self,
        columns: &[ArrayRef],
        keys: &BatchKeys,
    ) -> Result<Vec<usize>> {
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            return Ok(vec![0; keys.len()]);
        }
        let readers = columns
            .iter()
            .map(|column| ColumnReader::from_array(column.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let Self {
            index,
            group_cols,
            group_payload,
            accs,
            ..
        } = self;
        let mut gids = Vec::with_capacity(keys.len());
        index.assign(keys, &mut gids, |row| {
            for (column, reader) in group_cols.iter_mut().zip(&readers) {
                *group_payload += column.push_value(reader.get(row))?;
            }
            for acc in accs.iter_mut() {
                acc.push_empty_group();
            }
            Ok(())
        })?;
        self.num_groups = self.index.len();
        Ok(gids)
    }

    pub(super) fn ensure_ungrouped_slot(&mut self) {
        if self.num_groups == 0 {
            for acc in &mut self.accs {
                acc.push_empty_group();
            }
            self.num_groups = 1;
        }
    }

    pub(super) fn into_partial_batch(self, partial_schema: &SchemaRef) -> Result<ExecBatch> {
        let HashAggTable {
            index,
            group_cols,
            accs,
            num_groups,
            distinct,
            ..
        } = self;
        debug_assert!(distinct.is_empty());
        drop(index);
        let rb = if partial_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(partial_schema), num_groups)?
        } else {
            let mut cols = Vec::with_capacity(partial_schema.fields().len());
            for gcol in group_cols {
                cols.push(gcol.into_arrow_array());
            }
            for acc in accs {
                acc.append_partial_arrays(&mut cols);
            }
            RecordBatch::try_new(Arc::clone(partial_schema), cols)?
        };
        Ok(ExecBatch::new(rb))
    }

    pub(super) fn merge_partial_batch(
        &mut self,
        batch: &RecordBatch,
        res: &mut MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = batch.num_rows();
        if n == 0 {
            return Ok(());
        }
        let g = self.group_cols.len();
        let (row_keys, workspace) = replay_row_keys(batch, g, self.index.kind(), ctx)?;
        let mut col = g;
        let payload = self.accs.iter().try_fold(0usize, |total, acc| {
            Ok::<_, Error>(total.saturating_add(acc.incoming_partial_payload_bytes(
                batch,
                &mut col,
                &row_keys,
                |key| self.group_of(key),
            )?))
        })?;
        self.admit_groups(&batch.columns()[..g], &row_keys, payload, res)?;
        let gids = self.assign_groups(&batch.columns()[..g], &row_keys)?;
        drop((row_keys, workspace));
        let mut col_cursor = g;
        for acc in &mut self.accs {
            acc.merge_partial_columns(batch, &mut col_cursor, &gids)?;
        }
        let live = self.replay_live_bytes();
        debug_assert!(live <= res.reserved());
        res.shrink(res.reserved().saturating_sub(live));
        Ok(())
    }

    pub(super) fn update_distinct_query(
        &mut self,
        groups: &RecordBatch,
        evals: &mut [AggBatchEval],
        aggs: &[VecAggSpec],
        res: &mut MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = groups.num_rows();
        let (keys, scratch) =
            replay_row_keys(groups, groups.num_columns(), self.index.kind(), ctx)?;
        let mut payload = 0usize;
        for ((acc, spec), eval) in self.accs.iter().zip(aggs).zip(evals.iter()) {
            if spec.needs_distinct_set() {
                continue;
            }
            let active_n = eval.active_len(n);
            if active_n == 0 {
                continue;
            }
            match (acc, eval.args.as_slice()) {
                (
                    ColAggAcc::SumF64(sums)
                    | ColAggAcc::Avg {
                        float_sums: sums, ..
                    },
                    [arg],
                ) => {
                    if spec.kind == AggKind::Avg
                        && matches!(
                            arg.data_type(),
                            Some(DataType::Int32 | DataType::Int64 | DataType::UInt64)
                        )
                    {
                        continue;
                    }
                    let new = match &eval.active_rows {
                        None => keys
                            .new_keys(
                                |key| self.group_of(key).is_some_and(|gid| sums[gid].is_some()),
                                |row| columnar_is_valid(arg, row),
                            )
                            .count(),
                        Some(active) => {
                            let mut active_pos = vec![usize::MAX; n];
                            for (pos, &orig) in active.iter().enumerate() {
                                active_pos[orig] = pos;
                            }
                            keys.new_keys(
                                |key| self.group_of(key).is_some_and(|gid| sums[gid].is_some()),
                                |row| {
                                    let pos = active_pos[row];
                                    pos != usize::MAX && columnar_is_valid(arg, pos)
                                },
                            )
                            .count()
                        }
                    };
                    payload =
                        payload.saturating_add(new.saturating_mul(size_of::<ExactFloatSum>()));
                }
                (ColAggAcc::Variance(state), [arg]) => {
                    let mut active = vec![usize::MAX; n];
                    for pos in 0..active_n {
                        active[eval.active_rows.as_ref().map_or(pos, |rows| rows[pos])] = pos;
                    }
                    let new = keys.new_keys(
                        |key| {
                            self.group_of(key)
                                .is_some_and(|gid| state.groups[gid].is_some())
                        },
                        |row| active[row] != usize::MAX && columnar_is_valid(arg, active[row]),
                    );
                    payload = payload
                        .saturating_add(new.count().saturating_mul(size_of::<stat::Moments>()));
                }
                (ColAggAcc::Mode(_), [arg]) => {
                    for row in 0..active_n {
                        if columnar_is_valid(arg, row) {
                            payload = payload.saturating_add(stat::ModeState::entry_bytes(
                                columnar_payload_bytes(arg, row),
                            ));
                        }
                    }
                }
                (ColAggAcc::Min(_) | ColAggAcc::Max(_), [arg]) => {
                    for row in 0..active_n {
                        payload = payload.saturating_add(columnar_payload_bytes(arg, row));
                    }
                }
                (ColAggAcc::ArgMin(_) | ColAggAcc::ArgMax(_), [arg, key]) => {
                    for row in 0..active_n {
                        payload = payload
                            .saturating_add(columnar_payload_bytes(arg, row))
                            .saturating_add(columnar_payload_bytes(key, row));
                    }
                }
                (ColAggAcc::ArrayAgg(state), [arg]) => {
                    for row in 0..active_n {
                        let v_bytes = match arg.value_at(row) {
                            Ok(v) => crate::types::value_heap_bytes(&v),
                            Err(_) => columnar_payload_bytes(arg, row),
                        };
                        let mut ord_bytes = 0usize;
                        if !state.order_specs.is_empty() {
                            for ov in &eval.order_vals {
                                ord_bytes = ord_bytes
                                    .saturating_add(
                                        columnar_payload_bytes(ov, row).saturating_mul(2),
                                    )
                                    .saturating_add(24);
                            }
                            ord_bytes = ord_bytes
                                .saturating_add(v_bytes.saturating_mul(2))
                                .saturating_add(24);
                        }
                        payload = payload
                            .saturating_add(size_of::<ArrayAggEntry>())
                            .saturating_add(v_bytes)
                            .saturating_add(ord_bytes);
                    }
                }
                (ColAggAcc::StringAgg(state), [arg, sep]) => {
                    for row in 0..active_n {
                        let v_bytes = columnar_payload_bytes(arg, row);
                        let s_bytes = columnar_payload_bytes(sep, row);
                        let mut ord_bytes = 0usize;
                        if !state.order_specs.is_empty() {
                            for ov in &eval.order_vals {
                                ord_bytes = ord_bytes
                                    .saturating_add(
                                        columnar_payload_bytes(ov, row).saturating_mul(2),
                                    )
                                    .saturating_add(24);
                            }
                            ord_bytes = ord_bytes
                                .saturating_add(v_bytes.saturating_mul(2))
                                .saturating_add(24);
                        }
                        payload = payload
                            .saturating_add(size_of::<StringAggEntry>())
                            .saturating_add(v_bytes)
                            .saturating_add(s_bytes)
                            .saturating_add(ord_bytes);
                    }
                }
                _ => {}
            }
        }
        self.admit_groups(groups.columns(), &keys, payload, res)?;
        let gids = self.assign_groups(groups.columns(), &keys)?;
        drop((keys, scratch));
        if !self.needs_distinct_group_presence && aggs.iter().all(VecAggSpec::needs_distinct_set) {
            let mut row_contributed = vec![false; n];
            for eval in evals.iter() {
                let Some(arg) = eval.args.first() else {
                    continue;
                };
                match &eval.active_rows {
                    None => {
                        for (row, flag) in row_contributed.iter_mut().enumerate() {
                            if columnar_is_valid(arg, row) {
                                *flag = true;
                            }
                        }
                    }
                    Some(active) => {
                        for (pos, &orig) in active.iter().enumerate() {
                            if columnar_is_valid(arg, pos) {
                                row_contributed[orig] = true;
                            }
                        }
                    }
                }
            }
            self.needs_distinct_group_presence = row_contributed.into_iter().any(|c| !c);
        }
        for ((acc, spec), eval) in self.accs.iter_mut().zip(aggs).zip(evals.iter_mut()) {
            if !spec.needs_distinct_set() {
                let active_n = eval.active_len(n);
                if active_n == 0 {
                    continue;
                }
                let args = std::mem::take(&mut eval.args);
                let order_vals = std::mem::take(&mut eval.order_vals);
                match &eval.active_rows {
                    None => acc.update_batch(args, &order_vals, &gids, n)?,
                    Some(active) => {
                        let active_gids: Vec<usize> = active.iter().map(|&r| gids[r]).collect();
                        acc.update_batch(args, &order_vals, &active_gids, active_n)?;
                    }
                }
            }
        }
        let live = self.replay_live_bytes();
        debug_assert!(live <= res.reserved());
        res.shrink(res.reserved().saturating_sub(live));
        Ok(())
    }

    pub(super) fn reduce_distinct_key(
        &mut self,
        key: &[u8],
        admission: Option<DistinctReductionMemory<'_>>,
    ) -> Result<()> {
        let mut data = key;
        let group_bytes = read_u32(&mut data)? as usize;
        let mut encoded_group = read_slice(&mut data, group_bytes)?;
        let mut group = Vec::with_capacity(self.group_cols.len());
        for _ in &self.group_cols {
            group.push(Value::decode(&mut encoded_group)?);
        }
        if !encoded_group.is_empty() {
            return Err(Error::InvalidSchema(
                "invalid DISTINCT aggregate group key".into(),
            ));
        }
        let ordered_bytes = group.iter().fold(0usize, |bytes, value| {
            let width = match value {
                Value::VarChar(value) => ordered_view_bytes(value.as_bytes()),
                Value::VarBytes(value) => ordered_view_bytes(value),
                _ => 9,
            };
            bytes.saturating_add(width)
        });
        let mut ordered = Vec::with_capacity(ordered_bytes);
        for value in &group {
            encode_value_ordered(value, true, false, &mut ordered);
        }
        let index = read_u32(&mut data)? as usize;
        let Some(acc) = self.accs.get(index) else {
            return Err(Error::InvalidSchema(
                "DISTINCT aggregate index is out of bounds".into(),
            ));
        };
        // COUNT only needs the identity of the value. In particular, a wide
        // byte-view argument need not be decoded into another owned buffer.
        let value = if matches!(acc, ColAggAcc::Count(_)) {
            Value::Null
        } else {
            let value = Value::decode(&mut data)?;
            if !data.is_empty() || matches!(value, Value::Null) {
                return Err(Error::InvalidSchema(
                    "invalid DISTINCT aggregate argument".into(),
                ));
            }
            value
        };
        let key = match (self.index.kind(), group.as_slice()) {
            (KeyKind::Fixed, [value]) => KeyRef::from_value(value)?,
            _ => KeyRef::Bytes(&ordered),
        };
        let gid = self.group_of(key);
        let needs_float = match acc {
            ColAggAcc::SumF64(sums) => gid.is_none_or(|gid| sums[gid].is_none()),
            ColAggAcc::Avg { float_sums, .. } => {
                !matches!(value, Value::Int32(_) | Value::Int64(_) | Value::UInt64(_))
                    && gid.is_none_or(|gid| float_sums[gid].is_none())
            }
            _ => false,
        };
        if let Some(DistinctReductionMemory {
            table: res,
            key: scratch,
            partial_columns,
        }) = admission
        {
            let float_bytes = if needs_float {
                size_of::<ExactFloatSum>()
            } else {
                0
            };
            let mut growth = float_bytes;
            let mut retire = 0;
            let mut moved = 0;
            let mut group_payload = 0usize;
            if gid.is_none() {
                let fixed = self.replay_fixed_bytes(self.num_groups);
                let next = self.replay_fixed_bytes(self.num_groups + 1);
                if next > fixed {
                    growth = growth.saturating_add(next);
                    retire = fixed;
                }
                // The decoded group becomes owned table data. The arena copies its key.
                group_payload = group.iter().fold(0usize, |bytes, value| {
                    bytes.saturating_add(distinct_keys::value_payload_bytes(value))
                });
                moved = group_payload;
                growth =
                    growth.saturating_add(self.index.arena_growth(key.byte_len(), key.byte_len()));
            }
            // Leave enough memory to materialize the reduced table even if
            // the next unique key is rejected at the hard limit.
            growth = growth.saturating_add(partial_materialization_bytes(
                partial_columns,
                usize::from(gid.is_none()),
                group_payload.saturating_add(float_bytes),
                self.num_groups == 0,
            ));
            res.try_grow(growth)?;
            res.absorb(&mut scratch.split_off(moved));
            let gid = match gid {
                Some(gid) => gid,
                None => {
                    if !self.group_cols.is_empty() {
                        self.index.reserve(1, key.byte_len(), key.byte_len())?;
                        self.index.insert(key)?;
                    }
                    self.push_distinct_group(group)?
                }
            };
            self.accs[index].add_distinct_argument(gid, value)?;
            res.shrink(retire);
            return Ok(());
        }
        let gid =
            gid.ok_or_else(|| Error::InvalidSchema("DISTINCT aggregate group is missing".into()))?;
        self.accs[index].add_distinct_argument(gid, value)
    }

    fn push_distinct_group(&mut self, values: Vec<Value>) -> Result<usize> {
        let gid = self.num_groups;
        self.num_groups += 1;
        for (column, value) in self.group_cols.iter_mut().zip(values) {
            self.group_payload += column.push_value(value)?;
        }
        for acc in &mut self.accs {
            acc.push_empty_group();
        }
        Ok(gid)
    }

    /// Admit the growth of adding the missing groups of `row_keys`, then size the index for it.
    fn admit_groups(
        &mut self,
        columns: &[ArrayRef],
        row_keys: &BatchKeys,
        payload: usize,
        res: &mut MemoryReservation,
    ) -> Result<()> {
        let mut new_groups = 0usize;
        let mut key_bytes = 0usize;
        let mut widest = 0usize;
        let mut group_bytes = 0usize;
        for (row, key) in row_keys.new_keys(|key| self.group_of(key).is_some(), |_| true) {
            new_groups += 1;
            key_bytes = key_bytes.saturating_add(key.byte_len());
            widest = widest.max(key.byte_len());
            group_bytes = columns.iter().fold(group_bytes, |total, col| {
                total.saturating_add(spill_view_value(col.as_ref(), row).len())
            });
        }
        let fixed = self.replay_fixed_bytes(self.num_groups);
        let next_fixed = self.replay_fixed_bytes(self.num_groups.saturating_add(new_groups));
        // Keep room for the previous allocation during a geometric resize.
        let fixed_growth = if next_fixed > fixed { next_fixed } else { 0 };
        res.try_grow(
            fixed_growth
                .saturating_add(self.index.arena_growth(key_bytes, widest))
                .saturating_add(group_bytes)
                .saturating_add(payload),
        )?;
        if new_groups > 0 && !self.group_cols.is_empty() {
            self.index.reserve(new_groups, key_bytes, widest)?;
        }
        Ok(())
    }

    pub(super) fn replay_fixed_bytes(&self, groups: usize) -> usize {
        // The index, and one slot in each group/aggregate column. 64 bytes covers each
        // aggregate's fixed slot, including AVG and two-column ARG_MIN/ARG_MAX states.
        // Variable-width strings/bytes and float-sum boxes are charged as replay payload.
        let per_group = self
            .group_cols
            .len()
            .saturating_mul(24)
            .saturating_add(self.accs.len().saturating_mul(64));
        self.index
            .fixed_bytes(groups)
            .saturating_add(id_capacity(groups).saturating_mul(per_group))
    }

    /// Variable-length payload bytes of ordinary partials for groups `[start..end)`.
    pub(super) fn partial_payload_bytes_range(&self, start: usize, end: usize) -> usize {
        let groups = self.group_cols.iter().fold(0usize, |total, col| {
            total.saturating_add(col.payload_bytes_range(start, end))
        });
        self.accs.iter().fold(groups, |total, acc| {
            total.saturating_add(acc.payload_bytes_range(start, end))
        })
    }

    /// Materialize ordinary partials for groups `[start..end)` by reference, leaving the table
    /// intact.
    pub(super) fn partial_batch_range(
        &self,
        partial_schema: &SchemaRef,
        start: usize,
        end: usize,
    ) -> Result<ExecBatch> {
        debug_assert!(self.distinct.is_empty());
        let rb = if partial_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(partial_schema), end - start)?
        } else {
            let mut cols = Vec::with_capacity(partial_schema.fields().len());
            for gcol in &self.group_cols {
                cols.push(gcol.arrow_array_range(start, end));
            }
            for acc in &self.accs {
                acc.append_partial_arrays_range(start, end, &mut cols);
            }
            RecordBatch::try_new(Arc::clone(partial_schema), cols)?
        };
        Ok(ExecBatch::new(rb))
    }

    pub(super) fn replay_live_bytes(&self) -> usize {
        self.accs.iter().fold(
            self.replay_fixed_bytes(self.num_groups)
                .saturating_add(self.index.arena_bytes())
                .saturating_add(self.group_payload),
            |total, acc| total.saturating_add(acc.replay_payload_bytes()),
        )
    }

    pub(super) fn admit_replay_output(&self, res: &mut MemoryReservation) -> Result<usize> {
        let columns = self.group_cols.len().saturating_add(self.accs.len()).max(1);
        let mut payload = self.group_payload;
        let mut float_scratch = 0;
        for acc in &self.accs {
            match acc {
                ColAggAcc::Min(_)
                | ColAggAcc::Max(_)
                | ColAggAcc::ArgMin(_)
                | ColAggAcc::ArgMax(_) => {
                    payload = payload.saturating_add(acc.replay_payload_bytes());
                }
                ColAggAcc::SumF64(sums)
                | ColAggAcc::Avg {
                    float_sums: sums, ..
                } if sums.iter().any(Option::is_some) => {
                    float_scratch = float_scratch.max(size_of::<ExactFloatSum>());
                }
                _ => {}
            }
        }
        let output = columns
            .saturating_mul(384usize.saturating_add(self.num_groups.saturating_mul(64)))
            .saturating_add(payload.saturating_mul(3))
            .saturating_add(float_scratch);
        // Conversion discards the canonical keys before allocating Arrow arrays.
        res.try_grow(output.saturating_sub(self.index.arena_bytes()))?;
        Ok(output)
    }

    pub(super) fn finalize_to_spool(
        self,
        output_schema: &SchemaRef,
        output: &SpoolBuffer,
        mut replay_memory: Option<(&mut MemoryReservation, usize)>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if self.num_groups == 0 {
            return Ok(());
        }
        let HashAggTable {
            index,
            group_cols,
            accs,
            num_groups,
            distinct,
            ..
        } = self;
        debug_assert!(distinct.is_empty());
        drop(index);
        let mut output_memory = replay_memory
            .as_mut()
            .map(|(res, bytes)| res.split_off(*bytes));

        let full_batch = if output_schema.fields().is_empty() {
            zero_col_record_batch(Arc::clone(output_schema), num_groups)?
        } else {
            let mut cols = Vec::with_capacity(group_cols.len() + accs.len());
            for gcol in group_cols {
                cols.push(gcol.into_arrow_array());
            }
            for acc in accs {
                cols.push(acc.into_arrow_array()?);
            }
            RecordBatch::try_new(Arc::clone(output_schema), cols)?
        };

        if let Some((res, _)) = replay_memory {
            res.release_all();
        }
        if let Some(res) = &mut output_memory {
            let live = record_batch_memory_bytes(&full_batch);
            // Resize `output_memory` to the exact materialized output footprint without ever
            // releasing live coverage on failure (`F-009`).
            res.resize(live)?;
        }

        let chunk = ctx.target_batch_size().max(1);
        let byte_budget = ctx.op_context().chunk_budget_bytes(4);
        let total_rows = full_batch.num_rows();
        if total_rows <= chunk && record_batch_memory_bytes(&full_batch) <= byte_budget {
            let mut eb = ExecBatch::new(full_batch);
            if let Some(res) = output_memory {
                eb = eb.attach_reservation(res);
            }
            output.push_batch_checked(eb, ctx)?;
            return Ok(());
        }
        let full_eb = ExecBatch::new(full_batch);
        let sizer = BatchRowSizer::from_exec_batch(&full_eb);
        let mut offset = 0usize;
        while offset < total_rows {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (mut len, _) = sizer.next_chunk(offset, chunk, byte_budget);
            len = len.max(1);
            // Pre-admit each detached chunk before allocating its buffers (`F-009`).
            let (detached, chunk_res) = loop {
                let peak = full_eb.exact_detached_peak_bytes(offset, len);
                let mut res = ctx.reserve_memory("hash_agg_output_chunk");
                match res.try_grow(peak) {
                    Ok(_) => {
                        let d = full_eb.detach_rows(offset, len)?;
                        res.resize(exec_batch_memory_bytes(&d))?;
                        break (d, res);
                    }
                    Err(Error::MemoryLimitExceeded { .. }) if len > 1 => {
                        len = (len / 2).max(1);
                    }
                    Err(err) => return Err(err),
                }
            };
            output.push_batch_checked(detached.attach_reservation(chunk_res), ctx)?;
            offset += len;
        }
        drop(full_eb);
        drop(output_memory);
        Ok(())
    }

    pub(super) fn merge_from(&mut self, other: HashAggTable, ctx: &ExecContext<'_>) -> Result<()> {
        if other.num_groups == 0 {
            return Ok(());
        }
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.num_groups == 0 {
            *self = other;
            return Ok(());
        }
        let HashAggTable {
            mut index,
            mut group_cols,
            mut accs,
            num_groups,
            distinct,
            needs_distinct_group_presence,
            ..
        } = other;
        self.needs_distinct_group_presence |= needs_distinct_group_presence;
        self.distinct.merge_admitted(distinct, ctx)?;
        if self.group_cols.is_empty() {
            self.ensure_ungrouped_slot();
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(0, src_acc, 0)?;
            }
            return Ok(());
        }
        debug_assert_eq!(index.len(), num_groups);
        index.release_slots();
        for src_gid in 0..num_groups {
            if src_gid & 1023 == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (dst_gid, new) = self.index.insert(index.key(src_gid))?;
            if new {
                self.num_groups += 1;
                for (dst_col, src_col) in self.group_cols.iter_mut().zip(group_cols.iter_mut()) {
                    self.group_payload += dst_col.push_from(src_col, src_gid);
                }
                for acc in &mut self.accs {
                    acc.push_empty_group();
                }
            }
            for (dst_acc, src_acc) in self.accs.iter_mut().zip(accs.iter_mut()) {
                dst_acc.merge_group(dst_gid, src_acc, src_gid)?;
            }
        }
        Ok(())
    }
}

pub(super) fn aggregate_distinct_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "val",
        DataType::VarBytes.to_arrow_type(),
        false,
    )]))
}
