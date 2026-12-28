use super::*;
use crate::exec::udf::map_row;

pub struct HashAggLocal {
    pub(super) table: HashAggTable,
    pub(super) reservation: MemoryReservation,
    /// This worker's protected progress credit for DISTINCT aggregation (A1.2.4): enough for a
    /// single-row update and its drain. It is funded before the worker retains state and spent
    /// only when a single row is refused after the local state has been drained, so another
    /// worker holding the memory cannot starve this one. `None` until the first batch.
    pub(super) progress: Option<SpillWorkspace>,
}

/// Vectorized `HashAggregate` pipeline breaker with radix-partitioned partial-aggregate spill,
/// writing its finalized output into a [`SpoolBuffer`].
pub struct HashAggregateSink {
    group_by: Vec<VecExpr>,
    pub(super) group_types: Vec<DataType>,
    pub(super) aggs: Vec<VecAggSpec>,
    pub(super) output_schema: SchemaRef,
    group_schema: SchemaRef,
    pub(super) partial_schema: SchemaRef,
    pub(super) hasher: PartitionHasher,
    pub(super) spilled: AtomicBool,
    pub(super) partitioner: Mutex<Option<RadixPartitionWriter>>,
    distinct_schema: SchemaRef,
    distinct_part: Mutex<Option<RadixPartitionWriter>>,
    pub(super) global: Mutex<(HashAggTable, Option<MemoryReservation>)>,
    output: Arc<SpoolBuffer>,
}

#[cfg(test)]
std::thread_local! {
    static TEST_BEFORE_AGG_SPILL_CONVERT_HOOK: std::cell::RefCell<Option<Box<dyn FnMut()>>> =
        std::cell::RefCell::new(None);
}

#[cfg(test)]
pub(crate) fn set_test_before_agg_spill_convert_hook(hook: Option<Box<dyn FnMut()>>) {
    TEST_BEFORE_AGG_SPILL_CONVERT_HOOK.with(|slot| {
        *slot.borrow_mut() = hook;
    });
}

/// Largest range a drain converts without admitting memory for its scatter.
const MIN_ADMITTED_SCATTER_ROWS: usize = 256;

/// Bytes that let a radix writer gather and stage all `rows` of a `batch_bytes` batch: one copy
/// of the rows, the array headers of every partition, and the routing indices of one step.
fn scatter_workspace_bytes(batch_bytes: usize, rows: usize, partitions: usize) -> usize {
    batch_bytes
        .saturating_add(partitions.saturating_mul(2048))
        .saturating_add(rows.min(4096).saturating_mul(40))
}

impl HashAggregateSink {
    pub fn new(
        group_by: Vec<VecExpr>,
        group_types: Vec<DataType>,
        aggs: Vec<VecAggSpec>,
        output_schema: SchemaRef,
        output: Arc<SpoolBuffer>,
    ) -> Self {
        let global = HashAggTable::new(&group_types, &aggs);
        let partial_schema = build_partial_agg_schema(&group_types, &aggs);
        let group_schema = Arc::new(Schema::new(
            partial_schema.fields()[..group_types.len()].to_vec(),
        ));
        Self {
            group_by,
            group_types,
            aggs,
            output_schema,
            group_schema,
            partial_schema,
            hasher: PartitionHasher::random(),
            spilled: AtomicBool::new(false),
            partitioner: Mutex::new(None),
            distinct_schema: aggregate_distinct_schema(),
            distinct_part: Mutex::new(None),
            global: Mutex::new((global, None)),
            output,
        }
    }

    pub(super) fn spill_table_to_partitioner(
        &self,
        table: HashAggTable,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        self.write_ordinary_partials(table, memory, ctx)
    }

    /// Convert an ordinary (non-DISTINCT) group table into partial rows and scatter them into
    /// the radix partitioner while `memory` keeps every live table buffer charged (`F-009`).
    ///
    /// The whole table is converted at once when `table + partial materialization` fits (after
    /// flushing staged writer blocks); otherwise it is split into group ranges, pre-admitting
    /// each split's new vectors, and each range converts and writes under its own admitted
    /// workspace. Refusal of a single group's conversion is a hard `MemoryLimitExceeded`.
    pub(super) fn write_ordinary_partials(
        &self,
        mut table: HashAggTable,
        mut memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if table.num_groups == 0 {
            return Ok(());
        }
        check_aggregate_spill_cancellation(ctx)?;
        #[cfg(test)]
        TEST_BEFORE_AGG_SPILL_CONVERT_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook();
            }
        });
        let mut guard = self.partitioner.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let num_parts = choose_partition_count(budget);
        let pw = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.partial_schema),
                false,
                num_parts,
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_agg_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
            .with_compact_index()
        });
        // Only routing reads the keys. Route every group first, then free the whole index: it
        // becomes the workspace that conversion and the writer need when no other memory is
        // free. Two bytes per group replace its slots, so the charge covers both (`F-009`).
        table.index.release_slots();
        let part_ids = self.partition_ids(pw, &table);
        table.index = GroupIndex::new(table.index.kind());
        let ids_bytes = part_ids.capacity().saturating_mul(size_of::<u16>());
        let _ids_memory = memory.split_off(ids_bytes.min(memory.reserved()));
        let live = table.estimated_memory_bytes();

        let columns = self.partial_schema.fields().len();
        let n = table.num_groups;
        let materialize = partial_materialization_bytes(
            columns,
            n,
            table.partial_payload_bytes_range(0, n),
            true,
        );
        // The charge of the dropped index pays for the conversion first. Returning it to the
        // manager before asking again would let competing workers take it, and leave this drain
        // converting tiny ranges into tiny blocks.
        let needed = live.saturating_add(materialize);
        memory.shrink(memory.reserved().saturating_sub(needed));
        let missing = needed.saturating_sub(memory.reserved());
        let mut admitted = memory.try_grow(missing);
        if matches!(admitted, Err(Error::MemoryLimitExceeded { .. })) {
            pw.flush_all_staged(ctx.stats)?;
            admitted = memory.try_grow(missing);
            if matches!(admitted, Err(Error::MemoryLimitExceeded { .. })) {
                // This is the only nested spill lock. The DISTINCT write
                // path releases its lock before writing ordinary partials.
                if let Some(writer) = self.distinct_part.lock().unwrap().as_mut() {
                    check_aggregate_spill_cancellation(ctx)?;
                    writer.flush_all_staged(ctx.stats)?;
                }
                admitted = memory.try_grow(missing);
            }
        }
        match admitted {
            Ok(_) => {
                // Whole-table conversion moves accumulator vectors into Arrow buffers.
                let partial_batch = table.into_partial_batch(&self.partial_schema)?;
                self.scatter_partials(pw, partial_batch, &part_ids, memory, ctx)?;
            }
            Err(Error::MemoryLimitExceeded { .. }) if n > 1 => {
                // Bounded fallback: convert group ranges by reference while `memory` keeps the
                // intact table charged, so the extra peak is one admitted range (`F-009`). What
                // the index left is lent to the ranges and their writes when they are refused.
                let spare = memory.reserved().saturating_sub(live);
                let mut workspace = SpillWorkspace::new(&memory, "hash_agg_spill_workspace");
                workspace.fund_from(&mut memory, spare)?;
                let mut offset = 0usize;
                let mut chunk = n / 2;
                workspace.drain(|| -> Result<()> {
                    while offset < n {
                        check_aggregate_spill_cancellation(ctx)?;
                        let end = offset.saturating_add(chunk).min(n);
                        let range_bytes = partial_materialization_bytes(
                            columns,
                            end - offset,
                            table.partial_payload_bytes_range(offset, end),
                            true,
                        );
                        // A range also needs room for its scatter, or the writer falls back to
                        // single rows. Only a small range may go without.
                        let rows = end - offset;
                        let scatter_bytes = match rows > MIN_ADMITTED_SCATTER_ROWS {
                            true => scatter_workspace_bytes(range_bytes, rows, pw.num_partitions()),
                            false => 0,
                        };
                        let mut range_res = memory.sibling("hash_agg_spill_range");
                        match range_res.try_grow(range_bytes.saturating_add(scatter_bytes)) {
                            Ok(_) => {
                                let partial_batch =
                                    table.partial_batch_range(&self.partial_schema, offset, end)?;
                                let ids = &part_ids[offset..end];
                                self.scatter_partials(pw, partial_batch, ids, range_res, ctx)?;
                                offset = end;
                            }
                            // Earlier ranges may hold the memory as staged rows.
                            Err(Error::MemoryLimitExceeded { .. })
                                if pw.flush_all_staged(ctx.stats)? => {}
                            Err(Error::MemoryLimitExceeded { .. }) if end - offset > 1 => {
                                chunk = ((end - offset) / 2).max(1);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Ok(())
                })?;
                workspace.release();
                drop(table);
                drop(memory);
            }
            Err(error) => return Err(error),
        }
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }

    /// Partition of every group of `table`.
    fn partition_ids(&self, pw: &RadixPartitionWriter, table: &HashAggTable) -> Vec<u16> {
        let p_count = pw.num_partitions();
        let Some(&key_type) = self.group_types.first() else {
            return vec![self.hasher.partition_of(&[], p_count) as u16; table.num_groups];
        };
        let mut typed = Vec::with_capacity(9);
        (0..table.num_groups)
            .map(|gid| {
                let key = table.index.key(gid);
                let bytes = key.canonical(key_type, &mut typed);
                self.hasher.partition_of(bytes, p_count) as u16
            })
            .collect()
    }

    /// Scatter materialized partials into the radix writer. `res` covers `partial_batch`
    /// and any retired table bytes, and the caller charges `part_ids`; spare coverage up to the writer's scratch need
    /// is lent to the writer and the rest returns to the manager first.
    fn scatter_partials(
        &self,
        pw: &mut RadixPartitionWriter,
        partial_batch: ExecBatch,
        part_ids: &[u16],
        mut res: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        check_aggregate_spill_cancellation(ctx)?;
        let live = exec_batch_memory_bytes(&partial_batch);
        debug_assert!(live <= res.reserved());
        let max_row = (0..partial_batch.num_rows())
            .map(|row| spill_gather_row_bytes(&partial_batch.batch, row).saturating_add(8))
            .max()
            .unwrap_or_default();
        let write_bytes = spill_write_row_headroom(partial_batch.num_columns(), max_row)
            .max(spill_schema_bytes(&self.partial_schema));
        let rows = partial_batch.num_rows();
        let index_bytes = rows.saturating_mul(size_of::<BlockIndexEntry>());
        // Writing one row comes first. Then lend retired table capacity to the scatter, so that
        // it can stage whole partitions while competing workers hold the rest. Index entries for
        // blocks of single rows come last, because a funded scatter writes few blocks.
        let spare = res.reserved().saturating_sub(live);
        let mut workspace = res.split_off(spare.min(write_bytes));
        let spare = spare - workspace.reserved();
        let gather = scatter_workspace_bytes(live, rows, pw.num_partitions()).min(spare);
        let mut lent = SpillWorkspace::new(&res, "hash_agg_scatter");
        lent.fund_from(&mut res, gather)?;
        workspace.absorb(&mut res.split_off((spare - gather).min(index_bytes)));
        res.shrink(res.reserved().saturating_sub(live));
        lent.drain(|| {
            pw.write_batch_by_partitions_with_workspace(
                &partial_batch,
                part_ids,
                ctx.stats,
                workspace,
            )
        })?;
        lent.release();
        drop(partial_batch);
        drop(res);
        Ok(())
    }

    fn has_distinct_keys(&self) -> bool {
        self.aggs.iter().any(VecAggSpec::needs_distinct_set)
    }

    /// Whether spilling `local` would release its charge. A global aggregate without
    /// DISTINCT keeps one group that the partitioner cannot take.
    fn relievable(&self, local: &HashAggLocal) -> bool {
        local.table.num_groups != 0 && (!self.group_by.is_empty() || self.has_distinct_keys())
    }

    fn spill_distinct_keys(
        &self,
        keys: DistinctAggregateKeys,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut guard = self.distinct_part.lock().unwrap();
        let budget = ctx.memory_manager().spill_trigger_bytes();
        let writer = guard.get_or_insert_with(|| {
            RadixPartitionWriter::new(
                Arc::clone(&self.distinct_schema),
                false,
                choose_partition_count(budget),
                ctx.query_id(),
                Arc::clone(ctx.spill_manager()),
                ctx.reserve_memory("hash_agg_distinct_part"),
                budget / 2,
            )
            .with_coalesced_blocks()
            .with_compact_index()
        });
        keys.spill(writer, &self.distinct_schema, self.hasher, ctx)?;
        self.spilled.store(true, AtomicOrdering::Release);
        Ok(())
    }

    fn spill_distinct_local(
        &self,
        mut table: HashAggTable,
        memory: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let keys = std::mem::take(&mut table.distinct);
        if !table.needs_distinct_group_presence
            && self.aggs.iter().all(VecAggSpec::needs_distinct_set)
        {
            // These groups are established by their distinct contributions.
            // Retire the neutral table before the argument stream allocates.
            drop(table);
            drop(memory);
            return self.spill_distinct_keys(keys, ctx);
        }
        self.spill_distinct_keys(keys, ctx)?;
        self.write_ordinary_partials(table, memory, ctx)
    }

    /// Spill this worker's table on its protected progress credit. Every
    /// mandatory drain can start at the hard limit, so its first key chunk
    /// must not depend on free memory.
    fn drain_distinct_local(&self, local: &mut HashAggLocal, ctx: &ExecContext<'_>) -> Result<()> {
        Self::with_distinct_progress(local, ctx, |local| {
            let table = std::mem::replace(
                &mut local.table,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let memory =
                std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
            self.spill_distinct_local(table, memory, ctx)
        })
    }

    /// Fund this worker's DISTINCT progress credit for `batch` before retaining anything from
    /// it: a single-row update (group key, accumulators, the encoded DISTINCT key and bucket
    /// growth) plus the radix write that drains it. When the local table holds the memory, it
    /// is drained first. Refusal after that is terminal and nothing from `batch` is retained.
    fn fund_distinct_progress(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let max_row = spill_gather_max_row_bytes(&batch.batch);
        let required = max_row
            .saturating_mul(4)
            .saturating_add(1024)
            .max(distinct_progress_base_bytes(ctx));
        let progress = local.progress.get_or_insert_with(|| {
            SpillWorkspace::new(&local.reservation, "hash_agg_distinct_progress")
        });
        let target = required.max(progress.required_bytes());
        if progress.protected_bytes() >= target || progress.ensure(target)? {
            return Ok(());
        }
        if local.table.num_groups != 0 {
            self.drain_distinct_local(local, ctx)?;
            if local.progress.as_mut().unwrap().ensure(target)? {
                return Ok(());
            }
        }
        Err(distinct_progress_refusal(
            "hash_agg_distinct_progress",
            target,
            ctx,
        ))
    }

    /// Run `step` with this worker's progress credit lent to its refused admissions, then
    /// restore the credit from free memory where possible (a debt still held is repaid when the
    /// local state drains).
    fn with_distinct_progress<T>(
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
        step: impl FnOnce(&mut HashAggLocal) -> Result<T>,
    ) -> Result<T> {
        let Some(mut progress) = local.progress.take() else {
            return step(local);
        };
        let result =
            use_distinct_progress(&mut progress, "hash_agg_distinct_progress", ctx, || {
                step(local)
            });
        local.progress = Some(progress);
        result
    }

    fn consume_distinct_batch(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "distinct_consume");
        self.fund_distinct_progress(batch, local, ctx)?;
        let mut start = 0;
        let mut chunk = AGG_REPLAY_ROWS;
        // Set once a single row has been refused with nothing left to drain locally: the next
        // attempt of that row runs on the protected progress credit.
        let mut protected_retry = false;
        while start < batch.num_rows() {
            check_aggregate_spill_cancellation(ctx)?;
            let rows = chunk.min(batch.num_rows() - start);
            let input = batch.batch.slice(start, rows);
            let group_columns = self
                .group_by
                .iter()
                .zip(&self.group_types)
                .map(|(expr, &ty)| {
                    expr.eval(&input, ctx.params)
                        .map_err(|e| map_row(e, |i| start + i))?
                        .into_array(rows, ty)
                })
                .collect::<Result<Vec<_>>>()?;
            let groups = if group_columns.is_empty() {
                zero_col_record_batch(Arc::clone(&self.group_schema), rows)?
            } else {
                RecordBatch::try_new(Arc::clone(&self.group_schema), group_columns)?
            };
            let mut evals = self
                .aggs
                .iter()
                .map(|spec| -> Result<AggBatchEval> {
                    let (active_rows, eval_batch) = match &spec.filter {
                        Some(flt) => {
                            let mask = flt
                                .eval_bool_mask(&input, ctx.params)
                                .map_err(|e| map_row(e, |i| start + i))?;
                            let true_cnt = mask.true_count();
                            if true_cnt == 0 {
                                return Ok(AggBatchEval {
                                    args: Vec::new(),
                                    order_vals: Vec::new(),
                                    active_rows: Some(Vec::new()),
                                });
                            }
                            if true_cnt == rows {
                                (None, None)
                            } else {
                                let indices: Vec<usize> =
                                    (0..rows).filter(|&i| mask.value(i)).collect();
                                let filtered = filter_record_batch(&input, &mask)?;
                                (Some(indices), Some(filtered))
                            }
                        }
                        None => (None, None),
                    };
                    let target_batch = eval_batch.as_ref().unwrap_or(&input);
                    let active_n = target_batch.num_rows();
                    let eval = |expr: &VecExpr| {
                        expr.eval(target_batch, ctx.params).map_err(|e| {
                            map_row(e, |i| {
                                start + active_rows.as_ref().map_or(i, |indices| indices[i])
                            })
                        })
                    };
                    let mut args = Vec::with_capacity(spec.args.len());
                    for (arg_idx, expr) in spec.args.iter().enumerate() {
                        let arg = eval(expr)?;
                        let arg = if (spec.distinct
                            && matches!(
                                spec.kind,
                                AggKind::Sum | AggKind::BitXor | AggKind::Variance { .. }
                            )
                            && arg_idx == 0)
                            || (matches!(spec.kind, AggKind::Min | AggKind::Max) && arg_idx == 0)
                        {
                            ColumnarValue::Array(arg.into_array(active_n, spec.output_type)?)
                        } else if matches!(spec.kind, AggKind::ArgMin | AggKind::ArgMax) {
                            let target_dt = if arg_idx == 0 {
                                spec.output_type
                            } else {
                                spec.key_type.unwrap_or(DataType::VarChar)
                            };
                            ColumnarValue::Array(arg.into_array(active_n, target_dt)?)
                        } else {
                            arg
                        };
                        args.push(arg);
                    }
                    let order_vals = spec
                        .order_by
                        .iter()
                        .map(|o| eval(&o.expr))
                        .collect::<Result<Vec<_>>>()?;
                    Ok(AggBatchEval {
                        args,
                        order_vals,
                        active_rows,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let mut update = |local: &mut HashAggLocal| {
                local.table.update_distinct_query(
                    &groups,
                    &mut evals,
                    &self.aggs,
                    &mut local.reservation,
                    ctx,
                )
            };
            let updated = if protected_retry {
                Self::with_distinct_progress(local, ctx, update)
            } else {
                update(local)
            };
            if let Err(error) = updated {
                // Retrying the chunk would evaluate the expressions again,
                // duplicating native calls even if the second attempt succeeds.
                if !matches!(error, Error::MemoryLimitExceeded { .. })
                    || self.group_by.iter().any(VecExpr::has_udf)
                    || self.aggs.iter().any(|a| {
                        a.filter.as_ref().is_some_and(VecExpr::has_udf)
                            || a.args.iter().any(VecExpr::has_udf)
                            || a.order_by.iter().any(|o| o.expr.has_udf())
                    })
                {
                    return Err(error);
                }
                if local.table.num_groups != 0 {
                    self.drain_distinct_local(local, ctx)?;
                } else if rows > 1 {
                    chunk = rows.div_ceil(2);
                } else if !protected_retry {
                    protected_retry = true;
                } else {
                    return Err(error);
                }
                continue;
            }
            protected_retry = false;
            for (index, eval) in evals.iter().enumerate() {
                if !self.aggs[index].needs_distinct_set() {
                    continue;
                }
                let Some(arg) = eval.args.first() else {
                    continue;
                };
                let index_u32 = u32::try_from(index)
                    .map_err(|_| Error::Unsupported("too many DISTINCT aggregates".into()))?;
                let active_n = eval.active_len(rows);
                for pos in 0..active_n {
                    if !columnar_is_valid(arg, pos) {
                        continue;
                    }
                    let group_row = eval.active_rows.as_ref().map_or(pos, |v| v[pos]);
                    let insert = |local: &mut HashAggLocal| {
                        let (key, memory) = encode_distinct_key(
                            groups.columns(),
                            arg,
                            &self.aggs[index],
                            index_u32,
                            group_row,
                            pos,
                            ctx,
                        )?;
                        local.table.distinct.insert_owned(key, memory, ctx)
                    };
                    match insert(local) {
                        Ok(true) => {}
                        Ok(false) | Err(Error::MemoryLimitExceeded { .. }) => {
                            // Drain, then insert the singleton on the protected credit: the
                            // first key of an empty set must not depend on free memory.
                            let inserted = Self::with_distinct_progress(local, ctx, |local| {
                                self.drain_distinct_local(local, ctx)?;
                                insert(local)
                            })?;
                            debug_assert!(inserted, "an empty DISTINCT set accepts the first key");
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            start += rows;
            let manager = ctx.memory_manager();
            if manager.should_spill() {
                self.drain_distinct_local(local, ctx)?;
            }
        }
        Ok(())
    }

    fn combine_distinct_local(&self, mut local: HashAggLocal, ctx: &ExecContext<'_>) -> Result<()> {
        if self.spilled.load(AtomicOrdering::Acquire) {
            return self.spill_distinct_local(local.table, local.reservation, ctx);
        }
        let mut guard = self.global.lock().unwrap();
        let (table, global_memory) = &mut *guard;
        if ctx.is_cancelled() {
            *table = HashAggTable::new(&self.group_types, &self.aggs);
            global_memory.take();
            return Err(Error::Cancelled);
        }
        let memory = global_memory.get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
        let scratch = if table.num_groups == 0 || local.table.num_groups == 0 {
            0
        } else {
            // Both inputs remain alive through a potential vector/hash resize.
            table
                .replay_fixed_bytes(table.num_groups.saturating_add(local.table.num_groups))
                .saturating_add(table.index.arena_merge_growth(&local.table.index))
        };
        let already_reserved = memory.reserved();
        let admitted = !ctx.memory_manager().should_spill()
            && memory.try_grow(scratch).is_ok()
            && table.distinct.admit_merge(&local.table.distinct).is_ok();
        if !admitted {
            memory.resize(already_reserved)?;
            let drained =
                std::mem::replace(table, HashAggTable::new(&self.group_types, &self.aggs));
            let memory = global_memory.take().unwrap();
            drop(guard);
            self.spill_distinct_local(drained, memory, ctx)?;
            return self.spill_distinct_local(local.table, local.reservation, ctx);
        }
        let result = table.merge_from(local.table, ctx);
        if result.is_err() {
            *table = HashAggTable::new(&self.group_types, &self.aggs);
            global_memory.take();
            return result;
        }
        memory.absorb(&mut local.reservation);
        let live = table.replay_live_bytes();
        debug_assert!(live <= memory.reserved());
        memory.shrink(memory.reserved().saturating_sub(live));
        Ok(())
    }

    fn distinct_reduction_scratch(&self, key: &[u8]) -> Result<usize> {
        let mut data = key;
        let group_bytes = read_u32(&mut data)? as usize;
        read_slice(&mut data, group_bytes)?;
        let index = read_u32(&mut data)? as usize;
        let spec = self
            .aggs
            .get(index)
            .filter(|spec| spec.needs_distinct_set())
            .ok_or_else(|| Error::InvalidSchema("invalid DISTINCT aggregate index".into()))?;
        Ok(
            distinct_ordered_key_bytes(group_bytes, self.group_types.len())
                .saturating_add(group_bytes)
                .saturating_add(self.group_types.len().saturating_mul(size_of::<Value>()))
                .saturating_add(if spec.kind == AggKind::Count {
                    0
                } else {
                    data.len()
                }),
        )
    }

    fn admit_in_memory_distinct_reduction(
        &self,
        table: &HashAggTable,
        ctx: &ExecContext<'_>,
    ) -> Result<MemoryReservation> {
        let mut scratch = 0;
        for (i, key) in table.distinct.iter().enumerate() {
            if i.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                check_aggregate_spill_cancellation(ctx)?;
            }
            scratch = scratch.max(self.distinct_reduction_scratch(key)?);
        }
        let float_specs = self
            .aggs
            .iter()
            .filter(|spec| spec.needs_distinct_set() && spec.output_type == DataType::Float64)
            .count();
        let float_bytes = float_specs
            .saturating_mul(table.num_groups)
            .saturating_mul(size_of::<ExactFloatSum>());
        let mut memory = ctx.reserve_memory("hash_agg_distinct_reduce");
        memory.try_grow(scratch.saturating_add(float_bytes))?;
        Ok(memory)
    }

    fn replay_distinct_keys(&self, ctx: &ExecContext<'_>) -> Result<()> {
        let writer = self.distinct_part.lock().unwrap().take();
        let Some(writer) = writer else {
            return Ok(());
        };
        check_aggregate_spill_cancellation(ctx)?;
        let mut stack: Vec<_> = writer
            .finish(ctx.stats)?
            .into_iter()
            .flatten()
            .rev()
            .map(|reader| (AggregateSpillDepth::Radix(0), reader))
            .collect();
        while let Some((depth, reader)) = stack.pop() {
            check_aggregate_spill_cancellation(ctx)?;
            // Ordinary partials from the previous distinct partition must not
            // compete with the next partition's disk reads and dedup table.
            if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
                writer.flush_all_staged(ctx.stats)?;
            }
            let mut keys = DistinctAggregateKeys::default();
            let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                let values = batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap();
                for row in 0..values.len() {
                    if row.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                        check_aggregate_spill_cancellation(ctx)?;
                    }
                    keys.insert(values.value(row), ctx)?;
                }
                Ok((keys.len(), keys.reserved()))
            })?;
            if let AggregateReplay::Split(error) = replay {
                let table_memory = keys.into_memory(ctx);
                stack.extend(aggregate_spill_children(
                    &reader,
                    &self.distinct_schema,
                    AggregateSpillKey::EncodedValue,
                    self.hasher,
                    depth,
                    error,
                    table_memory,
                    ctx,
                )?);
                continue;
            }
            drop(reader);
            self.reduce_spilled_distinct_keys(keys, ctx)?;
        }
        Ok(())
    }

    fn reduce_spilled_distinct_keys(
        &self,
        keys: DistinctAggregateKeys,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let (keys, mut key_memory) = keys.into_keys(ctx);
        let mut table = HashAggTable::new(&self.group_types, &self.aggs);
        let mut memory = ctx.reserve_memory("hash_agg_distinct_reduce");
        let partial_columns = self.partial_schema.fields().len();
        for (index, key) in keys.enumerate() {
            if index.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                check_aggregate_spill_cancellation(ctx)?;
            }
            let bytes = self.distinct_reduction_scratch(&key)?;
            let mut scratch = ctx.reserve_memory("hash_agg_distinct_reduce_key");
            let apply = |table: &mut HashAggTable,
                         memory: &mut MemoryReservation,
                         scratch: &mut MemoryReservation| {
                scratch.resize(bytes)?;
                table.reduce_distinct_key(
                    &key,
                    Some(DistinctReductionMemory {
                        table: memory,
                        key: scratch,
                        partial_columns,
                    }),
                )
            };
            if let Err(error) = apply(&mut table, &mut memory, &mut scratch) {
                if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                    return Err(error);
                }
                scratch.release_all();
                if table.num_groups > 0 {
                    self.write_ordinary_partials(table, memory, ctx)?;
                    table = HashAggTable::new(&self.group_types, &self.aggs);
                    memory = ctx.reserve_memory("hash_agg_distinct_reduce");
                }
                if let Err(error) = apply(&mut table, &mut memory, &mut scratch) {
                    if !matches!(error, Error::MemoryLimitExceeded { .. }) {
                        return Err(error);
                    }
                    scratch.release_all();
                    check_aggregate_spill_cancellation(ctx)?;
                    if let Some(writer) = self.partitioner.lock().unwrap().as_mut() {
                        writer.flush_all_staged(ctx.stats)?;
                    }
                    apply(&mut table, &mut memory, &mut scratch)?;
                }
            }
            let bytes = key.capacity();
            drop(key);
            key_memory.shrink(bytes);
            drop(scratch);
            let manager = ctx.memory_manager();
            if memory.reserved() >= manager.spill_trigger_bytes() / 4 {
                self.write_ordinary_partials(table, memory, ctx)?;
                table = HashAggTable::new(&self.group_types, &self.aggs);
                memory = ctx.reserve_memory("hash_agg_distinct_reduce");
            }
        }
        drop(key_memory);
        self.write_ordinary_partials(table, memory, ctx)
    }

    fn validate_config(&self) -> Result<()> {
        if self.group_by.len() != self.group_types.len() {
            return Err(Error::InvalidSchema(format!(
                "HashAggregateSink group_by count ({}) does not match group_types count ({})",
                self.group_by.len(),
                self.group_types.len()
            )));
        }
        let expected_fields = self.group_by.len() + self.aggs.len();
        if self.output_schema.fields().len() != expected_fields {
            return Err(Error::InvalidSchema(format!(
                "HashAggregateSink output_schema has {} fields, expected {} ({} group_by + {} aggs)",
                self.output_schema.fields().len(),
                expected_fields,
                self.group_by.len(),
                self.aggs.len()
            )));
        }
        for (idx, spec) in self.aggs.iter().enumerate() {
            let expected_arity = match spec.kind {
                AggKind::CountStar => 0,
                AggKind::ArgMin | AggKind::ArgMax | AggKind::StringAgg => 2,
                _ => 1,
            };
            if spec.args.len() != expected_arity {
                return Err(Error::InvalidSchema(format!(
                    "HashAggregateSink aggregate {idx} ({:?}) expects {expected_arity} argument(s), got {}",
                    spec.kind,
                    spec.args.len()
                )));
            }
            let valid_output_type = match spec.kind {
                AggKind::CountStar | AggKind::Count => spec.output_type == DataType::Int64,
                AggKind::Sum => matches!(
                    spec.output_type,
                    DataType::Int64 | DataType::UInt64 | DataType::Float64
                ),
                AggKind::Avg | AggKind::Variance { .. } => spec.output_type == DataType::Float64,
                AggKind::ArrayAgg => spec.output_type.is_list(),
                AggKind::StringAgg => spec.output_type == DataType::VarChar,
                AggKind::Min | AggKind::Max | AggKind::ArgMin | AggKind::ArgMax | AggKind::Mode => {
                    true
                }
                AggKind::BitAnd | AggKind::BitOr | AggKind::BitXor => {
                    crate::sql::types::is_bitwise_integer(spec.output_type)
                }
            };
            if !valid_output_type {
                return Err(Error::InvalidSchema(format!(
                    "HashAggregateSink aggregate {idx} ({:?}) has unsupported output_type {:?}",
                    spec.kind, spec.output_type
                )));
            }
        }
        Ok(())
    }
}

impl HashAggregateSink {
    /// Aggregate one byte-bounded slice of an ordinary (non-DISTINCT) input batch, then spill
    /// the local table if it no longer fits (`F-009`).
    fn consume_ordinary_chunk(
        &self,
        batch: &ExecBatch,
        local: &mut HashAggLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let n = batch.num_rows();
        let gids: Vec<usize> = if self.group_by.is_empty() {
            local.table.ensure_ungrouped_slot();
            Vec::new()
        } else {
            let columns = self
                .group_by
                .iter()
                .zip(&self.group_types)
                .map(|(expr, &ty)| expr.eval(&batch.batch, ctx.params)?.into_array(n, ty))
                .collect::<Result<Vec<_>>>()?;
            let keys = BatchKeys::new(local.table.index.kind(), &columns, n)?;
            local.table.assign_groups(&columns, &keys)?
        };

        for (spec, acc) in self.aggs.iter().zip(local.table.accs.iter_mut()) {
            let mut selection = None;
            let (filtered_batch, active_gids) = match &spec.filter {
                Some(flt) => {
                    let mask = flt.eval_bool_mask(&batch.batch, ctx.params)?;
                    let true_cnt = mask.true_count();
                    if true_cnt == 0 {
                        continue;
                    }
                    if true_cnt == n {
                        (None, None)
                    } else {
                        let fb = filter_record_batch(&batch.batch, &mask)?;
                        let ag = if self.group_by.is_empty() {
                            None
                        } else {
                            Some(
                                (0..n)
                                    .filter(|&i| mask.value(i))
                                    .map(|i| gids[i])
                                    .collect::<Vec<usize>>(),
                            )
                        };
                        selection = Some(mask);
                        (Some(fb), ag)
                    }
                }
                None => (None, None),
            };
            let target_batch = filtered_batch.as_ref().unwrap_or(&batch.batch);
            let active_n = target_batch.num_rows();
            let eval = |expr: &VecExpr| {
                expr.eval(target_batch, ctx.params).map_err(|e| {
                    map_row(e, |i| {
                        selection
                            .as_ref()
                            .map_or(i, |mask| mask.values().set_indices().nth(i).unwrap())
                    })
                })
            };
            let arg_vals = spec.args.iter().map(eval).collect::<Result<Vec<_>>>()?;
            let order_vals = spec
                .order_by
                .iter()
                .map(|o| eval(&o.expr))
                .collect::<Result<Vec<_>>>()?;
            if !self.group_by.is_empty() || !acc.update_ungrouped(&arg_vals, active_n)? {
                let zeros;
                let use_gids = if self.group_by.is_empty() {
                    zeros = vec![0usize; active_n];
                    &zeros
                } else {
                    active_gids.as_deref().unwrap_or(&gids)
                };
                acc.update_batch(arg_vals, &order_vals, use_gids, active_n)?;
            }
        }

        // Check memory pressure and flush partial aggregates to radix partitions if needed,
        // keeping `local.reservation` alive across conversion (`F-009`).
        let est = local.table.estimated_memory_bytes();
        let over_budget = match local.reservation.resize(est) {
            Ok(MemoryPressure::Ok) => {
                !self.group_by.is_empty() && est > local.reservation.available_bytes()
            }
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget {
            if !self.group_by.is_empty() && local.table.num_groups > 0 {
                let drained = std::mem::replace(
                    &mut local.table,
                    HashAggTable::new(&self.group_types, &self.aggs),
                );
                let drained_res =
                    std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
                self.spill_table_to_partitioner(drained, drained_res, ctx)?;
            } else {
                local.reservation.resize(est)?;
            }
        }

        Ok(())
    }
}

impl PipelineSink for HashAggregateSink {
    type LocalState = HashAggLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        self.validate_config()?;
        let reservation = ctx.reserve_memory("hash_agg_local");
        // Fund the DISTINCT progress credit before any worker retains state, so a worker
        // that starts late cannot find every byte already held by its siblings.
        let progress = if self.has_distinct_keys() {
            Some(init_distinct_progress(
                &reservation,
                "hash_agg_distinct_progress",
                0,
                ctx,
            )?)
        } else {
            None
        };
        Ok(HashAggLocal {
            table: HashAggTable::new(&self.group_types, &self.aggs),
            reservation,
            progress,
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
        if batch.weights.is_some() {
            return Err(Error::Unsupported(
                "HashAggregateSink does not support weighted Z-set batches".into(),
            ));
        }
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "consume");
        let n = batch.num_rows();
        if n == 0 {
            return Ok(true);
        }

        if self.has_distinct_keys() {
            self.consume_distinct_batch(&batch, local, ctx)?;
            return Ok(true);
        }

        // Group state can grow by a multiple of the input (e.g. MIN and MAX each copy a string),
        // so a wide batch is aggregated in byte-bounded slices: no worker's table can jump far
        // past the spill trigger between checks and leave no headroom to convert it (`F-009`).
        // Each row can also start a group, whose exact sums are far larger than the row.
        let budget = ctx.op_context().chunk_budget_bytes(32);
        let state_bytes = match self.group_by.is_empty() {
            true => 0,
            false => self.aggs.iter().map(group_state_bytes).sum::<usize>(),
        };
        let max_rows = budget.checked_div(state_bytes).unwrap_or(n);
        let sizer = BatchRowSizer::from_exec_batch(&batch);
        let mut offset = 0usize;
        while offset < n {
            let (rows, _) = sizer.next_chunk(offset, max_rows, budget);
            if rows == n {
                self.consume_ordinary_chunk(&batch, local, ctx)?;
            } else {
                self.consume_ordinary_chunk(&batch.slice(offset, rows), local, ctx)
                    .map_err(|e| map_row(e, |i| offset + i))?;
            }
            offset += rows;
        }
        Ok(true)
    }

    /// The local table's charge, when spilling it releases that charge: any grouped table,
    /// and a global aggregate's DISTINCT keys.
    fn relievable_bytes(&self, local: &Self::LocalState) -> usize {
        if self.relievable(local) {
            local.reservation.reserved()
        } else {
            0
        }
    }

    /// Spill this worker's table to the shared partitioner, as `consume` does when its own
    /// growth is refused, so another operator or worker of this query can admit its batch.
    fn relieve_pressure(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<usize> {
        if !self.relievable(local) {
            return Ok(0);
        }
        let _scope = crate::exec::spill::workspace::admission_scope("hash_agg", "relief");
        let released = local.reservation.reserved();
        if self.has_distinct_keys() {
            self.drain_distinct_local(local, ctx)?;
        } else {
            let drained = std::mem::replace(
                &mut local.table,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let drained_res =
                std::mem::replace(&mut local.reservation, ctx.reserve_memory("hash_agg_local"));
            self.spill_table_to_partitioner(drained, drained_res, ctx)?;
        }
        Ok(released)
    }

    fn combine(&self, mut local: Self::LocalState, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        if ctx.is_cancelled() {
            let mut g = self.global.lock().unwrap();
            g.0 = HashAggTable::new(&self.group_types, &self.aggs);
            g.1.take();
            return Err(Error::Cancelled);
        }
        if self.has_distinct_keys() {
            return self.combine_distinct_local(local, ctx);
        }
        if !self.group_by.is_empty() && self.spilled.load(AtomicOrdering::Acquire) {
            self.spill_table_to_partitioner(local.table, local.reservation, ctx)?;
            return Ok(());
        }

        let mut global_guard = self.global.lock().unwrap();
        if ctx.is_cancelled() {
            global_guard.0 = HashAggTable::new(&self.group_types, &self.aggs);
            global_guard.1.take();
            return Err(Error::Cancelled);
        }
        if let Err(err) = global_guard.0.merge_from(local.table, ctx) {
            if matches!(err, Error::Cancelled) {
                global_guard.0 = HashAggTable::new(&self.group_types, &self.aggs);
                global_guard.1.take();
            }
            return Err(err);
        }

        let est = global_guard.0.estimated_memory_bytes();
        let res = global_guard
            .1
            .get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
        // Transfer local reservation into global atomically before resizing (`F-009`).
        res.absorb(&mut local.reservation);
        let over_budget = match res.resize(est) {
            // Leave room under the hard cap to materialize the output alongside this table.
            Ok(MemoryPressure::Ok) => est > res.available_bytes(),
            Ok(MemoryPressure::ShouldSpill) | Err(_) => true,
        };
        if over_budget && !self.group_by.is_empty() && global_guard.0.num_groups > 0 {
            let drained = std::mem::replace(
                &mut global_guard.0,
                HashAggTable::new(&self.group_types, &self.aggs),
            );
            let drained_res = global_guard
                .1
                .take()
                .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
            drop(global_guard);
            self.spill_table_to_partitioner(drained, drained_res, ctx)?;
        }
        Ok(())
    }

    fn finalize(&self, ctx: &ExecContext<'_>) -> Result<()> {
        self.validate_config()?;
        let (mut global, mut global_res) = {
            let mut guard = self.global.lock().unwrap();
            std::mem::replace(
                &mut *guard,
                (HashAggTable::new(&self.group_types, &self.aggs), None),
            )
        };
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }

        if self.has_distinct_keys() && !self.spilled.load(AtomicOrdering::Acquire) {
            match self.admit_in_memory_distinct_reduction(&global, ctx) {
                Ok(mut reduction_memory) => {
                    let keys = std::mem::take(&mut global.distinct);
                    let (keys, mut key_memory) = keys.into_keys(ctx);
                    for (index, key) in keys.enumerate() {
                        if index.is_multiple_of(AGG_SPILL_CANCEL_ROWS) {
                            check_aggregate_spill_cancellation(ctx)?;
                        }
                        global.reduce_distinct_key(&key, None)?;
                        let bytes = key.capacity();
                        drop(key);
                        key_memory.shrink(bytes);
                    }
                    drop(key_memory);
                    if global.num_groups != 0 {
                        let memory =
                            global_res.get_or_insert_with(|| ctx.reserve_memory("hash_agg_global"));
                        memory.absorb(&mut reduction_memory);
                        memory.resize(global.replay_live_bytes())?;
                        match global.admit_replay_output(memory) {
                            Ok(bytes) => {
                                global.finalize_to_spool(
                                    &self.output_schema,
                                    &self.output,
                                    Some((memory, bytes)),
                                    ctx,
                                )?;
                                return self.output.seal_checked(ctx);
                            }
                            Err(Error::MemoryLimitExceeded { .. }) => {
                                // Keys have been deduplicated across all workers. The
                                // populated subtotal columns can now spill together.
                                self.write_ordinary_partials(
                                    std::mem::replace(
                                        &mut global,
                                        HashAggTable::new(&self.group_types, &self.aggs),
                                    ),
                                    global_res
                                        .take()
                                        .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global")),
                                    ctx,
                                )?;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    self.spill_distinct_local(
                        std::mem::replace(
                            &mut global,
                            HashAggTable::new(&self.group_types, &self.aggs),
                        ),
                        global_res
                            .take()
                            .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global")),
                        ctx,
                    )?;
                }
                Err(error) => return Err(error),
            }
        }

        if self.spilled.load(AtomicOrdering::Acquire) {
            if self.has_distinct_keys() {
                let memory = global_res
                    .take()
                    .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
                self.spill_distinct_local(global, memory, ctx)?;
                self.replay_distinct_keys(ctx)?;
                if !self.group_by.is_empty() {
                    self.output.spill_output();
                }
            } else {
                let memory = global_res
                    .take()
                    .unwrap_or_else(|| ctx.reserve_memory("hash_agg_global"));
                self.spill_table_to_partitioner(global, memory, ctx)?;
            }
            let pw = self.partitioner.lock().unwrap().take();
            let parts = match pw {
                Some(w) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            let mut stack: Vec<_> = parts
                .into_iter()
                .flatten()
                .rev()
                .map(|r| (AggregateSpillDepth::Radix(0), r))
                .collect();

            while let Some((depth, reader)) = stack.pop() {
                check_aggregate_spill_cancellation(ctx)?;
                let mut table = HashAggTable::new(&self.group_types, &self.aggs);
                let mut res = ctx.reserve_memory("hash_agg_part_merge");
                let replay = replay_aggregate_partition(&reader, depth, ctx, |batch| {
                    aggregate_replay_chunks(batch, ctx, |chunk| {
                        table.merge_partial_batch(&chunk.batch, &mut res, ctx)
                    })?;
                    Ok((table.num_groups, res.reserved()))
                })?;
                let error = match replay {
                    AggregateReplay::Split(error) => error,
                    AggregateReplay::Complete => match table.admit_replay_output(&mut res) {
                        Ok(bytes) => {
                            drop(reader);
                            table.finalize_to_spool(
                                &self.output_schema,
                                &self.output,
                                Some((&mut res, bytes)),
                                ctx,
                            )?;
                            continue;
                        }
                        Err(error) => Some(error),
                    },
                };
                drop(table);
                stack.extend(aggregate_spill_children(
                    &reader,
                    &self.partial_schema,
                    AggregateSpillKey::Columns(self.group_types.len()),
                    self.hasher,
                    depth,
                    error,
                    res,
                    ctx,
                )?);
            }

            check_aggregate_spill_cancellation(ctx)?;
            self.output.seal_checked(ctx)?;
            return Ok(());
        }

        // Pure in-memory fast path.
        // Ungrouped aggregate on empty input must still produce 1 row (e.g. COUNT(*) = 0).
        if self.group_by.is_empty() && global.num_groups == 0 {
            global.ensure_ungrouped_slot();
        }
        if global.num_groups == 0 {
            drop(global_res);
            self.output.seal_checked(ctx)?;
            return Ok(());
        }
        let handoff = global_res.as_mut().map(|r| {
            let bytes = r.reserved();
            (r, bytes)
        });
        global.finalize_to_spool(&self.output_schema, &self.output, handoff, ctx)?;
        drop(global_res);
        self.output.seal_checked(ctx)?;
        Ok(())
    }
}

// =========================================================================
// Unified Z-Set DistinctSink (Covers both SELECT DISTINCT and EXCEPT)
// =========================================================================
