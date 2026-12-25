use super::*;

pub(super) fn build_partial_agg_schema(group_types: &[DataType], aggs: &[VecAggSpec]) -> SchemaRef {
    let mut fields = Vec::with_capacity(group_types.len() + aggs.len() * 4);
    for (i, dt) in group_types.iter().enumerate() {
        fields.push(Field::new(format!("g{i}"), dt.to_arrow_type(), true));
    }
    for (i, spec) in aggs.iter().enumerate() {
        match spec.kind {
            AggKind::CountStar | AggKind::Count => {
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::Int64.to_arrow_type(),
                    false,
                ));
            }
            AggKind::Sum => match spec.output_type {
                DataType::Int32 | DataType::Int64 => {
                    fields.push(Field::new(
                        format!("a{i}_shi"),
                        DataType::Int64.to_arrow_type(),
                        true,
                    ));
                    fields.push(Field::new(
                        format!("a{i}_slo"),
                        DataType::UInt64.to_arrow_type(),
                        false,
                    ));
                }
                DataType::UInt64 => {
                    fields.push(Field::new(
                        format!("a{i}_su64"),
                        DataType::UInt64.to_arrow_type(),
                        true,
                    ));
                }
                DataType::Float32 | DataType::Float64 => {
                    fields.push(Field::new(
                        format!("a{i}_sf64"),
                        DataType::VarBytes.to_arrow_type(),
                        true,
                    ));
                }
                other => {
                    fields.push(Field::new(format!("a{i}_s"), other.to_arrow_type(), true));
                }
            },
            AggKind::Avg => {
                fields.push(Field::new(
                    format!("a{i}_ihi"),
                    DataType::Int64.to_arrow_type(),
                    false,
                ));
                fields.push(Field::new(
                    format!("a{i}_ilo"),
                    DataType::UInt64.to_arrow_type(),
                    false,
                ));
                fields.push(Field::new(
                    format!("a{i}_f"),
                    DataType::VarBytes.to_arrow_type(),
                    true,
                ));
                fields.push(Field::new(
                    format!("a{i}_cnt"),
                    DataType::UInt64.to_arrow_type(),
                    false,
                ));
            }
            AggKind::Min | AggKind::Max => {
                fields.push(Field::new(
                    format!("a{i}_ext"),
                    spec.output_type.to_arrow_type(),
                    true,
                ));
            }
            AggKind::ArgMin | AggKind::ArgMax => {
                let key_ty = spec.key_type.unwrap_or(DataType::VarChar);
                fields.push(Field::new(
                    format!("a{i}_argkey"),
                    key_ty.to_arrow_type(),
                    true,
                ));
                fields.push(Field::new(
                    format!("a{i}_argval"),
                    spec.output_type.to_arrow_type(),
                    true,
                ));
            }
            AggKind::BitAnd | AggKind::BitOr | AggKind::BitXor => {
                fields.push(Field::new(
                    format!("a{i}_bits"),
                    spec.output_type.to_arrow_type(),
                    true,
                ));
            }
            AggKind::ArrayAgg | AggKind::StringAgg | AggKind::Variance { .. } | AggKind::Mode => {
                fields.push(Field::new(
                    format!("a{i}_bag"),
                    DataType::VarBytes.to_arrow_type(),
                    true,
                ));
            }
        }
    }
    Arc::new(Schema::new(fields))
}

impl GroupKeyCol {
    /// Slot bytes. [`HashAggTable::group_payload`] covers the strings.
    pub(super) fn fixed_memory_bytes(&self) -> usize {
        match self {
            Self::Bool(v) => v.capacity().saturating_mul(2),
            Self::Int32(v) => v.capacity().saturating_mul(8),
            Self::Float32(v) => v.capacity().saturating_mul(8),
            Self::Int64(v) | Self::Timestamp(v) => v.capacity().saturating_mul(16),
            Self::UInt64(v) => v.capacity().saturating_mul(16),
            Self::Float64(v) => v.capacity().saturating_mul(16),
            Self::VarChar(v) => v.capacity().saturating_mul(24),
            Self::VarBytes(v) => v.capacity().saturating_mul(24),
            Self::List(_, v) => v
                .capacity()
                .saturating_mul(std::mem::size_of::<Option<Value>>()),
        }
    }
}

impl ExtremeCol {
    fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::Bool(v) => v.capacity().saturating_mul(2),
            Self::Int32(v) => v.capacity().saturating_mul(8),
            Self::Float32(v) => v.capacity().saturating_mul(8),
            Self::Int64(v) | Self::Timestamp(v) => v.capacity().saturating_mul(16),
            Self::UInt64(v) => v.capacity().saturating_mul(16),
            Self::Float64(v) => v.capacity().saturating_mul(16),
            Self::VarChar(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter()
                    .map(|o| o.as_ref().map_or(0, String::capacity))
                    .sum::<usize>(),
            ),
            Self::VarBytes(v) => v.capacity().saturating_mul(24).saturating_add(
                v.iter()
                    .map(|o| o.as_ref().map_or(0, Vec::capacity))
                    .sum::<usize>(),
            ),
            Self::List(_, v) => v
                .capacity()
                .saturating_mul(std::mem::size_of::<Option<Value>>())
                .saturating_add(
                    v.iter()
                        .map(|o| o.as_ref().map_or(0, crate::types::value_heap_bytes))
                        .sum::<usize>(),
                ),
        }
    }
}

fn float_sum_partials(sums: &[Option<Box<ExactFloatSum>>]) -> ArrayRef {
    let block_size =
        aggregate_view_block_size(sums.iter().flatten().map(|_| size_of::<ExactFloatSum>()));
    let mut builder =
        BinaryViewBuilder::with_capacity(sums.len()).with_fixed_block_size(block_size);
    let mut buf = Vec::new();
    for sum in sums {
        if let Some(sum) = sum {
            sum.encode(&mut buf);
            builder.append_value(&buf);
        } else {
            builder.append_null();
        }
    }
    Arc::new(builder.finish())
}

fn merge_float_sum_partials(
    sums: &mut [Option<Box<ExactFloatSum>>],
    array: &dyn Array,
    gids: &[usize],
) -> Result<()> {
    let array = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
    for (row, &gid) in gids.iter().enumerate() {
        if array.is_valid(row) {
            let incoming = ExactFloatSum::decode(array.value(row))?;
            if let Some(sum) = &mut sums[gid] {
                sum.merge(&incoming);
            } else {
                sums[gid] = Some(Box::new(incoming));
            }
        }
    }
    Ok(())
}

impl ColAggAcc {
    pub(super) fn replay_payload_bytes(&self) -> usize {
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => sums
                .iter()
                .flatten()
                .count()
                .saturating_mul(size_of::<ExactFloatSum>()),
            Self::Min(e) | Self::Max(e) => e.replay_payload_bytes(),
            Self::ArgMin(s) | Self::ArgMax(s) => s
                .keys
                .replay_payload_bytes()
                .saturating_add(s.args.replay_payload_bytes()),
            Self::ArrayAgg(s) => s.total_bytes,
            Self::StringAgg(s) => s.total_bytes,
            Self::Variance(s) => s.payload_bytes_range(0, s.groups.len()),
            Self::Mode(s) => s.total_bytes,
            _ => 0,
        }
    }

    pub(super) fn incoming_partial_payload_bytes(
        &self,
        batch: &RecordBatch,
        col: &mut usize,
        row_keys: &BatchKeys,
        group_of: impl Fn(KeyRef<'_>) -> Option<usize>,
    ) -> Result<usize> {
        let start = *col;
        *col += match self {
            Self::SumI64 { .. } | Self::ArgMin(_) | Self::ArgMax(_) => 2,
            Self::Avg { .. } => 4,
            _ => 1,
        };
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => {
                let offset = if matches!(self, Self::Avg { .. }) {
                    2
                } else {
                    0
                };
                let partials = batch.column(start + offset);
                if partials.null_count() == partials.len() {
                    return Ok(0);
                }
                let needs_payload = row_keys.new_keys(
                    |key| group_of(key).is_some_and(|gid| sums[gid].is_some()),
                    |row| partials.is_valid(row),
                );
                Ok(needs_payload
                    .count()
                    .saturating_mul(size_of::<ExactFloatSum>()))
            }
            Self::Min(_) | Self::Max(_) => Ok((0..batch.num_rows()).fold(0usize, |total, row| {
                total.saturating_add(spill_view_value(batch.column(start).as_ref(), row).len())
            })),
            Self::ArgMin(_) | Self::ArgMax(_) => {
                Ok((0..batch.num_rows()).fold(0usize, |total, row| {
                    total
                        .saturating_add(spill_view_value(batch.column(start).as_ref(), row).len())
                        .saturating_add(
                            spill_view_value(batch.column(start + 1).as_ref(), row).len(),
                        )
                }))
            }
            Self::Variance(s) => {
                let partials = batch.column(start);
                let new = row_keys.new_keys(
                    |key| group_of(key).is_some_and(|gid| s.groups[gid].is_some()),
                    |row| partials.is_valid(row),
                );
                Ok(new.count().saturating_mul(size_of::<stat::Moments>()))
            }
            Self::ArrayAgg(_) | Self::StringAgg(_) | Self::Mode(_) => {
                let col_arr = batch.column(start);
                let mut total = 0usize;
                for row in 0..batch.num_rows() {
                    let raw = spill_view_value(col_arr.as_ref(), row);
                    if raw.len() >= 12 {
                        let stored = u64::from_le_bytes(raw[4..12].try_into().unwrap()) as usize;
                        total = total.saturating_add(stored);
                    }
                }
                Ok(total)
            }
            _ => Ok(0),
        }
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::CountStar(v) | Self::Count(v) => v.capacity().saturating_mul(8),
            Self::SumI64 { sums, seen } => sums
                .capacity()
                .saturating_mul(16)
                .saturating_add(seen.capacity()),
            Self::SumU64 { sums, seen } => sums
                .capacity()
                .saturating_mul(8)
                .saturating_add(seen.capacity()),
            Self::SumF64(sums) => sums
                .capacity()
                .saturating_mul(size_of::<Option<Box<ExactFloatSum>>>())
                .saturating_add(self.replay_payload_bytes()),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => int_sums
                .capacity()
                .saturating_mul(16)
                .saturating_add(
                    float_sums
                        .capacity()
                        .saturating_mul(size_of::<Option<Box<ExactFloatSum>>>()),
                )
                .saturating_add(counts.capacity().saturating_mul(8))
                .saturating_add(self.replay_payload_bytes()),
            Self::Min(e) | Self::Max(e) => e.estimated_memory_bytes(),
            Self::ArgMin(s) | Self::ArgMax(s) => s
                .keys
                .estimated_memory_bytes()
                .saturating_add(s.args.estimated_memory_bytes()),
            Self::ArrayAgg(s) => s
                .groups
                .capacity()
                .saturating_mul(size_of::<Option<Vec<ArrayAggEntry>>>())
                .saturating_add(s.group_bytes.capacity().saturating_mul(size_of::<usize>()))
                .saturating_add(s.total_bytes),
            Self::StringAgg(s) => s
                .groups
                .capacity()
                .saturating_mul(size_of::<Option<Vec<StringAggEntry>>>())
                .saturating_add(s.group_bytes.capacity().saturating_mul(size_of::<usize>()))
                .saturating_add(s.total_bytes),
            Self::Bits(s) => s.estimated_memory_bytes(),
            Self::Variance(s) => s.estimated_memory_bytes(),
            Self::Mode(s) => s
                .groups
                .capacity()
                .saturating_mul(size_of::<
                    std::collections::BTreeMap<crate::types::OrdValue, u64>,
                >())
                .saturating_add(s.group_bytes.capacity().saturating_mul(size_of::<usize>()))
                .saturating_add(s.total_bytes),
        }
    }

    /// Append partial arrays for groups `[start..end)` by reference (bounded spill conversion).
    pub(super) fn append_partial_arrays_range(
        &self,
        start: usize,
        end: usize,
        out: &mut Vec<ArrayRef>,
    ) {
        let split_i128 = |sums: &[i128]| {
            let mut his = Vec::with_capacity(sums.len());
            let mut los = Vec::with_capacity(sums.len());
            for &s in sums {
                his.push((s >> 64) as i64);
                los.push(s as u64);
            }
            (his, los)
        };
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                out.push(Arc::new(Int64Array::from(v[start..end].to_vec())));
            }
            Self::SumI64 { sums, seen } => {
                let seen = &seen[start..end];
                let (mut his, mut los) = split_i128(&sums[start..end]);
                for (row, &has) in seen.iter().enumerate() {
                    if !has {
                        his[row] = 0;
                        los[row] = 0;
                    }
                }
                let nulls = build_seen_nulls(seen);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), nulls)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen[start..end]);
                out.push(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(sums[start..end].to_vec()),
                    nulls,
                )));
            }
            Self::SumF64(sums) => out.push(float_sum_partials(&sums[start..end])),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let (his, los) = split_i128(&int_sums[start..end]);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), None)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
                out.push(float_sum_partials(&float_sums[start..end]));
                out.push(Arc::new(UInt64Array::new(
                    ScalarBuffer::from(counts[start..end].to_vec()),
                    None,
                )));
            }
            Self::Min(e) | Self::Max(e) => out.push(e.arrow_array_range(start, end)),
            Self::ArgMin(s) | Self::ArgMax(s) => {
                out.push(s.keys.arrow_array_range(start, end));
                out.push(s.args.arrow_array_range(start, end));
            }
            Self::ArrayAgg(s) => out.push(s.partial_array_range(start, end)),
            Self::StringAgg(s) => out.push(s.partial_array_range(start, end)),
            Self::Bits(s) => out.push(s.arrow_array_range(start, end)),
            Self::Variance(s) => out.push(s.partial_array_range(start, end)),
            Self::Mode(s) => out.push(s.partial_array_range(start, end)),
        }
    }

    /// Heap payload bytes of groups `[start..end)` (see [`Self::replay_payload_bytes`]).
    pub(super) fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        match self {
            Self::SumF64(sums)
            | Self::Avg {
                float_sums: sums, ..
            } => sums[start..end]
                .iter()
                .flatten()
                .count()
                .saturating_mul(size_of::<ExactFloatSum>()),
            Self::Min(e) | Self::Max(e) => e.payload_bytes_range(start, end),
            Self::ArgMin(s) | Self::ArgMax(s) => s
                .keys
                .payload_bytes_range(start, end)
                .saturating_add(s.args.payload_bytes_range(start, end)),
            Self::ArrayAgg(s) => s.group_bytes[start..end]
                .iter()
                .copied()
                .fold(0usize, usize::saturating_add),
            Self::StringAgg(s) => s.group_bytes[start..end]
                .iter()
                .copied()
                .fold(0usize, usize::saturating_add),
            Self::Variance(s) => s.payload_bytes_range(start, end),
            Self::Mode(s) => s.group_bytes[start..end]
                .iter()
                .copied()
                .fold(0usize, usize::saturating_add),
            _ => 0,
        }
    }

    pub(super) fn append_partial_arrays(self, out: &mut Vec<ArrayRef>) {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(v), None)));
            }
            Self::SumI64 { sums, seen } => {
                let n = sums.len();
                let mut his = Vec::with_capacity(n);
                let mut los = Vec::with_capacity(n);
                for (s, &has) in sums.into_iter().zip(seen.iter()) {
                    if has {
                        his.push((s >> 64) as i64);
                        los.push(s as u64);
                    } else {
                        his.push(0);
                        los.push(0);
                    }
                }
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), nulls)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
            }
            Self::SumU64 { sums, seen } => {
                let nulls = build_seen_nulls(&seen);
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(sums), nulls)));
            }
            Self::SumF64(sums) => out.push(float_sum_partials(&sums)),
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let mut his = Vec::with_capacity(int_sums.len());
                let mut los = Vec::with_capacity(int_sums.len());
                for s in int_sums {
                    his.push((s >> 64) as i64);
                    los.push(s as u64);
                }
                out.push(Arc::new(Int64Array::new(ScalarBuffer::from(his), None)));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(los), None)));
                out.push(float_sum_partials(&float_sums));
                out.push(Arc::new(UInt64Array::new(ScalarBuffer::from(counts), None)));
            }
            Self::Min(e) | Self::Max(e) => {
                out.push(e.into_arrow_array());
            }
            Self::ArgMin(s) | Self::ArgMax(s) => {
                out.push(s.keys.into_arrow_array());
                out.push(s.args.into_arrow_array());
            }
            Self::ArrayAgg(s) => out.push(s.partial_array_range(0, s.groups.len())),
            Self::StringAgg(s) => out.push(s.partial_array_range(0, s.groups.len())),
            Self::Bits(s) => out.push(s.into_arrow_array()),
            Self::Variance(s) => out.push(s.partial_array_range(0, s.groups.len())),
            Self::Mode(s) => out.push(s.partial_array_range(0, s.groups.len())),
        }
    }

    pub(super) fn merge_partial_columns(
        &mut self,
        batch: &RecordBatch,
        col_cursor: &mut usize,
        gids: &[usize],
    ) -> Result<()> {
        match self {
            Self::CountStar(v) | Self::Count(v) => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                *col_cursor += 1;
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    v[gid] += vals[i];
                }
            }
            Self::SumI64 { sums, seen } => {
                let hi = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let lo = batch
                    .column(*col_cursor + 1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 2;
                let hi_vals = hi.values();
                let lo_vals = lo.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if hi.is_null(i) {
                        continue;
                    }
                    let partial = ((hi_vals[i] as i128) << 64) | (lo_vals[i] as i128);
                    sums[gid] = sums[gid]
                        .checked_add(partial)
                        .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumU64 { sums, seen } => {
                let a = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 1;
                let vals = a.values();
                for (i, &gid) in gids.iter().enumerate() {
                    if a.is_null(i) {
                        continue;
                    }
                    sums[gid] = sums[gid]
                        .checked_add(vals[i])
                        .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                    seen[gid] = true;
                }
            }
            Self::SumF64(sums) => {
                merge_float_sum_partials(sums, batch.column(*col_cursor).as_ref(), gids)?;
                *col_cursor += 1;
            }
            Self::Avg {
                int_sums,
                float_sums,
                counts,
            } => {
                let hi = batch
                    .column(*col_cursor)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let lo = batch
                    .column(*col_cursor + 1)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let f = batch.column(*col_cursor + 2);
                let c = batch
                    .column(*col_cursor + 3)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                *col_cursor += 4;
                let hi_v = hi.values();
                let lo_v = lo.values();
                let c_v = c.values();
                merge_float_sum_partials(float_sums, f.as_ref(), gids)?;
                for (i, &gid) in gids.iter().enumerate() {
                    let isum = ((hi_v[i] as i128) << 64) | (lo_v[i] as i128);
                    int_sums[gid] += isum;
                    counts[gid] += c_v[i];
                }
            }
            Self::Min(ext) => {
                let a = batch.column(*col_cursor);
                *col_cursor += 1;
                ext.update_from_array(a.as_ref(), gids, true);
            }
            Self::Max(ext) => {
                let a = batch.column(*col_cursor);
                *col_cursor += 1;
                ext.update_from_array(a.as_ref(), gids, false);
            }
            Self::ArgMin(state) => {
                let k = batch.column(*col_cursor);
                let a = batch.column(*col_cursor + 1);
                *col_cursor += 2;
                state.update_from_arrays(a.as_ref(), k.as_ref(), gids, true);
            }
            Self::ArgMax(state) => {
                let k = batch.column(*col_cursor);
                let a = batch.column(*col_cursor + 1);
                *col_cursor += 2;
                state.update_from_arrays(a.as_ref(), k.as_ref(), gids, false);
            }
            Self::ArrayAgg(state) => {
                let bag = batch.column(*col_cursor);
                *col_cursor += 1;
                state.merge_partial_column(bag.as_ref(), gids)?;
            }
            Self::StringAgg(state) => {
                let bag = batch.column(*col_cursor);
                *col_cursor += 1;
                state.merge_partial_column(bag.as_ref(), gids)?;
            }
            Self::Bits(state) => {
                let bits = batch.column(*col_cursor);
                *col_cursor += 1;
                state.update_from_array(bits.as_ref(), gids)?;
            }
            Self::Variance(state) => {
                state.merge_partial_column(batch.column(*col_cursor).as_ref(), gids)?;
                *col_cursor += 1;
            }
            Self::Mode(state) => {
                state.merge_partial_column(batch.column(*col_cursor).as_ref(), gids)?;
                *col_cursor += 1;
            }
        }
        Ok(())
    }
}
