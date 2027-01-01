use super::*;
use crate::exec::stop;

#[derive(Debug, Clone)]
pub(super) enum ScanColSource {
    User {
        col_idx: usize,
        default_val: Value,
        data_type: DataType,
    },
    UnusedRowId,
}

#[derive(Debug, Clone)]
pub(super) enum LinearOpSpec {
    TableFunc {
        input: StreamId,
        op: TableFuncOp,
    },
    Scan {
        table_id: TableId,
        cols: Vec<ScanColSource>,
        output_schema: SchemaRef,
        pushed_filter: Option<VecExpr>,
    },
    Empty,
    Values,
    Filter {
        input: StreamId,
        predicate: VecExpr,
    },
    Project {
        input: StreamId,
        exprs: Vec<VecExpr>,
        output_types: Vec<DataType>,
        output_schema: SchemaRef,
    },
    UnionAll {
        inputs: Vec<StreamId>,
        output_schema: SchemaRef,
    },
    Negate {
        input: StreamId,
    },
}

/// Lock-free stateless evaluator for pure linear, non-cascading circuits (`OptimisticLinear`).
///
/// Evaluates a transaction's base-table `ExecBatch` deltas outside `circuit_lock` so concurrent
/// group-commit transactions can run in parallel. Each delta is processed in bounded chunks
/// through the shared [`eval_stateless_batch`]; once the live intermediate bytes exceed the
/// optimistic budget the caller falls back to exact, spill-capable evaluation (`F-007`).
#[derive(Clone)]
pub struct LinearCircuitEval {
    pub(super) ops: Vec<LinearOpSpec>,
    pub(super) root: StreamId,
    pub(super) output_schema: SchemaRef,
    pub(super) spill: Arc<SpillManager>,
    pub(super) target_batch_size: usize,
    pub(super) target_batch_bytes: usize,
    /// Live intermediate bytes the optimistic path may hold (the output spine's RAM budget).
    pub(super) optimistic_budget_bytes: usize,
}

impl std::fmt::Debug for LinearCircuitEval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinearCircuitEval")
            .field("ops", &self.ops)
            .field("root", &self.root)
            .field("output_schema", &self.output_schema)
            .field("optimistic_budget_bytes", &self.optimistic_budget_bytes)
            .finish_non_exhaustive()
    }
}

/// Result of [`LinearCircuitEval::eval_table_deltas`].
#[derive(Debug)]
pub enum LinearEvalOutcome {
    /// The deltas produce no output rows.
    Empty,
    /// The whole output delta, charged.
    Output(ExecBatch),
    /// The step exceeds the optimistic budget or the memory limit: evaluate it exactly.
    NeedsExactFallback,
}

impl LinearCircuitEval {
    /// Returns [`Error::Cancelled`] soon after `cancelled` is set.
    pub fn eval_table_deltas(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        memory: &Arc<MemoryManager>,
        cancelled: &AtomicBool,
    ) -> Result<LinearEvalOutcome> {
        match crate::stack::charging(Some(Arc::clone(memory)), || {
            self.eval_streams(table_deltas, memory, cancelled)
        }) {
            Ok(outcome) => Ok(outcome),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(LinearEvalOutcome::NeedsExactFallback),
            Err(err) => Err(err),
        }
    }

    fn eval_streams(
        &self,
        table_deltas: &HashMap<TableId, ExecBatch>,
        memory: &Arc<MemoryManager>,
        cancelled: &AtomicBool,
    ) -> Result<LinearEvalOutcome> {
        let op_ctx = OpContext::from_engine(
            memory,
            &self.spill,
            None,
            cancelled,
            self.target_batch_size,
            self.target_batch_bytes,
            0,
        );
        let mut remaining_refs = vec![0u32; self.ops.len()];
        for op in &self.ops {
            for &s in linear_op_inputs(op) {
                remaining_refs[s.0] += 1;
            }
        }

        // Each stream is a list of bounded chunks. Chunks shared by several consumers are
        // cheap handle clones; a stream's chunks drop once its last consumer has run.
        let mut streams: Vec<Vec<ExecBatch>> = vec![Vec::new(); self.ops.len()];
        let mut stream_bytes = vec![0usize; self.ops.len()];
        let mut live_bytes = 0usize;
        let mut skip_project = false;
        for (idx, op) in self.ops.iter().enumerate() {
            if skip_project {
                skip_project = false;
                continue;
            }
            // Only a private adjacent projection can consume the filter
            // directly. Shared streams retain the original shape.
            let mut projected = None;
            if remaining_refs[idx] == 1
                && StreamId(idx) != self.root
                && matches!(
                    op,
                    LinearOpSpec::Scan {
                        pushed_filter: Some(_),
                        ..
                    } | LinearOpSpec::Filter { .. }
                )
                && let Some(LinearOpSpec::Project {
                    input,
                    exprs,
                    output_types,
                    output_schema,
                }) = self.ops.get(idx + 1)
                && input.0 == idx
                && let Some(cols) = crate::exec::selection::passthrough(exprs, output_types)
            {
                projected = Some((cols, output_schema));
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if crate::exec::profile::reference() {
                projected = None;
            }
            let projection = projected.as_ref().map(|(cols, s)| (cols.as_slice(), *s));
            let mut out: Vec<ExecBatch> = Vec::new();
            let mut out_bytes = 0usize;
            let mut push = |eb: ExecBatch| -> Result<()> {
                if eb.is_empty() {
                    return Ok(());
                }
                out_bytes = out_bytes.saturating_add(exec_batch_memory_bytes(&eb));
                if live_bytes.saturating_add(out_bytes) > self.optimistic_budget_bytes {
                    return Err(Error::MemoryLimitExceeded {
                        requested: live_bytes.saturating_add(out_bytes),
                        limit: self.optimistic_budget_bytes,
                        scope: memory.scope(),
                    });
                }
                out.push(eb);
                Ok(())
            };
            let step = match op {
                LinearOpSpec::Scan {
                    table_id,
                    cols,
                    output_schema,
                    pushed_filter,
                } => {
                    if let Some(td) = table_deltas.get(table_id).filter(|td| !td.is_empty()) {
                        for_each_bounded_slice(td, &op_ctx, |chunk| {
                            let scanned = eval_scan_batch(&chunk, cols, output_schema)?;
                            drop(chunk);
                            match pushed_filter {
                                Some(pred) => eval_stateless_batch(
                                    StatelessStep::Filter(pred, projection),
                                    scanned,
                                    &op_ctx,
                                    &mut push,
                                ),
                                None => push(scanned),
                            }
                        })?;
                    }
                    None
                }
                LinearOpSpec::Empty | LinearOpSpec::Values => None,
                LinearOpSpec::TableFunc { op, .. } => Some(StatelessStep::TableFunc(op)),
                LinearOpSpec::Filter { predicate, .. } => {
                    Some(StatelessStep::Filter(predicate, projection))
                }
                LinearOpSpec::Project {
                    exprs,
                    output_types,
                    output_schema,
                    ..
                } => Some(StatelessStep::Project {
                    exprs,
                    output_types,
                    output_schema,
                }),
                LinearOpSpec::Negate { .. } => Some(StatelessStep::Negate),
                LinearOpSpec::UnionAll { output_schema, .. } => {
                    Some(StatelessStep::Align(output_schema))
                }
            };
            if let Some(step) = step {
                for &inp in linear_op_inputs(op) {
                    for chunk in &streams[inp.0] {
                        eval_stateless_batch(step, chunk.clone(), &op_ctx, &mut push)?;
                    }
                }
            }
            drop(push);
            live_bytes = live_bytes.saturating_add(out_bytes);
            skip_project = projection.is_some();
            let dst = idx + usize::from(skip_project);
            streams[dst] = out;
            stream_bytes[dst] = out_bytes;
            for &c_sid in linear_op_inputs(op) {
                if c_sid != self.root && remaining_refs[c_sid.0] > 0 {
                    remaining_refs[c_sid.0] -= 1;
                    if remaining_refs[c_sid.0] == 0 {
                        streams[c_sid.0] = Vec::new();
                        live_bytes = live_bytes.saturating_sub(stream_bytes[c_sid.0]);
                        stream_bytes[c_sid.0] = 0;
                    }
                }
            }
        }
        let mut root = std::mem::take(&mut streams[self.root.0]);
        drop(streams);
        match root.len() {
            0 => Ok(LinearEvalOutcome::Empty),
            1 => Ok(LinearEvalOutcome::Output(root.pop().unwrap())),
            _ => Ok(LinearEvalOutcome::Output(concat_charged(
                root,
                &self.output_schema,
                &op_ctx,
            )?)),
        }
    }

    #[inline]
    pub fn output_schema(&self) -> &SchemaRef {
        &self.output_schema
    }
}

fn linear_op_inputs(op: &LinearOpSpec) -> &[StreamId] {
    match op {
        LinearOpSpec::TableFunc { input, .. }
        | LinearOpSpec::Filter { input, .. }
        | LinearOpSpec::Project { input, .. }
        | LinearOpSpec::Negate { input } => std::slice::from_ref(input),
        LinearOpSpec::UnionAll { inputs, .. } => inputs.as_slice(),
        LinearOpSpec::Scan { .. } | LinearOpSpec::Empty | LinearOpSpec::Values => &[],
    }
}

/// Concatenate weighted chunks into one charged batch, admitting the copy before building it.
fn concat_charged(
    chunks: Vec<ExecBatch>,
    output_schema: &SchemaRef,
    op_ctx: &OpContext<'_>,
) -> Result<ExecBatch> {
    let _scope = admission_scope("dbsp_circuit", "linear_union");
    let total_rows: usize = chunks.iter().map(ExecBatch::num_rows).sum();
    let est = chunks
        .iter()
        .map(logical_exec_batch_bytes)
        .fold(0usize, usize::saturating_add)
        .saturating_add(total_rows.saturating_mul(size_of::<i64>()))
        .max(64);
    let mut res = op_ctx.reserve_spine("linear_eval_union");
    res.try_grow(est)?;
    let mut weights: Vec<i64> = Vec::with_capacity(total_rows);
    for eb in &chunks {
        match eb.weights_slice() {
            Some(ws) => weights.extend_from_slice(ws),
            None => weights.resize(weights.len() + eb.num_rows(), 1),
        }
    }
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), total_rows)?
    } else {
        let rbs: Vec<RecordBatch> = chunks.iter().map(|eb| eb.batch.clone()).collect();
        let c = stop::concat_batches(output_schema, &rbs)?;
        compact_owned_byte_view_record_batch(c)?
    };
    drop(chunks);
    let combined = ExecBatch::with_weights(rb, Int64Array::from(weights))?;
    res.resize(exec_batch_memory_bytes(&combined))?;
    Ok(combined.attach_reservation(res))
}

/// Project a base-table delta into the scan's output columns. Columns alias the delta; only
/// defaults for columns added after the write are new.
pub(super) fn eval_scan_batch(
    table_delta: &ExecBatch,
    cols: &[ScanColSource],
    output_schema: &SchemaRef,
) -> Result<ExecBatch> {
    let n = table_delta.num_rows();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols.len());
        for col in cols {
            match col {
                ScanColSource::User {
                    col_idx,
                    default_val,
                    data_type,
                } => {
                    if *col_idx < table_delta.batch.num_columns() {
                        arrays.push(Arc::clone(table_delta.batch.column(*col_idx)));
                    } else {
                        arrays.push(value_to_array(default_val, *data_type, n)?);
                    }
                }
                ScanColSource::UnusedRowId => {
                    arrays.push(new_null_array(&ArrowDataType::UInt64, n));
                }
            }
        }
        RecordBatch::try_new(Arc::clone(output_schema), arrays)?
    };
    Ok(table_delta.clone().into_projected(rb))
}

/// One stateless Z-set step (`F-004`, `F-007`). Shared by optimistic linear evaluation,
/// prepared steps, and empty-state initialization.
#[derive(Clone, Copy)]
pub(super) enum StatelessStep<'a> {
    TableFunc(&'a TableFuncOp),
    Filter(&'a VecExpr, Option<(&'a [usize], &'a SchemaRef)>),
    Project {
        exprs: &'a [VecExpr],
        output_types: &'a [DataType],
        output_schema: &'a SchemaRef,
    },
    Negate,
    /// `UNION ALL` branch alignment to the union's output schema.
    Align(&'a SchemaRef),
}

/// Conservative per-row output byte estimate (value + validity bitmap slack) for fixed-width types.
/// Returns `None` for variable-width types that require bounded output admission probing.
fn fixed_width_row_bytes(dt: DataType) -> Option<usize> {
    match dt {
        DataType::Bool => Some(2),
        DataType::Int32 | DataType::Float32 => Some(5),
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => Some(9),
        DataType::VarChar | DataType::VarBytes | DataType::List { .. } => None,
    }
}

/// Evaluate one stateless step over `batch`, emitting bounded, charged outputs.
///
/// Every new buffer is admitted before (or, for variable-width computed projections with multiple
/// rows, sized from a one-row probe of only the variable-width computed columns and corrected right
/// after) it is built; fixed-width computed columns (including fixed-width UDFs) are sized directly
/// from types and validity buffers without probing row 0 (NU-21). A refusal propagates as
/// `MemoryLimitExceeded`, never as an uncharged fallthrough.
pub(super) fn eval_stateless_batch(
    step: StatelessStep<'_>,
    batch: ExecBatch,
    op_ctx: &OpContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let _scope = admission_scope("dbsp_circuit", "stateless");
    op_ctx.check_cancelled()?;
    crate::panics::point();
    let n = batch.num_rows();
    if n == 0 {
        return Ok(());
    }
    match step {
        StatelessStep::TableFunc(op) => {
            let rows = op_ctx
                .target_batch_size
                .min(op_ctx.chunk_budget_bytes(4) / 32)
                .max(1);
            let mut work = op_ctx.reserve_spine("dbsp_table_func");
            work.try_grow(rows.saturating_mul(32))?;
            op.expand(batch, &[], rows, || op_ctx.is_cancelled(), &mut |out| {
                let mut res = op_ctx.reserve_spine("dbsp_table_func_output");
                res.try_grow(exec_batch_memory_bytes(&out))?;
                emit(out.attach_reservation(res))?;
                Ok(true)
            })?;
            Ok(())
        }
        StatelessStep::Filter(predicate, projection) => {
            let out = crate::exec::selection::filter_project(
                &batch,
                std::slice::from_ref(predicate),
                projection,
                &[],
                op_ctx,
                ReservationKind::Spine,
                crate::exec::selection::FreshOutput::Charged,
            )?;
            drop(batch);
            if out.is_empty() { Ok(()) } else { emit(out) }
        }
        StatelessStep::Project {
            exprs,
            output_types,
            output_schema,
        } => {
            let eval = |sub: &RecordBatch| -> Result<RecordBatch> {
                if output_schema.fields().is_empty() {
                    return zero_col_record_batch(Arc::clone(output_schema), sub.num_rows());
                }
                let mut cols: Vec<ArrayRef> = Vec::with_capacity(exprs.len());
                for (expr, &dt) in exprs.iter().zip(output_types) {
                    cols.push(expr.eval(sub, &[])?.into_array(sub.num_rows(), dt)?);
                }
                Ok(RecordBatch::try_new(Arc::clone(output_schema), cols)?)
            };
            if exprs.iter().all(|e| matches!(e, VecExpr::Column { .. })) {
                // Pure column passthrough: no new buffers.
                let rb = eval(&batch.batch)?;
                return emit(batch.into_projected(rb));
            }
            // Size fixed-width computed columns directly from their types + validity buffers so
            // fixed-width UDFs are never evaluated twice via a one-row probe (NU-21).
            let mut fixed_per_row = 0usize;
            let mut varlen_computed: Vec<usize> = Vec::new();
            for (i, (expr, &dt)) in exprs.iter().zip(output_types).enumerate() {
                if matches!(expr, VecExpr::Column { .. }) {
                    continue;
                }
                match fixed_width_row_bytes(dt) {
                    Some(bytes) => fixed_per_row = fixed_per_row.saturating_add(bytes),
                    None => varlen_computed.push(i),
                }
            }
            let fixed_overhead = output_schema.fields().len().saturating_mul(128);
            if n == 1 {
                // Single-row batch: evaluate once directly with bounded pre-admission.
                let mut res = op_ctx.reserve_spine("dbsp_project");
                let pre_est = fixed_per_row
                    .saturating_add(if varlen_computed.is_empty() {
                        0
                    } else {
                        spill_gather_row_bytes(&batch.batch, 0).saturating_mul(2)
                    })
                    .saturating_add(fixed_overhead);
                res.try_grow(pre_est)?;
                let rb = eval(&batch.batch)?;
                res.resize(batch.uncovered_output_bytes(&rb, batch.weights.as_ref()))?;
                return emit(batch.into_projected_with_reservation(rb, Some(res)));
            }
            let var_per_row = if varlen_computed.is_empty() {
                0
            } else {
                // Mixed or variable-width projection: probe ONLY variable-width computed columns.
                let mut probe_mem = op_ctx.reserve_spine("dbsp_project_probe");
                probe_mem.try_grow(
                    spill_gather_row_bytes(&batch.batch, 0)
                        .saturating_mul(2)
                        .saturating_add(varlen_computed.len().saturating_mul(128)),
                )?;
                let row0 = batch.batch.slice(0, 1);
                let mut probe_fields = Vec::with_capacity(varlen_computed.len());
                let mut probe_cols = Vec::with_capacity(varlen_computed.len());
                for &i in &varlen_computed {
                    probe_fields.push(output_schema.field(i).clone());
                    probe_cols.push(exprs[i].eval(&row0, &[])?.into_array(1, output_types[i])?);
                }
                let probe = RecordBatch::try_new(
                    Arc::new(arrow_schema::Schema::new(probe_fields)),
                    probe_cols,
                )?;
                let bytes = logical_record_batch_bytes(&probe);
                drop(probe);
                drop(probe_mem);
                bytes
            };
            let per_row = fixed_per_row.saturating_add(var_per_row).max(8);
            let chunk_rows = (op_ctx.chunk_budget_bytes(4) / per_row).clamp(1, n);
            let mut start = 0usize;
            while start < n {
                op_ctx.check_cancelled()?;
                let mut len = chunk_rows.min(n - start);
                let mut res = op_ctx.reserve_spine("dbsp_project");
                loop {
                    let est =
                        per_row
                            .saturating_mul(len)
                            .saturating_add(if varlen_computed.is_empty() {
                                fixed_overhead
                            } else {
                                0
                            });
                    match res.try_grow(est) {
                        Ok(_) => break,
                        Err(Error::MemoryLimitExceeded { .. }) if len > 1 => len /= 2,
                        Err(err) => return Err(err),
                    }
                }
                let sub = if start == 0 && len == n {
                    batch.clone()
                } else {
                    batch.slice(start, len)
                };
                let rb = eval(&sub.batch)?;
                res.resize(sub.uncovered_output_bytes(&rb, sub.weights.as_ref()))?;
                emit(sub.into_projected_with_reservation(rb, Some(res)))?;
                start += len;
            }
            Ok(())
        }
        StatelessStep::Negate => {
            let mut start = 0;
            let mut rows = op_ctx.target_batch_size.max(1);
            while start < n {
                op_ctx.check_cancelled()?;
                let count = rows.min(n - start);
                let mut res = op_ctx.reserve_spine("dbsp_negate");
                if let Err(error) = res.try_grow(count.saturating_mul(size_of::<i64>())) {
                    if count > 1 {
                        rows = count.div_ceil(2);
                        continue;
                    }
                    return Err(error);
                }
                let slice = batch.slice(start, count);
                emit(slice.negate_owned_with_reservation(Some(res))?)?;
                start += count;
            }
            Ok(())
        }
        StatelessStep::Align(output_schema) => {
            if batch.batch.schema_ref() == output_schema {
                return emit(batch);
            }
            let mut res = op_ctx.reserve_spine("dbsp_union_align");
            res.try_grow(batch.uncovered_output_bytes(&batch.batch, batch.weights.as_ref()))?;
            let aligned = align_batch_schema(batch.batch.clone(), output_schema)?;
            emit(batch.into_projected_with_reservation(aligned, Some(res)))
        }
    }
}

/// Visit `batch` in slices bounded by the batch row target and `op_ctx.chunk_budget_bytes(4)`.
fn for_each_bounded_slice(
    batch: &ExecBatch,
    op_ctx: &OpContext<'_>,
    mut f: impl FnMut(ExecBatch) -> Result<()>,
) -> Result<()> {
    let n = batch.num_rows();
    let sizer = BatchRowSizer::from_exec_batch(batch);
    let budget = op_ctx.chunk_budget_bytes(4);
    let mut start = 0usize;
    while start < n {
        op_ctx.check_cancelled()?;
        let (len, _) = sizer.next_chunk(start, op_ctx.target_batch_size, budget);
        let chunk = if start == 0 && len == n {
            batch.clone()
        } else {
            batch.slice(start, len)
        };
        f(chunk)?;
        start += len;
    }
    Ok(())
}

/// The stateless step a circuit operator applies to each input batch, if it is stateless.
pub(super) fn stateless_step(
    op: &CircuitOp,
) -> Option<(StatelessStep<'_>, &[StreamId], &SchemaRef)> {
    match op {
        CircuitOp::TableFunc {
            input: Some(input),
            op,
            output_schema,
        } => Some((
            StatelessStep::TableFunc(op),
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::Filter {
            input,
            predicate,
            output_schema,
        } => Some((
            StatelessStep::Filter(predicate, None),
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::Project {
            input,
            exprs,
            output_types,
            output_schema,
        } => Some((
            StatelessStep::Project {
                exprs,
                output_types,
                output_schema,
            },
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::Negate {
            input,
            output_schema,
        } => Some((
            StatelessStep::Negate,
            std::slice::from_ref(input),
            output_schema,
        )),
        CircuitOp::UnionAll {
            inputs,
            output_schema,
        } => Some((StatelessStep::Align(output_schema), inputs, output_schema)),
        _ => None,
    }
}

/// Stream every input snapshot of a stateless operator through [`eval_stateless_batch`] into
/// one consolidated output snapshot, reading payload columns only (`F-013`).
pub(super) fn eval_stateless_op_snapshot(
    step: StatelessStep<'_>,
    inputs: &[StreamId],
    output_schema: &SchemaRef,
    stream_deltas: &[SpineSnapshot],
    factory: &SpineFactory,
    cancelled: &AtomicBool,
) -> Result<SpineSnapshot> {
    if inputs
        .iter()
        .all(|inp| stream_deltas[inp.0].is_physically_empty())
    {
        return Ok(factory.empty_snapshot(Arc::clone(output_schema)));
    }
    let op_ctx = factory.op_context(cancelled);
    let mut cons = factory.create_temp_consolidator(Arc::clone(output_schema));
    for inp in inputs {
        let snap = &stream_deltas[inp.0];
        if snap.is_physically_empty() {
            continue;
        }
        let mut iter = snap.scan_all(cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            eval_stateless_batch(step, eb, &op_ctx, &mut |out| cons.push_batch(&out))?;
        }
    }
    cons.finish()
}

pub(super) fn for_each_op_input_stream(op: &CircuitOp, mut f: impl FnMut(StreamId)) {
    match op {
        CircuitOp::TableFunc { input, .. } => {
            if let Some(s) = input {
                f(*s);
            }
        }
        CircuitOp::Filter { input, .. }
        | CircuitOp::Project { input, .. }
        | CircuitOp::Negate { input, .. }
        | CircuitOp::Distinct { input, .. }
        | CircuitOp::GroupBy { input, .. }
        | CircuitOp::Window { input, .. }
        | CircuitOp::TopK { input, .. } => f(*input),
        CircuitOp::UnionAll { inputs, .. } => {
            for &s in inputs {
                f(s);
            }
        }
        CircuitOp::BilinearJoin { left, right, .. }
        | CircuitOp::OuterJoin { left, right, .. }
        | CircuitOp::SemiJoin { left, right, .. } => {
            f(*left);
            f(*right);
        }
        CircuitOp::RecursiveOutput { group, .. } => f(*group),
        CircuitOp::FixedPoint {
            bases, captured, ..
        } => {
            for &base in bases.iter().flatten() {
                f(base);
            }
            for &s in captured {
                f(s);
            }
        }
        CircuitOp::Scan { .. }
        | CircuitOp::ViewScan { .. }
        | CircuitOp::Values { .. }
        | CircuitOp::Empty { .. } => {}
    }
}

/// Stream a base-table `ExecBatch` delta through `eval_scan_batch` in byte-bounded chunks so
/// pushed filters over large wide transaction deltas never allocate one giant uncharged copy.
pub(super) fn push_scan_batch_chunked(
    td: &ExecBatch,
    cols: &[ScanColSource],
    output_schema: &SchemaRef,
    pushed_filter: Option<&VecExpr>,
    op_ctx: &OpContext<'_>,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    for_each_bounded_slice(td, op_ctx, |chunk| {
        let scanned = eval_scan_batch(&chunk, cols, output_schema)?;
        drop(chunk);
        match pushed_filter {
            Some(pred) => eval_stateless_batch(
                StatelessStep::Filter(pred, None),
                scanned,
                op_ctx,
                &mut |out| cons.push_batch(&out),
            ),
            None => cons.push_batch(&scanned),
        }
    })
}

pub(crate) fn filter_into(
    batch: &ExecBatch,
    pred: &VecExpr,
    ctx: &OpContext<'_>,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    for_each_bounded_slice(batch, ctx, |chunk| {
        eval_stateless_batch(StatelessStep::Filter(pred, None), chunk, ctx, &mut |out| {
            cons.push_batch(&out)
        })
    })
}

pub(crate) fn eval_filter_snapshot(
    input: &SpineSnapshot,
    predicate: &VecExpr,
    output_schema: &SchemaRef,
    factory: &SpineFactory,
    cancelled: &AtomicBool,
) -> Result<SpineSnapshot> {
    if input.is_physically_empty() {
        return Ok(factory.empty_snapshot(Arc::clone(output_schema)));
    }
    let op_ctx = factory.op_context(cancelled);
    let mut cons = factory.create_temp_consolidator(Arc::clone(output_schema));
    let mut iter = input.scan_all(cancelled)?;
    while let Some(eb) = iter.next_payload_batch()? {
        eval_stateless_batch(
            StatelessStep::Filter(predicate, None),
            eb,
            &op_ctx,
            &mut |out| cons.push_batch(&out),
        )?;
    }
    cons.finish()
}

pub(crate) fn eval_project_snapshot(
    input: &SpineSnapshot,
    exprs: &[VecExpr],
    output_types: &[DataType],
    output_schema: &SchemaRef,
    factory: &SpineFactory,
    cancelled: &AtomicBool,
) -> Result<SpineSnapshot> {
    if input.is_physically_empty() {
        return Ok(factory.empty_snapshot(Arc::clone(output_schema)));
    }
    let op_ctx = factory.op_context(cancelled);
    let mut cons = factory.create_temp_consolidator(Arc::clone(output_schema));
    let mut iter = input.scan_all(cancelled)?;
    while let Some(eb) = iter.next_payload_batch()? {
        eval_stateless_batch(
            StatelessStep::Project {
                exprs,
                output_types,
                output_schema,
            },
            eb,
            &op_ctx,
            &mut |out| cons.push_batch(&out),
        )?;
    }
    cons.finish()
}

pub(crate) fn eval_align_snapshot(
    input: &SpineSnapshot,
    output_schema: &SchemaRef,
    factory: &SpineFactory,
    cancelled: &AtomicBool,
) -> Result<SpineSnapshot> {
    if input.is_physically_empty() {
        return Ok(factory.empty_snapshot(Arc::clone(output_schema)));
    }
    if input.schema() == output_schema {
        return Ok(input.clone());
    }
    let op_ctx = factory.op_context(cancelled);
    let mut cons = factory.create_temp_consolidator(Arc::clone(output_schema));
    let mut iter = input.scan_all(cancelled)?;
    while let Some(eb) = iter.next_payload_batch()? {
        eval_stateless_batch(
            StatelessStep::Align(output_schema),
            eb,
            &op_ctx,
            &mut |out| cons.push_batch(&out),
        )?;
    }
    cons.finish()
}

/// Evaluate VALUES only at the snapshot boundary. Admit row storage,
/// Arrow conversion and the weight buffer together before staging a chunk.
pub(super) fn push_values_rows(
    rows: &[Vec<crate::sql::expr::BoundExpr>],
    schema: &SchemaRef,
    factory: &SpineFactory,
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    let _scope = admission_scope("dbsp_circuit", "values_weights");
    let byte_cap = factory
        .target_batch_bytes
        .min((factory.memory.limit_bytes() / 8).max(1));
    let mut rows = rows.iter().peekable();
    while rows.peek().is_some() {
        let mut memory =
            factory
                .memory
                .reserve_with_kind("dbsp_values_weights", ReservationKind::Spine, None);
        let mut values = Vec::new();
        let mut bytes = 0usize;
        for row in rows.by_ref().take(factory.target_batch_size.max(1)) {
            let fixed = size_of::<Vec<Value>>()
                .saturating_add(size_of::<i64>())
                .saturating_add(row.len().saturating_mul(size_of::<Value>() + 32));
            memory.try_grow(fixed)?;
            bytes = bytes.saturating_add(fixed);
            let mut vals = Vec::with_capacity(row.len());
            for (expr, field) in row.iter().zip(schema.fields()) {
                let v = crate::sql::types::coerce_implicitly(
                    eval_expr(expr, &[], &[])?,
                    crate::exec::batch::arrow_type_to_fdb(field.data_type())?,
                )?;
                let payload = match &v {
                    Value::VarChar(s) => s.capacity(),
                    Value::VarBytes(b) => b.capacity(),
                    _ => 0,
                }
                .saturating_mul(2);
                memory.try_grow(payload)?;
                bytes = bytes.saturating_add(payload);
                vals.push(v);
            }
            values.push(vals);
            if bytes >= byte_cap {
                break;
            }
        }
        let batch = with_uniform_weight(rows_to_record_batch(schema, &values)?, 1)?
            .attach_reservation(memory);
        drop(values);
        cons.push_batch(&batch)?;
    }
    Ok(())
}

// ============================================================================
// Circuit Operators & Prepared Steps
// ============================================================================

pub(super) fn eval_constant_table_func(
    op: &TableFuncOp,
    schema: &SchemaRef,
    bootstrap: bool,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    if !bootstrap {
        return Ok(factory.empty_snapshot(Arc::clone(schema)));
    }
    let mut cons = factory.create_temp_consolidator(Arc::clone(schema));
    let batch = ExecBatch::new(zero_col_record_batch(Arc::new(Schema::empty()), 1)?);
    eval_stateless_batch(
        StatelessStep::TableFunc(op),
        batch,
        &factory.op_context(factory.cancelled()),
        &mut |eb| cons.push_batch(&eb),
    )?;
    cons.finish()
}

pub(crate) fn eval_table_func_snapshot(
    op: &TableFuncOp,
    input: &SpineSnapshot,
    schema: &SchemaRef,
    factory: &SpineFactory,
) -> Result<SpineSnapshot> {
    eval_stateless_op_snapshot(
        StatelessStep::TableFunc(op),
        &[StreamId(0)],
        schema,
        std::slice::from_ref(input),
        factory,
        factory.cancelled(),
    )
}
