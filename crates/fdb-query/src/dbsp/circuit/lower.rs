use super::*;
use crate::sql::binder::AggKind;
use crate::sql::expr::ScalarFunc;
use crate::sql::opt::rewrite::is_infallible_pred;

pub(super) fn project_view_batch(
    batch: &RecordBatch,
    projection: &[usize],
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = batch.num_rows();
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(projection.len());
    for &idx in projection {
        let col = batch.columns().get(idx).ok_or_else(|| {
            Error::InvalidSchema(format!(
                "ViewScan projection index {idx} out of bounds (width {})",
                batch.num_columns()
            ))
        })?;
        cols.push(Arc::clone(col));
    }
    RecordBatch::try_new(Arc::clone(output_schema), cols).map_err(Into::into)
}

// ============================================================================
// Lowering (`PlanGraph -> DbspCircuit`)
// ============================================================================

pub(super) fn cols_to_slot_map(cols: &[ColId]) -> BTreeMap<ColId, usize> {
    cols.iter().enumerate().map(|(i, &c)| (c, i)).collect()
}

fn schema_for_cols(graph: &PlanGraph, cols: &[ColId]) -> SchemaRef {
    let fields: Vec<Field> = cols
        .iter()
        .map(|&cid| {
            let info = graph.col_info(cid);
            Field::new(&info.name, info.data_type.to_arrow_type(), true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn lower_table_func(
    graph: &PlanGraph,
    input_cols: &[ColId],
    kind: crate::sql::binder::TableFuncKind,
    args: &[MirExpr],
    output_cols: &[ColId],
) -> Result<(TableFuncOp, Vec<ColId>, SchemaRef)> {
    let slots = cols_to_slot_map(input_cols);
    let args = args
        .iter()
        .map(|a| VecExpr::from_mir(a, &slots, &graph.cols))
        .collect::<Result<_>>()?;
    let cols = [input_cols, output_cols].concat();
    let schema = schema_for_cols(graph, &cols);
    let op = TableFuncOp::new(
        kind,
        args,
        types_for_cols(graph, output_cols),
        Arc::clone(&schema),
    );
    Ok((op, cols, schema))
}

fn types_for_cols(graph: &PlanGraph, cols: &[ColId]) -> Vec<DataType> {
    cols.iter()
        .map(|&cid| graph.col_info(cid).data_type)
        .collect()
}

fn lower_join_keys_and_residual(
    graph: &PlanGraph,
    l_cols: &[ColId],
    r_cols: &[ColId],
    eq_keys: &[crate::sql::ir::JoinEqKey],
    residual: &[MirExpr],
) -> Result<(JoinKeySpec, Vec<VecExpr>)> {
    let l_slots = cols_to_slot_map(l_cols);
    let r_slots = cols_to_slot_map(r_cols);
    let mut joined_cols = l_cols.to_vec();
    joined_cols.extend_from_slice(r_cols);
    let joined_slots = cols_to_slot_map(&joined_cols);

    let mut left_exprs = Vec::with_capacity(eq_keys.len());
    let mut right_exprs = Vec::with_capacity(eq_keys.len());
    let mut null_safe = Vec::with_capacity(eq_keys.len());
    let mut bloom_types = Vec::with_capacity(eq_keys.len());
    let mut all_typed = true;
    let keys = eq_keys
        .iter()
        .map(|k| {
            let left = VecExpr::from_mir(&k.left, &l_slots, &graph.cols)?;
            let right = VecExpr::from_mir(&k.right, &r_slots, &graph.cols)?;
            let mode = resolve_join_key_pair(left.runtime_type(), right.runtime_type());
            Ok((left, right, mode))
        })
        .collect::<Result<Vec<_>>>()?;
    // Truly mixed families may require parsing or a comparison error even when their bytes differ.
    // Pure numeric dynamic keys can still use exact tagged lookup.
    let deferred = keys.iter().any(|(l, r, mode)| {
        *mode == Comparison::Deferred
            || (*mode == Comparison::Tagged
                && [l, r].iter().any(|e| {
                    matches!(
                        e.sort_key_type(&[]),
                        crate::exec::vec_expr::SortKeyType::Unknown
                    )
                }))
    });
    let mut preds = Vec::new();
    for (k, (left, right, mode)) in eq_keys.iter().zip(keys) {
        if mode == Comparison::Tagged {
            all_typed = false;
        }
        if deferred {
            let gate = |e: VecExpr| {
                if k.null_safe {
                    VecExpr::Literal(Value::Bool(true))
                } else {
                    VecExpr::Case {
                        operand: None,
                        when_then: vec![(
                            VecExpr::IsNotNull(Box::new(e)),
                            VecExpr::Literal(Value::Bool(true)),
                        )],
                        else_expr: None,
                    }
                    .compile()
                }
            };
            left_exprs.push(gate(left));
            right_exprs.push(gate(right));
            bloom_types.push(DataType::Bool);
            use crate::sql::expr::BinaryOp;
            preds.push(
                VecExpr::Binary {
                    left: Box::new(VecExpr::from_mir(&k.left, &joined_slots, &graph.cols)?),
                    op: if k.null_safe {
                        BinaryOp::IsNotDistinctFrom
                    } else {
                        BinaryOp::Eq
                    },
                    right: Box::new(VecExpr::from_mir(&k.right, &joined_slots, &graph.cols)?),
                }
                .compile(),
            );
        } else {
            if let Comparison::Fixed(t) = mode {
                bloom_types.push(t);
            }
            left_exprs.push(left);
            right_exprs.push(right);
        }
        null_safe.push(k.null_safe);
    }
    let key_spec = JoinKeySpec {
        left_exprs,
        right_exprs,
        null_safe,
        bloom_types: (all_typed && !eq_keys.is_empty()).then_some(bloom_types),
    };
    for r in residual {
        preds.push(VecExpr::from_mir(r, &joined_slots, &graph.cols)?);
    }
    let vec_residual = conjuncts(preds).into_iter().collect();
    Ok((key_spec, vec_residual))
}

/// Lower a validated [`PlanGraph`] structurally. Inspect it immediately with
/// [`DbspCircuit::explain_dbsp`] or call [`DbspCircuit::bootstrap_from_snapshot`]
/// once to activate it for incremental updates.
pub fn lower_plan_graph_to_circuit<C: CircuitCatalog + ?Sized>(
    graph: &PlanGraph,
    meta: &PlanMeta,
    catalog: &C,
    refresh_mode: ViewRefreshMode,
    spine_factory: SpineFactory,
) -> Result<DbspCircuit> {
    validate_dbsp_plan(graph, meta, catalog, refresh_mode)?;

    let topo = graph.topological_order()?;
    let rec_dependent = graph.all_recursive_dependent_nodes()?;
    let mut node_to_stream: HashMap<NodeId, StreamId> = HashMap::with_capacity(topo.len());
    let mut logical_op_map: HashMap<NodeId, LogicalOpLocation> = HashMap::with_capacity(topo.len());
    let mut stream_cols: Vec<Vec<ColId>> = Vec::with_capacity(topo.len() + 1);
    let mut ops: Vec<CircuitOp> = Vec::with_capacity(topo.len() + 1);
    let mut ref_counts: Vec<u32> = Vec::with_capacity(topo.len() + 1);
    let mut source_tables: BTreeSet<TableId> = BTreeSet::new();
    let mut source_views: BTreeSet<ViewId> = BTreeSet::new();
    let mut scan_keys: BTreeMap<TableId, Vec<Vec<ScanKey>>> = BTreeMap::new();

    let mut prefixes = HashMap::new();
    let mut is_pure_linear = true;
    let mut linear_ops: Vec<LinearOpSpec> = Vec::new();

    for node_id in topo {
        if rec_dependent.contains(&node_id) {
            continue;
        }
        let rc = meta
            .ref_counts
            .get(node_id.0 as usize)
            .copied()
            .unwrap_or(1);
        let sid = StreamId(ops.len());
        let mut out_sid = sid;
        let mut loc_sid = sid;

        match graph.node(node_id) {
            RelNode::Scan {
                table_id,
                table_name,
                cols,
                pushed_filters,
                ..
            } => {
                source_tables.insert(*table_id);
                let table_schema = catalog.lookup_table_schema(*table_id)?;
                let mut scan_sources = Vec::with_capacity(cols.len());
                let mut out_cids = Vec::with_capacity(cols.len());
                for &(tcr, cid) in cols {
                    out_cids.push(cid);
                    match tcr {
                        TableColRef::User(u) => {
                            let col_def = table_schema.columns.get(u).ok_or_else(|| {
                                Error::InvalidSchema(format!(
                                    "Scan column index {u} out of bounds for table '{table_name}'"
                                ))
                            })?;
                            scan_sources.push(ScanColSource::User {
                                col_idx: u,
                                default_val: col_def.default.clone().unwrap_or(Value::Null),
                                data_type: col_def.data_type,
                            });
                        }
                        TableColRef::RowId => {
                            scan_sources.push(ScanColSource::UnusedRowId);
                        }
                    }
                }
                scan_keys.entry(*table_id).or_default().push(keys_of_scan(
                    pushed_filters,
                    cols,
                    &table_schema,
                    &graph.cols,
                ));
                let output_schema = schema_for_cols(graph, &out_cids);
                let slots = cols_to_slot_map(&out_cids);
                let vec_preds = pushed_filters
                    .iter()
                    .map(|f| VecExpr::from_mir(f, &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                // Only rows for which a filter is TRUE may reach the next one. `AND` alone would
                // also pass on those for which it is NULL, and a later filter that fails for such
                // a row would show a user that a right hides it.
                let last_fallible = pushed_filters
                    .iter()
                    .rposition(|f| !is_infallible_pred(f, &graph.cols))
                    .unwrap_or(0);
                let vec_preds = vec_preds.into_iter().enumerate().map(|(i, pred)| {
                    if i < last_fallible {
                        VecExpr::ScalarFunc {
                            func: ScalarFunc::Coalesce,
                            args: vec![pred, VecExpr::Literal(Value::Bool(false))],
                        }
                    } else {
                        pred
                    }
                });
                let pushed_filter = conjuncts(vec_preds.collect());
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Scan {
                        table_id: *table_id,
                        cols: scan_sources.clone(),
                        output_schema: Arc::clone(&output_schema),
                        pushed_filter: pushed_filter.clone(),
                    });
                }
                ops.push(CircuitOp::Scan {
                    plan_node_id: node_id,
                    table_id: *table_id,
                    table_name: table_name.clone(),
                    cols: scan_sources,
                    output_schema,
                    pushed_filter,
                });
                stream_cols.push(out_cids);
            }
            RelNode::ViewScan {
                view_name, cols, ..
            } => {
                is_pure_linear = false;
                let info = catalog.lookup_view_info(view_name).ok_or_else(|| {
                    Error::SqlPlan(format!(
                        "materialized view '{view_name}' is no longer available"
                    ))
                })?;
                source_views.insert(info.view_id);
                let projection: Vec<usize> = cols.iter().map(|&(v_idx, _)| v_idx).collect();
                let out_cids: Vec<ColId> = cols.iter().map(|&(_, cid)| cid).collect();
                let full_width = info.output_schema.fields().len();
                let is_full_identity = projection.len() == full_width
                    && projection.iter().enumerate().all(|(i, &p)| i == p);
                let output_schema = schema_for_cols(graph, &out_cids);
                ops.push(CircuitOp::ViewScan {
                    view_id: info.view_id,
                    view_name: view_name.clone(),
                    projection,
                    output_schema,
                    is_full_identity,
                });
                stream_cols.push(out_cids);
            }
            RelNode::Values { cols, rows } => {
                let output_schema = schema_for_cols(graph, cols);
                let empty_slots = BTreeMap::new();
                let init_rows = rows
                    .iter()
                    .map(|r| {
                        r.iter()
                            .map(|e| e.to_bound_expr(&empty_slots, &graph.cols))
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?;
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Values);
                }
                ops.push(CircuitOp::Values {
                    init_row_count: init_rows.len(),
                    init_rows,
                    output_schema,
                });
                stream_cols.push(cols.clone());
            }
            RelNode::Empty { cols } => {
                let output_schema = schema_for_cols(graph, cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Empty);
                }
                ops.push(CircuitOp::Empty { output_schema });
                stream_cols.push(cols.clone());
            }
            RelNode::TableFunc {
                input,
                kind,
                args,
                output_cols,
            } => {
                let input = input.map(|id| node_to_stream[&id]);
                let input_cols = input.map_or(&[][..], |s| stream_cols[s.0].as_slice());
                let (op, cols, output_schema) =
                    lower_table_func(graph, input_cols, *kind, args, output_cols)?;
                if is_pure_linear {
                    linear_ops.push(match input {
                        Some(input) => LinearOpSpec::TableFunc {
                            input,
                            op: op.clone(),
                        },
                        None => LinearOpSpec::Values,
                    });
                }
                ops.push(CircuitOp::TableFunc {
                    input,
                    op,
                    output_schema,
                });
                stream_cols.push(cols);
            }
            RelNode::Filter { input, predicates } => {
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let output_schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let mut vec_preds = predicates
                    .iter()
                    .map(|p| VecExpr::from_mir(p, &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let predicate = match vec_preds.len() {
                    0 => VecExpr::Literal(Value::Bool(true)),
                    1 => vec_preds.pop().unwrap(),
                    _ => VecExpr::AndChain(vec_preds).compile(),
                };
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Filter {
                        input: inp_sid,
                        predicate: predicate.clone(),
                    });
                }
                ops.push(CircuitOp::Filter {
                    input: inp_sid,
                    predicate,
                    output_schema,
                });
                stream_cols.push(in_cols);
            }
            RelNode::Project { input, exprs } => {
                let inp_sid = node_to_stream[input];
                let in_cols = &stream_cols[inp_sid.0];
                let slots = cols_to_slot_map(in_cols);
                let mut vec_exprs = Vec::with_capacity(exprs.len());
                let mut out_cids = Vec::with_capacity(exprs.len());
                for (cid, e) in exprs {
                    vec_exprs.push(VecExpr::from_mir(e, &slots, &graph.cols)?);
                    out_cids.push(*cid);
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let output_types = types_for_cols(graph, &out_cids);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Project {
                        input: inp_sid,
                        exprs: vec_exprs.clone(),
                        output_types: output_types.clone(),
                        output_schema: Arc::clone(&output_schema),
                    });
                }
                ops.push(CircuitOp::Project {
                    input: inp_sid,
                    exprs: vec_exprs,
                    output_types,
                    output_schema,
                });
                stream_cols.push(out_cids);
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let input_sids: Vec<StreamId> = inputs.iter().map(|n| node_to_stream[n]).collect();
                let output_schema = schema_for_cols(graph, output_cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::UnionAll {
                        inputs: input_sids.clone(),
                        output_schema: Arc::clone(&output_schema),
                    });
                }
                ops.push(CircuitOp::UnionAll {
                    inputs: input_sids,
                    output_schema,
                });
                stream_cols.push(output_cols.clone());
            }
            RelNode::Negate { input } => {
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let output_schema = schema_for_cols(graph, &in_cols);
                if is_pure_linear {
                    linear_ops.push(LinearOpSpec::Negate { input: inp_sid });
                }
                ops.push(CircuitOp::Negate {
                    input: inp_sid,
                    output_schema,
                });
                stream_cols.push(in_cols);
            }
            RelNode::Boundary { input } => {
                // No operator of its own. Its readers read the input's stream instead.
                let inp_sid = node_to_stream[input];
                ref_counts[inp_sid.0] += rc - 1;
                node_to_stream.insert(node_id, inp_sid);
                logical_op_map.insert(node_id, LogicalOpLocation::Outer(inp_sid));
                continue;
            }
            RelNode::Distinct { input } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let schema = schema_for_cols(graph, &in_cols);
                let op = SpineDistinctOp::new(schema, &spine_factory);
                ops.push(CircuitOp::Distinct { input: inp_sid, op });
                stream_cols.push(in_cols);
            }
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                residual,
                range_pred,
                ..
            } => {
                is_pure_linear = false;
                let l_sid = node_to_stream[left];
                let r_sid = node_to_stream[right];
                let l_cols = stream_cols[l_sid.0].clone();
                let r_cols = stream_cols[r_sid.0].clone();
                let l_schema = schema_for_cols(graph, &l_cols);
                let r_schema = schema_for_cols(graph, &r_cols);
                let mut joined_cols = l_cols.clone();
                joined_cols.extend_from_slice(&r_cols);
                let (key_spec, vec_residual) =
                    lower_join_keys_and_residual(graph, &l_cols, &r_cols, eq_keys, residual)?;
                match kind {
                    JoinKind::Inner | JoinKind::Cross | JoinKind::Asof => {
                        let temporal = range_pred
                            .as_ref()
                            .map(|rp| {
                                let l = cols_to_slot_map(&l_cols);
                                let r = cols_to_slot_map(&r_cols);
                                Ok::<_, Error>(crate::dbsp::ops::temporal::TemporalSpec {
                                    left: VecExpr::from_mir(&rp.left_ts, &l, &graph.cols)?,
                                    right: VecExpr::from_mir(&rp.right_ts, &r, &graph.cols)?,
                                    mode: crate::sql::planner::lower_temporal_mode(rp, &r)?,
                                })
                            })
                            .transpose()?;
                        let op = SpineBilinearJoinOp::new(
                            *kind,
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            temporal,
                            &spine_factory,
                        )?;
                        ops.push(CircuitOp::BilinearJoin {
                            left: l_sid,
                            right: r_sid,
                            op: Box::new(op),
                        });
                        stream_cols.push(joined_cols);
                    }
                    JoinKind::Left | JoinKind::Full => {
                        let op = SpineOuterJoinOp::new(
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            &spine_factory,
                        );
                        let op = if *kind == JoinKind::Full {
                            op.preserve_right(&spine_factory)?
                        } else {
                            op
                        };
                        ops.push(CircuitOp::OuterJoin {
                            left: l_sid,
                            right: r_sid,
                            op: Box::new(op),
                        });
                        stream_cols.push(joined_cols);
                    }
                    JoinKind::Semi | JoinKind::Anti => {
                        let op = SpineSemiJoinOp::new(
                            *kind,
                            l_schema,
                            r_schema,
                            key_spec,
                            vec_residual,
                            &spine_factory,
                        )?;
                        ops.push(CircuitOp::SemiJoin {
                            left: l_sid,
                            right: r_sid,
                            op: Box::new(op),
                        });
                        stream_cols.push(l_cols);
                    }
                    other => {
                        return Err(Error::ViewNotIncremental(format!("Join({other:?})")));
                    }
                }
            }
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = &stream_cols[inp_sid.0];
                let input_schema = schema_for_cols(graph, in_cols);
                let slots = cols_to_slot_map(in_cols);

                let vec_gb = group_by
                    .iter()
                    .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &graph.cols))
                    .collect::<Result<Vec<_>>>()?;
                let group_types = types_for_cols(graph, group_by);

                let mut vec_aggs = Vec::with_capacity(aggs.len());
                let mut out_cids = group_by.clone();
                for (cid, a) in aggs {
                    let args = VecAggSpec::compile_args(a, &slots, &graph.cols)?;
                    let filter = a
                        .filter
                        .as_ref()
                        .map(|e| VecExpr::from_mir(e, &slots, &graph.cols))
                        .transpose()?;
                    let key_type = matches!(a.kind, AggKind::ArgMin | AggKind::ArgMax).then(|| {
                        a.args
                            .get(1)
                            .and_then(|e| e.inferred_type(&graph.cols))
                            .unwrap_or(DataType::VarChar)
                    });
                    vec_aggs.push(VecAggSpec {
                        kind: a.kind,
                        args,
                        filter,
                        distinct: a.distinct,
                        output_type: a.output_type,
                        key_type,
                        order_by: a
                            .order_by
                            .iter()
                            .map(|o| {
                                Ok(SortKeySpec {
                                    expr: VecExpr::from_mir(&o.expr, &slots, &graph.cols)?,
                                    asc: o.asc,
                                    nulls_first: o.nulls_first,
                                })
                            })
                            .collect::<Result<_>>()?,
                    });
                    out_cids.push(*cid);
                }
                let output_schema = schema_for_cols(graph, &out_cids);
                let op = SpineGroupByOp::new(
                    input_schema,
                    output_schema,
                    vec_gb,
                    group_types,
                    vec_aggs,
                    &spine_factory,
                )?;
                ops.push(CircuitOp::GroupBy { input: inp_sid, op });
                stream_cols.push(out_cids);
            }
            RelNode::Window {
                input,
                partition_by,
                order_by,
                funcs,
                ..
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let input_schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let has_udf = partition_by.iter().any(MirExpr::has_udf)
                    || order_by.iter().any(|o| o.expr.has_udf())
                    || funcs
                        .iter()
                        .any(|(_, f)| f.args.iter().any(MirExpr::has_udf));

                if !has_udf {
                    let vec_part = partition_by
                        .iter()
                        .map(|p| VecExpr::from_mir(p, &slots, &graph.cols))
                        .collect::<Result<Vec<_>>>()?;
                    let vec_ord = order_by
                        .iter()
                        .map(|o| {
                            Ok::<_, Error>(SortKeySpec {
                                expr: VecExpr::from_mir(&o.expr, &slots, &graph.cols)?,
                                asc: o.asc,
                                nulls_first: o.nulls_first,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let mut out_cids = in_cols;
                    let mut vec_funcs = Vec::with_capacity(funcs.len());
                    for (cid, f) in funcs {
                        let args = f
                            .args
                            .iter()
                            .map(|a| VecExpr::from_mir(a, &slots, &graph.cols))
                            .collect::<Result<Vec<_>>>()?;
                        vec_funcs.push(VecWindowFunc {
                            func: f.func,
                            args,
                            frame: f.frame,
                            output_type: f.output_type,
                        });
                        out_cids.push(*cid);
                    }
                    let output_schema = schema_for_cols(graph, &out_cids);
                    let op = SpineWindowOp::new(
                        input_schema,
                        output_schema,
                        vec_part,
                        vec_ord,
                        vec_funcs,
                        &spine_factory,
                    )?;
                    ops.push(CircuitOp::Window { input: inp_sid, op });
                    stream_cols.push(out_cids);
                } else {
                    // Carry computed UDF columns through the Window spine so partition replays
                    // never re-evaluate UDFs on unchanged rows (NU-20).
                    let in_count = in_cols.len();
                    let mut pre_exprs: Vec<VecExpr> = in_cols
                        .iter()
                        .enumerate()
                        .map(|(i, &c)| {
                            let ci = graph.col_info(c);
                            VecExpr::Column {
                                index: i,
                                name: ci.name.clone(),
                                data_type: ci.data_type,
                            }
                        })
                        .collect();
                    let mut pre_types = types_for_cols(graph, &in_cols);
                    let mut pre_fields: Vec<arrow_schema::Field> = input_schema
                        .fields()
                        .iter()
                        .map(|f| f.as_ref().clone())
                        .collect();
                    let mut stage_expr = |mir: &MirExpr| -> Result<VecExpr> {
                        let compiled = VecExpr::from_mir(mir, &slots, &graph.cols)?;
                        if !mir.has_udf() {
                            return Ok(compiled);
                        }
                        let dt = mir
                            .inferred_type(&graph.cols)
                            .or_else(|| compiled.runtime_type())
                            .unwrap_or(DataType::Int64);
                        let index = pre_exprs.len();
                        let name = format!("__udf_win_{index}");
                        pre_exprs.push(compiled);
                        pre_types.push(dt);
                        pre_fields.push(arrow_schema::Field::new(&name, dt.to_arrow_type(), true));
                        Ok(VecExpr::Column {
                            index,
                            name,
                            data_type: dt,
                        })
                    };
                    let vec_part = partition_by
                        .iter()
                        .map(&mut stage_expr)
                        .collect::<Result<Vec<_>>>()?;
                    let mut vec_ord = Vec::with_capacity(order_by.len());
                    for o in order_by {
                        vec_ord.push(SortKeySpec {
                            expr: stage_expr(&o.expr)?,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        });
                    }
                    let mut out_cids = in_cols;
                    let mut vec_funcs = Vec::with_capacity(funcs.len());
                    let mut func_fields = Vec::with_capacity(funcs.len());
                    for (cid, f) in funcs {
                        let args = f
                            .args
                            .iter()
                            .map(&mut stage_expr)
                            .collect::<Result<Vec<_>>>()?;
                        vec_funcs.push(VecWindowFunc {
                            func: f.func,
                            args,
                            frame: f.frame,
                            output_type: f.output_type,
                        });
                        let ci = graph.col_info(*cid);
                        func_fields.push(arrow_schema::Field::new(
                            &ci.name,
                            ci.data_type.to_arrow_type(),
                            ci.nullable,
                        ));
                        out_cids.push(*cid);
                    }
                    let pre_count = pre_fields.len();
                    let pre_schema = Arc::new(arrow_schema::Schema::new(pre_fields.clone()));
                    let pre_sid = StreamId(ops.len());
                    ops.push(CircuitOp::Project {
                        input: inp_sid,
                        exprs: pre_exprs,
                        output_types: pre_types,
                        output_schema: Arc::clone(&pre_schema),
                    });
                    stream_cols.push(Vec::new());
                    ref_counts.push(1);

                    let mut win_out_fields = pre_fields;
                    win_out_fields.extend(func_fields);
                    let win_out_schema = Arc::new(arrow_schema::Schema::new(win_out_fields));
                    let win_sid = StreamId(ops.len());
                    let op = SpineWindowOp::new(
                        pre_schema,
                        win_out_schema,
                        vec_part,
                        vec_ord,
                        vec_funcs,
                        &spine_factory,
                    )?;
                    ops.push(CircuitOp::Window { input: pre_sid, op });
                    stream_cols.push(Vec::new());
                    ref_counts.push(1);
                    loc_sid = win_sid;

                    // Pure passthrough Project dropping hidden staged columns.
                    let mut post_exprs = Vec::with_capacity(out_cids.len());
                    for (i, &c) in out_cids.iter().enumerate() {
                        let ci = graph.col_info(c);
                        let src_idx = if i < in_count {
                            i
                        } else {
                            pre_count + (i - in_count)
                        };
                        post_exprs.push(VecExpr::Column {
                            index: src_idx,
                            name: ci.name.clone(),
                            data_type: ci.data_type,
                        });
                    }
                    let post_types = types_for_cols(graph, &out_cids);
                    let post_schema = schema_for_cols(graph, &out_cids);
                    let post_sid = StreamId(ops.len());
                    ops.push(CircuitOp::Project {
                        input: win_sid,
                        exprs: post_exprs,
                        output_types: post_types,
                        output_schema: post_schema,
                    });
                    stream_cols.push(out_cids);
                    out_sid = post_sid;
                }
            }
            RelNode::TopK {
                input,
                order_by,
                limit,
                offset,
            } => {
                is_pure_linear = false;
                let inp_sid = node_to_stream[input];
                let in_cols = stream_cols[inp_sid.0].clone();
                let schema = schema_for_cols(graph, &in_cols);
                let slots = cols_to_slot_map(&in_cols);
                let lim_val = eval_const_nonneg_usize(
                    limit
                        .as_ref()
                        .ok_or_else(|| Error::ViewNotIncremental("TopK without LIMIT".into()))?,
                    &graph.cols,
                    "LIMIT",
                )?;
                let off_val = match offset {
                    Some(o) => eval_const_nonneg_usize(o, &graph.cols, "OFFSET")?,
                    None => 0,
                };
                let has_udf = order_by.iter().any(|o| o.expr.has_udf());
                if !has_udf {
                    let sort_keys = order_by
                        .iter()
                        .map(|o| {
                            Ok::<_, Error>(SortKeySpec {
                                expr: VecExpr::from_mir(&o.expr, &slots, &graph.cols)?,
                                asc: o.asc,
                                nulls_first: o.nulls_first,
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let mut op = SpineTopKOp::new(
                        schema.clone(),
                        sort_keys.clone(),
                        lim_val,
                        off_val,
                        &spine_factory,
                    );
                    if refresh_mode == ViewRefreshMode::Sync
                        && lim_val > 0
                        && let Some(spare) = catalog.topk_spare_rows()
                        && let Some(prefix) =
                            PrefixInput::new(&ops, inp_sid, node_id, schema, sort_keys)
                    {
                        prefixes.insert(sid, Arc::new(prefix));
                        op.bound(spare);
                    }
                    ops.push(CircuitOp::TopK { input: inp_sid, op });
                    stream_cols.push(in_cols);
                } else {
                    // Carry computed UDF sort keys through the TopK spine so window-end checks
                    // never re-evaluate UDFs on unchanged stored rows (NU-20).
                    let mut pre_exprs: Vec<VecExpr> = in_cols
                        .iter()
                        .enumerate()
                        .map(|(i, &c)| {
                            let ci = graph.col_info(c);
                            VecExpr::Column {
                                index: i,
                                name: ci.name.clone(),
                                data_type: ci.data_type,
                            }
                        })
                        .collect();
                    let mut pre_types = types_for_cols(graph, &in_cols);
                    let mut pre_fields: Vec<arrow_schema::Field> =
                        schema.fields().iter().map(|f| f.as_ref().clone()).collect();
                    let mut sort_keys = Vec::with_capacity(order_by.len());
                    for o in order_by {
                        let compiled = VecExpr::from_mir(&o.expr, &slots, &graph.cols)?;
                        let key_expr = if !o.expr.has_udf() {
                            compiled
                        } else {
                            let dt = o
                                .expr
                                .inferred_type(&graph.cols)
                                .or_else(|| compiled.runtime_type())
                                .unwrap_or(DataType::Int64);
                            let index = pre_exprs.len();
                            let name = format!("__udf_topk_{index}");
                            pre_exprs.push(compiled);
                            pre_types.push(dt);
                            pre_fields.push(arrow_schema::Field::new(
                                &name,
                                dt.to_arrow_type(),
                                true,
                            ));
                            VecExpr::Column {
                                index,
                                name,
                                data_type: dt,
                            }
                        };
                        sort_keys.push(SortKeySpec {
                            expr: key_expr,
                            asc: o.asc,
                            nulls_first: o.nulls_first,
                        });
                    }
                    let pre_schema = Arc::new(arrow_schema::Schema::new(pre_fields));
                    let pre_sid = StreamId(ops.len());
                    ops.push(CircuitOp::Project {
                        input: inp_sid,
                        exprs: pre_exprs,
                        output_types: pre_types,
                        output_schema: Arc::clone(&pre_schema),
                    });
                    stream_cols.push(Vec::new());
                    ref_counts.push(1);

                    let topk_sid = StreamId(ops.len());
                    let op =
                        SpineTopKOp::new(pre_schema, sort_keys, lim_val, off_val, &spine_factory);
                    ops.push(CircuitOp::TopK { input: pre_sid, op });
                    stream_cols.push(Vec::new());
                    ref_counts.push(1);
                    loc_sid = topk_sid;

                    // Pure passthrough Project dropping hidden staged sort keys.
                    let post_exprs: Vec<VecExpr> = in_cols
                        .iter()
                        .enumerate()
                        .map(|(i, &c)| {
                            let ci = graph.col_info(c);
                            VecExpr::Column {
                                index: i,
                                name: ci.name.clone(),
                                data_type: ci.data_type,
                            }
                        })
                        .collect();
                    let post_types = types_for_cols(graph, &in_cols);
                    let post_sid = StreamId(ops.len());
                    ops.push(CircuitOp::Project {
                        input: topk_sid,
                        exprs: post_exprs,
                        output_types: post_types,
                        output_schema: schema,
                    });
                    stream_cols.push(in_cols);
                    out_sid = post_sid;
                }
            }
            RelNode::RecursiveGroup { members } => {
                is_pure_linear = false;
                let split = graph.split_recursive_group(node_id)?;
                let captured = split
                    .captured_inputs
                    .iter()
                    .map(|n| node_to_stream[n])
                    .collect();
                let bases = members
                    .iter()
                    .map(|m| m.anchors.first().map(|n| node_to_stream[n]))
                    .collect();
                let mut joins = Vec::new();
                let mut specs = Vec::new();
                let mut inner_idx = 0u32;
                for (member, branches) in members.iter().zip(&split.member_splits) {
                    let mut step_branches = Vec::new();
                    for branch in branches {
                        if branch.self_leaves.is_empty() {
                            continue;
                        }
                        for leaves in branch.variants(false) {
                            let mut steps = Vec::new();
                            let mut positions = HashMap::new();
                            let cols = |id: NodeId| meta.output_schema[id.0 as usize].as_slice();
                            for &dep in &branch.dependent_nodes {
                                let location = if matches!(
                                    graph.node(dep),
                                    RelNode::RecursiveSelfRef { .. }
                                ) {
                                    LogicalOpLocation::InnerSelfLeaf { owner: sid }
                                } else {
                                    LogicalOpLocation::InnerStep {
                                        owner: sid,
                                        inner_idx,
                                    }
                                };
                                logical_op_map.entry(dep).or_insert(location);
                                inner_idx = inner_idx.checked_add(1).ok_or_else(|| {
                                    Error::ViewNotIncremental(
                                        "too many feedback instructions".into(),
                                    )
                                })?;
                                let schema = schema_for_cols(graph, cols(dep));
                                let step = match graph.node(dep) {
                                    RelNode::RecursiveSelfRef { cte_id, .. } => {
                                        let member = members
                                            .iter()
                                            .position(|m| m.cte_id == *cte_id)
                                            .unwrap();
                                        let role = leaves.iter().find(|l| l.0 == dep).unwrap().2;
                                        InnerStepOp::Read {
                                            member,
                                            role,
                                            schema,
                                        }
                                    }
                                    RelNode::Filter { input, predicates } => {
                                        let slots = cols_to_slot_map(cols(*input));
                                        let preds = predicates
                                            .iter()
                                            .map(|e| VecExpr::from_mir(e, &slots, &graph.cols))
                                            .collect::<Result<_>>()?;
                                        let predicate = conjuncts(preds)
                                            .unwrap_or(VecExpr::Literal(Value::Bool(true)));
                                        InnerStepOp::Filter {
                                            input: positions[input],
                                            predicate,
                                            output_schema: schema,
                                        }
                                    }
                                    RelNode::Project { input, exprs } => {
                                        let slots = cols_to_slot_map(cols(*input));
                                        let exprs = exprs
                                            .iter()
                                            .map(|(_, e)| VecExpr::from_mir(e, &slots, &graph.cols))
                                            .collect::<Result<_>>()?;
                                        InnerStepOp::Project {
                                            input: positions[input],
                                            exprs,
                                            output_types: types_for_cols(graph, cols(dep)),
                                            output_schema: schema,
                                        }
                                    }
                                    RelNode::Distinct { input } => {
                                        // Under UNION, support is thresholded at the member boundary.
                                        positions.insert(dep, positions[input]);
                                        continue;
                                    }
                                    RelNode::UnionAll { inputs, .. } => InnerStepOp::Union {
                                        inputs: inputs.iter().map(|n| positions[n]).collect(),
                                        schema,
                                    },
                                    RelNode::TableFunc {
                                        input: Some(input),
                                        kind,
                                        args,
                                        output_cols,
                                    } => {
                                        let (op, _, output_schema) = lower_table_func(
                                            graph,
                                            cols(*input),
                                            *kind,
                                            args,
                                            output_cols,
                                        )?;
                                        InnerStepOp::TableFunc {
                                            input: positions[input],
                                            op,
                                            output_schema,
                                        }
                                    }
                                    RelNode::Join {
                                        left,
                                        right,
                                        kind,
                                        eq_keys,
                                        residual,
                                        ..
                                    } => {
                                        let self_is_left = positions.contains_key(left);
                                        let (feedback, side) = if self_is_left {
                                            (*left, *right)
                                        } else {
                                            (*right, *left)
                                        };
                                        let (keys, residual) = lower_join_keys_and_residual(
                                            graph,
                                            cols(*left),
                                            cols(*right),
                                            eq_keys,
                                            residual,
                                        )?;
                                        let join_idx = joins.len();
                                        let captured_idx =
                                            split.captured_inputs.iter().position(|n| *n == side);
                                        joins.push(InnerJoinSpec {
                                            captured_idx,
                                            self_is_left,
                                            kind: *kind,
                                            keys,
                                            residual,
                                            self_in_schema: schema_for_cols(graph, cols(feedback)),
                                            side_schema: schema_for_cols(graph, cols(side)),
                                            joined_schema: schema_for_cols(
                                                graph,
                                                &[cols(*left), cols(*right)].concat(),
                                            ),
                                        });
                                        InnerStepOp::Join {
                                            input: positions[&feedback],
                                            other: positions.get(&side).copied(),
                                            join_idx,
                                        }
                                    }
                                    other => {
                                        return Err(Error::ViewNotIncremental(format!(
                                            "unsupported feedback step {}",
                                            operator_name(other)
                                        )));
                                    }
                                };
                                positions.insert(dep, steps.len());
                                steps.push(step);
                            }
                            step_branches.push(steps);
                        }
                    }
                    specs.push(RecMemberSpec {
                        name: graph
                            .cte_names
                            .get(&member.cte_id)
                            .cloned()
                            .unwrap_or_else(|| format!("cte_{}", member.cte_id.0)),
                        distinct: member.mode.distinct(),
                        schema: schema_for_cols(graph, &member.output_cols),
                        step_branches,
                    });
                }
                let op = FixedPointOp::new(specs, joins, &spine_factory)?;
                ops.push(CircuitOp::FixedPoint {
                    bases,
                    captured,
                    op,
                });
                stream_cols.push(Vec::new());
            }
            RelNode::RecursiveOutput {
                group,
                cte_id,
                cols,
            } => {
                let RelNode::RecursiveGroup { members } = graph.node(*group) else {
                    unreachable!()
                };
                let member = members.iter().position(|m| m.cte_id == *cte_id).unwrap();
                ops.push(CircuitOp::RecursiveOutput {
                    group: node_to_stream[group],
                    member,
                    output_schema: schema_for_cols(graph, cols),
                });
                stream_cols.push(cols.clone());
            }
            RelNode::RecursiveSelfRef { .. } => {
                return Err(Error::InvalidSchema(
                    "RecursiveSelfRef escaped its owning RecursiveGroup".into(),
                ));
            }
            RelNode::MultiwayJoin { .. } => {
                return Err(Error::ViewNotIncremental(
                    "multiway joins are not supported in materialized views".into(),
                ));
            }
            RelNode::Apply { .. } => {
                return Err(Error::ViewNotIncremental(
                    "correlated subquery (Apply) could not be decorrelated".into(),
                ));
            }
        }

        node_to_stream.insert(node_id, out_sid);
        logical_op_map.insert(node_id, LogicalOpLocation::Outer(loc_sid));
        ref_counts.push(rc);
    }

    let mut root_sid = node_to_stream[&graph.root];
    let root_cols = &stream_cols[root_sid.0];

    // Align final output layout/names to `graph.output_cols` if order or subset differs.
    if root_cols != &graph.output_cols {
        let slots = cols_to_slot_map(root_cols);
        let exprs = graph
            .output_cols
            .iter()
            .map(|&c| VecExpr::from_mir(&MirExpr::Col(c), &slots, &graph.cols))
            .collect::<Result<Vec<_>>>()?;
        let output_schema = schema_for_cols(graph, &graph.output_cols);
        let output_types = types_for_cols(graph, &graph.output_cols);
        let new_sid = StreamId(ops.len());
        if is_pure_linear {
            linear_ops.push(LinearOpSpec::Project {
                input: root_sid,
                exprs: exprs.clone(),
                output_types: output_types.clone(),
                output_schema: Arc::clone(&output_schema),
            });
        }
        ops.push(CircuitOp::Project {
            input: root_sid,
            exprs,
            output_types,
            output_schema,
        });
        ref_counts.push(1);
        root_sid = new_sid;
    }

    let output_columns: Vec<ColumnMeta> = graph
        .output_cols
        .iter()
        .map(|&cid| {
            let info = graph.col_info(cid);
            ColumnMeta::new(info.name.clone(), info.data_type, info.nullable)
        })
        .collect();
    let output_schema = schema_for_cols(graph, &graph.output_cols);
    let mut output_spine =
        spine_factory.create_spine(Arc::clone(&output_schema), SpineKeySpec::FullRow)?;
    // `output_spine` is only scanned sequentially (never point-queried), so skip Bloom RAM.
    output_spine.set_enable_bloom(false);

    let (commit_mode, linear_eval) = if is_pure_linear && source_views.is_empty() {
        (
            CircuitCommitMode::OptimisticLinear,
            Some(Arc::new(LinearCircuitEval {
                ops: linear_ops,
                root: root_sid,
                output_schema: Arc::clone(&output_schema),
                spill: Arc::clone(&spine_factory.spill),
                target_batch_size: spine_factory.target_batch_size,
                target_batch_bytes: spine_factory.target_batch_bytes,
                optimistic_budget_bytes: spine_factory.mem_budget_bytes,
            })),
        )
    } else {
        (CircuitCommitMode::ExactFallback, None)
    };

    let circuit = DbspCircuit {
        prefixes,
        bootstrapped: false,
        ops,
        logical_op_map,
        ref_counts,
        root: root_sid,
        output_columns,
        output_schema,
        source_table_ids: source_tables.into_iter().collect(),
        source_view_ids: source_views.into_iter().collect(),
        scan_keys,
        commit_mode,
        linear_eval,
        factory: spine_factory,
        output_spine: Some(output_spine),
    };

    Ok(circuit)
}
