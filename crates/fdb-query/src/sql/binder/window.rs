use super::*;

fn bind_window_frame(
    frame: Option<&ast::WindowFrame>,
    order_by: &[HirOrderBy],
) -> Result<WindowFrameSpec> {
    let Some(wf) = frame else {
        return Ok(if !order_by.is_empty() {
            WindowFrameSpec {
                units: WindowFrameUnits::Range,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::CurrentRow,
            }
        } else {
            WindowFrameSpec {
                units: WindowFrameUnits::Rows,
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: WindowFrameBoundSpec::UnboundedFollowing,
            }
        });
    };

    let units = match wf.units {
        ast::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
        ast::WindowFrameUnits::Range => WindowFrameUnits::Range,
        ast::WindowFrameUnits::Groups => {
            return Err(Error::SqlPlan(
                "GROUPS window frame is not supported".into(),
            ));
        }
    };

    let ty = order_by.first().and_then(|o| o.expr.inferred_type());
    let offset = |e: &ast::Expr| -> Result<u64> {
        if units == WindowFrameUnits::Range && ty == Some(DataType::Timestamp) {
            let ast::Expr::Interval(iv) = e else {
                return Err(Error::SqlPlan(
                    "TIMESTAMP RANGE requires an INTERVAL".into(),
                ));
            };
            return u64::try_from(parse_interval_micros(iv)?)
                .map_err(|_| Error::SqlPlan("negative RANGE interval".into()));
        }
        if matches!(e, ast::Expr::Interval(_)) {
            return Err(Error::SqlPlan("INTERVAL requires TIMESTAMP RANGE".into()));
        }
        let bound = bind_expr_no_scope(e)?;
        let val = eval_expr(&bound, &[], &[])?;
        let val = if units == WindowFrameUnits::Rows {
            coerce_value(val, DataType::Int64)?
        } else {
            val
        };
        match val {
            Value::Int32(v) if v >= 0 => Ok(v as u64),
            Value::Int64(v) if v >= 0 => Ok(v as u64),
            Value::UInt64(v) => Ok(v),
            _ => Err(Error::SqlPlan(
                "window offset must be a non-negative integer".into(),
            )),
        }
    };
    let parse_bound = |b: &ast::WindowFrameBound| -> Result<WindowFrameBoundSpec> {
        match b {
            ast::WindowFrameBound::CurrentRow => Ok(WindowFrameBoundSpec::CurrentRow),
            ast::WindowFrameBound::Preceding(None) => Ok(WindowFrameBoundSpec::UnboundedPreceding),
            ast::WindowFrameBound::Following(None) => Ok(WindowFrameBoundSpec::UnboundedFollowing),
            ast::WindowFrameBound::Preceding(Some(e)) => {
                Ok(WindowFrameBoundSpec::Preceding(offset(e)?))
            }
            ast::WindowFrameBound::Following(Some(e)) => {
                Ok(WindowFrameBoundSpec::Following(offset(e)?))
            }
        }
    };

    let start = parse_bound(&wf.start_bound)?;
    let end = match &wf.end_bound {
        Some(eb) => parse_bound(eb)?,
        None => WindowFrameBoundSpec::CurrentRow,
    };

    if start == WindowFrameBoundSpec::UnboundedFollowing {
        return Err(Error::SqlPlan(
            "window frame start cannot be UNBOUNDED FOLLOWING".into(),
        ));
    }
    if end == WindowFrameBoundSpec::UnboundedPreceding {
        return Err(Error::SqlPlan(
            "window frame end cannot be UNBOUNDED PRECEDING".into(),
        ));
    }
    if matches!(
        (start, end),
        (
            WindowFrameBoundSpec::CurrentRow,
            WindowFrameBoundSpec::Preceding(_)
        ) | (
            WindowFrameBoundSpec::Following(_),
            WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::CurrentRow
        )
    ) {
        return Err(Error::SqlPlan("invalid window frame bounds".into()));
    }

    let mut frame = WindowFrameSpec { units, start, end };
    if frame.has_range_offset() && ty == Some(DataType::Timestamp) {
        frame.units = WindowFrameUnits::RangeMicros;
    }
    frame.validate_order(order_by.len(), ty)?;
    Ok(frame)
}

pub(super) fn is_window_func_name(name: &str) -> bool {
    matches!(
        name,
        "row_number"
            | "rank"
            | "dense_rank"
            | "lag"
            | "lead"
            | "first_value"
            | "last_value"
            | "nth_value"
            | "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
    )
}

fn resolve_window_kind_and_type(
    name: &str,
    has_wildcard: bool,
    args: &[HirExpr],
) -> Result<(WindowFuncKind, DataType, bool)> {
    match name {
        "row_number" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("ROW_NUMBER() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::RowNumber, DataType::Int64, false))
        }
        "rank" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("RANK() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::Rank, DataType::Int64, false))
        }
        "dense_rank" => {
            if !args.is_empty() || has_wildcard {
                return Err(Error::SqlPlan("DENSE_RANK() takes 0 arguments".into()));
            }
            Ok((WindowFuncKind::DenseRank, DataType::Int64, false))
        }
        "lag" => {
            if !(1..=3).contains(&args.len()) || has_wildcard {
                return Err(Error::SqlPlan("LAG expects 1 to 3 arguments".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Lag, ty, true))
        }
        "lead" => {
            if !(1..=3).contains(&args.len()) || has_wildcard {
                return Err(Error::SqlPlan("LEAD expects 1 to 3 arguments".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Lead, ty, true))
        }
        "first_value" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan("FIRST_VALUE expects 1 argument".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::FirstValue, ty, true))
        }
        "last_value" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan("LAST_VALUE expects 1 argument".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::LastValue, ty, true))
        }
        "nth_value" => {
            if args.len() != 2 || has_wildcard {
                return Err(Error::SqlPlan("NTH_VALUE expects 2 arguments".into()));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::NthValue, ty, true))
        }
        "count" => {
            if has_wildcard {
                Ok((WindowFuncKind::CountStar, DataType::Int64, false))
            } else if args.len() == 1 {
                Ok((WindowFuncKind::Count, DataType::Int64, false))
            } else {
                Err(Error::SqlPlan(
                    "COUNT window function expects 1 argument".into(),
                ))
            }
        }
        "sum" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "SUM window function expects 1 argument".into(),
                ));
            }
            let ty = match args[0].inferred_type() {
                Some(DataType::Float32 | DataType::Float64) => DataType::Float64,
                Some(DataType::UInt64) => DataType::UInt64,
                _ => DataType::Int64,
            };
            Ok((WindowFuncKind::Sum, ty, true))
        }
        "avg" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "AVG window function expects 1 argument".into(),
                ));
            }
            Ok((WindowFuncKind::Avg, DataType::Float64, true))
        }
        "min" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "MIN window function expects 1 argument".into(),
                ));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Min, ty, true))
        }
        "max" => {
            if args.len() != 1 || has_wildcard {
                return Err(Error::SqlPlan(
                    "MAX window function expects 1 argument".into(),
                ));
            }
            let ty = args[0].inferred_type().unwrap_or(DataType::VarChar);
            Ok((WindowFuncKind::Max, ty, true))
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported window function '{other}'"
        ))),
    }
}

/// Resolve the `WINDOW` clause of one `SELECT`. A definition may build on an earlier one.
pub(super) fn resolve_named_windows(
    defs: &[ast::NamedWindowDefinition],
) -> Result<HashMap<String, ast::WindowSpec>> {
    let mut out = HashMap::with_capacity(defs.len());
    for ast::NamedWindowDefinition(name, def) in defs {
        let spec = match def {
            ast::NamedWindowExpr::NamedWindow(base) => lookup_window(&out, base)?.clone(),
            ast::NamedWindowExpr::WindowSpec(spec) => extend_window(&out, spec)?,
        };
        let name = normalize_ident(name);
        if out.insert(name.clone(), spec).is_some() {
            return Err(Error::SqlPlan(format!(
                "window '{name}' is already defined"
            )));
        }
    }
    Ok(out)
}

fn lookup_window<'a>(
    windows: &'a HashMap<String, ast::WindowSpec>,
    name: &ast::Ident,
) -> Result<&'a ast::WindowSpec> {
    let name = normalize_ident(name);
    windows
        .get(&name)
        .ok_or_else(|| Error::SqlPlan(format!("window '{name}' does not exist")))
}

/// Expand `(w ORDER BY ...)`. PostgreSQL lets the new window add an ordering and a frame, but
/// not replace what `w` already fixes.
fn extend_window(
    windows: &HashMap<String, ast::WindowSpec>,
    spec: &ast::WindowSpec,
) -> Result<ast::WindowSpec> {
    let Some(base_name) = &spec.window_name else {
        return Ok(spec.clone());
    };
    let base = lookup_window(windows, base_name)?;
    if !spec.partition_by.is_empty() {
        return Err(Error::SqlPlan(format!(
            "cannot override PARTITION BY clause of window '{base_name}'"
        )));
    }
    if !spec.order_by.is_empty() && !base.order_by.is_empty() {
        return Err(Error::SqlPlan(format!(
            "cannot override ORDER BY clause of window '{base_name}'"
        )));
    }
    if base.window_frame.is_some() {
        return Err(Error::SqlPlan(format!(
            "cannot copy window '{base_name}' because it has a frame clause"
        )));
    }
    Ok(ast::WindowSpec {
        window_name: None,
        partition_by: base.partition_by.clone(),
        order_by: if spec.order_by.is_empty() {
            base.order_by.clone()
        } else {
            spec.order_by.clone()
        },
        window_frame: spec.window_frame.clone(),
    })
}

fn extract_window_spec(ctx: &BinderCtx<'_>, f: &ast::Function) -> Result<ast::WindowSpec> {
    if f.null_treatment.is_some() {
        return Err(Error::SqlPlan(
            "IGNORE/RESPECT NULLS in window functions is not supported".into(),
        ));
    }
    let empty = HashMap::new();
    let windows = ctx.named_windows.last().unwrap_or(&empty);
    match f.over.as_ref() {
        Some(ast::WindowType::WindowSpec(spec)) => extend_window(windows, spec),
        Some(ast::WindowType::NamedWindow(name)) => lookup_window(windows, name).cloned(),
        None => unreachable!(),
    }
}

fn extract_window_raw_args(f: &ast::Function) -> Result<(bool, Vec<AstExpr>)> {
    let ast::FunctionArguments::List(list) = &f.args else {
        return Ok((false, Vec::new()));
    };
    if matches!(
        list.duplicate_treatment,
        Some(ast::DuplicateTreatment::Distinct)
    ) {
        return Err(Error::SqlPlan(
            "DISTINCT is not supported inside window functions".into(),
        ));
    }
    let mut has_wildcard = false;
    let mut exprs = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
                has_wildcard = true;
            }
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                exprs.push(e.clone());
            }
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported window function argument: {other}"
                )));
            }
        }
    }
    Ok((has_wildcard, exprs))
}

/// Binds an argument or key of a window call in the caller's scope.
type BindWindowExpr<'f, 'db> = dyn FnMut(&mut BinderCtx<'db>, &AstExpr) -> Result<HirExpr> + 'f;

/// Bind `func(...) [FILTER (WHERE p)] OVER (...)`.
pub(super) fn bind_window_call<'db>(
    ctx: &mut BinderCtx<'db>,
    f: &ast::Function,
    bind: &mut BindWindowExpr<'_, 'db>,
) -> Result<HirExpr> {
    let spec = extract_window_spec(ctx, f)?;
    let name = normalize_object_name(&f.name)?;
    let (mut has_wildcard, raw_args) = extract_window_raw_args(f)?;
    let mut args = Vec::with_capacity(raw_args.len());
    for a in &raw_args {
        args.push(bind(ctx, a)?);
    }
    if let Some(filter) = &f.filter {
        if !matches!(name.as_str(), "count" | "sum" | "avg" | "min" | "max") {
            return Err(Error::SqlPlan(format!(
                "FILTER is not supported for the non-aggregate window function {name}"
            )));
        }
        let pred = bind(ctx, filter)?;
        if let Some(ty) = pred.inferred_type()
            && ty != DataType::Bool
        {
            return Err(Error::SqlPlan(format!(
                "FILTER predicate must be BOOL, got {}",
                ty.name()
            )));
        }
        // These aggregates ignore NULL arguments, so excluded rows supply NULL.
        let arg = if has_wildcard {
            has_wildcard = false;
            HirExpr::Literal(Value::Int64(1))
        } else if args.len() == 1 {
            args.pop().unwrap()
        } else {
            return Err(Error::SqlPlan(format!(
                "aggregate {name} expects 1 argument, got {}",
                args.len()
            )));
        };
        args = vec![HirExpr::Case {
            operand: None,
            when_then: vec![(pred, arg)],
            else_expr: None,
        }];
    }

    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        partition_by.push(bind(ctx, p)?);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for o in &spec.order_by {
        let asc = !matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        order_by.push(HirOrderBy {
            expr: bind(ctx, &o.expr)?,
            asc,
            nulls_first: o.options.nulls_first.unwrap_or(!asc),
        });
    }

    if matches!(name.as_str(), "ntile" | "percent_rank" | "cume_dist") {
        if has_wildcard || args.len() != usize::from(name == "ntile") {
            return Err(Error::SqlPlan(format!(
                "{}() takes {} argument{}",
                name.to_ascii_uppercase(),
                usize::from(name == "ntile"),
                if name == "ntile" { "" } else { "s" }
            )));
        }
        return Ok(bind_distribution(&name, args.pop(), partition_by, order_by));
    }

    let (func, output_type, nullable) = resolve_window_kind_and_type(&name, has_wildcard, &args)?;
    let frame = bind_window_frame(spec.window_frame.as_ref(), &order_by)?;
    Ok(HirExpr::Window(Box::new(HirWindowExpr {
        func,
        args,
        partition_by,
        order_by,
        frame,
        output_type,
        nullable,
    })))
}

/// `NTILE`, `PERCENT_RANK` and `CUME_DIST` are arithmetic over `ROW_NUMBER`, `RANK` and
/// `COUNT(*)`. They ignore the window's frame clause.
fn bind_distribution(
    name: &str,
    buckets: Option<HirExpr>,
    partition_by: Vec<HirExpr>,
    order_by: Vec<HirOrderBy>,
) -> HirExpr {
    let window = |func, order_by: Vec<HirOrderBy>, frame_end| {
        HirExpr::Window(Box::new(HirWindowExpr {
            func,
            args: Vec::new(),
            partition_by: partition_by.clone(),
            order_by,
            frame: WindowFrameSpec {
                units: if frame_end == WindowFrameBoundSpec::CurrentRow {
                    WindowFrameUnits::Range
                } else {
                    WindowFrameUnits::Rows
                },
                start: WindowFrameBoundSpec::UnboundedPreceding,
                end: frame_end,
            },
            output_type: DataType::Int64,
            nullable: false,
        }))
    };
    let binary = |left, op, right| HirExpr::Binary {
        left: Box::new(left),
        op,
        right: Box::new(right),
    };
    let float = |expr| HirExpr::Cast {
        expr: Box::new(expr),
        target: DataType::Float64,
    };
    let one = || HirExpr::Literal(Value::Int64(1));
    use WindowFrameBoundSpec::{CurrentRow, UnboundedFollowing};
    let total = window(
        WindowFuncKind::CountStar,
        order_by.clone(),
        UnboundedFollowing,
    );
    match name {
        "ntile" => HirExpr::ScalarFunc {
            func: ScalarFunc::Ntile,
            args: vec![
                window(WindowFuncKind::RowNumber, order_by, CurrentRow),
                total,
                buckets.expect("checked arity"),
            ],
        },
        // (rank - 1) / (rows - 1), and 0 for a single row.
        "percent_rank" => binary(
            float(binary(
                window(WindowFuncKind::Rank, order_by, CurrentRow),
                BinaryOp::Sub,
                one(),
            )),
            BinaryOp::Div,
            float(HirExpr::ScalarFunc {
                func: ScalarFunc::Greatest,
                args: vec![binary(total, BinaryOp::Sub, one()), one()],
            }),
        ),
        // Rows up to the last peer of the current row, over all rows.
        _ => {
            let end = if order_by.is_empty() {
                UnboundedFollowing
            } else {
                CurrentRow
            };
            binary(
                float(window(WindowFuncKind::CountStar, order_by, end)),
                BinaryOp::Div,
                float(total),
            )
        }
    }
}
