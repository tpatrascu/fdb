use super::*;

const NUMERIC_RANGE: &str =
    "RANGE window frames with numeric/interval offsets are scheduled for Phase 7";

pub(crate) fn view_bind_error(error: Error) -> Error {
    match error {
        Error::SqlPlan(msg) if msg == NUMERIC_RANGE => Error::ViewNotIncremental(msg),
        other => other,
    }
}

fn bind_window_frame(
    frame: Option<&ast::WindowFrame>,
    has_order_by: bool,
) -> Result<WindowFrameSpec> {
    let Some(wf) = frame else {
        return Ok(if has_order_by {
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

    let parse_bound = |b: &ast::WindowFrameBound| -> Result<WindowFrameBoundSpec> {
        match b {
            ast::WindowFrameBound::CurrentRow => Ok(WindowFrameBoundSpec::CurrentRow),
            ast::WindowFrameBound::Preceding(None) => Ok(WindowFrameBoundSpec::UnboundedPreceding),
            ast::WindowFrameBound::Following(None) => Ok(WindowFrameBoundSpec::UnboundedFollowing),
            ast::WindowFrameBound::Preceding(Some(e)) => {
                if units == WindowFrameUnits::Range {
                    return Err(Error::SqlPlan(NUMERIC_RANGE.into()));
                }
                let bound = bind_expr_no_scope(e)?;
                let val = eval_expr(&bound, &[], &[])?;
                let n = match coerce_value(val, DataType::Int64)? {
                    Value::Int64(n) if n >= 0 => n as u64,
                    _ => {
                        return Err(Error::SqlPlan(
                            "window frame PRECEDING offset must be a non-negative integer".into(),
                        ));
                    }
                };
                Ok(WindowFrameBoundSpec::Preceding(n))
            }
            ast::WindowFrameBound::Following(Some(e)) => {
                if units == WindowFrameUnits::Range {
                    return Err(Error::SqlPlan(NUMERIC_RANGE.into()));
                }
                let bound = bind_expr_no_scope(e)?;
                let val = eval_expr(&bound, &[], &[])?;
                let n = match coerce_value(val, DataType::Int64)? {
                    Value::Int64(n) if n >= 0 => n as u64,
                    _ => {
                        return Err(Error::SqlPlan(
                            "window frame FOLLOWING offset must be a non-negative integer".into(),
                        ));
                    }
                };
                Ok(WindowFrameBoundSpec::Following(n))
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

    Ok(WindowFrameSpec { units, start, end })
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

fn extract_window_spec(f: &ast::Function) -> Result<&ast::WindowSpec> {
    if f.filter.is_some() {
        return Err(Error::SqlPlan(
            "window FILTER (WHERE ...) is not supported".into(),
        ));
    }
    if f.null_treatment.is_some() {
        return Err(Error::SqlPlan(
            "IGNORE/RESPECT NULLS in window functions is not supported".into(),
        ));
    }
    match f.over.as_ref() {
        Some(ast::WindowType::WindowSpec(spec)) => {
            if spec.window_name.is_some() {
                return Err(Error::SqlPlan(
                    "named WINDOW references are not yet supported".into(),
                ));
            }
            Ok(spec)
        }
        Some(ast::WindowType::NamedWindow(_)) => Err(Error::SqlPlan(
            "named WINDOW definitions are not yet supported".into(),
        )),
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

pub(super) fn bind_window_function(
    ctx: &mut BinderCtx<'_>,
    f: &ast::Function,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
) -> Result<HirExpr> {
    let spec = extract_window_spec(f)?;
    let name = normalize_object_name(&f.name)?;
    let (has_wildcard, raw_args) = extract_window_raw_args(f)?;
    let mut args = Vec::with_capacity(raw_args.len());
    for a in &raw_args {
        args.push(bind_hir_expr(
            ctx,
            a,
            scope,
            outer_scopes,
            ExprFlags::FILTER,
        )?);
    }
    let (func, output_type, nullable) = resolve_window_kind_and_type(&name, has_wildcard, &args)?;
    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        partition_by.push(bind_hir_expr(
            ctx,
            p,
            scope,
            outer_scopes,
            ExprFlags::FILTER,
        )?);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for o in &spec.order_by {
        let asc = !matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = o.options.nulls_first.unwrap_or(!asc);
        order_by.push(HirOrderBy {
            expr: bind_hir_expr(ctx, &o.expr, scope, outer_scopes, ExprFlags::FILTER)?,
            asc,
            nulls_first,
        });
    }
    let frame = bind_window_frame(spec.window_frame.as_ref(), !order_by.is_empty())?;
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

pub(super) fn bind_window_function_post_agg(
    ctx: &mut BinderCtx<'_>,
    f: &ast::Function,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    group_by: &[HirExpr],
    aggregates: &mut Vec<HirAggregate>,
) -> Result<HirExpr> {
    let spec = extract_window_spec(f)?;
    let name = normalize_object_name(&f.name)?;
    let (has_wildcard, raw_args) = extract_window_raw_args(f)?;
    let mut args = Vec::with_capacity(raw_args.len());
    for a in &raw_args {
        args.push(bind_post_agg_expr(
            ctx,
            a,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            false,
        )?);
    }
    let (func, output_type, nullable) = resolve_window_kind_and_type(&name, has_wildcard, &args)?;
    let mut partition_by = Vec::with_capacity(spec.partition_by.len());
    for p in &spec.partition_by {
        partition_by.push(bind_post_agg_expr(
            ctx,
            p,
            scope,
            outer_scopes,
            group_by,
            aggregates,
            false,
        )?);
    }
    let mut order_by = Vec::with_capacity(spec.order_by.len());
    for o in &spec.order_by {
        let asc = !matches!(o.options.sort, Some(ast::OrderBySort::Desc));
        let nulls_first = o.options.nulls_first.unwrap_or(!asc);
        order_by.push(HirOrderBy {
            expr: bind_post_agg_expr(
                ctx,
                &o.expr,
                scope,
                outer_scopes,
                group_by,
                aggregates,
                false,
            )?,
            asc,
            nulls_first,
        });
    }
    let frame = bind_window_frame(spec.window_frame.as_ref(), !order_by.is_empty())?;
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
