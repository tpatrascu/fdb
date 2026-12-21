use super::*;

pub(super) fn bind_expr_no_scope(expr: &AstExpr) -> Result<BoundExpr> {
    bind_scalar_expr(expr, &Scope::empty())
}

pub(super) fn bind_scalar_expr(expr: &AstExpr, scope: &Scope<'_>) -> Result<BoundExpr> {
    check_ast_expr_budget(expr)?;
    let mut no_ctx = None;
    let hir = bind_hir_expr_inner(&mut no_ctx, expr, scope, &[], ExprFlags::SCALAR_ONLY)?;
    hir.to_bound_expr()
}

pub(super) fn bind_hir_expr(
    ctx: &mut BinderCtx<'_>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    check_ast_expr_budget(expr)?;
    let mut opt_ctx = Some(ctx);
    bind_hir_expr_inner(&mut opt_ctx, expr, scope, outer_scopes, flags)
}

pub(super) fn bind_hir_expr_inner(
    ctx: &mut Option<&mut BinderCtx<'_>>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    if let Some(ctx) = ctx {
        ctx.enter_expr()?;
    }
    let bound =
        crate::stack::try_guarded(|| bind_hir_expr_node(ctx, expr, scope, outer_scopes, flags));
    if let Some(ctx) = ctx {
        ctx.leave_expr();
    }
    bound
}

fn bind_hir_expr_node(
    ctx: &mut Option<&mut BinderCtx<'_>>,
    expr: &AstExpr,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    match expr {
        AstExpr::Identifier(ident) => {
            let name = normalize_ident(ident);
            let (depth, index, col) = resolve_unqualified_chain(scope, outer_scopes, &name)?;
            Ok(HirExpr::ColumnRef {
                depth,
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            })
        }
        AstExpr::CompoundIdentifier(idents) => {
            if idents.len() != 2 {
                return Err(Error::SqlPlan(format!(
                    "unsupported compound identifier '{expr}'"
                )));
            }
            let qual = normalize_ident(&idents[0]);
            let col_name = normalize_ident(&idents[1]);
            let (depth, index, col) =
                resolve_qualified_chain(scope, outer_scopes, &qual, &col_name)?;
            Ok(HirExpr::ColumnRef {
                depth,
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            })
        }
        AstExpr::Value(vs) => bind_literal_value_hir(&vs.value),
        AstExpr::Interval(iv) => Ok(HirExpr::Duration(parse_interval_micros(iv)?)),
        AstExpr::TypedString(ts) => {
            let target = sql_data_type_to_fdb(&ts.data_type)?;
            let raw = match &ts.value.value {
                AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => s.clone(),
                other => other.to_string(),
            };
            Ok(HirExpr::Literal(coerce_value(Value::VarChar(raw), target)?))
        }
        AstExpr::Nested(inner) => bind_hir_expr_inner(ctx, inner, scope, outer_scopes, flags),
        AstExpr::UnaryOp { op, expr } => {
            let inner = bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?;
            bind_unary_hir(op, inner)
        }
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let mapped = map_binary_op(op)?;
            let chain = collect_ast_chain(left, right, op);
            let mut bound_items = Vec::with_capacity(chain.len());
            for item in chain {
                bound_items.push(bind_hir_expr_inner(ctx, item, scope, outer_scopes, flags)?);
            }
            Ok(fold_balanced_hir(bound_items, mapped))
        }
        AstExpr::BinaryOp { left, op, right } => {
            let l = bind_hir_expr_inner(ctx, left, scope, outer_scopes, flags)?;
            let r = bind_hir_expr_inner(ctx, right, scope, outer_scopes, flags)?;
            bind_binary_hir(l, op, r)
        }
        AstExpr::IsNull(e) => Ok(HirExpr::IsNull(Box::new(bind_hir_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            flags,
        )?))),
        AstExpr::IsNotNull(e) => Ok(HirExpr::IsNotNull(Box::new(bind_hir_expr_inner(
            ctx,
            e,
            scope,
            outer_scopes,
            flags,
        )?))),
        AstExpr::IsDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, l, scope, outer_scopes, flags)?),
            op: BinaryOp::IsDistinctFrom,
            right: Box::new(bind_hir_expr_inner(ctx, r, scope, outer_scopes, flags)?),
        }),
        AstExpr::IsNotDistinctFrom(l, r) => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, l, scope, outer_scopes, flags)?),
            op: BinaryOp::IsNotDistinctFrom,
            right: Box::new(bind_hir_expr_inner(ctx, r, scope, outer_scopes, flags)?),
        }),
        AstExpr::Between {
            expr,
            negated,
            low,
            high,
        } => Ok(HirExpr::Between {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            low: Box::new(bind_hir_expr_inner(ctx, low, scope, outer_scopes, flags)?),
            high: Box::new(bind_hir_expr_inner(ctx, high, scope, outer_scopes, flags)?),
            negated: *negated,
        }),
        AstExpr::In {
            expr,
            target,
            negated,
            ..
        } => match target {
            ast::InTarget::List(list) => {
                let lhs = bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?;
                let mut bound_list = Vec::with_capacity(list.len());
                for item in list {
                    bound_list.push(bind_hir_expr_inner(ctx, item, scope, outer_scopes, flags)?);
                }
                Ok(HirExpr::InList {
                    expr: Box::new(lhs),
                    list: bound_list,
                    negated: *negated,
                })
            }
            ast::InTarget::Subquery(sub) => {
                if !flags.allow_subqueries {
                    return Err(Error::SqlPlan(format!(
                        "IN (subquery) is not allowed in {}",
                        flags.subquery_context
                    )));
                }
                let lhs = bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?;
                let binder_ctx = ctx
                    .as_deref_mut()
                    .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
                let mut child_outers = outer_scopes.to_vec();
                child_outers.push(scope);
                let bound_sub = bind_query_ctx(binder_ctx, sub, &child_outers)?;
                if bound_sub.output_columns.len() != 1 {
                    return Err(Error::SqlPlan(format!(
                        "IN subquery must return exactly 1 column, got {}",
                        bound_sub.output_columns.len()
                    )));
                }
                Ok(HirExpr::InSubquery {
                    expr: Box::new(lhs),
                    subquery: Box::new(bound_sub),
                    negated: *negated,
                })
            }
            other => Err(Error::SqlPlan(format!("unsupported IN target: {other}"))),
        },
        AstExpr::Exists { subquery, negated } => {
            if !flags.allow_subqueries {
                return Err(Error::SqlPlan(format!(
                    "EXISTS (subquery) is not allowed in {}",
                    flags.subquery_context
                )));
            }
            let binder_ctx = ctx
                .as_deref_mut()
                .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let bound_sub = bind_query_ctx(binder_ctx, subquery, &child_outers)?;
            Ok(HirExpr::Exists {
                subquery: Box::new(bound_sub),
                negated: *negated,
            })
        }
        AstExpr::Subquery(sub) => {
            if !flags.allow_subqueries {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery is not allowed in {}",
                    flags.subquery_context
                )));
            }
            let binder_ctx = ctx
                .as_deref_mut()
                .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
            let mut child_outers = outer_scopes.to_vec();
            child_outers.push(scope);
            let bound_sub = bind_query_ctx(binder_ctx, sub, &child_outers)?;
            if bound_sub.output_columns.len() != 1 {
                return Err(Error::SqlPlan(format!(
                    "scalar subquery must return exactly 1 column, got {}",
                    bound_sub.output_columns.len()
                )));
            }
            Ok(HirExpr::ScalarSubquery(Box::new(bound_sub)))
        }
        AstExpr::Like {
            negated,
            expr,
            pattern,
            ..
        } => Ok(HirExpr::Like {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            pattern: Box::new(bind_hir_expr_inner(
                ctx,
                pattern,
                scope,
                outer_scopes,
                flags,
            )?),
            negated: *negated,
            case_insensitive: false,
        }),
        AstExpr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => Ok(HirExpr::Like {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            pattern: Box::new(bind_hir_expr_inner(
                ctx,
                pattern,
                scope,
                outer_scopes,
                flags,
            )?),
            negated: *negated,
            case_insensitive: true,
        }),
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            let op = operand
                .as_ref()
                .map(|o| bind_hir_expr_inner(ctx, o, scope, outer_scopes, flags).map(Box::new))
                .transpose()?;
            let mut wt = Vec::with_capacity(conditions.len());
            for cw in conditions {
                wt.push((
                    bind_hir_expr_inner(ctx, &cw.condition, scope, outer_scopes, flags)?,
                    bind_hir_expr_inner(ctx, &cw.result, scope, outer_scopes, flags)?,
                ));
            }
            let el = else_result
                .as_ref()
                .map(|e| bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags).map(Box::new))
                .transpose()?;
            Ok(HirExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Cast {
            expr, data_type, ..
        } => Ok(HirExpr::Cast {
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
            target: sql_data_type_to_fdb(data_type)?,
        }),
        AstExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut args = vec![bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?];
            let from = substring_from
                .as_ref()
                .map(|e| bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags))
                .transpose()?
                .unwrap_or(HirExpr::Literal(Value::Int64(1)));
            args.push(from);
            if let Some(len) = substring_for {
                args.push(bind_hir_expr_inner(ctx, len, scope, outer_scopes, flags)?);
            }
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Substring,
                args,
            })
        }
        AstExpr::Trim { expr, .. } => Ok(HirExpr::ScalarFunc {
            func: ScalarFunc::Trim,
            args: vec![bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?],
        }),
        AstExpr::Floor { expr: inner, field } => {
            validate_ceil_floor_field(field, "FLOOR", expr)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Floor,
                args: vec![bind_hir_expr_inner(ctx, inner, scope, outer_scopes, flags)?],
            })
        }
        AstExpr::Ceil { expr: inner, field } => {
            validate_ceil_floor_field(field, "CEIL", expr)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::Ceil,
                args: vec![bind_hir_expr_inner(ctx, inner, scope, outer_scopes, flags)?],
            })
        }
        AstExpr::Function(f) => {
            if f.over.is_some() {
                if !flags.allow_windows {
                    return Err(Error::SqlPlan(
                        "window functions are only allowed in SELECT and ORDER BY".into(),
                    ));
                }
                let binder_ctx = ctx
                    .as_deref_mut()
                    .ok_or_else(|| Error::SqlPlan("window function not allowed here".into()))?;
                return bind_window_function(binder_ctx, f, scope, outer_scopes);
            }
            let raw_args = extract_function_args(&f.args)?;
            let func = resolve_scalar_func(f, raw_args.len())?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_hir_expr_inner(ctx, &a, scope, outer_scopes, flags)?);
            }
            validate_scalar_arity(func, args.len())?;
            Ok(HirExpr::ScalarFunc { func, args })
        }
        other => Err(Error::SqlPlan(format!(
            "unsupported SQL expression: {other}"
        ))),
    }
}

fn bind_literal_value_hir(v: &AstValue) -> Result<HirExpr> {
    match v {
        AstValue::Null => Ok(HirExpr::Literal(Value::Null)),
        AstValue::Boolean(b) => Ok(HirExpr::Literal(Value::Bool(*b))),
        AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => {
            Ok(HirExpr::Literal(Value::VarChar(s.clone())))
        }
        AstValue::HexStringLiteral(h) => {
            let bytes = decode_hex_bytes(h)?;
            Ok(HirExpr::Literal(Value::VarBytes(bytes)))
        }
        AstValue::Number(s, _) => {
            if let Ok(i) = s.parse::<i64>() {
                Ok(HirExpr::Literal(Value::Int64(i)))
            } else if let Ok(u) = s.parse::<u64>() {
                Ok(HirExpr::Literal(Value::UInt64(u)))
            } else if let Ok(f) = s.parse::<f64>() {
                Ok(HirExpr::Literal(Value::Float64(f)))
            } else {
                Err(Error::SqlParse(format!("invalid numeric literal '{s}'")))
            }
        }
        AstValue::Placeholder(p) => {
            let idx = if let Some(num) = p.strip_prefix('$') {
                num.parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .ok_or_else(|| {
                        Error::SqlParse(format!("invalid parameter placeholder '{p}'"))
                    })?
            } else {
                return Err(Error::SqlParse(format!(
                    "use PostgreSQL positional parameters ($1, $2, ...), got '{p}'"
                )));
            };
            Ok(HirExpr::Param { index: idx })
        }
        other => Err(Error::SqlPlan(format!("unsupported SQL literal: {other}"))),
    }
}

fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    let s = hex
        .strip_prefix("0x")
        .or_else(|| hex.strip_prefix("0X"))
        .unwrap_or(hex);
    if !s.is_ascii() {
        return Err(Error::SqlParse(format!("invalid hex literal '{hex}'")));
    }
    if !s.len().is_multiple_of(2) {
        return Err(Error::SqlParse(format!(
            "hex literal '{hex}' must have an even number of digits"
        )));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for pair in s.as_bytes().as_chunks::<2>().0 {
        let pair_str = std::str::from_utf8(pair)
            .map_err(|_| Error::SqlParse(format!("invalid hex literal '{hex}'")))?;
        let b = u8::from_str_radix(pair_str, 16)
            .map_err(|_| Error::SqlParse(format!("invalid hex literal '{hex}'")))?;
        out.push(b);
    }
    Ok(out)
}

pub(super) fn map_unary_op(op: &ast::UnaryOperator) -> Result<UnaryOp> {
    match op {
        ast::UnaryOperator::Minus => Ok(UnaryOp::Neg),
        ast::UnaryOperator::Plus => Ok(UnaryOp::Pos),
        ast::UnaryOperator::Not => Ok(UnaryOp::Not),
        other => Err(Error::SqlPlan(format!(
            "unsupported unary operator: {other}"
        ))),
    }
}

pub(super) fn bind_unary_hir(op: &ast::UnaryOperator, inner: HirExpr) -> Result<HirExpr> {
    let mapped = map_unary_op(op)?;
    match (mapped, inner.inferred_expr_type()) {
        (UnaryOp::Not, Some(ExprType::Duration)) => {
            return Err(Error::SqlPlan(
                "unary NOT is not supported for INTERVAL".into(),
            ));
        }
        (UnaryOp::Not, Some(ExprType::Value(DataType::Timestamp))) => {
            return Err(Error::SqlPlan(
                "unary NOT is not supported for TIMESTAMP".into(),
            ));
        }
        (UnaryOp::Neg | UnaryOp::Pos, Some(ExprType::Value(DataType::Timestamp))) => {
            return Err(Error::SqlPlan(format!(
                "unary operator {op} is not supported for TIMESTAMP"
            )));
        }
        _ => {}
    }
    Ok(HirExpr::Unary {
        op: mapped,
        expr: Box::new(inner),
    })
}

pub(super) fn bind_binary_hir(
    left: HirExpr,
    op: &ast::BinaryOperator,
    right: HirExpr,
) -> Result<HirExpr> {
    let mapped = map_binary_op(op)?;
    let lt = left.inferred_expr_type();
    let rt = right.inferred_expr_type();
    let final_op = match mapped {
        BinaryOp::Add => match (lt, rt) {
            (Some(ExprType::Value(DataType::Timestamp)), Some(ExprType::Duration))
            | (Some(ExprType::Duration), Some(ExprType::Value(DataType::Timestamp))) => {
                BinaryOp::TsAdd
            }
            (Some(ExprType::Value(DataType::Timestamp)), None) => {
                if right.is_known_null() {
                    BinaryOp::TsAdd
                } else {
                    return Err(Error::SqlPlan(
                        "cannot add untyped parameter to TIMESTAMP; use an INTERVAL expression"
                            .into(),
                    ));
                }
            }
            (None, Some(ExprType::Value(DataType::Timestamp))) => {
                if left.is_known_null() {
                    BinaryOp::TsAdd
                } else {
                    return Err(Error::SqlPlan(
                        "cannot add untyped parameter to TIMESTAMP; use an INTERVAL expression"
                            .into(),
                    ));
                }
            }
            (Some(ExprType::Value(DataType::Timestamp)), Some(other)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot add TIMESTAMP and {}",
                    other.name()
                )));
            }
            (Some(other), Some(ExprType::Value(DataType::Timestamp))) => {
                return Err(Error::SqlPlan(format!(
                    "cannot add {} and TIMESTAMP",
                    other.name()
                )));
            }
            (Some(ExprType::Duration), Some(ExprType::Duration)) => BinaryOp::Add,
            (Some(ExprType::Duration), None) => {
                if right.is_known_null() {
                    BinaryOp::Add
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in INTERVAL addition; add an explicit CAST (e.g., CAST($1 AS TIMESTAMP))"
                            .into(),
                    ));
                }
            }
            (None, Some(ExprType::Duration)) => {
                if left.is_known_null() {
                    BinaryOp::Add
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in INTERVAL addition; add an explicit CAST (e.g., CAST($1 AS TIMESTAMP))"
                            .into(),
                    ));
                }
            }
            (Some(ExprType::Duration), Some(other)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot add INTERVAL and {}",
                    other.name()
                )));
            }
            (Some(other), Some(ExprType::Duration)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot add {} and INTERVAL",
                    other.name()
                )));
            }
            _ => BinaryOp::Add,
        },
        BinaryOp::Sub => match (lt, rt) {
            (Some(ExprType::Value(DataType::Timestamp)), Some(ExprType::Duration)) => {
                BinaryOp::TsSub
            }
            (
                Some(ExprType::Value(DataType::Timestamp)),
                Some(ExprType::Value(DataType::Timestamp)),
            ) => BinaryOp::TsDiff,
            (Some(ExprType::Value(DataType::Timestamp)), None) => {
                if right.is_known_null() {
                    BinaryOp::TsSub
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in TIMESTAMP subtraction; add an explicit CAST (e.g., CAST($1 AS TIMESTAMP))"
                            .into(),
                    ));
                }
            }
            (None, Some(ExprType::Value(DataType::Timestamp))) => {
                if left.is_known_null() {
                    BinaryOp::TsDiff
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in TIMESTAMP subtraction; add an explicit CAST (e.g., CAST($1 AS TIMESTAMP))"
                            .into(),
                    ));
                }
            }
            (Some(ExprType::Duration), Some(ExprType::Value(DataType::Timestamp))) => {
                return Err(Error::SqlPlan(
                    "cannot subtract TIMESTAMP from INTERVAL".into(),
                ));
            }
            (Some(ExprType::Value(DataType::Timestamp)), Some(other)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot subtract {} from TIMESTAMP",
                    other.name()
                )));
            }
            (Some(other), Some(ExprType::Value(DataType::Timestamp))) => {
                return Err(Error::SqlPlan(format!(
                    "cannot subtract TIMESTAMP from {}",
                    other.name()
                )));
            }
            (Some(ExprType::Duration), Some(ExprType::Duration)) => BinaryOp::Sub,
            (Some(ExprType::Duration), None) => {
                if right.is_known_null() {
                    BinaryOp::Sub
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in INTERVAL subtraction; add an explicit CAST".into(),
                    ));
                }
            }
            (None, Some(ExprType::Duration)) => {
                if left.is_known_null() {
                    BinaryOp::Sub
                } else {
                    return Err(Error::SqlPlan(
                        "ambiguous parameter in INTERVAL subtraction; add an explicit CAST (e.g., CAST($1 AS TIMESTAMP))"
                            .into(),
                    ));
                }
            }
            (Some(ExprType::Duration), Some(other)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot subtract {} from INTERVAL",
                    other.name()
                )));
            }
            (Some(other), Some(ExprType::Duration)) => {
                return Err(Error::SqlPlan(format!(
                    "cannot subtract INTERVAL from {}",
                    other.name()
                )));
            }
            _ => BinaryOp::Sub,
        },
        BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            if matches!(
                lt,
                Some(ExprType::Value(DataType::Timestamp) | ExprType::Duration)
            ) || matches!(
                rt,
                Some(ExprType::Value(DataType::Timestamp) | ExprType::Duration)
            ) {
                return Err(Error::SqlPlan(format!(
                    "operator {} is not supported for TIMESTAMP or INTERVAL",
                    mapped.symbol()
                )));
            }
            mapped
        }
        other => other,
    };
    Ok(HirExpr::Binary {
        left: Box::new(left),
        op: final_op,
        right: Box::new(right),
    })
}

/// Parse a fixed-duration `INTERVAL` literal into exact signed 64-bit microseconds.
///
/// Shared across ordinary expressions, grouped expressions, and bounded `RANGE` window frame
/// offsets. Rejects calendar units (months/years/weeks), compound qualifiers, precisions,
/// dynamic interval text, fractional microseconds, and 64-bit overflow at bind time.
pub(super) fn parse_interval_micros(interval: &ast::Interval) -> Result<i64> {
    if interval.last_field.is_some() {
        return Err(Error::SqlPlan(format!(
            "unsupported compound INTERVAL qualifier in '{interval}'"
        )));
    }
    if interval.leading_precision.is_some() || interval.fractional_seconds_precision.is_some() {
        return Err(Error::SqlPlan(format!(
            "unsupported INTERVAL field precision in '{interval}'"
        )));
    }

    match (interval.value.as_ref(), &interval.leading_field) {
        (AstExpr::Value(vs), None) => match &vs.value {
            AstValue::SingleQuotedString(raw) => {
                let mut parts = raw.split_ascii_whitespace();
                let Some(qty_str) = parts.next() else {
                    return Err(Error::SqlPlan(format!(
                        "invalid INTERVAL literal '{interval}': expected '<quantity> <unit>'"
                    )));
                };
                let Some(unit_str) = parts.next() else {
                    return Err(Error::SqlPlan(format!(
                        "invalid INTERVAL literal '{interval}': missing unit"
                    )));
                };
                if parts.next().is_some() {
                    return Err(Error::SqlPlan(format!(
                        "unsupported multi-field or ambiguous INTERVAL literal '{interval}'"
                    )));
                }
                let unit_us = interval_unit_str_to_us(unit_str, interval)?;
                parse_signed_decimal_micros(qty_str, unit_us, interval)
            }
            _ => Err(Error::SqlPlan(format!(
                "invalid INTERVAL literal '{interval}': expected quoted string or single-field qualifier"
            ))),
        },
        (AstExpr::Value(vs), Some(field)) => {
            let unit_us = interval_field_to_us(field, interval)?;
            match &vs.value {
                AstValue::SingleQuotedString(raw) => {
                    parse_signed_decimal_micros(raw.trim(), unit_us, interval)
                }
                AstValue::Number(raw, false) => parse_signed_decimal_micros(raw, unit_us, interval),
                _ => Err(Error::SqlPlan(format!(
                    "invalid INTERVAL literal '{interval}': expected numeric or string literal"
                ))),
            }
        }
        (
            AstExpr::UnaryOp {
                op: op @ (ast::UnaryOperator::Minus | ast::UnaryOperator::Plus),
                expr,
            },
            Some(field),
        ) => {
            let unit_us = interval_field_to_us(field, interval)?;
            let AstExpr::Value(vs) = expr.as_ref() else {
                return Err(Error::SqlPlan(format!(
                    "dynamic INTERVAL expressions are not supported: '{interval}'"
                )));
            };
            let AstValue::Number(raw, false) = &vs.value else {
                return Err(Error::SqlPlan(format!(
                    "invalid INTERVAL literal '{interval}'"
                )));
            };
            let signed_raw = if matches!(op, ast::UnaryOperator::Minus) {
                format!("-{raw}")
            } else {
                format!("+{raw}")
            };
            parse_signed_decimal_micros(&signed_raw, unit_us, interval)
        }
        _ => Err(Error::SqlPlan(format!(
            "dynamic INTERVAL expressions are not supported: '{interval}'"
        ))),
    }
}

fn interval_unit_str_to_us(unit: &str, original: &ast::Interval) -> Result<i128> {
    match unit.to_ascii_lowercase().as_str() {
        "microsecond" | "microseconds" => Ok(1),
        "millisecond" | "milliseconds" => Ok(1_000),
        "second" | "seconds" => Ok(1_000_000),
        "minute" | "minutes" => Ok(60_000_000),
        "hour" | "hours" => Ok(3_600_000_000),
        "day" | "days" => Ok(86_400_000_000),
        _ => Err(Error::SqlPlan(format!(
            "unsupported INTERVAL unit '{unit}' in '{original}'"
        ))),
    }
}

fn interval_field_to_us(field: &ast::DateTimeField, original: &ast::Interval) -> Result<i128> {
    match field {
        ast::DateTimeField::Microsecond | ast::DateTimeField::Microseconds => Ok(1),
        ast::DateTimeField::Millisecond | ast::DateTimeField::Milliseconds => Ok(1_000),
        ast::DateTimeField::Second | ast::DateTimeField::Seconds => Ok(1_000_000),
        ast::DateTimeField::Minute | ast::DateTimeField::Minutes => Ok(60_000_000),
        ast::DateTimeField::Hour | ast::DateTimeField::Hours => Ok(3_600_000_000),
        ast::DateTimeField::Day | ast::DateTimeField::Days => Ok(86_400_000_000),
        other => Err(Error::SqlPlan(format!(
            "unsupported INTERVAL unit '{other}' in '{original}'"
        ))),
    }
}

fn parse_signed_decimal_micros(raw: &str, unit_us: i128, original: &ast::Interval) -> Result<i64> {
    let s = raw.trim();
    let (neg, unsigned) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (int_str, frac_str) = match unsigned.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (unsigned, None),
    };
    if int_str.is_empty() && frac_str.is_none_or(str::is_empty) {
        return Err(Error::SqlPlan(format!(
            "invalid INTERVAL literal '{original}': missing numeric quantity"
        )));
    }
    if !int_str.bytes().all(|b| b.is_ascii_digit())
        || frac_str.is_some_and(|f| f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(Error::SqlPlan(format!(
            "invalid INTERVAL literal '{original}': expected signed decimal quantity"
        )));
    }

    let overflow_err = || {
        Error::SqlPlan(format!(
            "INTERVAL literal '{original}' overflows 64-bit microseconds"
        ))
    };

    let mut int_val: i128 = 0;
    for b in int_str.bytes() {
        int_val = int_val
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(b - b'0')))
            .ok_or_else(overflow_err)?;
    }
    let scaled_int = int_val.checked_mul(unit_us).ok_or_else(overflow_err)?;

    let scaled_frac: i128 = if let Some(f) = frac_str {
        let trimmed = f.trim_end_matches('0');
        if trimmed.is_empty() {
            0
        } else {
            // Maximum exact decimal scale among supported fixed units is 13 digits
            // (1 day = 86_400_000_000 = 2^13 * 3^3 * 5^8).
            if trimmed.len() > 13 {
                return Err(Error::SqlPlan(format!(
                    "INTERVAL literal '{original}' has fractional microseconds"
                )));
            }
            let mut frac_val: i128 = 0;
            for b in trimmed.bytes() {
                frac_val = frac_val * 10 + i128::from(b - b'0');
            }
            let denom = 10_i128.pow(trimmed.len() as u32);
            let prod = frac_val.checked_mul(unit_us).ok_or_else(overflow_err)?;
            if prod % denom != 0 {
                return Err(Error::SqlPlan(format!(
                    "INTERVAL literal '{original}' has fractional microseconds"
                )));
            }
            prod / denom
        }
    } else {
        0
    };

    let total_abs = scaled_int
        .checked_add(scaled_frac)
        .ok_or_else(overflow_err)?;
    let signed = if neg {
        total_abs.checked_neg().ok_or_else(overflow_err)?
    } else {
        total_abs
    };
    i64::try_from(signed).map_err(|_| overflow_err())
}

pub(super) fn map_binary_op(op: &ast::BinaryOperator) -> Result<BinaryOp> {
    match op {
        ast::BinaryOperator::Plus => Ok(BinaryOp::Add),
        ast::BinaryOperator::Minus => Ok(BinaryOp::Sub),
        ast::BinaryOperator::Multiply => Ok(BinaryOp::Mul),
        ast::BinaryOperator::Divide => Ok(BinaryOp::Div),
        ast::BinaryOperator::Modulo => Ok(BinaryOp::Mod),
        ast::BinaryOperator::Eq => Ok(BinaryOp::Eq),
        ast::BinaryOperator::NotEq => Ok(BinaryOp::Ne),
        ast::BinaryOperator::Lt => Ok(BinaryOp::Lt),
        ast::BinaryOperator::LtEq => Ok(BinaryOp::Le),
        ast::BinaryOperator::Gt => Ok(BinaryOp::Gt),
        ast::BinaryOperator::GtEq => Ok(BinaryOp::Ge),
        ast::BinaryOperator::And => Ok(BinaryOp::And),
        ast::BinaryOperator::Or => Ok(BinaryOp::Or),
        ast::BinaryOperator::StringConcat => Ok(BinaryOp::Concat),
        other => Err(Error::SqlPlan(format!(
            "unsupported binary operator: {other}"
        ))),
    }
}

pub(super) fn validate_ceil_floor_field(
    field: &ast::CeilFloorKind,
    name: &'static str,
    expr: &AstExpr,
) -> Result<()> {
    if matches!(
        field,
        ast::CeilFloorKind::DateTimeField(ast::DateTimeField::NoDateTime)
    ) {
        Ok(())
    } else {
        Err(Error::SqlPlan(format!(
            "unsupported {name} qualifier/scale in '{expr}'"
        )))
    }
}

pub(super) fn resolve_scalar_func(f: &ast::Function, arg_count: usize) -> Result<ScalarFunc> {
    let name = normalize_object_name(&f.name)?;
    match name.as_str() {
        "lower" => Ok(ScalarFunc::Lower),
        "upper" => Ok(ScalarFunc::Upper),
        "length" | "char_length" | "character_length" => Ok(ScalarFunc::Length),
        "substring" | "substr" => Ok(ScalarFunc::Substring),
        "trim" => Ok(ScalarFunc::Trim),
        "concat" => Ok(ScalarFunc::Concat),
        "coalesce" => Ok(ScalarFunc::Coalesce),
        "nullif" => Ok(ScalarFunc::NullIf),
        "abs" => Ok(ScalarFunc::Abs),
        "pow" | "power" => Ok(ScalarFunc::Power),
        "sqrt" => Ok(ScalarFunc::Sqrt),
        "cbrt" => Ok(ScalarFunc::Cbrt),
        "exp" => Ok(ScalarFunc::Exp),
        "ln" => Ok(ScalarFunc::Ln),
        "log10" => Ok(ScalarFunc::Log10),
        "log2" => Ok(ScalarFunc::Log2),
        "log" => match arg_count {
            1 => Ok(ScalarFunc::Log10),
            2 => Ok(ScalarFunc::LogBase),
            _ => Err(Error::SqlPlan(format!(
                "wrong number of arguments ({arg_count}) for function LOG"
            ))),
        },
        "floor" => Ok(ScalarFunc::Floor),
        "ceil" | "ceiling" => Ok(ScalarFunc::Ceil),
        "round" => Ok(ScalarFunc::Round),
        "trunc" => Ok(ScalarFunc::Trunc),
        "sign" => Ok(ScalarFunc::Sign),
        "mod" => Ok(ScalarFunc::Mod),
        "pi" => Ok(ScalarFunc::Pi),
        "degrees" => Ok(ScalarFunc::Degrees),
        "radians" => Ok(ScalarFunc::Radians),
        "greatest" => Ok(ScalarFunc::Greatest),
        "least" => Ok(ScalarFunc::Least),
        other => Err(Error::SqlPlan(format!("unknown SQL function '{other}'"))),
    }
}

pub(super) fn extract_function_args(args: &ast::FunctionArguments) -> Result<Vec<AstExpr>> {
    let ast::FunctionArguments::List(list) = args else {
        return Ok(Vec::new());
    };
    let mut out = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => out.push(e.clone()),
            other => {
                return Err(Error::SqlPlan(format!(
                    "unsupported function argument: {other}"
                )));
            }
        }
    }
    Ok(out)
}

pub(super) fn validate_scalar_arity(func: ScalarFunc, n: usize) -> Result<()> {
    let ok = match func {
        ScalarFunc::Pi => n == 0,
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Length
        | ScalarFunc::Trim
        | ScalarFunc::Abs
        | ScalarFunc::Sqrt
        | ScalarFunc::Cbrt
        | ScalarFunc::Exp
        | ScalarFunc::Ln
        | ScalarFunc::Log10
        | ScalarFunc::Log2
        | ScalarFunc::Floor
        | ScalarFunc::Ceil
        | ScalarFunc::Sign
        | ScalarFunc::Degrees
        | ScalarFunc::Radians => n == 1,
        ScalarFunc::Round | ScalarFunc::Trunc => n == 1 || n == 2,
        ScalarFunc::Substring => n == 2 || n == 3,
        ScalarFunc::NullIf | ScalarFunc::Power | ScalarFunc::LogBase | ScalarFunc::Mod => n == 2,
        ScalarFunc::Coalesce | ScalarFunc::Concat | ScalarFunc::Greatest | ScalarFunc::Least => {
            n >= 1
        }
    };
    if !ok {
        return Err(Error::SqlPlan(format!(
            "wrong number of arguments ({n}) for function {func:?}"
        )));
    }
    Ok(())
}

pub(super) fn default_expr_name(expr: &AstExpr) -> String {
    match expr {
        AstExpr::Identifier(i) => normalize_ident(i),
        AstExpr::CompoundIdentifier(parts) => parts
            .last()
            .map(normalize_ident)
            .unwrap_or_else(|| expr.to_string()),
        AstExpr::Function(f) => normalize_object_name(&f.name).unwrap_or_else(|_| "func".into()),
        AstExpr::Floor { .. } => "floor".into(),
        AstExpr::Ceil { .. } => "ceil".into(),
        AstExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOperator::And | ast::BinaryOperator::Or),
            right,
        } => {
            let parts: Vec<String> = collect_ast_chain(left, right, op)
                .into_iter()
                .map(ToString::to_string)
                .collect();
            parts.join(&format!(" {op} "))
        }
        other => other.to_string(),
    }
}
