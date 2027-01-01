use super::*;

#[doc(hidden)]
pub fn bind_expr_no_scope(expr: &AstExpr) -> Result<BoundExpr> {
    bind_scalar_expr(expr, &Scope::empty())
}

#[doc(hidden)]
pub fn bind_scalar_expr(expr: &AstExpr, scope: &Scope<'_>) -> Result<BoundExpr> {
    check_ast_expr_budget(expr)?;
    let mut no_ctx = None;
    let hir = bind_hir_expr_inner(&mut no_ctx, expr, scope, &[], ExprFlags::SCALAR_ONLY)?;
    hir.to_bound_expr()
}

/// Statement expressions have a caller, but still cannot contain subqueries or windows.
#[doc(hidden)]
pub fn bind_statement_expr(
    db: &dyn RelationCatalog,
    expr: &AstExpr,
    scope: &Scope<'_>,
) -> Result<BoundExpr> {
    let exts = CteExtensions::default();
    let mut ctx = BinderCtx::new(db, &exts);
    bind_hir_expr(&mut ctx, expr, scope, &[], ExprFlags::SCALAR_ONLY)?.to_bound_expr()
}

#[doc(hidden)]
pub fn bind_hir_expr(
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
    if let Some(rewritten) = desugar_row_expr(expr)? {
        return bind_hir_expr_inner(ctx, &rewritten, scope, outer_scopes, flags);
    }
    if let Some(q) = quantified_subquery(expr)? {
        if !flags.allow_subqueries {
            return Err(Error::SqlPlan(format!(
                "{} (subquery) is not allowed in {}",
                if matches!(expr, AstExpr::In { .. }) {
                    "IN"
                } else {
                    "ANY / ALL"
                },
                flags.subquery_context
            )));
        }
        let mut exprs = Vec::with_capacity(q.lhs.len());
        for e in &q.lhs {
            exprs.push(bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags)?);
        }
        let binder_ctx = ctx
            .as_deref_mut()
            .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
        let mut child_outers = outer_scopes.to_vec();
        child_outers.push(scope);
        let bound_sub = bind_query_ctx(binder_ctx, q.subquery, &child_outers)?;
        check_quantified_width(expr, exprs.len(), bound_sub.output_columns.len())?;
        return Ok(HirExpr::InSubquery {
            exprs,
            op: q.op,
            subquery: Box::new(bound_sub),
            negated: q.negated,
        });
    }
    match expr {
        AstExpr::Tuple(_) => Err(unsupported_row()),
        AstExpr::Identifier(ident) => {
            let name = normalize_ident(ident);
            resolve_unqualified_chain(scope, outer_scopes, &name)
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
        AstExpr::Value(vs) => match &vs.value {
            AstValue::Placeholder(name) => {
                bind_parameter(name, ctx.as_deref().and_then(|ctx| ctx.parameters))
            }
            value => bind_literal_value_hir(value),
        },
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
            any,
            expr,
            pattern,
            escape_char,
        } => {
            check_like_options(*any, escape_char.as_deref())?;
            Ok(HirExpr::Like {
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
            })
        }
        AstExpr::ILike {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            check_like_options(*any, escape_char.as_deref())?;
            Ok(HirExpr::Like {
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
            })
        }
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
            let mut el = else_result
                .as_ref()
                .map(|e| bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags).map(Box::new))
                .transpose()?;
            unify_numeric_arms((wt.iter_mut().map(|(_, result)| result)).chain(el.as_deref_mut()));
            Ok(HirExpr::Case {
                operand: op,
                when_then: wt,
                else_expr: el,
            })
        }
        AstExpr::Cast {
            expr, data_type, ..
        } => {
            let target = sql_data_type_to_fdb(data_type)?;
            if target.is_list() {
                let mut inner = expr.as_ref();
                while let AstExpr::Nested(n) = inner {
                    inner = n.as_ref();
                }
                if let AstExpr::Array(arr) = inner {
                    return bind_array_literal_hir(
                        ctx,
                        arr,
                        Some(target),
                        scope,
                        outer_scopes,
                        flags,
                    );
                }
            }
            Ok(HirExpr::Cast {
                expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
                target,
            })
        }
        AstExpr::Array(arr) => bind_array_literal_hir(ctx, arr, None, scope, outer_scopes, flags),
        AstExpr::CompoundFieldAccess { root, access_chain } => {
            bind_compound_field_access_hir(ctx, root, access_chain, scope, outer_scopes, flags)
        }
        AstExpr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => {
            let op = map_quantified_compare_op(compare_op)?;
            let l = bind_hir_expr_inner(ctx, left, scope, outer_scopes, flags)?;
            let r = bind_hir_expr_inner(ctx, right, scope, outer_scopes, flags)?;
            validate_quantified_array_rhs(&r)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAny(op),
                args: vec![l, r],
            })
        }
        AstExpr::AllOp {
            left,
            compare_op,
            right,
        } => {
            let op = map_quantified_compare_op(compare_op)?;
            let l = bind_hir_expr_inner(ctx, left, scope, outer_scopes, flags)?;
            let r = bind_hir_expr_inner(ctx, right, scope, outer_scopes, flags)?;
            validate_quantified_array_rhs(&r)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAll(op),
                args: vec![l, r],
            })
        }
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
        AstExpr::Trim {
            trim_where: None | Some(ast::TrimWhereField::Both),
            trim_what: None,
            expr,
            trim_characters: None,
        } => Ok(HirExpr::ScalarFunc {
            func: ScalarFunc::Trim,
            args: vec![bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?],
        }),
        AstExpr::Trim { .. } => Err(Error::SqlPlan(
            "TRIM only removes whitespace on both sides. LEADING, TRAILING and other characters \
             are not supported"
                .into(),
        )),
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
            if let ast::FunctionArguments::Subquery(sub) = &f.args {
                let fname = normalize_object_name(&f.name)?;
                if fname == "array" {
                    if !flags.allow_subqueries {
                        return Err(Error::SqlPlan(
                            "ARRAY(SELECT ...) subquery is not allowed in this expression context"
                                .into(),
                        ));
                    }
                    let binder_ctx = ctx
                        .as_deref_mut()
                        .ok_or_else(|| Error::SqlPlan("subquery not allowed here".into()))?;
                    let mut child_outers = outer_scopes.to_vec();
                    child_outers.push(scope);
                    let bound_sub = bind_query_ctx(binder_ctx, sub, &child_outers)?;
                    return wrap_array_subquery_hir(bound_sub);
                }
            }
            if f.over.is_some() {
                if !flags.allow_windows {
                    return Err(Error::SqlPlan(
                        "window functions are only allowed in SELECT and ORDER BY".into(),
                    ));
                }
                let binder_ctx = ctx
                    .as_deref_mut()
                    .ok_or_else(|| Error::SqlPlan("window function not allowed here".into()))?;
                return bind_window_call(binder_ctx, f, &mut |ctx, e| {
                    bind_hir_expr(ctx, e, scope, outer_scopes, ExprFlags::FILTER)
                });
            }
            if row_fields(expr).is_some() {
                return Err(unsupported_row());
            }
            let raw_args = extract_function_args(&f.args)?;
            let func = resolve_scalar_func(ctx.as_deref_mut(), f, raw_args.len())?;
            let mut args = Vec::with_capacity(raw_args.len());
            for a in raw_args {
                args.push(bind_hir_expr_inner(ctx, &a, scope, outer_scopes, flags)?);
            }
            func.bind(args)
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
            } else if let Some(f) = crate::sql::types::parse_float(s) {
                Ok(HirExpr::Literal(Value::Float64(f)))
            } else {
                Err(Error::SqlParse(format!("invalid numeric literal '{s}'")))
            }
        }
        other => Err(Error::SqlPlan(format!("unsupported SQL literal: {other}"))),
    }
}

/// `declared` describes `$1`, `$2`, ... when their types or values are known at bind time.
fn bind_parameter(name: &str, declared: Option<DeclaredParams<'_>>) -> Result<HirExpr> {
    let number = name.strip_prefix('$').ok_or_else(|| {
        Error::SqlParse(format!(
            "use PostgreSQL positional parameters ($1, $2, ...), got '{name}'"
        ))
    })?;
    let index = (number.parse::<usize>().ok())
        .and_then(|n| n.checked_sub(1))
        .ok_or_else(|| Error::SqlParse(format!("invalid parameter placeholder '{name}'")))?;
    let data_type = match declared {
        None => None,
        Some(DeclaredParams::Types(types)) => Some(*types.get(index).ok_or_else(|| {
            Error::SqlPlan(format!(
                "parameter {name} is not declared, the number of declared ones is {}",
                types.len()
            ))
        })?),
        Some(DeclaredParams::Values(values)) => {
            let value = values
                .get(index)
                .ok_or_else(|| Error::SqlPlan(format!("missing SQL parameter ${}", index + 1)))?;
            value_data_type(value)
        }
    };
    Ok(HirExpr::Param { index, data_type })
}

/// A backslash is the only escape character of a pattern, with or without `ESCAPE`.
fn check_like_options(any: bool, escape_char: Option<&AstExpr>) -> Result<()> {
    if any {
        return Err(Error::SqlPlan("LIKE ANY is not supported".into()));
    }
    let is_backslash = |e: &AstExpr| {
        matches!(e, AstExpr::Value(v) if matches!(&v.value,
            ast::Value::SingleQuotedString(s) | ast::Value::EscapedStringLiteral(s) if s == "\\"))
    };
    if escape_char.is_some_and(|e| !is_backslash(e)) {
        return Err(Error::SqlPlan(
            "LIKE ... ESCAPE only supports the backslash, which is also the default".into(),
        ));
    }
    Ok(())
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
        ast::UnaryOperator::BitwiseNot => Ok(UnaryOp::BitwiseNot),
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
        (UnaryOp::BitwiseNot, ty) => check_bitwise_operand("operator ~", ty)?,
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
    match op {
        ast::BinaryOperator::AtArrow => {
            return bind_array_set_binary(left, right, ScalarFunc::ArrayContainsAll, "@>");
        }
        ast::BinaryOperator::ArrowAt => {
            return bind_array_set_binary(left, right, ScalarFunc::ArrayContainedBy, "<@");
        }
        ast::BinaryOperator::PGOverlap => {
            return bind_array_set_binary(left, right, ScalarFunc::ArrayOverlap, "&&");
        }
        ast::BinaryOperator::StringConcat => {
            let lt = left.inferred_expr_type();
            let rt = right.inferred_expr_type();
            if lt.is_some_and(|t| t.data_type().is_list())
                || rt.is_some_and(|t| t.data_type().is_list())
            {
                return bind_array_concat_hir(left, right, lt, rt);
            }
        }
        _ => {}
    }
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
        op if op.is_bitwise() => {
            let what = format!("operator {}", op.symbol());
            check_bitwise_operand(&what, lt)?;
            check_bitwise_operand(&what, rt)?;
            op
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
        ast::BinaryOperator::BitwiseAnd => Ok(BinaryOp::BitwiseAnd),
        ast::BinaryOperator::BitwiseOr => Ok(BinaryOp::BitwiseOr),
        ast::BinaryOperator::PGBitwiseXor => Ok(BinaryOp::BitwiseXor),
        ast::BinaryOperator::PGBitwiseShiftLeft => Ok(BinaryOp::ShiftLeft),
        ast::BinaryOperator::PGBitwiseShiftRight => Ok(BinaryOp::ShiftRight),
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

/// Look up a built-in scalar function by normalized lowercase name.
///
/// Returns `None` if `name` is not a built-in scalar function. Returns `Some(Err(..))` if `name`
/// IS a built-in whose arity check failed here (e.g. `log` with 0 or 3 arguments), so malformed
/// built-in calls always retain their built-in error rather than falling through to UDFs.
pub(super) fn lookup_builtin_scalar_func(
    name: &str,
    arg_count: usize,
) -> Option<Result<ScalarFunc>> {
    let res = match name {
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
        "bit_count" => Ok(ScalarFunc::BitCount),
        "mod" => Ok(ScalarFunc::Mod),
        "pi" => Ok(ScalarFunc::Pi),
        "degrees" => Ok(ScalarFunc::Degrees),
        "radians" => Ok(ScalarFunc::Radians),
        "greatest" => Ok(ScalarFunc::Greatest),
        "least" => Ok(ScalarFunc::Least),
        "array_cat" => Ok(ScalarFunc::ArrayCat),
        "array_append" => Ok(ScalarFunc::ArrayAppend),
        "array_prepend" => Ok(ScalarFunc::ArrayPrepend),
        "cardinality" => Ok(ScalarFunc::Cardinality),
        "array_length" => Ok(ScalarFunc::ArrayLength),
        "array_position" => Ok(ScalarFunc::ArrayPosition),
        "array_contains" => Ok(ScalarFunc::ArrayContains),
        "array_distinct" => Ok(ScalarFunc::ArrayDistinct),
        "array_sort" => Ok(ScalarFunc::ArraySort),
        "hash64" => Ok(ScalarFunc::Hash64),
        "random" => Ok(ScalarFunc::Random),
        "setseed" => Ok(ScalarFunc::SetSeed),
        _ => return None,
    };
    Some(res)
}

/// Whether `name` (normalized lowercase) is reserved by any built-in SQL scalar, aggregate,
/// window, table, or syntactic constructor function or alias.
///
/// Used both to reject collisions in `CREATE FUNCTION` (NU-15) and to ensure built-ins always
/// take precedence over UDFs during expression binding (N5.1).
pub fn is_builtin_function_name(name: &str) -> bool {
    lookup_builtin_scalar_func(name, 1).is_some()
        || aggregate::is_aggregate_func_name(name)
        || window::is_window_func_name(name)
        || matches!(name, "generate_series" | "unnest" | "array" | "row")
}

pub(super) enum ScalarCall {
    Builtin(ScalarFunc),
    Native(crate::exec::udf::UdfCall),
}

impl ScalarCall {
    pub(super) fn bind(self, mut args: Vec<HirExpr>) -> Result<HirExpr> {
        match self {
            Self::Builtin(func) => {
                validate_scalar_call(func, &args)?;
                if matches!(
                    func,
                    ScalarFunc::Coalesce | ScalarFunc::Greatest | ScalarFunc::Least
                ) {
                    unify_numeric_arms(args.iter_mut());
                }
                Ok(HirExpr::ScalarFunc { func, args })
            }
            Self::Native(func) => {
                for (i, (arg, ty)) in args
                    .iter_mut()
                    .zip(func.0.signature.parameters())
                    .enumerate()
                {
                    let target = ty.to_data_type();
                    match arg.inferred_expr_type() {
                        Some(ExprType::Value(dt)) if dt == target => continue,
                        Some(ExprType::Value(dt)) if promote_numeric_type(dt, target).is_some() => {
                        }
                        None => {}
                        Some(actual) => {
                            return Err(Error::SqlPlan(format!(
                                "argument {} of '{}' requires {}, found {}",
                                i + 1,
                                func.0.name,
                                target.name(),
                                actual.name()
                            )));
                        }
                    }
                    // Make the ABI type explicit even for untyped parameters and NULL.
                    let inner = std::mem::replace(arg, HirExpr::Literal(Value::Null));
                    *arg = HirExpr::Cast {
                        expr: Box::new(inner),
                        target,
                    };
                }
                Ok(HirExpr::Udf { func, args })
            }
        }
    }
}

pub(super) fn resolve_scalar_func(
    ctx: Option<&mut BinderCtx<'_>>,
    f: &ast::Function,
    arg_count: usize,
) -> Result<ScalarCall> {
    use crate::exec::udf::UdfCall;
    let name = normalize_object_name(&f.name)?;
    if let Some(builtin) = lookup_builtin_scalar_func(&name, arg_count) {
        return builtin.map(ScalarCall::Builtin);
    }
    let unknown = || Error::SqlPlan(format!("unknown SQL function '{name}'"));
    let ctx = ctx
        .filter(|_| !is_builtin_function_name(&name))
        .ok_or_else(unknown)?;
    let func = if let Some(cached) = ctx.bindings.functions.get(&name) {
        cached.clone()
    } else {
        let resolved = ctx.db.lookup_udf(&name)?.ok_or_else(unknown)?;
        let func = UdfCall(std::sync::Arc::new(resolved));
        ctx.bindings.functions.insert(name.clone(), func.clone());
        func
    };
    if !matches!(&f.args, ast::FunctionArguments::List(l) if l.duplicate_treatment.is_none() && l.clauses.is_empty())
        || !matches!(f.parameters, ast::FunctionArguments::None)
        || f.filter.is_some()
        || !f.within_group.is_empty()
        || f.null_treatment.is_some()
    {
        return Err(Error::SqlPlan(format!(
            "unsupported modifiers for scalar function '{name}'"
        )));
    }
    let expected = func.0.signature.parameters().len();
    if arg_count != expected {
        return Err(Error::SqlPlan(format!(
            "function '{name}' expects {expected} arguments, got {arg_count}"
        )));
    }
    Ok(ScalarCall::Native(if func.0.immutable {
        func
    } else {
        UdfCall(std::sync::Arc::new((*func.0).clone()))
    }))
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

/// Reject a bitwise operand whose type is known and is not `INT`, `BIGINT` or `UINT64`.
fn check_bitwise_operand(what: &str, ty: Option<ExprType>) -> Result<()> {
    match ty {
        Some(ExprType::Value(dt)) if crate::sql::types::is_bitwise_integer(dt) => Ok(()),
        None => Ok(()),
        Some(other) => Err(Error::SqlPlan(format!(
            "{what} requires INT, BIGINT or UINT64 operands, found {}",
            other.name()
        ))),
    }
}

/// Validate a scalar function call's arity and, for `bit_count`, its argument type.
pub(super) fn validate_scalar_call(func: ScalarFunc, args: &[HirExpr]) -> Result<()> {
    validate_scalar_arity(func, args.len())?;
    if func == ScalarFunc::BitCount {
        check_bitwise_operand("bit_count", args[0].inferred_expr_type())?;
    }
    Ok(())
}

pub(super) fn validate_scalar_arity(func: ScalarFunc, n: usize) -> Result<()> {
    let ok = match func {
        ScalarFunc::Pi | ScalarFunc::Random => n == 0,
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
        | ScalarFunc::BitCount
        | ScalarFunc::Degrees
        | ScalarFunc::Radians
        | ScalarFunc::Cardinality
        | ScalarFunc::ArrayDistinct
        | ScalarFunc::ArraySort
        | ScalarFunc::SetSeed => n == 1,
        ScalarFunc::Round | ScalarFunc::Trunc => n == 1 || n == 2,
        ScalarFunc::Substring => n == 2 || n == 3,
        ScalarFunc::NullIf
        | ScalarFunc::Power
        | ScalarFunc::LogBase
        | ScalarFunc::Mod
        | ScalarFunc::ArrayCat
        | ScalarFunc::ArrayAppend
        | ScalarFunc::ArrayPrepend
        | ScalarFunc::ArrayIndex
        | ScalarFunc::ArrayLength
        | ScalarFunc::ArrayPosition
        | ScalarFunc::ArrayContains
        | ScalarFunc::ArrayContainsAll
        | ScalarFunc::ArrayContainedBy
        | ScalarFunc::ArrayOverlap
        | ScalarFunc::ArrayAny(_)
        | ScalarFunc::ArrayAll(_) => n == 2,
        ScalarFunc::ArraySlice | ScalarFunc::Ntile => n == 3,
        ScalarFunc::MakeArray(_) => true,
        ScalarFunc::Coalesce
        | ScalarFunc::Concat
        | ScalarFunc::Greatest
        | ScalarFunc::Least
        | ScalarFunc::Hash64
        | ScalarFunc::RowKey
        | ScalarFunc::RowText => n >= 1,
    };
    if !ok {
        return Err(Error::SqlPlan(format!(
            "wrong number of arguments ({n}) for function {func:?}"
        )));
    }
    Ok(())
}

pub(super) fn map_quantified_compare_op(op: &ast::BinaryOperator) -> Result<BinaryOp> {
    match op {
        ast::BinaryOperator::Eq => Ok(BinaryOp::Eq),
        ast::BinaryOperator::NotEq => Ok(BinaryOp::Ne),
        ast::BinaryOperator::Lt => Ok(BinaryOp::Lt),
        ast::BinaryOperator::LtEq => Ok(BinaryOp::Le),
        ast::BinaryOperator::Gt => Ok(BinaryOp::Gt),
        ast::BinaryOperator::GtEq => Ok(BinaryOp::Ge),
        other => Err(Error::SqlPlan(format!(
            "unsupported comparison operator '{other}' in ANY/ALL"
        ))),
    }
}

pub(super) fn validate_quantified_array_rhs(rhs: &HirExpr) -> Result<()> {
    if let Some(et) = rhs.inferred_expr_type()
        && !et.data_type().is_list()
    {
        return Err(Error::SqlPlan(format!(
            "quantified ANY/ALL expects an array expression on the right-hand side, got {}",
            et.name()
        )));
    }
    Ok(())
}

fn bind_array_set_binary(
    left: HirExpr,
    right: HirExpr,
    func: ScalarFunc,
    sym: &'static str,
) -> Result<HirExpr> {
    if let Some(lt) = left.inferred_expr_type()
        && !lt.data_type().is_list()
    {
        return Err(Error::SqlPlan(format!(
            "operator {sym} expects array operands, got {}",
            lt.name()
        )));
    }
    if let Some(rt) = right.inferred_expr_type()
        && !rt.data_type().is_list()
    {
        return Err(Error::SqlPlan(format!(
            "operator {sym} expects array operands, got {}",
            rt.name()
        )));
    }
    Ok(HirExpr::ScalarFunc {
        func,
        args: vec![left, right],
    })
}

fn bind_array_concat_hir(
    left: HirExpr,
    right: HirExpr,
    lt: Option<ExprType>,
    rt: Option<ExprType>,
) -> Result<HirExpr> {
    let ldt = lt.map(ExprType::data_type);
    let rdt = rt.map(ExprType::data_type);
    match (ldt, rdt) {
        (Some(DataType::List { depth: d1, .. }), Some(DataType::List { depth: d2, .. })) => {
            if d1 == d2 {
                if crate::sql::types::lossless_common_type(ldt.unwrap(), rdt.unwrap()).is_none() {
                    return Err(Error::SqlPlan(format!(
                        "cannot concatenate incompatible array types {} and {}",
                        ldt.unwrap().name(),
                        rdt.unwrap().name()
                    )));
                }
                Ok(HirExpr::ScalarFunc {
                    func: ScalarFunc::ArrayCat,
                    args: vec![left, right],
                })
            } else if d1.get() == d2.get() + 1 {
                Ok(HirExpr::ScalarFunc {
                    func: ScalarFunc::ArrayAppend,
                    args: vec![left, right],
                })
            } else if d2.get() == d1.get() + 1 {
                Ok(HirExpr::ScalarFunc {
                    func: ScalarFunc::ArrayPrepend,
                    args: vec![left, right],
                })
            } else {
                Err(Error::SqlPlan(format!(
                    "cannot concatenate {} and {} (incompatible array dimensions)",
                    ldt.unwrap().name(),
                    rdt.unwrap().name()
                )))
            }
        }
        (Some(DataType::List { depth, .. }), Some(other)) => {
            if depth.get() != 1 {
                return Err(Error::SqlPlan(format!(
                    "cannot append scalar {} to nested array {}",
                    other.name(),
                    ldt.unwrap().name()
                )));
            }
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayAppend,
                args: vec![left, right],
            })
        }
        (Some(other), Some(DataType::List { depth, .. })) => {
            if depth.get() != 1 {
                return Err(Error::SqlPlan(format!(
                    "cannot prepend scalar {} to nested array {}",
                    other.name(),
                    rdt.unwrap().name()
                )));
            }
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayPrepend,
                args: vec![left, right],
            })
        }
        (Some(DataType::List { .. }), None) => Ok(HirExpr::ScalarFunc {
            func: ScalarFunc::ArrayAppend,
            args: vec![left, right],
        }),
        (None, Some(DataType::List { .. })) => Ok(HirExpr::ScalarFunc {
            func: ScalarFunc::ArrayPrepend,
            args: vec![left, right],
        }),
        _ => unreachable!(),
    }
}

pub(super) fn wrap_array_subquery_hir(mut bound_sub: BoundQuery) -> Result<HirExpr> {
    if bound_sub.output_columns.len() != 1 {
        return Err(Error::SqlPlan(format!(
            "ARRAY(SELECT ...) subquery must return exactly 1 column, got {}",
            bound_sub.output_columns.len()
        )));
    }
    let val_meta = bound_sub.output_columns[0].clone();
    let list_type = DataType::list_of(val_meta.data_type)?;
    let (elem, depth) = list_type.list_parts().unwrap();

    // Preserve any ORDER BY on the inner query inside the wrapping ARRAY_AGG so parallel
    // execution and decorrelation keep deterministic output order.
    let mut agg_order_by = Vec::new();
    if !bound_sub.order_by.is_empty() {
        let keep_inner_order = bound_sub.limit.is_some() || bound_sub.offset.is_some();
        let orig_order = if keep_inner_order {
            bound_sub.order_by.clone()
        } else {
            std::mem::take(&mut bound_sub.order_by)
        };
        if let BoundSetExpr::Select(ref mut sel) = bound_sub.body {
            // Expose every sort expression as an extra output column of the derived subquery
            // so `lower_tail` does not trim hidden ORDER BY columns before `ARRAY_AGG`.
            for (k, ob) in orig_order.into_iter().enumerate() {
                let col_idx = match &ob.expr {
                    HirExpr::ColumnRef {
                        depth: 0, index, ..
                    } if *index < sel.select_exprs.len() => {
                        while bound_sub.output_columns.len() <= *index {
                            let idx = bound_sub.output_columns.len();
                            let dt = sel.select_exprs[idx]
                                .inferred_type()
                                .unwrap_or(DataType::VarChar);
                            bound_sub.output_columns.push(ColumnMeta {
                                name: format!("__arr_ord_{idx}"),
                                data_type: dt,
                                nullable: true,
                            });
                        }
                        *index
                    }
                    other => {
                        let idx = sel.select_exprs.len();
                        let dt = other.inferred_type().unwrap_or(DataType::VarChar);
                        sel.select_exprs.push(other.clone());
                        while bound_sub.output_columns.len() < idx {
                            let p = bound_sub.output_columns.len();
                            let pdt = sel.select_exprs[p]
                                .inferred_type()
                                .unwrap_or(DataType::VarChar);
                            bound_sub.output_columns.push(ColumnMeta {
                                name: format!("__arr_ord_{p}"),
                                data_type: pdt,
                                nullable: true,
                            });
                        }
                        bound_sub.output_columns.push(ColumnMeta {
                            name: format!("__arr_ord_{k}"),
                            data_type: dt,
                            nullable: true,
                        });
                        idx
                    }
                };
                let ord_meta = &bound_sub.output_columns[col_idx];
                agg_order_by.push(HirOrderBy {
                    expr: HirExpr::ColumnRef {
                        depth: 0,
                        index: col_idx,
                        name: ord_meta.name.clone(),
                        data_type: ord_meta.data_type,
                    },
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                });
            }
        } else {
            agg_order_by = orig_order;
        }
    }

    let sub_cols: Vec<ScopeColumn> = bound_sub
        .output_columns
        .iter()
        .map(|c| ScopeColumn {
            name: c.name.clone(),
            data_type: c.data_type,
            nullable: c.nullable,
            is_system: false,
            hidden: false,
        })
        .collect();
    let width = sub_cols.len();
    let derived_rel = BoundRelation {
        source: BoundSource::Derived(Box::new(bound_sub)),
        name: "__arr_sub".to_string(),
        alias: "__arr_sub".to_string(),
        offset: 0,
        width,
        user_col_count: width,
        columns: sub_cols,
        schema_version: None,
        indexes: Vec::new(),
        boundary: false,
    };
    let agg = HirAggregate {
        kind: AggKind::ArrayAgg,
        args: vec![HirExpr::ColumnRef {
            depth: 0,
            index: 0,
            name: val_meta.name,
            data_type: val_meta.data_type,
        }],
        filter: None,
        distinct: false,
        order_by: agg_order_by,
        output_type: list_type,
    };
    let out_meta = vec![ColumnMeta {
        name: "array".to_string(),
        data_type: list_type,
        nullable: true,
    }];
    let wrapper_select = BoundSelect {
        from: Some(BoundFrom::new(derived_rel)),
        filter: None,
        distinct: false,
        distinct_on: None,
        group_by: Vec::new(),
        aggregates: vec![agg],
        has_aggregates: true,
        having: None,
        select_exprs: vec![HirExpr::ColumnRef {
            depth: 0,
            index: 0,
            name: "__agg_0".to_string(),
            data_type: list_type,
        }],
        output_columns: out_meta.clone(),
    };
    let wrapper_query = BoundQuery {
        bindings: None,
        expanded_view: None,
        ctes: Vec::new(),
        body: BoundSetExpr::Select(Box::new(wrapper_select)),
        order_by: Vec::new(),
        limit: None,
        offset: None,
        output_columns: out_meta,
    };
    Ok(HirExpr::ScalarFunc {
        func: ScalarFunc::Coalesce,
        args: vec![
            HirExpr::ScalarSubquery(Box::new(wrapper_query)),
            HirExpr::Literal(Value::List {
                elem,
                depth,
                values: Vec::new(),
            }),
        ],
    })
}

pub(super) fn finalize_array_literal_hir(
    bound_elems: Vec<HirExpr>,
    target_hint: Option<DataType>,
) -> Result<HirExpr> {
    if bound_elems.len() > crate::types::MAX_ARRAY_ELEMENTS {
        return Err(Error::SqlExec(format!(
            "array element count exceeds maximum of {}",
            crate::types::MAX_ARRAY_ELEMENTS
        )));
    }
    for e in &bound_elems {
        if matches!(e.inferred_expr_type(), Some(ExprType::Duration)) {
            return Err(Error::SqlPlan(
                "INTERVAL values are not supported as array elements".into(),
            ));
        }
    }
    let elem_types: Vec<Option<DataType>> =
        bound_elems.iter().map(HirExpr::inferred_type).collect();
    let has_any_typed = elem_types.iter().any(Option::is_some);
    let list_type = if let Some(hint) = target_hint {
        if !hint.is_list() {
            return Err(Error::SqlPlan(format!(
                "cannot cast ARRAY literal to non-array type {}",
                hint.name()
            )));
        }
        hint
    } else if !has_any_typed {
        return Err(Error::SqlPlan(
            "cannot determine element type of empty or untyped ARRAY; add an explicit CAST (e.g., ARRAY[]::BIGINT[])"
                .into(),
        ));
    } else {
        let unified = unify_branch_types(elem_types).ok_or_else(|| {
            Error::SqlPlan(
                "ARRAY elements have incompatible types; add explicit CASTs to a common type"
                    .into(),
            )
        })?;
        DataType::list_of(unified)?
    };
    if bound_elems.is_empty() {
        let (elem, depth) = list_type.list_parts().unwrap();
        return Ok(HirExpr::Literal(Value::List {
            elem,
            depth,
            values: Vec::new(),
        }));
    }
    Ok(HirExpr::ScalarFunc {
        func: ScalarFunc::MakeArray(list_type),
        args: bound_elems,
    })
}

fn bind_array_literal_hir(
    ctx: &mut Option<&mut BinderCtx<'_>>,
    arr: &ast::Array,
    target_hint: Option<DataType>,
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    let child_hint = target_hint.and_then(DataType::element_type);
    let mut bound: Vec<Option<HirExpr>> = Vec::with_capacity(arr.elem.len());
    let mut deferred_empty: Vec<usize> = Vec::new();
    for (idx, e) in arr.elem.iter().enumerate() {
        let mut cur = e;
        while let AstExpr::Nested(n) = cur {
            cur = n.as_ref();
        }
        if let AstExpr::Array(sub) = cur {
            if sub.elem.is_empty() && child_hint.is_none() {
                deferred_empty.push(idx);
                bound.push(None);
                continue;
            }
            bound.push(Some(bind_array_literal_hir(
                ctx,
                sub,
                child_hint,
                scope,
                outer_scopes,
                flags,
            )?));
        } else {
            bound.push(Some(bind_hir_expr_inner(
                ctx,
                e,
                scope,
                outer_scopes,
                flags,
            )?));
        }
    }
    if !deferred_empty.is_empty() {
        let sibling_type = unify_branch_types(bound.iter().flatten().map(HirExpr::inferred_type));
        let Some(sib_dt) = sibling_type.filter(|dt| dt.is_list()) else {
            return Err(Error::SqlPlan(
                "cannot determine element type of nested empty ARRAY[]; add an explicit CAST"
                    .into(),
            ));
        };
        let (elem, depth) = sib_dt.list_parts().unwrap();
        for idx in deferred_empty {
            bound[idx] = Some(HirExpr::Literal(Value::List {
                elem,
                depth,
                values: Vec::new(),
            }));
        }
    }
    let bound_elems: Vec<HirExpr> = bound.into_iter().map(Option::unwrap).collect();
    finalize_array_literal_hir(bound_elems, target_hint)
}

fn bind_compound_field_access_hir(
    ctx: &mut Option<&mut BinderCtx<'_>>,
    root: &AstExpr,
    access_chain: &[ast::AccessExpr],
    scope: &Scope<'_>,
    outer_scopes: &[&Scope<'_>],
    flags: ExprFlags,
) -> Result<HirExpr> {
    let (mut cur, rest) = if let (
        AstExpr::Identifier(qual_ident),
        Some(ast::AccessExpr::Dot(AstExpr::Identifier(col_ident))),
    ) = (root, access_chain.first())
    {
        let qual = normalize_ident(qual_ident);
        let col_name = normalize_ident(col_ident);
        let (depth, index, col) = resolve_qualified_chain(scope, outer_scopes, &qual, &col_name)?;
        (
            HirExpr::ColumnRef {
                depth,
                index,
                name: col.name.clone(),
                data_type: col.data_type,
            },
            &access_chain[1..],
        )
    } else {
        (
            bind_hir_expr_inner(ctx, root, scope, outer_scopes, flags)?,
            access_chain,
        )
    };
    for acc in rest {
        cur = apply_access_expr_hir(cur, acc, |e| {
            bind_hir_expr_inner(ctx, e, scope, outer_scopes, flags)
        })?;
    }
    Ok(cur)
}

pub(super) fn apply_access_expr_hir(
    base: HirExpr,
    acc: &ast::AccessExpr,
    mut bind_sub: impl FnMut(&AstExpr) -> Result<HirExpr>,
) -> Result<HirExpr> {
    match acc {
        ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => {
            if let Some(et) = base.inferred_expr_type()
                && !et.data_type().is_list()
            {
                return Err(Error::SqlPlan(format!(
                    "cannot subscript non-array expression of type {}",
                    et.name()
                )));
            }
            let idx = bind_sub(index)?;
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArrayIndex,
                args: vec![base, idx],
            })
        }
        ast::AccessExpr::Subscript(ast::Subscript::Slice {
            lower_bound,
            upper_bound,
            stride,
        }) => {
            if stride.is_some() {
                return Err(Error::SqlPlan("array slice stride is not supported".into()));
            }
            if let Some(et) = base.inferred_expr_type()
                && !et.data_type().is_list()
            {
                return Err(Error::SqlPlan(format!(
                    "cannot slice non-array expression of type {}",
                    et.name()
                )));
            }
            let lo = match lower_bound {
                Some(e) => bind_sub(e)?,
                None => HirExpr::Literal(Value::Int64(1)),
            };
            let hi = match upper_bound {
                Some(e) => bind_sub(e)?,
                None => HirExpr::Literal(Value::Int64(i64::MAX)),
            };
            Ok(HirExpr::ScalarFunc {
                func: ScalarFunc::ArraySlice,
                args: vec![base, lo, hi],
            })
        }
        ast::AccessExpr::Dot(other) => Err(Error::SqlPlan(format!(
            "unsupported field access '.{other}'"
        ))),
    }
}

#[doc(hidden)]
pub fn default_expr_name(expr: &AstExpr) -> String {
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
