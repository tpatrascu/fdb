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
    let bound = crate::stack::guarded(|| bind_hir_expr_node(ctx, expr, scope, outer_scopes, flags));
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
        AstExpr::TypedString(ts) => {
            let target = sql_data_type_to_fdb(&ts.data_type)?;
            let raw = match &ts.value.value {
                AstValue::SingleQuotedString(s) | AstValue::DoubleQuotedString(s) => s.clone(),
                other => other.to_string(),
            };
            Ok(HirExpr::Literal(coerce_value(Value::VarChar(raw), target)?))
        }
        AstExpr::Nested(inner) => bind_hir_expr_inner(ctx, inner, scope, outer_scopes, flags),
        AstExpr::UnaryOp { op, expr } => Ok(HirExpr::Unary {
            op: map_unary_op(op)?,
            expr: Box::new(bind_hir_expr_inner(ctx, expr, scope, outer_scopes, flags)?),
        }),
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
        AstExpr::BinaryOp { left, op, right } => Ok(HirExpr::Binary {
            left: Box::new(bind_hir_expr_inner(ctx, left, scope, outer_scopes, flags)?),
            op: map_binary_op(op)?,
            right: Box::new(bind_hir_expr_inner(ctx, right, scope, outer_scopes, flags)?),
        }),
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
                let bound_sub = bind_query_ctx(binder_ctx, (**sub).clone(), &child_outers)?;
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
            let bound_sub = bind_query_ctx(binder_ctx, (**subquery).clone(), &child_outers)?;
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
            let bound_sub = bind_query_ctx(binder_ctx, (**sub).clone(), &child_outers)?;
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
            let func = resolve_scalar_func(f)?;
            let raw_args = extract_function_args(&f.args)?;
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

pub(super) fn resolve_scalar_func(f: &ast::Function) -> Result<ScalarFunc> {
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
        ScalarFunc::Lower
        | ScalarFunc::Upper
        | ScalarFunc::Length
        | ScalarFunc::Trim
        | ScalarFunc::Abs => n == 1,
        ScalarFunc::Substring => n == 2 || n == 3,
        ScalarFunc::NullIf => n == 2,
        ScalarFunc::Coalesce | ScalarFunc::Concat => n >= 1,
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
