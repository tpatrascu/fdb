//! Transient `ROW(a, b)` values and quantified subqueries.
//!
//! A row never becomes a runtime value. Comparisons are rewritten into scalar comparisons of
//! the fields, so both expression binders share one syntactic step.

use super::*;

/// The fields of `ROW(a, b)` or `(a, b)`.
pub(super) fn row_fields(expr: &AstExpr) -> Option<Vec<&AstExpr>> {
    match expr {
        AstExpr::Nested(inner) => row_fields(inner),
        AstExpr::Tuple(items) => Some(items.iter().collect()),
        AstExpr::Function(f)
            if f.over.is_none()
                && f.name.0.len() == 1
                && f.name.0[0].as_ident().is_some_and(|i| {
                    i.quote_style.is_none() && i.value.eq_ignore_ascii_case("row")
                }) =>
        {
            let ast::FunctionArguments::List(list) = &f.args else {
                return None;
            };
            list.args
                .iter()
                .map(|a| match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                })
                .collect()
        }
        _ => None,
    }
}

fn binary(left: AstExpr, op: ast::BinaryOperator, right: AstExpr) -> AstExpr {
    AstExpr::BinaryOp {
        left: Box::new(left),
        op,
        right: Box::new(right),
    }
}

fn not(expr: AstExpr) -> AstExpr {
    AstExpr::UnaryOp {
        op: ast::UnaryOperator::Not,
        expr: Box::new(AstExpr::Nested(Box::new(expr))),
    }
}

/// Join `items` with `op`. Fields stay in one flat chain, which both binders fold without
/// recursion.
fn chain(items: impl IntoIterator<Item = AstExpr>, op: ast::BinaryOperator) -> AstExpr {
    items
        .into_iter()
        .reduce(|l, r| binary(l, op.clone(), r))
        .expect("row has at least one field")
}

/// `left op right` over the fields of two rows, with SQL three-valued logic.
fn compare_fields(
    left: &[&AstExpr],
    op: &ast::BinaryOperator,
    right: &[&AstExpr],
) -> Result<AstExpr> {
    use ast::BinaryOperator::*;
    if left.len() != right.len() {
        return Err(Error::SqlPlan(format!(
            "unequal number of entries in row expressions ({} vs {})",
            left.len(),
            right.len()
        )));
    }
    if left.is_empty() {
        return Err(Error::SqlPlan("cannot compare rows of zero length".into()));
    }
    let cmp = |i: usize, op: ast::BinaryOperator| binary(left[i].clone(), op, right[i].clone());
    let n = left.len();
    let strict = match op {
        Eq => return Ok(chain((0..n).map(|i| cmp(i, Eq)), And)),
        NotEq => return Ok(chain((0..n).map(|i| cmp(i, NotEq)), Or)),
        Lt | LtEq => Lt,
        Gt | GtEq => Gt,
        other => {
            return Err(Error::SqlPlan(format!(
                "operator '{other}' is not supported between ROW values"
            )));
        }
    };
    // The first unequal pair decides: a1 < b1 OR (a1 = b1 AND (a2 < b2 OR ...)).
    let mut pred = cmp(n - 1, op.clone());
    for i in (0..n - 1).rev() {
        pred = binary(
            cmp(i, strict.clone()),
            Or,
            AstExpr::Nested(Box::new(binary(
                cmp(i, Eq),
                And,
                AstExpr::Nested(Box::new(pred)),
            ))),
        );
    }
    Ok(pred)
}

fn need_row<'a>(expr: &'a AstExpr, what: &str) -> Result<Vec<&'a AstExpr>> {
    row_fields(expr).ok_or_else(|| {
        Error::SqlPlan(format!(
            "{what} compares a ROW with the non-row expression '{expr}'"
        ))
    })
}

/// Rewrite an operator applied to `ROW` values into scalar comparisons of their fields.
/// Returns `None` when `expr` has no direct `ROW` operand.
pub(super) fn desugar_row_expr(expr: &AstExpr) -> Result<Option<AstExpr>> {
    let is_row = |e: &AstExpr| row_fields(e).is_some();
    let out = match expr {
        AstExpr::BinaryOp { left, op, right } if is_row(left) || is_row(right) => {
            let what = format!("operator '{op}'");
            compare_fields(&need_row(left, &what)?, op, &need_row(right, &what)?)?
        }
        AstExpr::IsDistinctFrom(l, r) | AstExpr::IsNotDistinctFrom(l, r)
            if is_row(l) || is_row(r) =>
        {
            let (l, r) = (
                need_row(l, "IS DISTINCT FROM")?,
                need_row(r, "IS DISTINCT FROM")?,
            );
            if l.len() != r.len() || l.is_empty() {
                return Err(Error::SqlPlan(format!(
                    "unequal number of entries in row expressions ({} vs {})",
                    l.len(),
                    r.len()
                )));
            }
            let pairs = l.into_iter().cloned().zip(r.into_iter().cloned());
            if matches!(expr, AstExpr::IsDistinctFrom(..)) {
                chain(
                    pairs.map(|(l, r)| AstExpr::IsDistinctFrom(Box::new(l), Box::new(r))),
                    ast::BinaryOperator::Or,
                )
            } else {
                chain(
                    pairs.map(|(l, r)| AstExpr::IsNotDistinctFrom(Box::new(l), Box::new(r))),
                    ast::BinaryOperator::And,
                )
            }
        }
        // As in PostgreSQL, a row IS [NOT] NULL when all of its fields are.
        AstExpr::IsNull(e) | AstExpr::IsNotNull(e) if is_row(e) => {
            let fields = need_row(e, "IS NULL")?;
            if fields.is_empty() {
                return Err(Error::SqlPlan("cannot test a zero-length row".into()));
            }
            chain(
                fields.into_iter().map(|f| {
                    let f = Box::new(f.clone());
                    if matches!(expr, AstExpr::IsNull(_)) {
                        AstExpr::IsNull(f)
                    } else {
                        AstExpr::IsNotNull(f)
                    }
                }),
                ast::BinaryOperator::And,
            )
        }
        AstExpr::Between {
            expr: e,
            negated,
            low,
            high,
        } if is_row(e) || is_row(low) || is_row(high) => {
            let e = need_row(e, "BETWEEN")?;
            let both = binary(
                AstExpr::Nested(Box::new(compare_fields(
                    &e,
                    &ast::BinaryOperator::GtEq,
                    &need_row(low, "BETWEEN")?,
                )?)),
                ast::BinaryOperator::And,
                AstExpr::Nested(Box::new(compare_fields(
                    &e,
                    &ast::BinaryOperator::LtEq,
                    &need_row(high, "BETWEEN")?,
                )?)),
            );
            if *negated { not(both) } else { both }
        }
        AstExpr::In {
            expr: e,
            target: ast::InTarget::List(list),
            negated,
            ..
        } if is_row(e) || list.iter().any(is_row) => {
            let e = need_row(e, "IN")?;
            let mut options = Vec::with_capacity(list.len());
            for item in list {
                options.push(AstExpr::Nested(Box::new(compare_fields(
                    &e,
                    &ast::BinaryOperator::Eq,
                    &need_row(item, "IN")?,
                )?)));
            }
            let any = chain(options, ast::BinaryOperator::Or);
            if *negated { not(any) } else { any }
        }
        _ => return Ok(None),
    };
    Ok(Some(out))
}

/// Error for a `ROW` value outside the contexts [`desugar_row_expr`] handles.
pub(super) fn unsupported_row() -> Error {
    Error::SqlPlan(
        "ROW values are only supported in comparisons, IN, BETWEEN, IS [NOT] NULL, \
         IS [NOT] DISTINCT FROM and as an ARG_MIN / ARG_MAX key"
            .into(),
    )
}

/// `lhs op ANY (subquery)` in the form both expression binders bind.
pub(super) struct QuantifiedSubquery<'a> {
    /// Left-hand fields: one for a scalar, several for a row.
    pub(super) lhs: Vec<&'a AstExpr>,
    pub(super) op: BinaryOp,
    pub(super) subquery: &'a ast::Query,
    pub(super) negated: bool,
}

/// Recognize `IN (subquery)` and `op ANY|ALL (subquery)`.
pub(super) fn quantified_subquery(expr: &AstExpr) -> Result<Option<QuantifiedSubquery<'_>>> {
    fn as_subquery(e: &AstExpr) -> Option<&ast::Query> {
        match e {
            AstExpr::Nested(inner) => as_subquery(inner),
            AstExpr::Subquery(q) => Some(q),
            _ => None,
        }
    }
    let (left, op, subquery, negated) = match expr {
        AstExpr::In {
            expr: left,
            target: ast::InTarget::Subquery(q),
            negated,
            ..
        } => (left, BinaryOp::Eq, q.as_ref(), *negated),
        AstExpr::AnyOp {
            left,
            compare_op,
            right,
            ..
        } => {
            let Some(q) = as_subquery(right) else {
                return Ok(None);
            };
            (left, map_quantified_compare_op(compare_op)?, q, false)
        }
        AstExpr::AllOp {
            left,
            compare_op,
            right,
        } => {
            let Some(q) = as_subquery(right) else {
                return Ok(None);
            };
            // x op ALL (q) is NOT (x inverse-op ANY (q)), including the NULL cases.
            let inverse = match map_quantified_compare_op(compare_op)? {
                BinaryOp::Eq => BinaryOp::Ne,
                BinaryOp::Ne => BinaryOp::Eq,
                BinaryOp::Lt => BinaryOp::Ge,
                BinaryOp::Le => BinaryOp::Gt,
                BinaryOp::Gt => BinaryOp::Le,
                BinaryOp::Ge => BinaryOp::Lt,
                other => {
                    return Err(Error::SqlPlan(format!(
                        "unsupported comparison operator {other:?} in ALL"
                    )));
                }
            };
            (left, inverse, q, true)
        }
        _ => return Ok(None),
    };
    let lhs = row_fields(left).unwrap_or_else(|| vec![left.as_ref()]);
    if lhs.is_empty() {
        return Err(Error::SqlPlan("cannot compare rows of zero length".into()));
    }
    Ok(Some(QuantifiedSubquery {
        lhs,
        op,
        subquery,
        negated,
    }))
}

/// Check the subquery's width against the left-hand side.
pub(super) fn check_quantified_width(expr: &AstExpr, want: usize, got: usize) -> Result<()> {
    if want == got {
        return Ok(());
    }
    let form = if matches!(expr, AstExpr::In { .. }) {
        "IN"
    } else {
        "ANY / ALL"
    };
    Err(Error::SqlPlan(format!(
        "{form} subquery must return exactly {want} column{}, got {got}",
        if want == 1 { "" } else { "s" }
    )))
}
