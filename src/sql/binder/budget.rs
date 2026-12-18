use super::*;

const MAX_EXPR_DEPTH: usize = 128;
const MAX_EXPR_NODES: usize = 8192;

/// Maximum *relational nesting* depth of a query: one unit per derived table, parenthesized
/// subquery, CTE, or nested join along a path from the root.
///
/// Binding a relation recurses (`bind_query_ctx` -> `bind_set_expr` -> `bind_select` ->
/// `bind_table_factor_query` -> ...), and so does every later stage that walks the result
/// (`lower::lower_query`, `PlanGraph::topological_order`, `planner::lower_node_uncached`, and
/// pipeline construction). Without a budget, a deep enough relation aborts the whole process on
/// a stack overflow instead of returning an error.
///
/// Budgeted separately from [`MAX_SET_OP_BRANCHES`] because the two cost very different amounts
/// of stack per level, and a single counter would have to cap the cheap dimension at the
/// expensive one's limit.
///
/// Calibrated by measurement, not from a per-level cost model, because **stack usage here is not
/// monotonic in nesting depth**. Sweeping nesting depth x set-op branches through a full
/// `SqlSession::execute` on a 2 MiB stack (Rust's default for a spawned thread; the main thread
/// gets 8 MiB) found a sharp, fully deterministic spike at *exactly* 20 nesting levels combined
/// with >= 2 set-op branches -- it overflowed 5/5 runs while 19 and 21 levels passed 5/5, for
/// every branch count tried, and it disappears with a 64 MiB stack. The cause is not a
/// hard-coded threshold in the optimizer (searched) and remains unexplained; it is tracked as a
/// defect in its own right. Because depth therefore cannot *prove* a stack bound, this budget
/// sits four levels below that spike rather than just under it.
const MAX_RELATION_NESTING_DEPTH: usize = 16;

/// Maximum number of branches in one set-operation chain (`A UNION ALL B UNION ALL ...`) along
/// a path.
///
/// This is the only shape that is unbounded without a budget here: sqlparser parses a flat
/// chain in a loop rather than recursively, so its own recursion counter never trips and a
/// 5000-branch chain used to abort the process. Nested derived tables and nested
/// `IN (SELECT ...)` are already rejected by that counter (at depth ~24 and ~40).
///
/// A set-op branch is far cheaper than a nesting level, so it gets its own, much larger budget.
/// Measured on a 2 MiB stack: a chain alone is safe to 36 branches and aborts at 37; combined
/// with the full [`MAX_RELATION_NESTING_DEPTH`] it is safe to 35 and aborts at 36. 32 leaves
/// four branches of headroom in that worst combination (verified 5/5 at 16 x 32) while keeping
/// ordinary SQL -- a union over two dozen monthly or regional partition tables -- working.
const MAX_SET_OP_BRANCHES: usize = 32;

/// One node of the relational AST, for the iterative [`check_ast_query_budget`] walk.
enum RelRef<'a> {
    Query(&'a ast::Query),
    SetExpr(&'a ast::SetExpr),
    Factor(&'a ast::TableFactor),
    Joins(&'a ast::TableWithJoins),
}

/// Iteratively validate relational nesting depth and set-operation chain length before binding,
/// so a deeply nested relation returns `Err(Error::SqlPlan)` instead of aborting the process on
/// a stack overflow.
///
/// Called once from [`bind_query`] -- the outermost, non-recursive entry point -- so the walk is
/// a single `O(nodes)` pass rather than one per nesting level.
///
/// Both counters accumulate along a path and are never reset at a query-block boundary,
/// because the frames really do stack up: a 31-branch chain whose branch contains 16 levels of
/// nesting wrapping another 31-branch chain puts all of it on one stack. Carrying the counters
/// **per path** is what keeps that honest without over-restricting siblings -- a derived table
/// beside a union chain (`FROM (a UNION b), (SELECT ...)`) never sees that chain's branch count,
/// while one nested *inside* a branch does.
///
/// Subqueries in *expression* position (`IN (SELECT ...)`, `EXISTS (...)`, a scalar
/// `(SELECT ...)`) are deliberately not crossed into: sqlparser's own recursion counter rejects
/// those shapes well below these budgets, and both were measured safe to that cap on a 2 MiB
/// stack. Only the relational spine needs bounding here.
pub(super) fn check_ast_query_budget(root: &ast::Query) -> Result<()> {
    // (node, relational nesting depth, set-operation branches seen on this path)
    let mut stack: Vec<(RelRef<'_>, usize, usize)> = vec![(RelRef::Query(root), 0, 1)];

    while let Some((node, nesting, branches)) = stack.pop() {
        if nesting > MAX_RELATION_NESTING_DEPTH {
            return Err(Error::SqlPlan("query nesting too deep".into()));
        }
        if branches > MAX_SET_OP_BRANCHES {
            return Err(Error::SqlPlan("set operation chain too long".into()));
        }
        match node {
            RelRef::Query(query) => {
                if let Some(with) = &query.with {
                    for cte in &with.cte_tables {
                        stack.push((RelRef::Query(&cte.query), nesting + 1, branches));
                    }
                }
                stack.push((RelRef::SetExpr(&query.body), nesting, branches));
            }
            RelRef::SetExpr(set_expr) => match set_expr {
                ast::SetExpr::SetOperation { left, right, .. } => {
                    // A left-nested chain of N branches has N - 1 `SetOperation` nodes on its
                    // leftmost path, so counting one branch per node (plus the 1 the walk
                    // starts with) makes `branches` the real branch count.
                    stack.push((RelRef::SetExpr(right), nesting, branches + 1));
                    stack.push((RelRef::SetExpr(left), nesting, branches + 1));
                }
                ast::SetExpr::Query(inner) => {
                    stack.push((RelRef::Query(inner), nesting + 1, branches));
                }
                ast::SetExpr::Select(select) => {
                    for twj in &select.from {
                        stack.push((RelRef::Joins(twj), nesting, branches));
                    }
                }
                ast::SetExpr::Values(_)
                | ast::SetExpr::Insert(_)
                | ast::SetExpr::Update(_)
                | ast::SetExpr::Delete(_)
                | ast::SetExpr::Merge(_)
                | ast::SetExpr::Table(_) => {}
            },
            RelRef::Joins(twj) => {
                stack.push((RelRef::Factor(&twj.relation), nesting, branches));
                for join in &twj.joins {
                    stack.push((RelRef::Factor(&join.relation), nesting, branches));
                }
            }
            RelRef::Factor(factor) => match factor {
                ast::TableFactor::Derived { subquery, .. } => {
                    stack.push((RelRef::Query(subquery), nesting + 1, branches));
                }
                ast::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => {
                    stack.push((RelRef::Joins(table_with_joins), nesting + 1, branches));
                }
                _ => {}
            },
        }
    }

    Ok(())
}

/// Iteratively validate AST expression nesting depth and total node complexity before
/// binding so adversarial queries return `Err(Error::SqlPlan)` instead of overflowing the stack.
///
/// Flat chains of the same `AND` / `OR` operator do not increment nesting depth (they are
/// unwound iteratively and folded into balanced trees), while all other nesting increments depth.
pub(super) fn check_ast_expr_budget(root: &AstExpr) -> Result<()> {
    let mut stack: Vec<(&AstExpr, usize)> = vec![(root, 0)];
    let mut node_count: usize = 0;

    while let Some((expr, depth)) = stack.pop() {
        node_count += 1;
        if node_count > MAX_EXPR_NODES {
            return Err(Error::SqlPlan(
                "expression complexity limit exceeded".into(),
            ));
        }
        if depth > MAX_EXPR_DEPTH {
            return Err(Error::SqlPlan("expression nesting too deep".into()));
        }

        match expr {
            AstExpr::BinaryOp { left, op, right }
                if matches!(op, ast::BinaryOperator::And | ast::BinaryOperator::Or) =>
            {
                let left_depth = if matches!(
                    left.as_ref(),
                    AstExpr::BinaryOp { op: lop, .. } if lop == op
                ) {
                    depth
                } else {
                    depth + 1
                };
                let right_depth = if matches!(
                    right.as_ref(),
                    AstExpr::BinaryOp { op: rop, .. } if rop == op
                ) {
                    depth
                } else {
                    depth + 1
                };
                stack.push((right, right_depth));
                stack.push((left, left_depth));
            }
            AstExpr::BinaryOp { left, right, .. }
            | AstExpr::IsDistinctFrom(left, right)
            | AstExpr::IsNotDistinctFrom(left, right) => {
                stack.push((right, depth + 1));
                stack.push((left, depth + 1));
            }
            AstExpr::Nested(inner)
            | AstExpr::UnaryOp { expr: inner, .. }
            | AstExpr::IsNull(inner)
            | AstExpr::IsNotNull(inner)
            | AstExpr::Cast { expr: inner, .. } => {
                stack.push((inner, depth + 1));
            }
            AstExpr::Between {
                expr, low, high, ..
            } => {
                stack.push((high, depth + 1));
                stack.push((low, depth + 1));
                stack.push((expr, depth + 1));
            }
            AstExpr::In { expr, target, .. } => {
                if let ast::InTarget::List(list) = target {
                    for item in list {
                        stack.push((item, depth + 1));
                    }
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Like { expr, pattern, .. } | AstExpr::ILike { expr, pattern, .. } => {
                stack.push((pattern, depth + 1));
                stack.push((expr, depth + 1));
            }
            AstExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(el) = else_result {
                    stack.push((el, depth + 1));
                }
                for cw in conditions {
                    stack.push((&cw.result, depth + 1));
                    stack.push((&cw.condition, depth + 1));
                }
                if let Some(op) = operand {
                    stack.push((op, depth + 1));
                }
            }
            AstExpr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                if let Some(f) = substring_for {
                    stack.push((f, depth + 1));
                }
                if let Some(f) = substring_from {
                    stack.push((f, depth + 1));
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                if let Some(chars) = trim_characters {
                    for c in chars {
                        stack.push((c, depth + 1));
                    }
                }
                if let Some(w) = trim_what {
                    stack.push((w, depth + 1));
                }
                stack.push((expr, depth + 1));
            }
            AstExpr::Function(f) => {
                if let ast::FunctionArguments::List(list) = &f.args {
                    for arg in &list.args {
                        match arg {
                            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                            | ast::FunctionArg::Named {
                                arg: ast::FunctionArgExpr::Expr(e),
                                ..
                            } => stack.push((e, depth + 1)),
                            _ => {}
                        }
                    }
                }
                if let Some(ast::WindowType::WindowSpec(spec)) = &f.over {
                    for p in &spec.partition_by {
                        stack.push((p, depth + 1));
                    }
                    for o in &spec.order_by {
                        stack.push((&o.expr, depth + 1));
                    }
                }
            }
            _ => {}
        }
    }

    Ok(())
}

/// Iteratively collect all contiguous operands of an `AstExpr::BinaryOp` with `target`
/// (`And` / `Or`) in exact left-to-right order.
pub(super) fn collect_ast_chain<'a>(
    left: &'a AstExpr,
    right: &'a AstExpr,
    target: &ast::BinaryOperator,
) -> Vec<&'a AstExpr> {
    let mut out = Vec::new();
    let mut stack = vec![right, left];
    while let Some(cur) = stack.pop() {
        if let AstExpr::BinaryOp { left, op, right } = cur
            && op == target
        {
            stack.push(right);
            stack.push(left);
        } else {
            out.push(cur);
        }
    }
    out
}
