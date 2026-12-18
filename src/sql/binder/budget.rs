use super::*;

const MAX_EXPR_DEPTH: usize = 128;
const MAX_EXPR_NODES: usize = 8192;

/// Expression levels on one path, summed over the expressions that enclose a subquery.
/// [`MAX_EXPR_DEPTH`] restarts in every subquery, and operator chains do not count
/// against the parser's recursion limit, so the two limits alone allow their product.
pub(super) const MAX_PATH_EXPR_DEPTH: usize = 512;

/// Independent per-path work limits. A depth-64 set tree has up to 65
/// branches on a single left-associated path. Flat chains bypass the parser
/// recursion counter, so they still need a separate bound.
const MAX_RELATION_NESTING_DEPTH: usize = 64;
const MAX_SET_OP_BRANCHES: usize = 65;

/// Limit for the bound returned by [`check_token_budget`]. The exact budgets below are
/// much tighter but need an AST, and dropping the AST of a long enough flat chain already
/// exhausts the stack.
const MAX_SYNTAX_LEVELS: usize = 64 * 1024;

/// Tokens of one open bracket group. A run is the part since the last comma.
#[derive(Default)]
struct Group {
    run: usize,
    /// Deepest bracket group inside the current run.
    run_child: usize,
    deepest_run: usize,
    /// Set operations and statement separators, which chain across commas.
    chained: usize,
    /// Joins still waiting for their `ON` or `USING`.
    open_joins: usize,
}

impl Group {
    fn end_run(&mut self) {
        self.deepest_run = self.deepest_run.max(self.run + self.run_child);
        (self.run, self.run_child) = (0, 0);
    }

    fn levels(mut self) -> usize {
        self.end_run();
        self.deepest_run + self.chained
    }
}

/// Bound the depth of the AST the parser can build, before it recurses over `tokens`.
///
/// Within a run, a tree gains at most one level per token on top of the deepest bracket
/// group in that run, whichever comes first in the text. Wide lists and bulk `VALUES`
/// stay shallow because every comma starts a new run.
///
/// Also limits `a JOIN b JOIN c ON .. ON ..`. The parser nests those joins without
/// counting them against its own recursion limit.
pub(super) fn check_token_budget<'a>(tokens: impl Iterator<Item = &'a Token>) -> Result<usize> {
    let mut groups = vec![Group::default()];
    let mut open_joins = 0usize;
    let mut unconditional_join = false;
    for token in tokens {
        if matches!(token, Token::Whitespace(_)) {
            continue;
        }
        let keyword = match token {
            Token::Word(w) => w.keyword,
            _ => Keyword::NoKeyword,
        };
        let nested = groups.len() > 1;
        let group = groups.last_mut().expect("the outermost group stays open");
        match (token, keyword) {
            (Token::Comma, _) => group.end_run(),
            (Token::SemiColon, _)
            | (_, Keyword::UNION | Keyword::EXCEPT | Keyword::MINUS | Keyword::INTERSECT) => {
                group.end_run();
                group.chained += 1;
            }
            (Token::RParen | Token::RBracket | Token::RBrace, _) if nested => {
                let closed = groups.pop().expect("more than one group is open");
                open_joins -= closed.open_joins;
                let parent = groups.last_mut().expect("the outermost group stays open");
                parent.run_child = parent.run_child.max(closed.levels());
            }
            _ => {
                group.run += 1;
                if keyword == Keyword::JOIN && !unconditional_join {
                    group.open_joins += 1;
                    open_joins += 1;
                } else if matches!(keyword, Keyword::ON | Keyword::USING) && group.open_joins > 0 {
                    group.open_joins -= 1;
                    open_joins -= 1;
                }
                if matches!(token, Token::LParen | Token::LBracket | Token::LBrace) {
                    groups.push(Group::default());
                }
            }
        }
        unconditional_join = matches!(keyword, Keyword::CROSS | Keyword::NATURAL);
        if open_joins > MAX_RELATION_NESTING_DEPTH {
            return Err(Error::SqlPlan("query nesting too deep".into()));
        }
    }
    // Unclosed groups are a syntax error, but the parser recurses into them first.
    let levels = groups
        .into_iter()
        .rev()
        .fold(0, |child, group| group.levels() + child);
    if levels > MAX_SYNTAX_LEVELS {
        return Err(Error::SqlPlan("statement syntax too deep".into()));
    }
    Ok(levels)
}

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
/// Counters accumulate across derived tables and CTEs on the same path.
/// Expression subqueries also pass through the parser recursion counter.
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
