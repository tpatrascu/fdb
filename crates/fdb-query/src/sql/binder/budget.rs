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

/// Limit for [`SyntaxDepth::levels`]. The exact budgets below are tighter but need an AST, and
/// every walk over the AST of a long flat chain needs [stack for each level](with_syntax_headroom).
/// One expression can have [`MAX_EXPR_NODES`] at most, so this only refuses what they would.
///
/// [with_syntax_headroom]: crate::stack::with_syntax_headroom
const MAX_SYNTAX_LEVELS: usize = 2 * MAX_EXPR_NODES;

/// Upper bounds for the AST the parser can build from a statement.
#[derive(Clone, Copy, Default)]
#[doc(hidden)]
pub struct SyntaxDepth {
    /// Depth of the tree.
    #[doc(hidden)]
    pub levels: usize,
    /// The part of `levels` the parser reaches by recursion and not by a loop.
    #[doc(hidden)]
    pub recursive: usize,
}

impl SyntaxDepth {
    fn max(self, other: Self) -> Self {
        Self {
            levels: self.levels.max(other.levels),
            recursive: self.recursive.max(other.recursive),
        }
    }

    fn plus(self, other: Self) -> Self {
        Self {
            levels: self.levels + other.levels,
            recursive: self.recursive + other.recursive,
        }
    }
}

/// Tokens of one open bracket group. A run is the part since the last comma.
#[derive(Default)]
struct Group {
    /// Tokens the parser consumes in a loop, see [`is_flat`], without operands.
    flat: usize,
    /// Precedence classes of the binary operators in the run, as bits of [`precedence_class`].
    /// The parser recurses only into an operator that binds tighter than the enclosing one,
    /// so a chain nests at most once per class however long it is.
    classes: u16,
    recursive: usize,
    /// Deepest bracket group inside the current run.
    run_child: SyntaxDepth,
    deepest_run: SyntaxDepth,
    /// Set operations and statement separators, which chain across commas.
    chained: usize,
    /// Joins still waiting for their `ON` or `USING`.
    open_joins: usize,
}

impl Group {
    fn end_run(&mut self) {
        let run = SyntaxDepth {
            levels: self.flat + self.recursive,
            recursive: self.recursive + 1 + self.classes.count_ones() as usize,
        };
        self.deepest_run = self.deepest_run.max(run.plus(self.run_child));
        (self.flat, self.classes, self.recursive) = (0, 0, 0);
        self.run_child = SyntaxDepth::default();
    }

    fn depth(mut self) -> SyntaxDepth {
        self.end_run();
        self.deepest_run.plus(SyntaxDepth {
            levels: self.chained,
            recursive: 0,
        })
    }
}

/// Whether `token` is an operand or a part of one. These add no level to a tree by themselves.
fn is_operand(token: &Token) -> bool {
    match token {
        Token::Word(w) => matches!(
            w.keyword,
            Keyword::NoKeyword | Keyword::NULL | Keyword::TRUE | Keyword::FALSE
        ),
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::Placeholder(_)
        | Token::Period => true,
        _ => false,
    }
}

/// Whether `token` ends an operand, so that an operator after it is binary.
fn ends_operand(token: &Token) -> bool {
    match token {
        Token::Word(w) => matches!(
            w.keyword,
            Keyword::NoKeyword | Keyword::NULL | Keyword::TRUE | Keyword::FALSE | Keyword::END
        ),
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::Placeholder(_)
        | Token::RParen
        | Token::RBracket => true,
        _ => false,
    }
}

/// Bit of the precedence class of a flat binary operator, 0 for any other token. Operators
/// share a bit only if the parser gives them the same precedence.
fn precedence_class(token: &Token) -> u16 {
    match token {
        Token::Word(w) => match w.keyword {
            Keyword::OR => 1 << 0,
            Keyword::AND => 1 << 1,
            Keyword::IS => 1 << 2,
            Keyword::IN => 1 << 3,
            Keyword::LIKE => 1 << 4,
            Keyword::BETWEEN => 1 << 5,
            _ => 0,
        },
        Token::Eq | Token::Neq | Token::Lt | Token::LtEq | Token::Gt | Token::GtEq => 1 << 6,
        // PostgreSQL gives `||` and the bitwise operators the same "other operator" precedence.
        Token::StringConcat
        | Token::Ampersand
        | Token::Pipe
        | Token::Sharp
        | Token::ShiftLeft
        | Token::ShiftRight => 1 << 7,
        Token::Plus | Token::Minus => 1 << 8,
        Token::Mul | Token::Div | Token::Mod => 1 << 9,
        Token::DoubleColon => 1 << 10,
        Token::Period => 1 << 11,
        _ => 0,
    }
}

/// Whether the parser handles `token` without nesting what follows it. Anything unknown
/// counts as nesting: prefix operators, `NOT`, `CASE`, `INTERVAL`, joins, brackets.
fn is_flat(token: &Token, after_operand: bool) -> bool {
    match token {
        Token::Word(w) => matches!(
            w.keyword,
            Keyword::NoKeyword
                | Keyword::NULL
                | Keyword::TRUE
                | Keyword::FALSE
                | Keyword::END
                | Keyword::AND
                | Keyword::OR
                | Keyword::IS
                | Keyword::IN
                | Keyword::LIKE
                | Keyword::BETWEEN
                | Keyword::SELECT
                | Keyword::DISTINCT
                | Keyword::AS
                | Keyword::FROM
                | Keyword::INNER
                | Keyword::LEFT
                | Keyword::OUTER
                | Keyword::ON
                | Keyword::WHERE
                | Keyword::GROUP
                | Keyword::HAVING
                | Keyword::ORDER
                | Keyword::BY
                | Keyword::ASC
                | Keyword::DESC
                | Keyword::LIMIT
                | Keyword::OFFSET
                | Keyword::INSERT
                | Keyword::INTO
                | Keyword::VALUES
                | Keyword::UPDATE
                | Keyword::SET
                | Keyword::DELETE
        ),
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::Placeholder(_)
        | Token::Period
        | Token::RParen
        | Token::RBracket => true,
        Token::Plus
        | Token::Minus
        | Token::Mul
        | Token::Div
        | Token::Mod
        | Token::StringConcat
        | Token::Ampersand
        | Token::Pipe
        | Token::Sharp
        | Token::ShiftLeft
        | Token::ShiftRight
        | Token::DoubleColon
        | Token::Eq
        | Token::Neq
        | Token::Lt
        | Token::LtEq
        | Token::Gt
        | Token::GtEq => after_operand,
        _ => false,
    }
}

/// Bound the depth of the AST the parser can build, before it recurses over `tokens`.
///
/// Within a run, a tree gains at most one level per token that is no operand, on top of the deepest bracket
/// group in that run, whichever comes first in the text. Wide lists and bulk `VALUES`
/// stay shallow because every comma starts a new run.
///
/// Also limits `a JOIN b JOIN c ON .. ON ..`. The parser nests those joins without
/// counting them against its own recursion limit.
#[doc(hidden)]
pub fn check_token_budget<'a>(tokens: impl Iterator<Item = &'a Token>) -> Result<SyntaxDepth> {
    let mut groups = vec![Group::default()];
    let mut open_joins = 0usize;
    let mut unconditional_join = false;
    let mut after_operand = false;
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
                parent.run_child = parent.run_child.max(closed.depth());
            }
            _ => {
                if is_flat(token, after_operand) {
                    group.flat += usize::from(!is_operand(token));
                    group.classes |= precedence_class(token);
                } else {
                    group.recursive += 1;
                }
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
        after_operand = ends_operand(token);
        unconditional_join = matches!(keyword, Keyword::CROSS | Keyword::NATURAL);
        if open_joins > MAX_RELATION_NESTING_DEPTH {
            return Err(Error::SqlPlan("query nesting too deep".into()));
        }
    }
    // Unclosed groups are a syntax error, but the parser recurses into them first.
    let depth = groups
        .into_iter()
        .rev()
        .fold(SyntaxDepth::default(), |child, group| {
            group.depth().plus(child)
        });
    if depth.levels > MAX_SYNTAX_LEVELS {
        return Err(Error::SqlPlan("statement syntax too deep".into()));
    }
    Ok(depth)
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
pub(crate) fn check_ast_query_budget(root: &ast::Query) -> Result<()> {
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
                ast::TableFactor::Table {
                    args: Some(tf_args),
                    ..
                } => {
                    for arg in &tf_args.args {
                        if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                        | ast::FunctionArg::Named {
                            arg: ast::FunctionArgExpr::Expr(e),
                            ..
                        } = arg
                        {
                            check_ast_expr_budget(e)?;
                        }
                    }
                }
                ast::TableFactor::Function { args, .. } => {
                    for arg in args {
                        if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
                        | ast::FunctionArg::Named {
                            arg: ast::FunctionArgExpr::Expr(e),
                            ..
                        } = arg
                        {
                            check_ast_expr_budget(e)?;
                        }
                    }
                }
                ast::TableFactor::UNNEST { array_exprs, .. } => {
                    for e in array_exprs {
                        check_ast_expr_budget(e)?;
                    }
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
/// The limits of [`check_ast_expr_budget`] for an expression put together by the binder.
#[doc(hidden)]
pub fn check_expr_size(nodes: usize, depth: usize) -> Result<()> {
    if nodes > MAX_EXPR_NODES {
        return Err(Error::SqlPlan(
            "expression complexity limit exceeded".into(),
        ));
    }
    if depth > MAX_EXPR_DEPTH {
        return Err(Error::SqlPlan("expression nesting too deep".into()));
    }
    Ok(())
}

#[doc(hidden)]
pub fn check_ast_expr_budget(root: &AstExpr) -> Result<()> {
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
            | AstExpr::IsNotDistinctFrom(left, right)
            | AstExpr::AnyOp { left, right, .. }
            | AstExpr::AllOp { left, right, .. } => {
                stack.push((right, depth + 1));
                stack.push((left, depth + 1));
            }
            AstExpr::Array(arr) => {
                for item in &arr.elem {
                    stack.push((item, depth + 1));
                }
            }
            AstExpr::Tuple(items) => {
                for item in items {
                    stack.push((item, depth + 1));
                }
            }
            AstExpr::CompoundFieldAccess { root, access_chain } => {
                for acc in access_chain {
                    match acc {
                        ast::AccessExpr::Dot(e) => stack.push((e, depth + 1)),
                        ast::AccessExpr::Subscript(ast::Subscript::Index { index }) => {
                            stack.push((index, depth + 1));
                        }
                        ast::AccessExpr::Subscript(ast::Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        }) => {
                            if let Some(s) = stride {
                                stack.push((s, depth + 1));
                            }
                            if let Some(hi) = upper_bound {
                                stack.push((hi, depth + 1));
                            }
                            if let Some(lo) = lower_bound {
                                stack.push((lo, depth + 1));
                            }
                        }
                    }
                }
                stack.push((root, depth + 1));
            }
            AstExpr::Nested(inner)
            | AstExpr::UnaryOp { expr: inner, .. }
            | AstExpr::IsNull(inner)
            | AstExpr::IsNotNull(inner)
            | AstExpr::Cast { expr: inner, .. }
            | AstExpr::Floor { expr: inner, .. }
            | AstExpr::Ceil { expr: inner, .. } => {
                stack.push((inner, depth + 1));
            }
            AstExpr::Interval(iv) => {
                stack.push((&iv.value, depth + 1));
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
                    for clause in &list.clauses {
                        if let ast::FunctionArgumentClause::OrderBy(obs) = clause {
                            for o in obs {
                                stack.push((&o.expr, depth + 1));
                            }
                        }
                    }
                }
                if let Some(flt) = &f.filter {
                    stack.push((flt, depth + 1));
                }
                for o in &f.within_group {
                    stack.push((&o.expr, depth + 1));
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

#[cfg(test)]
mod tests {
    use super::*;

    fn depth(sql: &str) -> SyntaxDepth {
        let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql)
            .tokenize()
            .unwrap();
        check_token_budget(tokens.iter()).unwrap()
    }

    #[test]
    fn flat_chains_add_levels_but_no_recursion() {
        for op in ["AND", "+", "= 1 OR", "|| 'x' ||", "&", "|", "#", "<<", ">>"] {
            let short = depth(&format!("SELECT a{}", format!(" {op} a").repeat(50)));
            let long = depth(&format!("SELECT a{}", format!(" {op} a").repeat(500)));
            assert!(long.levels >= short.levels + 450, "{op}");
            assert_eq!(long.recursive, short.recursive, "{op}");
        }
    }

    #[test]
    fn precedence_climbing_counts_once_per_operator_class() {
        let one = depth("SELECT a + a + a").recursive;
        assert_eq!(depth("SELECT a + a - a").recursive, one);
        assert_eq!(depth("SELECT a + a * a + a * a").recursive, one + 1);
        assert_eq!(depth("SELECT a OR a AND a = a + a * a").recursive, one + 4);
        assert_eq!(depth("SELECT a & a | a # a << a >> a || a").recursive, one);
        assert_eq!(depth("SELECT a & a + a").recursive, one + 1);
    }

    #[test]
    fn every_kind_of_nesting_counts_as_recursion() {
        for (open, close) in [
            ("(", ")"),
            ("NOT ", ""),
            ("- ", ""),
            ("~ ", ""),
            ("1 - - ", ""),
            ("a * + ", ""),
            ("abs(", ")"),
            ("CASE WHEN a THEN ", " END"),
            ("a IN (SELECT ", ")"),
            ("a + (b * ", ")"),
        ] {
            let sql = format!("SELECT {}a{}", open.repeat(100), close.repeat(100));
            assert!(depth(&sql).recursive >= 100, "{open}");
        }
    }
    /// The binder copies, compares and prints syntax trees before it checks how deep they are.
    /// Without enough stack, this ends the process.
    #[test]
    fn a_chain_of_any_length_is_refused_or_has_enough_stack() {
        for op in [" + 1", " AND a", "::INT", " IS NULL", " -> 'a'", " IN (1)"] {
            let mut accepted = 0;
            for count in [100, 5000, 16_300, 100_000] {
                let sql = format!("a{}", op.repeat(count));
                let tokens = Tokenizer::new(&PostgreSqlDialect {}, &sql)
                    .tokenize()
                    .unwrap();
                let Ok(depth) = check_token_budget(tokens.iter()) else {
                    assert!(count > 5000, "{op}");
                    continue;
                };
                accepted = count;
                crate::stack::with_syntax_headroom(depth.recursive, depth.levels, || {
                    let ast = Parser::new(&PostgreSqlDialect {})
                        .with_tokens(tokens)
                        .parse_expr()
                        .unwrap();
                    let copy = ast.clone();
                    assert!(copy == ast);
                    assert!(ast.to_string().len() >= count);
                    assert!(format!("{ast:?}").len() >= count);
                    Ok(())
                })
                .unwrap();
            }
            assert!(accepted >= 5000, "{op}");
        }
    }
}
