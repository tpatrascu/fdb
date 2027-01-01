//! Filters enter a recursion (PL-15), so that it does not compute what the filter then removes.
//!
//! Two kinds of columns allow that, if each step reads the working table once:
//!
//! - **Every step passes the column on unchanged,** like the root of a subtree. All rows that follow
//!   from a row have the same value, so the filter can remove rows at the start. With `USING KEY`,
//!   rows also replace and exclude each other. There the column must be part of the key, and
//!   everything that a step reads of the current rows must have the same value. Then each value has
//!   a recursion of its own.
//! - **Every step adds a constant that is not negative,** like a depth. If a row is over an upper
//!   limit, everything that follows from it is too, and no step has to read it. With `USING KEY`, a
//!   later row could replace one below the limit, or a row that is reached on a long path first could
//!   block a short one. So there, all rows start with the same constant, all steps add the same one,
//!   and they exclude keys that exist already. Then the column is the number of the round.
//!
//! The filter itself stays where it is.
//!
//! A recursion also ends early if its answer is complete (PL-16): see [`final_rows`] and [`one_row`].

use crate::sql::binder::{AggKind, CteId, JoinKind};
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{
    ColId, JoinEqKey, MirExpr, NodeId, PlanGraph, RecMember, RecursiveMode, RecursiveSelfRole,
    RelNode,
};
use crate::sql::opt::rewrite::is_infallible_pred;
use crate::types::{DataType, Value};

/// The filters that have entered a recursion. They stay above it too and would enter again.
pub(super) type Entered = Vec<(CteId, MirExpr)>;

pub(super) fn has_recursion(graph: &PlanGraph) -> bool {
    let is_recursion = |node: &RelNode| matches!(node, RelNode::RecursiveOutput { .. });
    graph.nodes.iter().any(is_recursion)
}

/// The group of a recursion, and the filters that a row has to pass to get to the reader.
pub(crate) type RowsOfGroup = (NodeId, Vec<MirExpr>);

/// The recursion of which `id` returns rows one for one, if no later round changes a row that it has
/// returned. The filters name the columns of its [`RelNode::RecursiveOutput`].
pub(crate) fn final_rows(graph: &PlanGraph, refs: &[u32], mut id: NodeId) -> Option<RowsOfGroup> {
    let mut filters: Vec<MirExpr> = Vec::new();
    loop {
        if refs[id.0 as usize] > 1 {
            return None;
        }
        match graph.node(id) {
            RelNode::Boundary { input } => id = *input,
            RelNode::Filter { input, predicates } => {
                // A recursion that ends early must not evaluate more than one that does not.
                if !(predicates.iter()).all(|p| is_infallible_pred(p, &graph.cols)) {
                    return None;
                }
                filters.extend(predicates.iter().cloned());
                id = *input;
            }
            RelNode::Project { input, exprs } => {
                let mut names = std::collections::BTreeMap::new();
                for (col, expr) in exprs {
                    if let MirExpr::Col(inner) = expr {
                        names.insert(*col, *inner);
                    }
                }
                for filter in &mut filters {
                    let mut used = std::collections::BTreeSet::new();
                    filter.collect_cols(&mut used);
                    if !used.iter().all(|col| names.contains_key(col)) {
                        return None;
                    }
                    *filter = filter.remap_cols(&names);
                }
                id = *input;
            }
            RelNode::RecursiveOutput { .. } => {
                let recursion = only_reader(graph, refs, id)?;
                return has_final_rows(graph, recursion.member)
                    .then_some((recursion.group, filters));
            }
            _ => return None,
        }
    }
}

/// The recursion below a filter that fixes its whole key, with all its conditions. At most one row
/// passes them, and no later round changes it.
///
/// A row that has the key and fails another condition does not end the recursion. The condition can be
/// that of a right, and then the user could tell a hidden row from a missing one.
pub(crate) fn one_row(
    graph: &PlanGraph,
    refs: &[u32],
    input: NodeId,
    predicates: &[MirExpr],
) -> Option<RowsOfGroup> {
    let recursion = only_reader(graph, refs, input)?;
    let RecursiveMode::Keyed {
        key_col_indices, ..
    } = &recursion.member.mode
    else {
        return None;
    };
    let fixes = |col: ColId| {
        predicates.iter().find(|predicate| {
            let MirExpr::Binary {
                left,
                op: BinaryOp::Eq,
                right,
            } = predicate
            else {
                return false;
            };
            let is = |a: &MirExpr, b: &MirExpr| {
                let mut used = std::collections::BTreeSet::new();
                b.collect_cols(&mut used);
                *a == MirExpr::Col(col) && used.is_empty() && has_one_equal(graph, a, b)
            };
            (is(left, right) || is(right, left)) && is_infallible_pred(predicate, &graph.cols)
        })
    };
    let fixes_key = (key_col_indices.iter())
        .all(|&at| (recursion.cols.get(at)).is_some_and(|&col| fixes(col).is_some()));
    // A recursion that ends early must not evaluate more than one that does not.
    let cannot_fail = (predicates.iter()).all(|p| is_infallible_pred(p, &graph.cols));
    (fixes_key && cannot_fail && has_final_rows(graph, recursion.member))
        .then(|| (recursion.group, predicates.to_vec()))
}

/// Whether only one value of the column is equal to the other one. Different keys can be equal as
/// floating-point numbers.
fn has_one_equal(graph: &PlanGraph, col: &MirExpr, value: &MirExpr) -> bool {
    let is_integer = |t: DataType| matches!(t, DataType::Int32 | DataType::Int64);
    match (
        col.inferred_type(&graph.cols),
        value.inferred_type(&graph.cols),
    ) {
        (Some(a), Some(b)) if is_integer(a) => is_integer(b),
        (Some(a), Some(b)) => {
            a == b && matches!(a, DataType::Bool | DataType::VarChar | DataType::Timestamp)
        }
        _ => false,
    }
}

/// Whether a row that a round has added stays as it is.
fn has_final_rows(graph: &PlanGraph, member: &RecMember) -> bool {
    match &member.mode {
        RecursiveMode::Keyed {
            key_col_indices, ..
        } => (member.steps.iter())
            .all(|&step| excludes_known_keys(graph, member, step, key_col_indices)),
        _ => true,
    }
}

/// Let the filters directly above recursions enter them.
pub(super) fn filters_enter(graph: &mut PlanGraph, entered: &mut Entered) -> bool {
    let refs = graph.compute_ref_counts();
    let mut work = Vec::new();
    for node in &graph.nodes {
        let RelNode::Filter { input, predicates } = node else {
            continue;
        };
        let Some(recursion) = only_reader(graph, &refs, *input) else {
            continue;
        };
        for predicate in predicates {
            let entry = (recursion.member.cte_id, predicate.clone());
            if entered.contains(&entry) || !is_infallible_pred(predicate, &graph.cols) {
                continue;
            }
            if let Some(change) = enter(graph, &recursion, predicate) {
                work.push(change);
                entered.push(entry);
            }
        }
    }
    let has_changed = !work.is_empty();
    for change in work {
        change.apply(graph);
    }
    has_changed
}

/// Whether a filter on this column of a recursion would enter it at the start.
pub(super) fn passes_on(graph: &PlanGraph, refs: &[u32], output: NodeId, col: ColId) -> bool {
    only_reader(graph, refs, output).is_some_and(|recursion| {
        let position = recursion.cols.iter().position(|c| *c == col);
        position.is_some_and(|at| is_passed_on(graph, recursion.member, at))
    })
}

/// A recursion with one member that has one reader.
struct Recursion<'a> {
    group: NodeId,
    member: &'a RecMember,
    /// The columns as the reader sees them.
    cols: &'a [ColId],
}

fn only_reader<'a>(graph: &'a PlanGraph, refs: &[u32], output: NodeId) -> Option<Recursion<'a>> {
    let RelNode::RecursiveOutput { group, cols, .. } = graph.node(output) else {
        return None;
    };
    let has_others =
        |id: &NodeId| refs.get(id.0 as usize) != Some(&1) || graph.materialized.contains(id);
    if has_others(&output) || has_others(group) {
        return None;
    }
    let RelNode::RecursiveGroup { members } = graph.node(*group) else {
        return None;
    };
    let [member] = members.as_slice() else {
        return None;
    };
    Some(Recursion {
        group: *group,
        member,
        cols,
    })
}

/// New filters: above inputs of the recursion, and above its working tables.
struct Change {
    group: NodeId,
    anchors: Vec<(usize, MirExpr)>,
    working: Vec<(NodeId, MirExpr)>,
}

impl Change {
    fn apply(self, graph: &mut PlanGraph) {
        for (at, predicate) in self.anchors {
            let RelNode::RecursiveGroup { members } = graph.node(self.group) else {
                continue;
            };
            let filter = graph.add_node(RelNode::Filter {
                input: members[0].anchors[at],
                predicates: vec![predicate],
            });
            if let RelNode::RecursiveGroup { members } = graph.node_mut(self.group) {
                members[0].anchors[at] = filter;
            }
        }
        for (working, predicate) in self.working {
            // The filter takes the place of the working table, so that its reader finds it.
            let input = graph.add_node(graph.node(working).clone());
            *graph.node_mut(working) = RelNode::Filter {
                input,
                predicates: vec![predicate],
            };
        }
    }
}

fn enter(graph: &PlanGraph, recursion: &Recursion<'_>, predicate: &MirExpr) -> Option<Change> {
    let member = recursion.member;
    let mut used = std::collections::BTreeSet::new();
    predicate.collect_cols(&mut used);
    let positions: Vec<usize> = (used.iter())
        .map(|col| recursion.cols.iter().position(|c| c == col))
        .collect::<Option<_>>()?;
    let at_start = |predicate: &MirExpr| {
        let of_anchor = |(at, &anchor): (usize, &NodeId)| {
            let schema = columns_of(graph, anchor)?;
            let names = (used.iter().zip(&positions))
                .map(|(&col, &position)| Some((col, *schema.get(position)?)))
                .collect::<Option<_>>()?;
            Some((at, predicate.remap_cols(&names)))
        };
        let anchors = member.anchors.iter().enumerate();
        anchors.map(of_anchor).collect::<Option<Vec<_>>>()
    };
    if positions.is_empty() {
        return None;
    }
    if positions.iter().all(|&at| is_passed_on(graph, member, at)) {
        return Some(Change {
            group: recursion.group,
            anchors: at_start(predicate)?,
            working: Vec::new(),
        });
    }

    let [position] = positions[..] else {
        return None;
    };
    let limit = UpperLimit::of(predicate)?;
    let is_integer = |col: ColId| {
        matches!(
            graph.cols[col.0 as usize].data_type,
            DataType::Int32 | DataType::Int64
        )
    };
    if !is_integer(recursion.cols[position]) {
        return None;
    }
    let steps: Vec<_> = (member.steps.iter())
        .map(|&step| growth(graph, member, step, position))
        .collect::<Option<_>>()?;
    let anchors = match &member.mode {
        // Not the filter itself: `d = 2` needs the rows with less.
        RecursiveMode::Fixpoint { .. } => at_start(&limit.as_filter(recursion.cols[position]))?,
        RecursiveMode::Keyed {
            key_col_indices, ..
        } => {
            let start = |&anchor| constant(graph, anchor, position);
            let first = start(member.anchors.first()?)?;
            let added = steps.first()?.1;
            let is_round = added > 0
                && member.anchors.iter().all(|a| start(a) == Some(first))
                && steps.iter().all(|step| step.1 == added)
                && (member.steps.iter())
                    .all(|&step| excludes_known_keys(graph, member, step, key_col_indices));
            if !is_round {
                return None;
            }
            Vec::new()
        }
    };
    let working = steps.into_iter().map(|(working, added)| {
        let RelNode::RecursiveSelfRef { cols, .. } = graph.node(working) else {
            unreachable!("`growth` returns working tables");
        };
        (working, limit.before_step(cols[position], added))
    });
    Some(Change {
        group: recursion.group,
        anchors,
        working: working.collect(),
    })
}

/// `column <= value` or `column < value`.
struct UpperLimit {
    op: BinaryOp,
    value: MirExpr,
}

impl UpperLimit {
    fn of(predicate: &MirExpr) -> Option<Self> {
        let (op, value) = match predicate {
            MirExpr::Binary { left, op, right } => match (left.as_ref(), op, right.as_ref()) {
                (MirExpr::Col(_), BinaryOp::Le | BinaryOp::Lt, value) => (*op, value),
                (MirExpr::Col(_), BinaryOp::Eq, value) => (BinaryOp::Le, value),
                (value, BinaryOp::Ge, MirExpr::Col(_)) => (BinaryOp::Le, value),
                (value, BinaryOp::Gt, MirExpr::Col(_)) => (BinaryOp::Lt, value),
                (value, BinaryOp::Eq, MirExpr::Col(_)) => (BinaryOp::Le, value),
                _ => return None,
            },
            MirExpr::Between {
                expr,
                high,
                negated: false,
                ..
            } if matches!(**expr, MirExpr::Col(_)) => (BinaryOp::Le, high.as_ref()),
            _ => return None,
        };
        matches!(value, MirExpr::Literal(_) | MirExpr::Param { .. }).then(|| Self {
            op,
            value: value.clone(),
        })
    }

    fn as_filter(&self, col: ColId) -> MirExpr {
        MirExpr::Binary {
            left: Box::new(MirExpr::Col(col)),
            op: self.op,
            right: Box::new(self.value.clone()),
        }
    }

    /// What `col` has to fulfil so that a step that adds `added` can return a row below the limit.
    /// If the value is only known later, this lets one more round run.
    fn before_step(&self, col: ColId, added: i64) -> MirExpr {
        let known = match self.value {
            MirExpr::Literal(Value::Int32(n)) => i64::from(n).checked_sub(added),
            MirExpr::Literal(Value::Int64(n)) => n.checked_sub(added),
            _ => None,
        };
        let (op, value) = match known {
            Some(n) => (self.op, MirExpr::Literal(Value::Int64(n))),
            None if added > 0 => (BinaryOp::Lt, self.value.clone()),
            None => (self.op, self.value.clone()),
        };
        MirExpr::Binary {
            left: Box::new(MirExpr::Col(col)),
            op,
            right: Box::new(value),
        }
    }
}

fn columns_of(graph: &PlanGraph, id: NodeId) -> Option<Vec<ColId>> {
    // Only the nodes below matter, but this is called for few recursions.
    let mut schemas = graph.compute_output_schemas().ok()?;
    Some(std::mem::take(schemas.get_mut(id.0 as usize)?))
}

/// Whether each step passes the column on, and rows with different values have no influence on each
/// other.
fn is_passed_on(graph: &PlanGraph, member: &RecMember, position: usize) -> bool {
    if let RecursiveMode::Keyed {
        key_col_indices, ..
    } = &member.mode
        && !key_col_indices.contains(&position)
    {
        return false;
    }
    !member.steps.is_empty()
        && (member.steps.iter()).all(|&step| {
            let Some(path) = follow(graph, member, step, position, false) else {
                return false;
            };
            // What the step reads of the current rows has to have the same value.
            let mut states = 0;
            for JoinOnPath { other, keys, col } in &path.joins {
                match selves(graph, member, *other) {
                    (0, 0) => {}
                    (0, 1) => {
                        let is_same = keys.iter().any(|(mine, theirs)| {
                            *mine == MirExpr::Col(*col)
                                && state_column(graph, member, *other, theirs) == Some(position)
                        });
                        if !is_same {
                            return false;
                        }
                        states += 1;
                    }
                    _ => return false,
                }
            }
            path.position == position
                && path.added == 0
                && selves(graph, member, step) == (1, states)
        })
}

/// The working table of a step, and what the step adds to the column.
fn growth(
    graph: &PlanGraph,
    member: &RecMember,
    step: NodeId,
    position: usize,
) -> Option<(NodeId, i64)> {
    let is_keyed = member.mode.is_keyed();
    // All rows of a round are equal in this column, so that the smallest is any of them.
    let path = follow(graph, member, step, position, is_keyed)?;
    let (working, states) = selves(graph, member, step);
    let is_simple = working == 1 && (is_keyed || states == 0);
    (is_simple && path.position == position && path.added >= 0)
        .then_some((path.working, path.added))
}

/// The way of a column from the working table to the rows of a step.
struct Path {
    working: NodeId,
    position: usize,
    added: i64,
    joins: Vec<JoinOnPath>,
}

struct JoinOnPath {
    other: NodeId,
    /// With the expression of this side first.
    keys: Vec<(MirExpr, MirExpr)>,
    /// The column on this side.
    col: ColId,
}

/// Follow a column of a step down to the working table. Each node on the way returns rows that
/// follow from one row of its input, or from several with the same value.
fn follow(
    graph: &PlanGraph,
    member: &RecMember,
    step: NodeId,
    position: usize,
    through_extremes: bool,
) -> Option<Path> {
    let mut col = *columns_of(graph, step)?.get(position)?;
    let mut at = step;
    let mut added = 0i64;
    let mut joins = Vec::new();
    let add = |expr: &MirExpr, added: &mut i64| {
        let (col, more) = column_plus(expr, graph)?;
        *added = added.checked_add(more)?;
        Some(col)
    };
    loop {
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                let (_, expr) = exprs.iter().find(|(c, _)| *c == col)?;
                col = add(expr, &mut added)?;
                at = *input;
            }
            RelNode::Filter { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Boundary { input } => at = *input,
            RelNode::Aggregate {
                input,
                group_by,
                aggs,
            } => {
                if !group_by.contains(&col) {
                    let (_, aggregate) = aggs.iter().find(|(c, _)| *c == col)?;
                    let is_extreme = matches!(aggregate.kind, AggKind::Min | AggKind::Max);
                    // Without groups, there is a row also if the filter leaves nothing to read. The step
                    // would calculate with it, and that can fail.
                    if !through_extremes
                        || !is_extreme
                        || aggregate.filter.is_some()
                        || group_by.is_empty()
                    {
                        return None;
                    }
                    col = add(aggregate.args.first()?, &mut added)?;
                }
                at = *input;
            }
            RelNode::Join {
                left,
                right,
                kind,
                eq_keys,
                ..
            } => {
                if left == right {
                    return None;
                }
                let is_left = columns_of(graph, *left)?.contains(&col);
                let keeps_other_side = matches!(kind, JoinKind::Inner | JoinKind::Cross);
                if *kind == JoinKind::Full || !(is_left || keeps_other_side) {
                    return None;
                }
                let pair = |key: &JoinEqKey| match is_left {
                    true => (key.left.clone(), key.right.clone()),
                    false => (key.right.clone(), key.left.clone()),
                };
                let keys = eq_keys.iter().map(pair).collect();
                let (this, other) = if is_left {
                    (*left, *right)
                } else {
                    (*right, *left)
                };
                joins.push(JoinOnPath { other, keys, col });
                at = this;
            }
            RelNode::RecursiveSelfRef {
                role: RecursiveSelfRole::Working,
                cte_id,
                cols,
            } if *cte_id == member.cte_id => {
                return Some(Path {
                    working: at,
                    position: cols.iter().position(|c| *c == col)?,
                    added,
                    joins,
                });
            }
            _ => return None,
        }
    }
}

/// `col`, `col + n` or `n + col`, also as another type of integer.
fn column_plus(expr: &MirExpr, graph: &PlanGraph) -> Option<(ColId, i64)> {
    let number = |expr: &MirExpr| match expr {
        MirExpr::Literal(Value::Int32(n)) => Some(i64::from(*n)),
        MirExpr::Literal(Value::Int64(n)) => Some(*n),
        _ => None,
    };
    match expr {
        MirExpr::Col(col) => Some((*col, 0)),
        MirExpr::Cast {
            expr,
            target: DataType::Int32 | DataType::Int64,
        } => {
            let is_integer = matches!(
                expr.inferred_type(&graph.cols),
                Some(DataType::Int32 | DataType::Int64)
            );
            is_integer.then(|| column_plus(expr, graph)).flatten()
        }
        MirExpr::Binary {
            left,
            op: BinaryOp::Add,
            right,
        } => {
            let (inner, n) = match (number(left), number(right)) {
                (None, Some(n)) => (left, n),
                (Some(n), None) => (right, n),
                _ => return None,
            };
            let (col, more) = column_plus(inner, graph)?;
            Some((col, more.checked_add(n)?))
        }
        _ => None,
    }
}

/// The integer that a column has in all rows of `at`.
fn constant(graph: &PlanGraph, mut at: NodeId, position: usize) -> Option<i64> {
    let mut col = *columns_of(graph, at)?.get(position)?;
    loop {
        at = match graph.node(at) {
            RelNode::Project { input, exprs } => {
                let (_, expr) = exprs.iter().find(|(c, _)| *c == col)?;
                match expr {
                    MirExpr::Col(inner) => col = *inner,
                    MirExpr::Literal(Value::Int32(n)) => return Some(i64::from(*n)),
                    MirExpr::Literal(Value::Int64(n)) => return Some(*n),
                    MirExpr::Cast { expr, .. } => match **expr {
                        MirExpr::Literal(Value::Int32(n)) => return Some(i64::from(n)),
                        MirExpr::Literal(Value::Int64(n)) => return Some(n),
                        _ => return None,
                    },
                    _ => return None,
                }
                *input
            }
            RelNode::Filter { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Boundary { input } => *input,
            _ => return None,
        };
    }
}

/// How often `at` reads the working table and the current rows of the recursion, counted by way. If
/// something reads another recursion or another version of the rows, that is more than any rule
/// allows.
fn selves(graph: &PlanGraph, member: &RecMember, at: NodeId) -> (usize, usize) {
    const TOO_MANY: usize = 1 << 20;
    let mut found = (0, 0);
    let mut open = vec![at];
    let mut visits = 0;
    while let Some(id) = open.pop() {
        visits += 1;
        if visits > 10_000 {
            return (TOO_MANY, TOO_MANY);
        }
        if let RelNode::RecursiveSelfRef { role, cte_id, .. } = graph.node(id) {
            match role {
                RecursiveSelfRole::Working if *cte_id == member.cte_id => found.0 += 1,
                RecursiveSelfRole::State if *cte_id == member.cte_id => found.1 += 1,
                _ => return (TOO_MANY, TOO_MANY),
            }
        }
        open.extend(graph.node(id).children());
    }
    found
}

/// The position of the column of the current rows that `expr` is, if `at` returns all of them.
fn state_column(
    graph: &PlanGraph,
    member: &RecMember,
    mut at: NodeId,
    expr: &MirExpr,
) -> Option<usize> {
    let MirExpr::Col(mut col) = *expr else {
        return None;
    };
    loop {
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                match exprs.iter().find(|(c, _)| *c == col)? {
                    (_, MirExpr::Col(inner)) => col = *inner,
                    _ => return None,
                }
                at = *input;
            }
            RelNode::Distinct { input } => at = *input,
            RelNode::RecursiveSelfRef {
                role: RecursiveSelfRole::State,
                cte_id,
                cols,
            } if *cte_id == member.cte_id => return cols.iter().position(|c| *c == col),
            _ => return None,
        }
    }
}

/// Whether a step returns no key that exists already: `NOT EXISTS (SELECT … FROM recurring.r …)` or
/// `LEFT JOIN recurring.r … WHERE r.key IS NULL`, over the whole key and nothing else.
fn excludes_known_keys(graph: &PlanGraph, member: &RecMember, step: NodeId, key: &[usize]) -> bool {
    let Some(schema) = columns_of(graph, step) else {
        return false;
    };
    let Some(mut cols) =
        (key.iter().map(|&at| schema.get(at).copied())).collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let mut at = step;
    let mut must_be_null: Vec<ColId> = Vec::new();
    loop {
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                for col in &mut cols {
                    match exprs.iter().find(|(c, _)| c == col) {
                        Some((_, MirExpr::Col(inner))) => *col = *inner,
                        _ => return false,
                    }
                }
                must_be_null.clear();
                at = *input;
            }
            RelNode::Aggregate {
                input, group_by, ..
            } if cols.iter().all(|col| group_by.contains(col)) => {
                must_be_null.clear();
                at = *input;
            }
            RelNode::Distinct { input } | RelNode::Boundary { input } => at = *input,
            RelNode::Filter { input, predicates } => {
                must_be_null.extend(predicates.iter().filter_map(|p| match p {
                    MirExpr::IsNull(inner) => match **inner {
                        MirExpr::Col(col) => Some(col),
                        _ => None,
                    },
                    _ => None,
                }));
                at = *input;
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
                let excludes = match kind {
                    JoinKind::Anti => true,
                    // A key column of a row that was found is not `NULL`, because `=` compared it.
                    JoinKind::Left => eq_keys.iter().any(|key| {
                        !key.null_safe
                            && matches!(key.right, MirExpr::Col(c) if must_be_null.contains(&c))
                    }),
                    _ => false,
                };
                let is_state = selves(graph, member, *right) == (0, 1);
                if excludes && is_state {
                    return residual.is_empty()
                        && range_pred.is_none()
                        && eq_keys.len() == key.len()
                        && key.iter().zip(&cols).all(|(&position, &col)| {
                            // `NULL` is a key too, but `=` does not find it.
                            eq_keys.iter().any(|eq| {
                                eq.left == MirExpr::Col(col)
                                    && state_column(graph, member, *right, &eq.right)
                                        == Some(position)
                                    && (eq.null_safe || !may_be_null(graph, member, *left, col))
                            })
                        });
                }
                // Another join. The keys have to come from its left side as they are.
                let is_kept = matches!(
                    kind,
                    JoinKind::Left | JoinKind::Semi | JoinKind::Anti | JoinKind::Inner
                );
                let Some(of_left) = columns_of(graph, *left) else {
                    return false;
                };
                if !is_kept || !cols.iter().all(|col| of_left.contains(col)) {
                    return false;
                }
                at = *left;
            }
            _ => return false,
        }
    }
}

fn may_be_null(graph: &PlanGraph, member: &RecMember, mut at: NodeId, mut col: ColId) -> bool {
    loop {
        match graph.node(at) {
            RelNode::Project { input, exprs } => {
                match exprs.iter().find(|(c, _)| *c == col) {
                    Some((_, MirExpr::Col(inner))) => col = *inner,
                    Some((_, expr)) => return value_may_be_null(graph, member, *input, expr),
                    None => return true,
                }
                at = *input;
            }
            RelNode::Filter { input, .. }
            | RelNode::Distinct { input }
            | RelNode::Boundary { input } => at = *input,
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                let Some(position) = output_cols.iter().position(|c| *c == col) else {
                    return true;
                };
                return inputs.iter().any(|&input| {
                    let schema = columns_of(graph, input);
                    let col = schema.and_then(|cols| cols.get(position).copied());
                    col.is_none_or(|col| may_be_null(graph, member, input, col))
                });
            }
            RelNode::Join {
                left, right, kind, ..
            } => {
                let is_left = columns_of(graph, *left).is_some_and(|cols| cols.contains(&col));
                match (is_left, kind) {
                    (_, JoinKind::Full) => return true,
                    (true, _) => at = *left,
                    (false, JoinKind::Inner | JoinKind::Cross) => at = *right,
                    (false, _) => return true,
                }
            }
            RelNode::Scan { .. } => return graph.cols[col.0 as usize].nullable,
            // A column that all steps pass on has the values of the first rows.
            RelNode::RecursiveSelfRef { cte_id, cols, .. } if *cte_id == member.cte_id => {
                let Some(position) = cols.iter().position(|c| *c == col) else {
                    return true;
                };
                let is_passed_on = |&step| {
                    follow(graph, member, step, position, false)
                        .is_some_and(|path| path.position == position)
                };
                let starts_without = |&anchor| {
                    let schema = columns_of(graph, anchor);
                    let col = schema.and_then(|cols| cols.get(position).copied());
                    col.is_some_and(|col| !may_be_null(graph, member, anchor, col))
                };
                return !(member.steps.iter().all(is_passed_on)
                    && member.anchors.iter().all(starts_without));
            }
            _ => return true,
        }
    }
}

/// The same for an expression over the columns of `input`. `CASE` is how a step finds the other end of
/// an edge.
fn value_may_be_null(graph: &PlanGraph, member: &RecMember, input: NodeId, expr: &MirExpr) -> bool {
    let may_be_null = |expr: &MirExpr| value_may_be_null(graph, member, input, expr);
    match expr {
        MirExpr::Col(col) => self::may_be_null(graph, member, input, *col),
        MirExpr::Literal(value) => matches!(value, Value::Null),
        MirExpr::Case {
            when_then,
            else_expr: Some(other),
            ..
        } => when_then.iter().any(|(_, then)| may_be_null(then)) || may_be_null(other),
        _ => true,
    }
}
