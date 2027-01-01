//! Phase 3c: worst-case optimal multiway joins (ENG-8, Decision D6).
//!
//! After binary join ordering, each maximal inner-join tree is inspected again. Column
//! equalities group into join variables; GYO ear removal strips the acyclic parts of the join
//! hypergraph, and a remaining cyclic core of three or more inputs (triangles, 4-cycles,
//! 4-cliques, ...) may be replaced by one [`RelNode::MultiwayJoin`], evaluated by Generic Join
//! over lazily built tries. The rest of the tree is ordered again around it by DPccp.
//!
//! The `multiway_join` setting decides: `off` never rewrites, `on` rewrites every cyclic core,
//! and `auto` compares worst-case work. A Generic Join costs `Σ|R_i| + AGM`, where the AGM
//! bound comes from a fractional edge cover of the core. The binary plan DPccp picked costs
//! `Σ|R_i|` plus the degree-bounded size of each of its intermediate joins (all but the last):
//! joining `L` and `R` on variables `X` makes at most `|L| · deg_R(X)` rows, with a base
//! relation's maximum degree taken from its heavy hitter (`max_freq · rows`). An input without
//! statistics has unknown skew, so its degree is its row count.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::BinaryOp;
use crate::sql::ir::{ColId, ColumnEstimate, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode};
use crate::sql::opt::join_order::{
    Hypergraph, IndexedPred, JoinPlanTree, JoinPred, collect_inner_hypergraph,
    materialize_join_tree, solve_join_order,
};
use crate::sql::opt::stats::TableStatsProvider;
use crate::sql::settings::MultiwayJoinMode;
use crate::types::DataType;

/// Most inputs one multiway join takes (edge covers are enumerated over subsets).
const MAX_CORE_RELATIONS: usize = 12;
/// Most join variables of one multiway join.
const MAX_CORE_VARS: usize = 16;

/// How the executor encodes a join variable's values (mirrored by the physical operator).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VarDomain {
    /// Every column is `INT` or `BIGINT`: values are `i64`.
    Signed,
    /// Every column is `UINT64`.
    Unsigned,
    /// Any other comparable family: canonical join-key bytes, interned to dense ids.
    Encoded,
}

/// The domain shared by `types`, or `None` when the columns cannot be one join variable.
pub(crate) fn var_domain(types: &[DataType]) -> Option<VarDomain> {
    use DataType::*;
    if types.iter().all(|t| matches!(t, Int32 | Int64)) {
        return Some(VarDomain::Signed);
    }
    if types.iter().all(|t| matches!(t, UInt64)) {
        return Some(VarDomain::Unsigned);
    }
    let numeric = |t: &DataType| matches!(t, Int32 | Int64 | UInt64 | Float32 | Float64);
    if types.iter().all(numeric) {
        return Some(VarDomain::Encoded);
    }
    let first = types.first()?;
    let comparable = !matches!(first, List { .. });
    (comparable && types.iter().all(|t| t == first)).then_some(VarDomain::Encoded)
}

/// AGM upper bound on the join of relations of `rows` sizes, where `rel_vars[i]` lists the
/// variables of relation `i` and every variable in `0..num_vars` is covered by some relation.
/// Minimizes `Π |R_i|^w_i` over the integral edge covers and the uniform `1/k` cover (`k` the
/// fewest relations covering a variable); each is a feasible fractional cover, so the result
/// is a valid upper bound.
pub(crate) fn agm_bound(rows: &[f64], rel_vars: &[Vec<usize>], num_vars: usize) -> f64 {
    let n = rows.len();
    if n == 0 {
        return 1.0;
    }
    let logs: Vec<f64> = rows.iter().map(|&r| r.max(1.0).ln()).collect();
    let mut covering = vec![0usize; num_vars];
    for vars in rel_vars {
        for &v in vars {
            covering[v] += 1;
        }
    }
    let mut best = f64::INFINITY;
    if let Some(k) = covering.iter().copied().filter(|&k| k > 0).min()
        && covering.iter().all(|&k| k > 0)
    {
        let w = 1.0 / k as f64;
        best = rel_vars
            .iter()
            .zip(&logs)
            .filter(|(vars, _)| !vars.is_empty())
            .map(|(_, l)| w * l)
            .sum();
    }
    if n <= 20 {
        for subset in 1u32..(1u32 << n) {
            let mut covered = vec![false; num_vars];
            let mut cost = 0.0;
            for (i, vars) in rel_vars.iter().enumerate() {
                if subset & (1 << i) != 0 {
                    cost += logs[i];
                    for &v in vars {
                        covered[v] = true;
                    }
                }
            }
            if cost < best && covered.iter().all(|&c| c) {
                best = cost;
            }
        }
    }
    if !best.is_finite() {
        best = logs.iter().sum();
    }
    best.exp().min(1e18)
}

/// Estimated rows of a multiway join: independent-key estimate `Π|R_i| / Π ndv_v^(k_v - 1)`,
/// capped by the AGM bound.
pub(crate) fn estimate_multiway_rows(
    rows: &[f64],
    rel_vars: &[Vec<usize>],
    var_ndv: &[f64],
) -> f64 {
    if rows.contains(&0.0) {
        return 0.0;
    }
    let mut log_est: f64 = rows.iter().map(|r| r.max(1.0).ln()).sum();
    for (v, ndv) in var_ndv.iter().enumerate() {
        let k = rel_vars.iter().filter(|vars| vars.contains(&v)).count();
        if k > 1 {
            log_est -= (k - 1) as f64 * ndv.max(1.0).ln();
        }
    }
    log_est
        .exp()
        .min(agm_bound(rows, rel_vars, var_ndv.len()))
        .max(1.0)
}

/// Whether there are enough joins for a cycle.
pub(super) fn has_joins(graph: &PlanGraph) -> bool {
    let is_join = |node: &&RelNode| matches!(node, RelNode::Join { .. });
    graph.nodes.iter().filter(is_join).count() >= 2
}

/// Replace cyclic inner-join cores by [`RelNode::MultiwayJoin`] where the `multiway_join`
/// setting and the cost comparison allow it. Returns whether the graph changed.
pub fn select_multiway_joins(
    graph: &mut PlanGraph,
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
) -> Result<bool> {
    let mode = provider.multiway_join_mode();
    let positional = super::PositionalInputs::record(graph, &meta.output_schema);
    let topo = graph.topological_order()?;
    let variant = graph.all_recursive_dependent_nodes()?;
    let mut visited: BTreeSet<NodeId> = BTreeSet::new();
    let mut changed = false;

    for id in topo.into_iter().rev() {
        if visited.contains(&id) || variant.contains(&id) {
            continue;
        }
        let RelNode::Join {
            kind, range_pred, ..
        } = graph.node(id)
        else {
            continue;
        };
        if !matches!(kind, JoinKind::Inner | JoinKind::Cross) || range_pred.is_some() {
            continue;
        }
        let mut leaves = Vec::new();
        let mut preds = Vec::new();
        let mut internal = Vec::new();
        collect_inner_hypergraph(
            graph,
            meta,
            id,
            true,
            &mut leaves,
            &mut preds,
            &mut internal,
        );
        visited.extend(internal.iter().copied());
        let distinct: BTreeSet<NodeId> = leaves.iter().copied().collect();
        if leaves.len() < 3
            || leaves.len() > 63
            || distinct.len() != leaves.len()
            || leaves.iter().any(|l| variant.contains(l))
        {
            continue;
        }
        let Some(new_root) = rewrite_core(graph, meta, &leaves, preds, mode) else {
            continue;
        };
        if graph.root == id {
            graph.root = new_root;
        }
        for nid in 0..graph.nodes.len() {
            if nid != id.0 as usize && nid != new_root.0 as usize {
                graph.nodes[nid].replace_child(id, new_root);
            }
        }
        changed = true;
    }
    if changed {
        positional.restore(graph)?;
        graph.compact()?;
    }
    Ok(changed)
}

/// Equality `a = b` between two plain columns (not null-safe), from either predicate form.
fn col_equality(pred: &JoinPred) -> Option<(ColId, ColId)> {
    match pred {
        JoinPred::Eq(k) if !k.null_safe => match (&k.left, &k.right) {
            (MirExpr::Col(a), MirExpr::Col(b)) => Some((*a, *b)),
            _ => None,
        },
        JoinPred::Residual(MirExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        }) => match (left.as_ref(), right.as_ref()) {
            (MirExpr::Col(a), MirExpr::Col(b)) => Some((*a, *b)),
            _ => None,
        },
        _ => None,
    }
}

fn find(parent: &mut BTreeMap<ColId, ColId>, c: ColId) -> ColId {
    let mut root = c;
    while let Some(&p) = parent.get(&root) {
        if p == root {
            break;
        }
        root = p;
    }
    let mut cur = c;
    while let Some(&p) = parent.get(&cur) {
        if p == root {
            break;
        }
        parent.insert(cur, root);
        cur = p;
    }
    root
}

/// Variables of one candidate core: for each, the core leaves holding it and its columns.
struct CoreVar {
    cols: Vec<ColId>,
    leaves: BTreeSet<usize>,
    domain: VarDomain,
}

fn rewrite_core(
    graph: &mut PlanGraph,
    meta: &PlanMeta,
    leaves: &[NodeId],
    preds: Vec<JoinPred>,
    mode: MultiwayJoinMode,
) -> Option<NodeId> {
    let leaf_cols: Vec<BTreeSet<ColId>> = leaves
        .iter()
        .map(|&l| meta.output_schema[l.0 as usize].iter().copied().collect())
        .collect();
    let mut col_leaf: BTreeMap<ColId, usize> = BTreeMap::new();
    for (i, cols) in leaf_cols.iter().enumerate() {
        for &c in cols {
            col_leaf.insert(c, i);
        }
    }

    // Join variables: equivalence classes of column equalities between leaves.
    let mut parent: BTreeMap<ColId, ColId> = BTreeMap::new();
    for p in &preds {
        if let Some((a, b)) = col_equality(p)
            && col_leaf.contains_key(&a)
            && col_leaf.contains_key(&b)
        {
            parent.entry(a).or_insert(a);
            parent.entry(b).or_insert(b);
            let (ra, rb) = (find(&mut parent, a), find(&mut parent, b));
            if ra != rb {
                parent.insert(ra, rb);
            }
        }
    }
    let mut classes: BTreeMap<ColId, Vec<ColId>> = BTreeMap::new();
    let members: Vec<ColId> = parent.keys().copied().collect();
    for c in members {
        let root = find(&mut parent, c);
        classes.entry(root).or_default().push(c);
    }
    let classes: Vec<Vec<ColId>> = classes
        .into_values()
        .filter(|cols| {
            cols.iter()
                .map(|c| col_leaf[c])
                .collect::<BTreeSet<_>>()
                .len()
                >= 2
        })
        .collect();

    // GYO reduction: strip variables held by one relation and relations contained in another.
    let n = leaves.len();
    let mut alive: Vec<bool> = vec![true; n];
    let mut edges: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
    for (v, cols) in classes.iter().enumerate() {
        for c in cols {
            edges[col_leaf[c]].insert(v);
        }
    }
    loop {
        let mut progress = false;
        for v in 0..classes.len() {
            let holders: Vec<usize> = (0..n)
                .filter(|&i| alive[i] && edges[i].contains(&v))
                .collect();
            if holders.len() == 1 {
                edges[holders[0]].remove(&v);
                progress = true;
            }
        }
        for i in 0..n {
            if !alive[i] {
                continue;
            }
            let contained = edges[i].is_empty()
                || (0..n).any(|j| j != i && alive[j] && edges[i].is_subset(&edges[j]));
            if contained {
                alive[i] = false;
                progress = true;
            }
        }
        if !progress {
            break;
        }
    }
    let core: Vec<usize> = (0..n).filter(|&i| alive[i]).collect();
    if core.len() < 3 || core.len() > MAX_CORE_RELATIONS {
        return None;
    }
    let core_set: BTreeSet<usize> = core.iter().copied().collect();

    // Core variables: each class restricted to core columns, held by two or more core leaves.
    let mut vars: Vec<CoreVar> = Vec::new();
    for cols in &classes {
        let core_cols: Vec<ColId> = cols
            .iter()
            .copied()
            .filter(|c| core_set.contains(&col_leaf[c]))
            .collect();
        let holders: BTreeSet<usize> = core_cols.iter().map(|c| col_leaf[c]).collect();
        if holders.len() < 2 {
            continue;
        }
        let types: Vec<DataType> = core_cols
            .iter()
            .map(|&c| graph.col_info(c).data_type)
            .collect();
        let domain = var_domain(&types)?;
        vars.push(CoreVar {
            cols: core_cols,
            leaves: holders,
            domain,
        });
    }
    if vars.len() < 2 || vars.len() > MAX_CORE_VARS {
        return None;
    }
    let mut col_var: BTreeMap<ColId, usize> = BTreeMap::new();
    for (v, var) in vars.iter().enumerate() {
        for &c in &var.cols {
            col_var.insert(c, v);
        }
    }
    let core_cols: BTreeSet<ColId> = core
        .iter()
        .flat_map(|&i| leaf_cols[i].iter().copied())
        .collect();

    // Split predicates: implied by the variables, checked on bound variables, residual over
    // the core, or left to the binary joins around it.
    let mut var_predicates = Vec::new();
    let mut residual = Vec::new();
    let mut outer_preds = Vec::new();
    for p in preds {
        let mut refs = BTreeSet::new();
        match &p {
            JoinPred::Eq(k) => {
                k.left.collect_cols(&mut refs);
                k.right.collect_cols(&mut refs);
            }
            JoinPred::Residual(e) => e.collect_cols(&mut refs),
        }
        if refs.is_empty() || !refs.iter().all(|c| core_cols.contains(c)) {
            outer_preds.push(p);
            continue;
        }
        if let Some((a, b)) = col_equality(&p)
            && col_var.contains_key(&a)
            && col_var.get(&a) == col_var.get(&b)
        {
            continue;
        }
        let expr = match p {
            JoinPred::Eq(k) => MirExpr::Binary {
                left: Box::new(k.left),
                op: if k.null_safe {
                    BinaryOp::IsNotDistinctFrom
                } else {
                    BinaryOp::Eq
                },
                right: Box::new(k.right),
            },
            JoinPred::Residual(e) => e,
        };
        if var_comparison(&expr, &col_var, &vars).is_some() {
            var_predicates.push(expr);
        } else {
            residual.push(expr);
        }
    }

    // Order variables by the smallest prefix AGM bound, then by coverage and predicates.
    let core_rows: Vec<f64> = core
        .iter()
        .map(|&i| meta.stats[leaves[i].0 as usize].est_rows)
        .collect();
    let pred_vars: Vec<(usize, usize)> = var_predicates
        .iter()
        .filter_map(|e| var_comparison(e, &col_var, &vars))
        .collect();
    let order = order_variables(&core, &core_rows, &vars, &pred_vars);

    if mode == MultiwayJoinMode::Auto {
        let rel_vars: Vec<Vec<usize>> = core
            .iter()
            .map(|i| {
                (0..vars.len())
                    .filter(|&v| vars[v].leaves.contains(i))
                    .collect()
            })
            .collect();
        let input_rows: f64 = core_rows.iter().sum();
        let wcoj_cost = input_rows + agm_bound(&core_rows, &rel_vars, vars.len());
        let binary_cost = input_rows
            + binary_intermediate_bound(&core, &core_rows, &leaf_cols, &vars, &rel_vars, meta);
        if wcoj_cost >= binary_cost {
            return None;
        }
    }

    let inputs: Vec<NodeId> = core.iter().map(|&i| leaves[i]).collect();
    let mw = graph.add_node(RelNode::MultiwayJoin {
        inputs,
        vars: order.iter().map(|&v| vars[v].cols.clone()).collect(),
        var_predicates,
        residual,
    });

    // Order the remaining leaves around the multiway join.
    let rest: Vec<usize> = (0..n).filter(|i| !core_set.contains(i)).collect();
    if rest.is_empty() {
        return Some(mw);
    }
    let var_ndv: Vec<f64> = vars
        .iter()
        .map(|var| {
            var.cols
                .iter()
                .filter_map(|c| meta.col_stats.get(c).map(|e| e.ndv))
                .fold(None, |acc: Option<f64>, x| {
                    Some(acc.map_or(x, |a| a.max(x)))
                })
                .unwrap_or_else(|| core_rows.iter().copied().fold(1.0, f64::max).powf(0.75))
        })
        .collect();
    let rel_vars: Vec<Vec<usize>> = core
        .iter()
        .map(|i| {
            (0..vars.len())
                .filter(|&v| vars[v].leaves.contains(i))
                .collect()
        })
        .collect();
    let mw_rows = estimate_multiway_rows(&core_rows, &rel_vars, &var_ndv);

    let mut new_leaves = vec![mw];
    let mut new_cols = vec![core_cols];
    let mut new_rows = vec![mw_rows];
    let mut new_ukeys = vec![Vec::new()];
    for &i in &rest {
        new_leaves.push(leaves[i]);
        new_cols.push(leaf_cols[i].clone());
        new_rows.push(meta.stats[leaves[i].0 as usize].est_rows);
        new_ukeys.push(meta.unique_keys[leaves[i].0 as usize].clone());
    }
    let mut leaf_of: BTreeMap<ColId, usize> = BTreeMap::new();
    for (li, cols) in new_cols.iter().enumerate() {
        for &c in cols {
            leaf_of.insert(c, li);
        }
    }
    let indexed: Vec<IndexedPred> = outer_preds
        .into_iter()
        .map(|pred| {
            let mut refs = BTreeSet::new();
            match &pred {
                JoinPred::Eq(k) => {
                    k.left.collect_cols(&mut refs);
                    k.right.collect_cols(&mut refs);
                }
                JoinPred::Residual(e) => e.collect_cols(&mut refs),
            }
            let mask = refs
                .iter()
                .filter_map(|c| leaf_of.get(c))
                .fold(0u64, |m, &li| m | (1u64 << li));
            IndexedPred {
                pred,
                mask,
                of: None,
            }
        })
        .collect();
    let hypergraph = Hypergraph {
        lookups: None,
        right_sides: &[],
        leaf_cols: &new_cols,
        leaf_ukeys: &new_ukeys,
        preds: &indexed,
        col_stats: &meta.col_stats,
    };
    let varying = vec![false; new_leaves.len()];
    let tree = solve_join_order(new_leaves.len(), &varying, &new_rows, &hypergraph).tree;
    let root = materialize_join_tree(
        graph,
        &tree,
        &new_leaves,
        &new_cols,
        &indexed,
        &[],
        &mut BTreeSet::new(),
    );
    Some(root)
}

/// `(lhs var, rhs var)` when `expr` compares two variables of one ordered integer domain.
fn var_comparison(
    expr: &MirExpr,
    col_var: &BTreeMap<ColId, usize>,
    vars: &[CoreVar],
) -> Option<(usize, usize)> {
    let MirExpr::Binary { left, op, right } = expr else {
        return None;
    };
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
    ) {
        return None;
    }
    let (MirExpr::Col(a), MirExpr::Col(b)) = (left.as_ref(), right.as_ref()) else {
        return None;
    };
    let (&va, &vb) = (col_var.get(a)?, col_var.get(b)?);
    let (da, db) = (vars[va].domain, vars[vb].domain);
    (va != vb && da == db && da != VarDomain::Encoded).then_some((va, vb))
}

/// Greedy variable order: each step appends the variable whose prefix has the smallest AGM
/// bound, breaking ties by the number of relations holding it, then by pushed predicates.
fn order_variables(
    core: &[usize],
    core_rows: &[f64],
    vars: &[CoreVar],
    pred_vars: &[(usize, usize)],
) -> Vec<usize> {
    let mut order: Vec<usize> = Vec::with_capacity(vars.len());
    let mut chosen = vec![false; vars.len()];
    while order.len() < vars.len() {
        let mut best: Option<(f64, usize, usize, usize)> = None;
        for v in 0..vars.len() {
            if chosen[v] {
                continue;
            }
            let prefix: Vec<usize> = order.iter().copied().chain([v]).collect();
            let mut rows = Vec::new();
            let mut rel_vars = Vec::new();
            for (ci, &leaf) in core.iter().enumerate() {
                let held: Vec<usize> = prefix
                    .iter()
                    .enumerate()
                    .filter(|(_, pv)| vars[**pv].leaves.contains(&leaf))
                    .map(|(pi, _)| pi)
                    .collect();
                if !held.is_empty() {
                    rows.push(core_rows[ci]);
                    rel_vars.push(held);
                }
            }
            let bound = agm_bound(&rows, &rel_vars, prefix.len());
            let coverage = vars[v].leaves.len();
            let preds = pred_vars.iter().filter(|(a, b)| *a == v || *b == v).count();
            let better = match best {
                None => true,
                Some((b, c, p, _)) => {
                    bound < b * (1.0 - 1e-9)
                        || ((bound - b).abs() <= b * 1e-9
                            && (coverage > c || (coverage == c && preds > p)))
                }
            };
            if better {
                best = Some((bound, coverage, preds, v));
            }
        }
        let v = best.expect("an unchosen variable").3;
        chosen[v] = true;
        order.push(v);
    }
    order
}

/// Worst-case rows of every intermediate join (all but the last) of the binary plan DPccp
/// picks for the core, bounded by maximum degrees.
fn binary_intermediate_bound(
    core: &[usize],
    core_rows: &[f64],
    leaf_cols: &[BTreeSet<ColId>],
    vars: &[CoreVar],
    rel_vars: &[Vec<usize>],
    meta: &PlanMeta,
) -> f64 {
    // DPccp over the core alone, joined on the variables.
    let cols: Vec<BTreeSet<ColId>> = core.iter().map(|&i| leaf_cols[i].clone()).collect();
    let mut preds = Vec::new();
    for var in vars {
        let first = var.cols[0];
        for &c in &var.cols[1..] {
            let (li, lj) = (
                core.iter().position(|&i| leaf_cols[i].contains(&first)),
                core.iter().position(|&i| leaf_cols[i].contains(&c)),
            );
            let (Some(li), Some(lj)) = (li, lj) else {
                continue;
            };
            preds.push(IndexedPred {
                pred: JoinPred::Eq(crate::sql::ir::JoinEqKey {
                    left: MirExpr::Col(first),
                    right: MirExpr::Col(c),
                    null_safe: false,
                }),
                mask: (1u64 << li) | (1u64 << lj),
                of: None,
            });
        }
    }
    let ukeys = vec![Vec::new(); core.len()];
    let g = Hypergraph {
        lookups: None,
        right_sides: &[],
        leaf_cols: &cols,
        leaf_ukeys: &ukeys,
        preds: &preds,
        col_stats: &meta.col_stats,
    };
    let varying = vec![false; core.len()];
    let tree = solve_join_order(core.len(), &varying, core_rows, &g).tree;

    // Maximum degree of variable `v` in core relation `ci`.
    let degree = |ci: usize, v: usize| -> f64 {
        let rows = core_rows[ci];
        vars[v]
            .cols
            .iter()
            .filter(|c| cols[ci].contains(c))
            .filter_map(|c| meta.col_stats.get(c))
            .filter(|e: &&ColumnEstimate| e.max_freq > 0.0)
            .map(|e| (e.max_freq * rows).max(1.0))
            .fold(rows, f64::min)
    };
    let mut total = 0.0;
    fn walk(
        tree: &JoinPlanTree,
        rel_vars: &[Vec<usize>],
        rows: &[f64],
        degree: &dyn Fn(usize, usize) -> f64,
        total: &mut f64,
        is_root: bool,
    ) -> (f64, Vec<usize>) {
        match tree {
            JoinPlanTree::Leaf(i) => (rows[*i], vec![*i]),
            JoinPlanTree::Join { left, right } => {
                let (bl, ll) = walk(left, rel_vars, rows, degree, total, false);
                let (br, lr) = walk(right, rel_vars, rows, degree, total, false);
                let vars_of = |ls: &[usize]| -> BTreeSet<usize> {
                    ls.iter()
                        .flat_map(|&i| rel_vars[i].iter().copied())
                        .collect()
                };
                let shared: Vec<usize> =
                    vars_of(&ll).intersection(&vars_of(&lr)).copied().collect();
                let side_degree = |ls: &[usize], bound: f64| -> f64 {
                    if let [only] = ls {
                        shared
                            .iter()
                            .filter(|v| rel_vars[*only].contains(v))
                            .map(|&v| degree(*only, v))
                            .fold(bound, f64::min)
                    } else {
                        bound
                    }
                };
                let mut b = bl * br;
                if !shared.is_empty() {
                    b = b
                        .min(bl * side_degree(&lr, br))
                        .min(br * side_degree(&ll, bl));
                }
                let b = b.min(1e18);
                if !is_root {
                    *total += b;
                }
                let mut ls = ll;
                ls.extend(lr);
                (b, ls)
            }
        }
    }
    walk(&tree, rel_vars, core_rows, &degree, &mut total, true);
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agm_bound_of_triangle_is_n_to_one_and_a_half() {
        let rows = [100.0, 100.0, 100.0];
        let rel_vars = vec![vec![0, 1], vec![1, 2], vec![0, 2]];
        let b = agm_bound(&rows, &rel_vars, 3);
        assert!((b - 1000.0).abs() < 1e-6, "{b}");
    }

    #[test]
    fn agm_bound_of_four_clique_uses_the_uniform_third_cover() {
        // Pairs of 4 variables: each variable is held by three relations.
        let rel_vars = vec![
            vec![0, 1],
            vec![0, 2],
            vec![0, 3],
            vec![1, 2],
            vec![1, 3],
            vec![2, 3],
        ];
        let rows = [10.0; 6];
        let b = agm_bound(&rows, &rel_vars, 4);
        assert!((b - 100.0).abs() < 1e-6, "{b}");
    }

    #[test]
    fn var_domain_separates_integer_families() {
        use DataType::*;
        assert_eq!(var_domain(&[Int32, Int64]), Some(VarDomain::Signed));
        assert_eq!(var_domain(&[UInt64, UInt64]), Some(VarDomain::Unsigned));
        assert_eq!(var_domain(&[Int64, UInt64]), Some(VarDomain::Encoded));
        assert_eq!(var_domain(&[VarChar, VarChar]), Some(VarDomain::Encoded));
        assert_eq!(var_domain(&[VarChar, Int64]), None);
    }
}
