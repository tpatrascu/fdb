//! Phase 3b: Cost-based join ordering (DPccp for <= 10 relations, greedy fallback for > 10)
//! and HashJoin build-side orientation (smaller estimated input on right).
//!
//! In queries, `LEFT JOIN`, `EXISTS` and `NOT EXISTS` take part (PL-11, [`outer`]). Their right side is a
//! leaf that can only be joined as the right side, after all tables that the condition names.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::ir::lower::try_extract_join_eq_key;
use crate::sql::ir::{
    ColId, ColumnEstimate, JoinEqKey, MirExpr, NodeId, PlanGraph, PlanMeta, RelNode, TableColRef,
};
use crate::sql::opt::stats::{
    KeyStats, SELF_REF_EST_ROWS, TableStatsProvider, estimate_join_rows, group_anchor_rows,
};

mod outer;
use outer::{RightSide, condition_rows};

const DPCCP_MAX_RELATIONS: usize = 10;

/// Reorder connected `Inner`/`Cross` join trees using DPccp (<= 10 leaves) or greedy
/// min-cardinality (> 10 leaves), and orient every `Inner`/`Cross` join so the smaller
/// estimated side is on the right (build side of `HashJoin`).
pub fn reorder_joins(
    graph: &mut PlanGraph,
    meta: &PlanMeta,
    provider: &dyn TableStatsProvider,
    with_outer_joins: bool,
) -> Result<bool> {
    let positional = super::PositionalInputs::record(graph, &meta.output_schema);
    let topo = graph.topological_order()?;
    // Ordering a join adds nodes that `meta` does not know, also as the anchors of a group. So look
    // at the groups before that.
    let steps = recursive_steps(graph, &topo, meta)?;
    let variant: BTreeSet<NodeId> = steps.iter().flat_map(|s| &s.nodes).copied().collect();
    let mut visited_in_hypergraph: BTreeSet<NodeId> = BTreeSet::new();
    let mut changed = false;

    // Walk top-down so we find maximal connected Inner/Cross join roots first.
    for id in topo.into_iter().rev() {
        if visited_in_hypergraph.contains(&id) {
            continue;
        }
        let RelNode::Join {
            kind, range_pred, ..
        } = graph.node(id)
        else {
            continue;
        };
        // A step of a recursion looks at its joins in each round.
        let found = (with_outer_joins && !variant.contains(&id))
            .then(|| outer::collect(graph, meta, id))
            .flatten();
        let (leaves, join_edges, internal_joins, right_sides) = match found {
            Some(tree) => (tree.leaves, tree.preds, tree.joins, tree.right_sides),
            None if !matches!(kind, JoinKind::Inner | JoinKind::Cross) || range_pred.is_some() => {
                continue;
            }
            None => {
                // Collect the maximal inner/cross join hypergraph rooted at `id`.
                let mut leaves: Vec<NodeId> = Vec::new();
                let mut join_edges: Vec<JoinPred> = Vec::new();
                let mut internal_joins: Vec<NodeId> = Vec::new();
                collect_inner_hypergraph(
                    graph,
                    meta,
                    id,
                    true,
                    &mut leaves,
                    &mut join_edges,
                    &mut internal_joins,
                );
                let edges = join_edges.into_iter().map(|edge| (edge, None)).collect();
                (leaves, edges, internal_joins, Vec::new())
            }
        };
        for &jn in &internal_joins {
            visited_in_hypergraph.insert(jn);
        }

        if leaves.len() < 2 {
            continue;
        }

        // Build leaf metadata: columns, est_rows, unique_keys.
        let n = leaves.len();
        let leaf_cols: Vec<BTreeSet<ColId>> = leaves
            .iter()
            .map(|&l| meta.output_schema[l.0 as usize].iter().copied().collect())
            .collect();
        let leaf_rows: Vec<f64> = leaves
            .iter()
            .map(|&l| meta.stats[l.0 as usize].est_rows)
            .collect();
        let leaf_ukeys: Vec<Vec<Vec<ColId>>> = leaves
            .iter()
            .map(|&l| meta.unique_keys[l.0 as usize].clone())
            .collect();

        // Map each ColId to its leaf index for fast predicate-to-subset bitmask resolution.
        let mut col_to_leaf: BTreeMap<ColId, usize> = BTreeMap::new();
        for (li, cols) in leaf_cols.iter().enumerate() {
            for &c in cols {
                col_to_leaf.insert(c, li);
            }
        }

        let preds: Vec<IndexedPred> = join_edges
            .into_iter()
            .map(|(jp, of)| {
                let mut mask = 0u64;
                let mut refs = BTreeSet::new();
                match &jp {
                    JoinPred::Eq(k) => {
                        k.left.collect_cols(&mut refs);
                        k.right.collect_cols(&mut refs);
                    }
                    JoinPred::Residual(e) => {
                        e.collect_cols(&mut refs);
                    }
                }
                for c in refs {
                    if let Some(&li) = col_to_leaf.get(&c)
                        && li < 64
                    {
                        mask |= 1u64 << li;
                    }
                }
                IndexedPred { pred: jp, mask, of }
            })
            .collect();

        let varying: Vec<_> = leaves.iter().map(|l| variant.contains(l)).collect();
        let lookups = (varying.contains(&true))
            .then(|| StepLookups::new(graph, id, &leaves, meta, &steps, provider))
            .flatten();
        let right_sides = outer::with_needed_leaves(right_sides, &preds);
        let hypergraph = Hypergraph {
            lookups,
            right_sides: &right_sides,
            leaf_cols: &leaf_cols,
            leaf_ukeys: &leaf_ukeys,
            preds: &preds,
            col_stats: &meta.col_stats,
        };
        let best_tree = solve_join_order(n, &varying, &leaf_rows, &hypergraph).tree;

        let new_root = materialize_join_tree(
            graph,
            &best_tree,
            &leaves,
            &leaf_cols,
            &preds,
            &right_sides,
            &mut BTreeSet::new(),
        );
        let new_root = outer::with_columns_of(graph, meta, id, new_root, &leaf_cols, &right_sides);

        if new_root != id {
            if graph.root == id {
                graph.root = new_root;
            }
            for nid in 0..graph.nodes.len() {
                if nid != id.0 as usize && !visited_in_hypergraph.contains(&NodeId(nid as u32)) {
                    graph.nodes[nid].replace_child(id, new_root);
                }
            }
            // Also update any parent inside another outer/semi join that wasn't in this hypergraph.
            for nid in 0..graph.nodes.len() {
                if nid != id.0 as usize && nid != new_root.0 as usize {
                    graph.nodes[nid].replace_child(id, new_root);
                }
            }
            changed = true;
        }
    }

    if changed {
        positional.restore(graph)?;
        graph.compact()?;
    }
    Ok(changed)
}

/// Best binary join order: exact DPccp up to [`DPCCP_MAX_RELATIONS`] leaves, greedy beyond.
pub(super) fn solve_join_order(
    n: usize,
    varying: &[bool],
    leaf_rows: &[f64],
    g: &Hypergraph<'_>,
) -> DpEntry {
    if n <= DPCCP_MAX_RELATIONS {
        solve_dpccp(n, varying, leaf_rows, g)
    } else {
        solve_greedy(n, varying, leaf_rows, g)
    }
}

#[derive(Debug, Clone)]
pub(super) enum JoinPred {
    Eq(JoinEqKey),
    Residual(MirExpr),
}

#[derive(Debug, Clone)]
pub(super) struct IndexedPred {
    pub(super) pred: JoinPred,
    pub(super) mask: u64,
    /// The leaf whose [`RightSide`] it is a condition of. Otherwise it belongs to an inner join.
    pub(super) of: Option<usize>,
}

#[derive(Debug, Clone)]
pub(super) enum JoinPlanTree {
    Leaf(usize),
    Join {
        left: Box<JoinPlanTree>,
        right: Box<JoinPlanTree>,
    },
}

pub(super) fn collect_inner_hypergraph(
    graph: &PlanGraph,
    meta: &PlanMeta,
    node_id: NodeId,
    is_root: bool,
    leaves: &mut Vec<NodeId>,
    preds: &mut Vec<JoinPred>,
    internal_joins: &mut Vec<NodeId>,
) {
    let mut work = vec![(node_id, is_root)];
    while let Some((node_id, is_root)) = work.pop() {
        // Shared join nodes (`ref_count > 1`) act as reordering barriers unless it's the root.
        if !is_root
            && meta
                .ref_counts
                .get(node_id.0 as usize)
                .copied()
                .unwrap_or(1)
                > 1
        {
            leaves.push(node_id);
            continue;
        }
        if let RelNode::Join {
            left,
            right,
            kind: JoinKind::Inner | JoinKind::Cross,
            eq_keys,
            residual,
            range_pred: None,
            ..
        } = graph.node(node_id)
            && !residual.iter().any(MirExpr::has_udf)
        {
            internal_joins.push(node_id);
            for k in eq_keys {
                preds.push(JoinPred::Eq(k.clone()));
            }
            for r in residual {
                preds.push(JoinPred::Residual(r.clone()));
            }
            work.extend([(*right, false), (*left, false)]);
        } else {
            leaves.push(node_id);
        }
    }
}

#[derive(Clone)]
pub(super) struct DpEntry {
    is_variant: bool,
    pub(super) tree: JoinPlanTree,
    pub(super) est_rows: f64,
    pub(super) cost: f64,
}

/// Exact DPccp join ordering for `n <= 10` relations using connected-subgraph bitmask enumeration.
/// Leaves and predicates of one inner-join hypergraph, with the plan's column statistics.
pub(super) struct Hypergraph<'a> {
    /// In a recursive step, if tables with statistics take part.
    pub(super) lookups: Option<StepLookups>,
    /// By leaf, unless all joins are inner ones.
    pub(super) right_sides: &'a [Option<RightSide>],
    pub(super) leaf_cols: &'a [BTreeSet<ColId>],
    pub(super) leaf_ukeys: &'a [Vec<Vec<ColId>>],
    pub(super) preds: &'a [IndexedPred],
    pub(super) col_stats: &'a BTreeMap<ColId, ColumnEstimate>,
}

/// What the steps of one recursive group consist of.
struct RecursiveSteps {
    /// Nodes that read the group.
    nodes: BTreeSet<NodeId>,
    /// Estimated rows of all anchors, at least one.
    anchor_rows: f64,
}

/// The recursive groups of `graph` with nested ones first. `meta` has to belong to this graph.
fn recursive_steps(
    graph: &PlanGraph,
    topo: &[NodeId],
    meta: &PlanMeta,
) -> Result<Vec<RecursiveSteps>> {
    let groups = topo.iter().filter_map(|&id| match graph.node(id) {
        RelNode::RecursiveGroup { members } => Some((id, members)),
        _ => None,
    });
    groups
        .map(|(id, members)| {
            Ok(RecursiveSteps {
                nodes: graph.split_recursive_group(id)?.dependent_set,
                anchor_rows: group_anchor_rows(members, &meta.stats).max(1.0),
            })
        })
        .collect()
}

/// Looking up the rows of a round in the indexes of tables (PL-19). A recursive step can do that
/// instead of building a hash table for all rounds.
pub(super) struct StepLookups {
    /// Rows of the first round for each row that the estimates of the step assume.
    first_round: f64,
    /// For each leaf, the first columns of its indexes and how many rows one key matches.
    leaves: Vec<Vec<(ColId, f64)>>,
}

impl StepLookups {
    /// Costs in the unit of [`combine_dp_entries`], a row that is looked up in a hash table. They
    /// have the same ratio to building one as in [`cost`](super::physical::cost).
    const LOOKUP: f64 = 200.0;
    const MATCH: f64 = 60.0;

    /// For the join `id` of `leaves` in a recursive step. `None` without a table that has both
    /// statistics and an index, as in circuits.
    fn new(
        graph: &PlanGraph,
        id: NodeId,
        leaves: &[NodeId],
        meta: &PlanMeta,
        steps: &[RecursiveSteps],
        provider: &dyn TableStatsProvider,
    ) -> Option<Self> {
        let of_leaf = |leaf: &NodeId| {
            let RelNode::Scan { table_id, cols, .. } = graph.node(*leaf) else {
                return Vec::new();
            };
            let indexes = provider.table_stats(*table_id).map(|table| table.indexes);
            let first_columns = indexes.into_iter().flatten().filter_map(|index| {
                let first = TableColRef::User(*index.column_indices.first()?);
                let (_, col) = cols.iter().find(|(place, _)| *place == first)?;
                let known = meta.col_stats.get(col)?;
                Some((*col, known.table_rows? / known.ndv.max(1.0)))
            });
            first_columns.collect()
        };
        let of_leaves: Vec<_> = leaves.iter().map(of_leaf).collect();
        if of_leaves.iter().all(Vec::is_empty) {
            return None;
        }
        // The innermost recursion around the join comes first.
        let step = steps.iter().find(|step| step.nodes.contains(&id))?;
        Some(Self {
            first_round: step.anchor_rows / SELF_REF_EST_ROWS,
            leaves: of_leaves,
        })
    }

    /// The cost of looking up `rows` rows of the step in the leaf `mask`, by one of `keys`.
    fn cost(&self, rows: f64, mask: u64, keys: &BTreeSet<ColId>) -> Option<f64> {
        if mask.count_ones() != 1 {
            return None;
        }
        let indexes = &self.leaves[mask.trailing_zeros() as usize];
        let matches = (indexes.iter().filter(|(col, _)| keys.contains(col)))
            .map(|&(_, matches)| matches)
            .min_by(f64::total_cmp)?;
        Some(rows * self.first_round * (Self::LOOKUP + Self::MATCH * matches))
    }
}

pub(super) fn solve_dpccp(
    n: usize,
    varying: &[bool],
    leaf_rows: &[f64],
    g: &Hypergraph<'_>,
) -> DpEntry {
    let preds = g.preds;
    // Build adjacency bitmasks for connected components (using predicates connecting 2+ leaves).
    let mut adj = vec![0u32; n];
    // A right side waits for all tables that it needs. They may have no other connection, and its condition
    // may not even name a column of its own. With these connections, there always is an order.
    let of_right_sides = (g.right_sides.iter().enumerate())
        .filter_map(|(leaf, side)| Some(side.as_ref()?.needs | 1 << leaf));
    for m in preds.iter().map(|p| p.mask).chain(of_right_sides) {
        let m = m as u32;
        if m.count_ones() >= 2 {
            for (i, slot) in adj.iter_mut().enumerate().take(n) {
                if (m & (1u32 << i)) != 0 {
                    *slot |= m & !(1u32 << i);
                }
            }
        }
    }

    // Partition into connected components so disconnected subgraphs only cross-join at the end.
    let mut comp_masks: Vec<u32> = Vec::new();
    let mut seen = 0u32;
    for start in 0..n {
        if (seen & (1u32 << start)) != 0 {
            continue;
        }
        let mut comp = 0u32;
        let mut stack = vec![start];
        while let Some(u) = stack.pop() {
            if (comp & (1u32 << u)) != 0 {
                continue;
            }
            comp |= 1u32 << u;
            let mut nb = adj[u] & !comp;
            while nb != 0 {
                let v = nb.trailing_zeros() as usize;
                nb &= nb - 1;
                stack.push(v);
            }
        }
        seen |= comp;
        comp_masks.push(comp);
    }

    let mut dp: Vec<Option<DpEntry>> = vec![None; 1usize << n];
    for i in 0..n {
        dp[1usize << i] = Some(DpEntry {
            is_variant: varying[i],
            tree: JoinPlanTree::Leaf(i),
            est_rows: leaf_rows[i],
            cost: 0.0,
        });
    }

    // Enumerate connected subgraphs (csg) and their connected complements (cmp) per DPccp.
    for &comp in &comp_masks {
        let mut csg_list = Vec::new();
        enumerate_csg(n, comp, &adj, &mut csg_list);
        csg_list.sort_by_key(|m| m.count_ones());

        for s1 in csg_list {
            let mut cmps = Vec::new();
            enumerate_cmp(n, s1, comp, &adj, &mut cmps);
            for s2 in cmps {
                let (Some(e1), Some(e2)) = (&dp[s1 as usize], &dp[s2 as usize]) else {
                    continue;
                };
                let Some(cand) = combine_dp_entries(s1 as u64, e1, s2 as u64, e2, g) else {
                    continue;
                };
                let union_mask = (s1 | s2) as usize;
                let replace = dp[union_mask]
                    .as_ref()
                    .is_none_or(|prev| cand.cost < prev.cost);
                if replace {
                    dp[union_mask] = Some(cand);
                }
            }
        }
    }

    // Combine disconnected components (if any) greedily by lowest output cardinality.
    let mut comp_entries: Vec<(u64, DpEntry)> = comp_masks
        .into_iter()
        .map(|m| (m as u64, dp[m as usize].clone().unwrap()))
        .collect();
    while comp_entries.len() > 1 {
        comp_entries.sort_by(|a, b| a.1.est_rows.total_cmp(&b.1.est_rows));
        let (m1, e1) = comp_entries.remove(0);
        let (m2, e2) = comp_entries.remove(0);
        // A right side is never alone, because it is connected with what it needs.
        let merged = combine_dp_entries(m1, &e1, m2, &e2, g)
            .expect("parts without a connection can be joined");
        comp_entries.push((m1 | m2, merged));
    }

    comp_entries.pop().unwrap().1
}

fn neighborhood(s: u32, excl: u32, adj: &[u32]) -> u32 {
    let mut nb = 0u32;
    let mut m = s;
    while m != 0 {
        let i = m.trailing_zeros() as usize;
        m &= m - 1;
        nb |= adj[i];
    }
    nb & !excl
}

fn enumerate_csg(n: usize, comp: u32, adj: &[u32], out: &mut Vec<u32>) {
    for i in (0..n).rev() {
        let bit = 1u32 << i;
        if (comp & bit) == 0 {
            continue;
        }
        out.push(bit);
        let b_i = (bit - 1) | bit; // {0..=i}
        let excl = b_i | !comp;
        enumerate_csg_rec(bit, excl, adj, out);
    }
}

fn enumerate_csg_rec(s: u32, excl: u32, adj: &[u32], out: &mut Vec<u32>) {
    let n_set = neighborhood(s, excl, adj);
    if n_set == 0 {
        return;
    }
    // Iterate non-empty subsets of `n_set`.
    let mut sub = n_set;
    let mut subs = Vec::new();
    while sub != 0 {
        subs.push(sub);
        sub = (sub - 1) & n_set;
    }
    subs.reverse();
    for s_add in &subs {
        out.push(s | *s_add);
    }
    let next_excl = excl | n_set;
    for s_add in subs {
        enumerate_csg_rec(s | s_add, next_excl, adj, out);
    }
}

fn enumerate_cmp(n: usize, s1: u32, comp: u32, adj: &[u32], out: &mut Vec<u32>) {
    let min_v = s1.trailing_zeros() as usize;
    let b_min = (1u32 << (min_v + 1)) - 1; // {0..=min_v}
    let x = b_min | s1 | !comp;
    let n_set = neighborhood(s1, x, adj);
    for i in (0..n).rev() {
        let bit = 1u32 << i;
        if (n_set & bit) == 0 {
            continue;
        }
        out.push(bit);
        let b_i = (bit - 1) | bit;
        // Tables that are no neighbors of `s1` stay allowed: they may be reached through this one.
        let excl = x | (b_i & n_set);
        enumerate_csg_rec(bit, excl, adj, out);
    }
}

/// Greedy min-cardinality join ordering fallback for > 10 relations.
pub(super) fn solve_greedy(
    n: usize,
    varying: &[bool],
    leaf_rows: &[f64],
    g: &Hypergraph<'_>,
) -> DpEntry {
    let mut active: Vec<(u64, DpEntry)> = (0..n)
        .map(|i| {
            let mask = if i < 64 { 1u64 << i } else { 0 };
            (
                mask,
                DpEntry {
                    is_variant: varying[i],
                    tree: JoinPlanTree::Leaf(i),
                    est_rows: leaf_rows[i],
                    cost: 0.0,
                },
            )
        })
        .collect();

    while active.len() > 1 {
        let mut best_pair: Option<(usize, usize, DpEntry)> = None;
        for i in 0..active.len() {
            for j in (i + 1)..active.len() {
                let ((m1, e1), (m2, e2)) = (&active[i], &active[j]);
                let Some(cand) = combine_dp_entries(*m1, e1, *m2, e2, g) else {
                    continue;
                };
                let better = best_pair
                    .as_ref()
                    .is_none_or(|(_, _, prev)| cand.cost < prev.cost);
                if better {
                    best_pair = Some((i, j, cand));
                }
            }
        }
        let (i, j, merged) = best_pair.unwrap();
        let m_j = active.remove(j).0;
        let m_i = active.remove(i).0;
        active.push((m_i | m_j, merged));
    }

    active.pop().unwrap().1
}

/// `None` if one of them is the right side of a join that cannot come here.
fn combine_dp_entries(
    m1: u64,
    e1: &DpEntry,
    m2: u64,
    e2: &DpEntry,
    g: &Hypergraph<'_>,
) -> Option<DpEntry> {
    let right_side = match (g.right_side(m1), g.right_side(m2)) {
        (None, None) => None,
        (None, Some(side)) => Some(side),
        // The sides change places.
        (Some(_), None) => return combine_dp_entries(m2, e2, m1, e1, g),
        (Some(_), Some(_)) => return None,
    };
    if right_side.is_some_and(|side| side.needs & !m1 != 0) {
        return None;
    }
    let (leaf_cols, leaf_ukeys, preds) = (g.leaf_cols, g.leaf_ukeys, g.preds);
    let union = m1 | m2;
    let mut eq_count = 0usize;
    let mut residuals = Vec::new();
    let mut l_eq_cols = BTreeSet::new();
    let mut r_eq_cols = BTreeSet::new();
    let mut key_stats = KeyStats::default();

    for p in preds {
        if p.mask != 0 && (p.mask & union) == p.mask && (p.mask & m1) != 0 && (p.mask & m2) != 0 {
            match &p.pred {
                // It can only be a key if none of its sides needs rows of both inputs.
                JoinPred::Eq(k) if !is_key_between(k, m1, m2, leaf_cols) => {
                    residuals.push(as_condition(k));
                }
                JoinPred::Eq(k) => {
                    eq_count += 1;
                    match &k.left {
                        MirExpr::Col(c) if !mask_has_col(m1, *c, leaf_cols) => {
                            key_stats.add(&k.right, &k.left, g.col_stats)
                        }
                        _ => key_stats.add(&k.left, &k.right, g.col_stats),
                    }
                    if let MirExpr::Col(c) = k.left {
                        if mask_has_col(m1, c, leaf_cols) {
                            l_eq_cols.insert(c);
                        } else {
                            r_eq_cols.insert(c);
                        }
                    }
                    if let MirExpr::Col(c) = k.right {
                        if mask_has_col(m1, c, leaf_cols) {
                            l_eq_cols.insert(c);
                        } else {
                            r_eq_cols.insert(c);
                        }
                    }
                }
                JoinPred::Residual(e) => residuals.push(e.clone()),
            }
        }
    }

    let l_unique = mask_is_unique_on(m1, &l_eq_cols, leaf_ukeys);
    let r_unique = mask_is_unique_on(m2, &r_eq_cols, leaf_ukeys);

    let est_rows = estimate_join_rows(
        e1.est_rows,
        e2.est_rows,
        eq_count,
        &residuals,
        l_unique,
        r_unique,
        &key_stats,
    );
    if let Some(side) = right_side {
        let est_rows = match side.kind {
            JoinKind::Left => est_rows.max(e1.est_rows),
            ref kind => condition_rows(kind, e1.est_rows, e2.est_rows, &residuals, &key_stats),
        };
        let pairs = match eq_count {
            0 => 10.0 * e1.est_rows * e2.est_rows,
            _ => 0.0,
        };
        // Of orders that cost the same, a left join comes last. Then a `LIMIT` can go below it.
        let waiting = (g.leaf_cols.len() as u32 - union.count_ones()) as f64;
        let early = match side.kind {
            JoinKind::Left => 1e-3 * waiting * e1.est_rows,
            _ => 0.0,
        };
        let build = e2.cost + 2.0 * e2.est_rows;
        return Some(DpEntry {
            is_variant: false,
            tree: JoinPlanTree::Join {
                left: Box::new(e1.tree.clone()),
                right: Box::new(e2.tree.clone()),
            },
            est_rows,
            cost: e1.cost + e1.est_rows + est_rows + pairs + build + early,
        });
    }

    // Amortize invariant subtrees and builds over the estimated feedback
    // horizon. Keeping the frontier on the left also avoids rescanning a
    // large invariant input on every thin-frontier round.
    let mixed = e1.is_variant != e2.is_variant;
    let probe_first = if mixed {
        e1.is_variant
    } else {
        e1.est_rows >= e2.est_rows
    };
    let (left_e, right_e) = if probe_first { (e1, e2) } else { (e2, e1) };

    // HashJoin cost model: build_cost (2.0 * |R|) + probe_cost (1.0 * |L|) + output + cross penalty.
    let cross_penalty = if eq_count == 0 {
        10.0 * (left_e.est_rows * right_e.est_rows)
    } else {
        0.0
    };
    let mut right_cost = right_e.cost + 2.0 * right_e.est_rows;
    if mixed {
        right_cost /= 16.0;
        // Tables are only joined with each other before the recursion if that is cheaper than
        // looking up the rows of the first round.
        let (mask, keys) = if probe_first {
            (m2, &r_eq_cols)
        } else {
            (m1, &l_eq_cols)
        };
        let look_up = (g.lookups.as_ref()).and_then(|l| l.cost(left_e.est_rows, mask, keys));
        right_cost = right_cost.min(look_up.unwrap_or(f64::INFINITY));
    }
    let total_cost = left_e.cost + left_e.est_rows + est_rows + cross_penalty + right_cost;

    Some(DpEntry {
        is_variant: e1.is_variant || e2.is_variant,
        tree: JoinPlanTree::Join {
            left: Box::new(left_e.tree.clone()),
            right: Box::new(right_e.tree.clone()),
        },
        est_rows,
        cost: total_cost,
    })
}

fn is_key_between(key: &JoinEqKey, m1: u64, m2: u64, leaf_cols: &[BTreeSet<ColId>]) -> bool {
    let is_in = |expr: &MirExpr, mask: u64| {
        let mut used = BTreeSet::new();
        expr.collect_cols(&mut used);
        used.iter().all(|&col| mask_has_col(mask, col, leaf_cols))
    };
    is_in(&key.left, m1) && is_in(&key.right, m2) || is_in(&key.left, m2) && is_in(&key.right, m1)
}

fn as_condition(key: &JoinEqKey) -> MirExpr {
    MirExpr::Binary {
        left: Box::new(key.left.clone()),
        op: if key.null_safe {
            crate::sql::expr::BinaryOp::IsNotDistinctFrom
        } else {
            crate::sql::expr::BinaryOp::Eq
        },
        right: Box::new(key.right.clone()),
    }
}

fn mask_has_col(mask: u64, col: ColId, leaf_cols: &[BTreeSet<ColId>]) -> bool {
    let mut m = mask;
    while m != 0 {
        let i = m.trailing_zeros() as usize;
        m &= m - 1;
        if leaf_cols.get(i).is_some_and(|s| s.contains(&col)) {
            return true;
        }
    }
    false
}

fn mask_is_unique_on(mask: u64, eq_cols: &BTreeSet<ColId>, leaf_ukeys: &[Vec<Vec<ColId>>]) -> bool {
    if mask.count_ones() != 1 || eq_cols.is_empty() {
        return false;
    }
    let idx = mask.trailing_zeros() as usize;
    leaf_ukeys.get(idx).is_some_and(|uks| {
        uks.iter()
            .any(|uk| !uk.is_empty() && uk.iter().all(|c| eq_cols.contains(c)))
    })
}

pub(super) fn materialize_join_tree(
    graph: &mut PlanGraph,
    tree: &JoinPlanTree,
    leaves: &[NodeId],
    leaf_cols: &[BTreeSet<ColId>],
    preds: &[IndexedPred],
    right_sides: &[Option<RightSide>],
    consumed_preds: &mut BTreeSet<usize>,
) -> NodeId {
    let mut work = vec![(tree, false)];
    let mut built = Vec::new();
    while let Some((tree, exit)) = work.pop() {
        match tree {
            JoinPlanTree::Leaf(i) => built.push((leaves[*i], leaf_cols[*i].clone())),
            JoinPlanTree::Join { left, right } if !exit => {
                work.extend([(tree, true), (right, false), (left, false)])
            }
            JoinPlanTree::Join { right, .. } => {
                let (r_node, r_cols) = built.pop().unwrap();
                let (l_node, l_cols) = built.pop().unwrap();
                if let JoinPlanTree::Leaf(leaf) = **right
                    && let Some(Some(side)) = right_sides.get(leaf)
                {
                    let conditions = preds.iter().filter(|pred| pred.of == Some(leaf));
                    built.push(side.join(graph, (l_node, l_cols), (r_node, r_cols), conditions));
                    continue;
                }
                let mut both_cols = l_cols.clone();
                both_cols.extend(&r_cols);

                let mut eq_keys = Vec::new();
                let mut residual = Vec::new();

                for (idx, p) in preds.iter().enumerate() {
                    if consumed_preds.contains(&idx) || p.of.is_some() {
                        continue;
                    }
                    let mut refs = BTreeSet::new();
                    match &p.pred {
                        JoinPred::Eq(k) => {
                            k.left.collect_cols(&mut refs);
                            k.right.collect_cols(&mut refs);
                        }
                        JoinPred::Residual(e) => {
                            e.collect_cols(&mut refs);
                        }
                    }
                    if !refs.iter().all(|c| both_cols.contains(c)) {
                        continue;
                    }
                    consumed_preds.insert(idx);
                    match &p.pred {
                        JoinPred::Eq(k) => {
                            let mut k_l = BTreeSet::new();
                            let mut k_r = BTreeSet::new();
                            k.left.collect_cols(&mut k_l);
                            k.right.collect_cols(&mut k_r);
                            let kl_in_l = k_l.iter().all(|c| l_cols.contains(c));
                            let kr_in_r = k_r.iter().all(|c| r_cols.contains(c));
                            let kl_in_r = k_l.iter().all(|c| r_cols.contains(c));
                            let kr_in_l = k_r.iter().all(|c| l_cols.contains(c));
                            if kl_in_l && kr_in_r {
                                eq_keys.push(k.clone());
                            } else if kl_in_r && kr_in_l {
                                eq_keys.push(JoinEqKey {
                                    left: k.right.clone(),
                                    right: k.left.clone(),
                                    null_safe: k.null_safe,
                                });
                            } else {
                                // Predicate spans multiple leaves on one side after reordering:
                                // keep as residual equality.
                                residual.push(as_condition(k));
                            }
                        }
                        JoinPred::Residual(e) => {
                            if let Some(key) = try_extract_join_eq_key(e, &l_cols, &r_cols) {
                                eq_keys.push(key);
                            } else {
                                residual.push(e.clone());
                            }
                        }
                    }
                }

                let kind = if eq_keys.is_empty() && residual.is_empty() {
                    JoinKind::Cross
                } else {
                    JoinKind::Inner
                };

                let id = graph.add_node(RelNode::Join {
                    left: l_node,
                    right: r_node,
                    kind,
                    mark_col: None,
                    eq_keys,
                    residual,
                    range_pred: None,
                    method: None,
                });
                built.push((id, both_cols));
            }
        }
    }
    built.pop().unwrap().0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::ir::validate::validate;
    use crate::sql::opt::stats::{StaticStatsProvider, TableStats, compute_meta};
    use crate::types::{DataType, TableId};

    fn add_table(
        g: &mut PlanGraph,
        provider: &mut StaticStatsProvider,
        tid: u32,
        name: &str,
        est_rows: f64,
    ) -> (NodeId, ColId) {
        let c = g.mint_col(format!("{name}_k"), DataType::Int64, false);
        provider.tables.insert(
            TableId(tid),
            TableStats {
                est_rows,
                est_leaves: 10.0,
                cached_share: 1.0,
                avg_row_bytes: 16,
                indexes: vec![],
                col_types: vec![DataType::Int64],
                col_nullable: vec![false],
            },
        );
        let n = g.add_node(RelNode::Scan {
            table_id: TableId(tid),
            table_name: name.into(),
            schema_version: 1,
            cols: vec![(TableColRef::User(0), c)],
            row_id_range: None,
            pushed_filters: vec![],
            index_hint: None,
        });
        (n, c)
    }

    fn reorder_joins(g: &mut PlanGraph, provider: &dyn TableStatsProvider) -> Result<bool> {
        super::reorder_joins(g, &compute_meta(g, provider)?, provider, true)
    }

    #[test]
    fn dpccp_reorders_star_join_and_orients_smaller_side_right() {
        let mut g = PlanGraph::new();
        let mut provider = StaticStatsProvider::default();
        let (big, bk) = add_table(&mut g, &mut provider, 1, "big", 100_000.0);
        let (med, mk) = add_table(&mut g, &mut provider, 2, "med", 1_000.0);
        let (small, sk) = add_table(&mut g, &mut provider, 3, "small", 10.0);

        // Start with bad order: (big ⋈ med) ⋈ small
        let j1 = g.add_node(RelNode::Join {
            left: big,
            right: med,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(bk),
                right: MirExpr::Col(mk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        let j2 = g.add_node(RelNode::Join {
            left: j1,
            right: small,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(bk),
                right: MirExpr::Col(sk),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        g.root = j2;
        g.output_cols = vec![bk, mk, sk];

        assert!(reorder_joins(&mut g, &provider).unwrap());
        validate(&g, false).unwrap();

        // Check that `big` joins `small` first (or smaller build side is on right of every join)
        let meta = compute_meta(&g, &provider).unwrap();
        for node in &g.nodes {
            if let RelNode::Join { left, right, .. } = node {
                let l_est = meta.stats[left.0 as usize].est_rows;
                let r_est = meta.stats[right.0 as usize].est_rows;
                assert!(
                    r_est <= l_est,
                    "build side (right={r_est}) should be <= probe side (left={l_est})"
                );
            }
        }
    }

    #[test]
    fn greedy_fallback_handles_twelve_way_chain_join_without_cross_products() {
        let mut g = PlanGraph::new();
        let mut provider = StaticStatsProvider::default();
        let mut nodes = Vec::new();
        let mut cols = Vec::new();
        for i in 0..12u32 {
            let (n, c) = add_table(
                &mut g,
                &mut provider,
                i + 1,
                &format!("t{i}"),
                ((i + 1) * 50) as f64,
            );
            nodes.push(n);
            cols.push(c);
        }

        let mut cur = nodes[0];
        for i in 1..12 {
            cur = g.add_node(RelNode::Join {
                left: cur,
                right: nodes[i],
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(cols[i - 1]),
                    right: MirExpr::Col(cols[i]),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
        }
        g.root = cur;
        g.output_cols = vec![cols[0], cols[11]];

        assert!(reorder_joins(&mut g, &provider).unwrap());
        validate(&g, false).unwrap();
        // Zero cross products in a connected chain!
        for node in &g.nodes {
            if let RelNode::Join { kind, eq_keys, .. } = node {
                assert_eq!(*kind, JoinKind::Inner);
                assert!(!eq_keys.is_empty());
            }
        }
    }

    #[test]
    fn dpccp_reorders_four_way_and_ten_way_joins_and_orients_build_side() {
        // 1. 4-way chain join in bad order: ((t0(100k) ⋈ t1(50k)) ⋈ t2(1k)) ⋈ t3(5)
        {
            let mut g = PlanGraph::new();
            let mut provider = StaticStatsProvider::default();
            let sizes = [100_000.0, 50_000.0, 1_000.0, 5.0];
            let mut nodes = Vec::new();
            let mut cols = Vec::new();
            for (i, &sz) in sizes.iter().enumerate() {
                let (n, c) = add_table(&mut g, &mut provider, (i + 1) as u32, &format!("t{i}"), sz);
                nodes.push(n);
                cols.push(c);
            }
            let mut cur = nodes[0];
            for i in 1..4 {
                cur = g.add_node(RelNode::Join {
                    left: cur,
                    right: nodes[i],
                    kind: JoinKind::Inner,
                    mark_col: None,
                    eq_keys: vec![JoinEqKey {
                        left: MirExpr::Col(cols[i - 1]),
                        right: MirExpr::Col(cols[i]),
                        null_safe: false,
                    }],
                    residual: vec![],
                    range_pred: None,
                    method: None,
                });
            }
            g.root = cur;
            g.output_cols = cols.clone();

            assert!(reorder_joins(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();

            let meta = compute_meta(&g, &provider).unwrap();
            for node in &g.nodes {
                if let RelNode::Join {
                    left,
                    right,
                    kind,
                    eq_keys,
                    ..
                } = node
                {
                    assert_eq!(*kind, JoinKind::Inner);
                    assert!(
                        !eq_keys.is_empty(),
                        "4-way chain must have zero cross joins"
                    );
                    let l_est = meta.stats[left.0 as usize].est_rows;
                    let r_est = meta.stats[right.0 as usize].est_rows;
                    assert!(
                        r_est <= l_est,
                        "build side (right={r_est}) must be <= probe side (left={l_est})"
                    );
                }
            }
            // The smallest table `t3` must be joined directly with `t2` before touching `t0`.
            let joined_t2_t3 = g.nodes.iter().any(|n| {
                if let RelNode::Join { left, right, .. } = n {
                    let names: BTreeSet<&str> = [*left, *right]
                        .iter()
                        .filter_map(|&id| match g.node(id) {
                            RelNode::Scan { table_name, .. } => Some(table_name.as_str()),
                            _ => None,
                        })
                        .collect();
                    names.contains("t2") && names.contains("t3")
                } else {
                    false
                }
            });
            assert!(
                joined_t2_t3,
                "DPccp should join selective pair (t2, t3) first:\n{}",
                g.explain_logical(Some(&meta))
            );
        }

        // 2. 10-way chain join (exact DPccp at DPCCP_MAX_RELATIONS = 10)
        {
            let mut g = PlanGraph::new();
            let mut provider = StaticStatsProvider::default();
            let sizes = [
                50_000.0, 10_000.0, 5_000.0, 2_000.0, 1_000.0, 500.0, 200.0, 100.0, 50.0, 10.0,
            ];
            let mut nodes = Vec::new();
            let mut cols = Vec::new();
            for (i, &sz) in sizes.iter().enumerate() {
                let (n, c) = add_table(&mut g, &mut provider, (i + 1) as u32, &format!("r{i}"), sz);
                nodes.push(n);
                cols.push(c);
            }
            let mut cur = nodes[0];
            for i in 1..10 {
                cur = g.add_node(RelNode::Join {
                    left: cur,
                    right: nodes[i],
                    kind: JoinKind::Inner,
                    mark_col: None,
                    eq_keys: vec![JoinEqKey {
                        left: MirExpr::Col(cols[i - 1]),
                        right: MirExpr::Col(cols[i]),
                        null_safe: false,
                    }],
                    residual: vec![],
                    range_pred: None,
                    method: None,
                });
            }
            g.root = cur;
            g.output_cols = vec![cols[0], cols[9]];

            assert!(reorder_joins(&mut g, &provider).unwrap());
            validate(&g, false).unwrap();

            let meta = compute_meta(&g, &provider).unwrap();
            for node in &g.nodes {
                if let RelNode::Join {
                    left,
                    right,
                    kind,
                    eq_keys,
                    ..
                } = node
                {
                    assert_eq!(*kind, JoinKind::Inner);
                    assert!(
                        !eq_keys.is_empty(),
                        "10-way chain must have zero cross joins"
                    );
                    let l_est = meta.stats[left.0 as usize].est_rows;
                    let r_est = meta.stats[right.0 as usize].est_rows;
                    assert!(
                        r_est <= l_est,
                        "build side (right={r_est}) must be <= probe side (left={l_est})"
                    );
                }
            }
        }
    }

    #[test]
    fn reorder_joins_respects_left_join_and_shared_cte_barriers() {
        // 1. (big LEFT JOIN med) INNER JOIN small. In views, the left join is a barrier. In queries, the
        //    small table comes first. `med` stays on the right side of the left join.
        for with_outer_joins in [false, true] {
            let mut g = PlanGraph::new();
            let mut provider = StaticStatsProvider::default();
            let (big, bk) = add_table(&mut g, &mut provider, 1, "big", 10_000.0);
            let (med, mk) = add_table(&mut g, &mut provider, 2, "med", 1_000.0);
            let (small, sk) = add_table(&mut g, &mut provider, 3, "small", 10.0);

            let lj = g.add_node(RelNode::Join {
                left: big,
                right: med,
                kind: JoinKind::Left,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(bk),
                    right: MirExpr::Col(mk),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            let top = g.add_node(RelNode::Join {
                left: lj,
                right: small,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(bk),
                    right: MirExpr::Col(sk),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            g.root = top;
            g.output_cols = vec![bk, mk, sk];

            let meta = compute_meta(&g, &provider).unwrap();
            super::reorder_joins(&mut g, &meta, &provider, with_outer_joins).unwrap();
            validate(&g, false).unwrap();

            let lj_node = g
                .nodes
                .iter()
                .find(|n| {
                    matches!(
                        n,
                        RelNode::Join {
                            kind: JoinKind::Left,
                            ..
                        }
                    )
                })
                .expect("LeftJoin barrier must remain intact");
            let RelNode::Join { left, right, .. } = lj_node else {
                unreachable!()
            };
            let is = |id: &NodeId, name: &str| matches!(g.node(*id), RelNode::Scan { table_name, .. } if table_name == name);
            match g.node(*left) {
                RelNode::Join {
                    left, right, kind, ..
                } if with_outer_joins => {
                    assert_eq!(*kind, JoinKind::Inner);
                    assert!(is(left, "big") && is(right, "small"));
                }
                _ => assert!(!with_outer_joins && is(left, "big")),
            }
            assert!(matches!(
                g.node(*right),
                RelNode::Scan { table_name, .. } if table_name == "med"
            ));
        }

        // 2. Shared CTE join (`ref_count > 1`) acts as a reordering barrier for the outer hypergraph.
        {
            let mut g = PlanGraph::new();
            let mut provider = StaticStatsProvider::default();
            let (a, ak) = add_table(&mut g, &mut provider, 1, "a", 10_000.0);
            let (b, bk) = add_table(&mut g, &mut provider, 2, "b", 1_000.0);
            let (small, sk) = add_table(&mut g, &mut provider, 3, "small", 5.0);

            let shared_join = g.add_node(RelNode::Join {
                left: a,
                right: b,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(ak),
                    right: MirExpr::Col(bk),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });

            // Consumer 1 (fresh SSA ColIds)
            let c1_a = g.mint_col("c1_a", DataType::Int64, false);
            let p1 = g.add_node(RelNode::Project {
                input: shared_join,
                exprs: vec![(c1_a, MirExpr::Col(ak))],
            });
            // Consumer 2 (fresh SSA ColIds)
            let c2_b = g.mint_col("c2_b", DataType::Int64, false);
            let p2 = g.add_node(RelNode::Project {
                input: shared_join,
                exprs: vec![(c2_b, MirExpr::Col(bk))],
            });

            let j_outer1 = g.add_node(RelNode::Join {
                left: p1,
                right: p2,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(c1_a),
                    right: MirExpr::Col(c2_b),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            let j_outer2 = g.add_node(RelNode::Join {
                left: j_outer1,
                right: small,
                kind: JoinKind::Inner,
                mark_col: None,
                eq_keys: vec![JoinEqKey {
                    left: MirExpr::Col(c1_a),
                    right: MirExpr::Col(sk),
                    null_safe: false,
                }],
                residual: vec![],
                range_pred: None,
                method: None,
            });
            g.root = j_outer2;
            g.output_cols = vec![c1_a, c2_b, sk];

            let _ = reorder_joins(&mut g, &provider).unwrap();
            validate(&g, false).unwrap();

            let ref_counts = g.compute_ref_counts();
            assert!(
                g.nodes.iter().enumerate().any(|(i, n)| {
                    matches!(
                        n,
                        RelNode::Join {
                            kind: JoinKind::Inner,
                            ..
                        }
                    ) && ref_counts[i] == 2
                }),
                "shared CTE join (ref_count=2) must remain intact as a reordering barrier:\n{}",
                g.explain_logical(None)
            );
        }
    }

    #[test]
    fn dpccp_prefers_unique_pk_join_over_non_unique_join_on_equal_sized_tables() {
        use crate::types::{IndexDef, IndexId};

        let mut g = PlanGraph::new();
        let mut provider = StaticStatsProvider::default();

        // `fact` (100 rows), `dim_pk` (500 rows, UNIQUE PK on col 0), `dim_nonuniq` (500 rows, no unique key).
        let (fact, fk) = add_table(&mut g, &mut provider, 1, "fact", 100.0);
        let (dim_pk, pk_k) = add_table(&mut g, &mut provider, 2, "dim_pk", 500.0);
        provider
            .tables
            .get_mut(&TableId(2))
            .unwrap()
            .indexes
            .push(IndexDef {
                index_id: IndexId(1),
                table_id: TableId(2),
                name: "dim_pk_pkey".into(),
                column_indices: vec![0],
                unique: true,
                is_primary: true,
            });
        let (dim_nonuniq, nu_k) = add_table(&mut g, &mut provider, 3, "dim_nonuniq", 500.0);

        // Start in suboptimal order: (fact ⋈ dim_nonuniq) ⋈ dim_pk
        let j1 = g.add_node(RelNode::Join {
            left: fact,
            right: dim_nonuniq,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(fk),
                right: MirExpr::Col(nu_k),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        let j2 = g.add_node(RelNode::Join {
            left: j1,
            right: dim_pk,
            kind: JoinKind::Inner,
            mark_col: None,
            eq_keys: vec![JoinEqKey {
                left: MirExpr::Col(fk),
                right: MirExpr::Col(pk_k),
                null_safe: false,
            }],
            residual: vec![],
            range_pred: None,
            method: None,
        });
        g.root = j2;
        g.output_cols = vec![fk, pk_k, nu_k];

        assert!(reorder_joins(&mut g, &provider).unwrap());
        validate(&g, false).unwrap();

        let meta = compute_meta(&g, &provider).unwrap();
        // With F-13, `fact(100) ⋈ dim_pk(500)` estimates 100 rows whereas `fact(100) ⋈ dim_nonuniq(500)`
        // estimates ~472.9 rows, so DPccp MUST join `fact` with `dim_pk` first!
        let inner_join_connects_fact_and_dim_pk = g.nodes.iter().any(|n| {
            if let RelNode::Join { left, right, .. } = n {
                let names: BTreeSet<&str> = [*left, *right]
                    .iter()
                    .filter_map(|&id| match g.node(id) {
                        RelNode::Scan { table_name, .. } => Some(table_name.as_str()),
                        _ => None,
                    })
                    .collect();
                names.contains("fact") && names.contains("dim_pk")
            } else {
                false
            }
        });
        assert!(
            inner_join_connects_fact_and_dim_pk,
            "DPccp must join `fact` with unique-key `dim_pk` before non-unique `dim_nonuniq`:\n{}",
            g.explain_logical(Some(&meta))
        );
    }
}
