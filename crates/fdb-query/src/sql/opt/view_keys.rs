//! What the definition of a materialized view says about its rows (ST-18).
//!
//! A wrong key gives wrong rows, because rewrites remove joins and `DISTINCT` with it. So keys only come
//! from the plan that the view is maintained with, such as from its `GROUP BY`. Indexes do not count,
//! because they can be dropped while the view lives, and neither do the keys of a view below.

use std::collections::BTreeMap;

use crate::error::Result;
use crate::sql::ir::{ColId, MirExpr, PlanGraph, RelNode, TableColRef};
use crate::sql::opt::stats::{TableStats, TableStatsProvider, compute_meta};
use crate::types::TableId;

/// The columns are positions in the output of the view.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ViewKeys {
    /// No two rows are equal in all columns of one of these keys. `NULL` counts as equal to `NULL`.
    pub unique: Vec<Vec<usize>>,
    /// The column of a table that has all values of an output column, except for `NULL`.
    pub origins: Vec<Option<(TableId, usize)>>,
}

/// Knows nothing, so that only the definition counts.
struct NoStats;

impl TableStatsProvider for NoStats {
    fn table_stats(&self, _table_id: TableId) -> Option<TableStats> {
        None
    }
}

impl ViewKeys {
    /// `graph` is the plan of the circuit that maintains the view.
    pub fn of(graph: &PlanGraph) -> Result<Self> {
        let meta = compute_meta(graph, &NoStats)?;
        let position = |col: &ColId| graph.output_cols.iter().position(|out| out == col);
        let unique = (meta.unique_keys[graph.root.0 as usize].iter())
            .filter(|key| !key.is_empty())
            .filter_map(|key| key.iter().map(position).collect())
            .collect();
        let origins = origins(graph)?;
        let origins = (graph.output_cols.iter()).map(|col| origins.get(col).copied());
        Ok(Self {
            unique,
            origins: origins.collect(),
        })
    }

    /// Whether each row has another value in this column. `NULL` can be one of them.
    pub(super) fn is_key(&self, position: usize) -> bool {
        self.unique.iter().any(|key| key == &[position])
    }

    pub(super) fn origin(&self, position: usize) -> Option<(TableId, usize)> {
        self.origins.get(position).copied().flatten()
    }
}

/// Where the values of each column come from, if nothing was calculated with them.
fn origins(graph: &PlanGraph) -> Result<BTreeMap<ColId, (TableId, usize)>> {
    let shape = graph.shape()?;
    let mut found = BTreeMap::new();
    for id in shape.order {
        match graph.node(id) {
            RelNode::Scan { table_id, cols, .. } => {
                for &(column, col) in cols {
                    if let TableColRef::User(position) = column {
                        found.insert(col, (*table_id, position));
                    }
                }
            }
            RelNode::Project { exprs, .. } => {
                for (out, expr) in exprs {
                    if let MirExpr::Col(col) = expr
                        && let Some(&origin) = found.get(col)
                    {
                        found.insert(*out, origin);
                    }
                }
            }
            RelNode::UnionAll {
                inputs,
                output_cols,
            } => {
                for (at, out) in output_cols.iter().enumerate() {
                    let mut all = (inputs.iter())
                        .map(|input| found.get(shape.schemas[input.0 as usize].get(at)?).copied());
                    if let Some(Some(first)) = all.next()
                        && all.all(|other| other == Some(first))
                    {
                        found.insert(*out, first);
                    }
                }
            }
            // All others hand on the columns of their inputs, or make new ones.
            _ => {}
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::DataType;

    /// A plan can end with more columns than the view has, such as those that it sorts by. Without all of
    /// its columns, a key would be too short, and rewrites would lose rows.
    #[test]
    fn a_key_counts_only_if_the_view_has_all_of_its_columns() {
        let mut graph = PlanGraph::new();
        let cols = [0, 1, 2].map(|at| graph.mint_col(format!("c{at}"), DataType::Int64, true));
        let scan = graph.add_node(RelNode::Scan {
            table_id: TableId(7),
            table_name: "t".into(),
            schema_version: 1,
            cols: cols
                .iter()
                .enumerate()
                .map(|(at, &c)| (TableColRef::User(at), c))
                .collect(),
            row_id_range: None,
            pushed_filters: Vec::new(),
            index_hint: None,
        });
        graph.root = graph.add_node(RelNode::Aggregate {
            input: scan,
            group_by: vec![cols[0], cols[1]],
            aggs: Vec::new(),
        });
        for (output, unique) in [
            (vec![cols[1], cols[0]], vec![vec![1, 0]]),
            (vec![cols[0]], vec![]),
            (vec![cols[1]], vec![]),
        ] {
            graph.output_cols = output;
            let keys = ViewKeys::of(&graph).unwrap();
            assert_eq!(keys.unique, unique, "{:?}", graph.output_cols);
            assert!(!keys.is_key(0));
            assert!(keys.origin(0).is_some());
            // Not a column of the view.
            assert_eq!(keys.origin(5), None);
        }
    }
}
