//! What the optimizer and the planner learn about the tables of a database.

use std::sync::Arc;

use crate::db::Database;
use crate::error::Result;
use crate::exec::storage::index_key_bounds;
use crate::sql::expr::BoundExpr;
use crate::sql::opt::stats::{
    ColumnStats, IndexProbe, STATS_SAMPLE_LEAVES, TableStats, TableStatsProvider,
    column_stats_from_sample, estimate_type_bytes,
};
use crate::sql::planner::PlanCatalog;
use crate::sql::temp_store::SessionCatalog;
use crate::sql::types::ColumnMeta;
use crate::sql::views::view_columns;
use crate::types::{IndexDef, RowId, TableId, TableSchema};

/// Share of the key range assumed for a range over statement parameters, whose values are not
/// known when the statement is planned: bounded on one side, and on both.
const OPEN_RANGE_SHARE: f64 = 1.0 / 3.0;
const CLOSED_RANGE_SHARE: f64 = 0.005;

impl TableStatsProvider for Database {
    fn table_stats(&self, id: TableId) -> Option<TableStats> {
        SessionCatalog::permanent(self).table_stats(id)
    }
    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        SessionCatalog::permanent(self).index_matches(index, probe)
    }
}

impl SessionCatalog<'_> {
    /// Sampled column distributions of a table, cached per schema version, structure epoch
    /// and estimated rows, so repeated planning reads no leaves. A secondary index whose
    /// first key column is `c` supplies the NDV of `c` from its sorted entries, which is more
    /// accurate than scaling a leaf sample clustered by `RowId`.
    fn column_stats(
        &self,
        table_id: TableId,
        schema: &TableSchema,
        indexes: &[IndexDef],
        est_rows: f64,
    ) -> Option<Arc<Vec<ColumnStats>>> {
        let (version, epoch) = self.table_stats_epoch(table_id).ok()?;
        let key = (version, epoch, est_rows as u64);
        if let Some(cached) = self.db.cached_column_stats(table_id, key) {
            return Some(cached);
        }
        let rows = self.sample_table_rows(table_id, STATS_SAMPLE_LEAVES).ok()?;
        let mut stats = column_stats_from_sample(&rows, schema.columns.len(), est_rows);
        if (rows.len() as f64) < est_rows {
            for index in indexes {
                let Some(&c) = index.column_indices.first() else {
                    continue;
                };
                let Some(col) = schema.columns.get(c) else {
                    continue;
                };
                if let Ok((_, distinct)) = self.estimate_index_ndv(index.index_id, &[col.data_type])
                    && let Some(st) = stats.get_mut(c)
                    && st.ndv.is_some()
                {
                    st.ndv = Some(distinct.clamp(1.0, est_rows.max(1.0)));
                }
            }
        }
        let stats = Arc::new(stats);
        self.db
            .cache_column_stats(table_id, key, Arc::clone(&stats));
        Some(stats)
    }
}

impl TableStatsProvider for SessionCatalog<'_> {
    fn multiway_join_mode(&self) -> crate::sql::settings::MultiwayJoinMode {
        self.multiway_join
    }
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.table_schema(table_id).ok()?;
        let indexes = self.list_indexes(table_id).unwrap_or_default();
        let (est_rows, est_leaves) = self
            .split_table_morsels(table_id, RowId(0)..RowId(u64::MAX), 1)
            .map(|p| {
                (
                    (p.est_row_count as f64).max(1.0),
                    (p.est_leaf_count as f64).max(1.0),
                )
            })
            .unwrap_or((100.0, 1.0));
        let pool_pages = if table_id.is_temp() {
            self.temp?.bp.capacity_pages()
        } else {
            // Not all statistics of the database: these also look at its files.
            self.buffer_pool_pages()
        } as f64;
        let avg_row_bytes: usize = schema
            .columns
            .iter()
            .map(|c| estimate_type_bytes(c.data_type))
            .sum::<usize>()
            .max(8);
        let col_types = schema.columns.iter().map(|c| c.data_type).collect();
        let col_nullable = schema.columns.iter().map(|c| c.nullable).collect();
        let col_stats = self
            .column_stats(table_id, &schema, &indexes, est_rows)
            .map(|c| c.as_ref().clone())
            .unwrap_or_default();
        Some(TableStats {
            est_rows,
            est_leaves,
            cached_share: (pool_pages / est_leaves).min(1.0),
            avg_row_bytes,
            indexes,
            col_types,
            col_nullable,
            col_stats,
        })
    }

    /// Constant keys are looked up in the index tree, so the estimate follows the current data.
    /// Keys over parameters use the sampled number of distinct values instead.
    fn index_matches(&self, index: &IndexDef, probe: &IndexProbe<'_>) -> Option<f64> {
        let ranges = [probe.range_lower, probe.range_upper];
        let mut exprs = probe
            .eq_prefix
            .iter()
            .chain(ranges.iter().flatten().map(|(expr, _)| expr));
        if index.unique && probe.eq_prefix.len() == index.column_indices.len() {
            return Some(1.0);
        }
        if !exprs.any(BoundExpr::has_params) {
            let bounds = index_key_bounds(
                probe.key_col_types,
                probe.eq_prefix,
                probe.range_lower,
                probe.range_upper,
                &[],
            );
            return match bounds.ok()? {
                None => Some(0.0),
                Some((lower, upper)) => self
                    .estimate_index_range(index.index_id, &lower, upper.as_deref())
                    .ok(),
            };
        }
        let eq_types = &probe.key_col_types[..probe.eq_prefix.len()];
        let (entries, distinct) = self.estimate_index_ndv(index.index_id, eq_types).ok()?;
        let share = match ranges.iter().flatten().count() {
            0 => 1.0,
            1 => OPEN_RANGE_SHARE,
            _ => CLOSED_RANGE_SHARE,
        };
        Some(entries / distinct * share)
    }
}

impl PlanCatalog for SessionCatalog<'_> {
    fn table_schema(&self, id: TableId) -> Result<TableSchema> {
        self.table_schema(id)
    }

    fn list_indexes(&self, id: TableId) -> Result<Vec<IndexDef>> {
        self.list_indexes(id)
    }

    fn view_columns(&self, name: &str, registration_id: u64) -> Option<Vec<ColumnMeta>> {
        self.get_view(name)
            .filter(|v| v.registration_id() == registration_id)
            .map(|v| view_columns(&v))
    }
}

/// Statistics for plans that a later process has to rebuild exactly: durable view circuits and
/// `EXPLAIN DBSP`.
///
/// Only column types come from the catalog. Row counts and indexes change without touching the
/// view, and either could reorder a join or drop a `DISTINCT` and so change the shape of the
/// saved circuit state. An index-derived key would not even be sound, since the index may be
/// dropped while the view lives on.
pub struct CatalogStats<'a>(pub &'a Database);

impl TableStatsProvider for CatalogStats<'_> {
    fn table_stats(&self, table_id: TableId) -> Option<TableStats> {
        let schema = self.0.table_schema(table_id).ok()?;
        Some(TableStats {
            est_rows: 1000.0,
            est_leaves: 1.0,
            cached_share: 1.0,
            avg_row_bytes: 64,
            indexes: Vec::new(),
            col_types: schema.columns.iter().map(|c| c.data_type).collect(),
            col_nullable: schema.columns.iter().map(|c| c.nullable).collect(),
            col_stats: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbConfig;
    use crate::sql::SqlSession;
    use crate::sql::binder::BoundStatement;
    use crate::sql::ir::{DbspCompat, RelNode, TableColRef};
    use crate::sql::opt::stats::compute_meta;
    use crate::types::DataType;

    /// Regression for F-030: a base-table scan was marked `BatchOnly` whenever a `RowId` entry
    /// appeared in its `cols`, but `lower_relation` appends one to *every* base-table scan and
    /// column pruning only runs inside `optimize()`. With the optimizer off, every base scan
    /// was therefore `BatchOnly` and `merge_compat` propagated that to the whole tree, making
    /// the marker meaningless. It must now track whether `_row_id` is actually consumed.
    #[test]
    fn only_a_genuinely_consumed_row_id_marks_a_scan_batch_only() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_compat_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
        {
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute("CREATE TABLE compat_t (id BIGINT NOT NULL, score INT)")
                .unwrap();
            s.execute("INSERT INTO compat_t VALUES (1, 10)").unwrap();
        }

        // Lower without the optimizer, which is exactly the configuration the over-trigger hid
        // behind: `decorrelate_only` runs no column pruning, so the scan still carries `_row_id`.
        let compat_of = |sql: &str| -> (DbspCompat, DbspCompat, bool) {
            let BoundStatement::Query(q) = crate::sql::binder::parse_and_bind(&db, sql).unwrap()
            else {
                panic!("expected a query: {sql}");
            };
            let graph =
                crate::sql::opt::decorrelate_only(crate::sql::ir::lower::lower_query(&q).unwrap())
                    .unwrap();
            let scan_idx = graph
                .nodes
                .iter()
                .position(|nd| matches!(nd, RelNode::Scan { .. }))
                .expect("a base-table scan");
            // The premise of the bug: `_row_id` is present in the scan's `cols` either way.
            let row_id_declared = match &graph.nodes[scan_idx] {
                RelNode::Scan { cols, .. } => {
                    cols.iter().any(|&(tcr, _)| tcr == TableColRef::RowId)
                }
                _ => unreachable!(),
            };
            let meta = compute_meta(&graph, &*db).unwrap();
            (
                meta.dbsp_compat[scan_idx].clone(),
                meta.dbsp_compat[graph.root.0 as usize].clone(),
                row_id_declared,
            )
        };

        for sql in [
            "SELECT id FROM compat_t",
            "SELECT id, score FROM compat_t WHERE score > 5",
            "SELECT * FROM compat_t",
        ] {
            let (scan, root, declared) = compat_of(sql);
            assert!(declared, "the unpruned scan should still declare _row_id");
            assert_eq!(scan, DbspCompat::Linear, "{sql} scan");
            assert_ne!(
                root,
                DbspCompat::BatchOnly("_row_id is not supported in materialized views".into()),
                "{sql} root"
            );
        }

        // Projected, filtered on, grouped by or ordered by: each genuinely consumes `_row_id`.
        for sql in [
            "SELECT _row_id FROM compat_t",
            "SELECT id FROM compat_t WHERE _row_id = 1",
            "SELECT _row_id, COUNT(*) FROM compat_t GROUP BY _row_id",
            "SELECT id FROM compat_t ORDER BY _row_id",
        ] {
            let (scan, root, declared) = compat_of(sql);
            assert!(declared);
            assert!(
                matches!(scan, DbspCompat::BatchOnly(_)),
                "{sql} scan was {scan:?}"
            );
            assert!(
                matches!(root, DbspCompat::BatchOnly(_)),
                "{sql} root was {root:?}"
            );
        }

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn database_table_stats_provider_returns_morsel_est_rows_and_indexes() {
        let dir = std::env::temp_dir().join(format!(
            "fdb_stats_provider_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        {
            let db = Arc::new(Database::open(&dir, DbConfig::default()).unwrap());
            let mut s = SqlSession::new(Arc::clone(&db));
            s.execute(
                "CREATE TABLE stats_t (id BIGINT PRIMARY KEY, name VARCHAR NOT NULL, score INT)",
            )
            .unwrap();
            s.execute("CREATE INDEX idx_stats_score ON stats_t (score)")
                .unwrap();
            for i in 1..=25i64 {
                s.execute(&format!(
                    "INSERT INTO stats_t VALUES ({i}, 'user_{i}', {})",
                    i * 10
                ))
                .unwrap();
            }

            let tid = db.table_id("stats_t").unwrap();
            let ts = db
                .table_stats(tid)
                .expect("table_stats should succeed for existing table");
            assert_eq!(ts.est_rows, 25.0);
            assert_eq!(
                ts.col_types,
                vec![DataType::Int64, DataType::VarChar, DataType::Int32]
            );
            assert_eq!(ts.col_nullable, vec![false, false, true]);
            assert_eq!(ts.avg_row_bytes, 8 + 24 + 4);
            assert_eq!(ts.indexes.len(), 2);
            assert!(ts.indexes.iter().any(|idx| idx.is_primary && idx.unique));
            assert!(
                ts.indexes
                    .iter()
                    .any(|idx| idx.name == "idx_stats_score" && !idx.unique)
            );

            assert!(db.table_stats(TableId(999_999)).is_none());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
