//! What the planner is told about a table, apart from what the table itself knows.

use super::*;
use crate::sql::prepared::{IndexesNow, TableRead};

/// Belongs to a table for as long as the table exists: `TRUNCATE` replaces the handle of a table, and
/// the new one takes these numbers over. If they began again, they could reach a number that an old
/// plan remembers, and the plan would count as current.
#[derive(Debug, Default)]
pub(crate) struct TableStatistics {
    /// Goes up when an index comes or goes, under the same lock as the list of indexes.
    index_epoch: AtomicU64,
}

impl TableStatistics {
    pub(crate) fn index_epoch(&self) -> u64 {
        self.index_epoch.load(AtomicOrdering::Acquire)
    }

    /// Call it while the list of indexes is locked for writing.
    pub(crate) fn indexes_change(&self) {
        self.index_epoch.fetch_add(1, AtomicOrdering::AcqRel);
    }
}

impl CatalogState {
    /// The indexes of a table, to add or remove some. Every plan for the table is then out of date.
    pub(super) fn change_indexes(&mut self, table_id: TableId) -> &mut Vec<IndexId> {
        if let Some(table) = self.tables_by_id.get(&table_id) {
            table.statistics.indexes_change();
        }
        self.table_indexes.entry(table_id).or_default()
    }
}

impl Database {
    /// Whether the table has the indexes that a plan was made with.
    pub(crate) fn indexes_since(&self, read: &TableRead) -> IndexesNow {
        let catalog = self.catalog.read().unwrap();
        let Some(table) = catalog.tables_by_id.get(&read.table_id) else {
            return IndexesNow::Missing;
        };
        let ids = catalog.table_indexes.get(&read.table_id);
        read.compare(table.statistics.index_epoch(), |id| {
            ids.is_some_and(|ids| ids.contains(&id))
        })
    }

    #[cfg(test)]
    pub(crate) fn before_snapshot(&self) {
        // Not while it runs: it may begin transactions itself.
        let hook = self.test_before_snapshot_hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}
