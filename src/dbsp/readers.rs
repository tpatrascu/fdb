//! Which `Sync` views a change of a table concerns, without asking each of them.
//!
//! Many views read only the rows with one value in some column, like `WHERE list = 3`. For these,
//! [`TableReaders`] has a map from the value to the views. All other views read every change.

use std::collections::{HashMap, HashSet};

use arrow_array::RecordBatch;

use crate::dbsp::circuit::{KeyRef, KeyValue, ScanKey, for_each_key};
use crate::error::Result;
use crate::types::{DataType, ViewId};

/// The `Sync` views that read one table.
#[derive(Clone, Default)]
pub(super) struct TableReaders {
    all: Vec<ViewId>,
    /// Those of `all` that have to see every change.
    always: Vec<ViewId>,
    /// Those of `always` that call a native function.
    functions: Vec<ViewId>,
    columns: Vec<KeyedColumn>,
}

#[derive(Clone)]
struct KeyedColumn {
    column: usize,
    data_type: DataType,
    /// Two maps, so that a string can be looked up without copying it.
    fixed: HashMap<i128, Vec<ViewId>>,
    bytes: HashMap<Box<[u8]>, Vec<ViewId>>,
}

impl KeyedColumn {
    fn new(key: &ScanKey) -> Self {
        Self {
            column: key.column,
            data_type: key.data_type,
            fixed: HashMap::new(),
            bytes: HashMap::new(),
        }
    }

    fn is_of(&self, key: &ScanKey) -> bool {
        self.column == key.column && self.data_type == key.data_type
    }

    fn views(&self, value: &KeyValue) -> &[ViewId] {
        match value {
            KeyValue::Fixed(v) => self.fixed.get(v),
            KeyValue::Bytes(v) => self.bytes.get(v),
        }
        .map_or(&[], Vec::as_slice)
    }

    fn views_mut(&mut self, value: &KeyValue) -> &mut Vec<ViewId> {
        match value {
            KeyValue::Fixed(v) => self.fixed.entry(*v).or_default(),
            KeyValue::Bytes(v) => self.bytes.entry(v.clone()).or_default(),
        }
    }

    fn len(&self) -> usize {
        self.fixed.len() + self.bytes.len()
    }

    fn remove(&mut self, view: ViewId) {
        fn from<K>(map: &mut HashMap<K, Vec<ViewId>>, view: ViewId) {
            map.retain(|_, views| {
                views.retain(|v| *v != view);
                !views.is_empty()
            });
        }
        from(&mut self.fixed, view);
        from(&mut self.bytes, view);
    }

    /// Add the views that read a row of `delta`.
    fn reached_by(&self, delta: &RecordBatch, reached: &mut HashSet<ViewId>) -> Result<()> {
        // If the column was added later, the batch may not have it, and the view reads its default.
        let known = match delta.columns().get(self.column) {
            Some(array) => {
                // Without values that were seen before. With all of them, the rest cannot add any.
                let mut found = HashSet::new();
                for_each_key(array, self.data_type, |value| {
                    let views = match value {
                        KeyRef::Fixed(v) => self.fixed.get(&v),
                        KeyRef::Bytes(v) => self.bytes.get(v),
                    };
                    if let Some(views) = views
                        && found.insert(views.as_ptr())
                    {
                        reached.extend(views);
                    }
                    found.len() < self.len()
                })?
            }
            None => false,
        };
        if !known {
            reached.extend(self.fixed.values().chain(self.bytes.values()).flatten());
        }
        Ok(())
    }
}

impl TableReaders {
    pub(super) fn is_empty(&self) -> bool {
        self.all.is_empty()
    }

    /// Every view that reads the table.
    pub(super) fn all(&self) -> &[ViewId] {
        &self.all
    }

    /// The views that see every change and call a native function for it.
    pub(super) fn with_functions(&self) -> &[ViewId] {
        &self.functions
    }

    /// Add a view with the keys of each of its scans of the table, see
    /// [`DbspCircuit::scan_keys`](crate::dbsp::circuit::DbspCircuit::scan_keys).
    pub(super) fn add(
        &mut self,
        view: ViewId,
        scans: Option<&[Vec<ScanKey>]>,
        has_functions: bool,
    ) {
        self.all.push(view);
        let Some(scans) = scans else {
            self.always.push(view);
            if has_functions {
                self.functions.push(view);
            }
            return;
        };
        for keys in scans {
            // Any key would do. One that many views share, like the space that all queries of an
            // app are limited to, saves the least. Of the others, one in a column that has to be
            // looked at anyway costs the least.
            let best = keys.iter().min_by_key(|key| {
                let column = self.columns.iter().find(|c| c.is_of(key));
                let others = column.map_or(0, |c| {
                    let views = c.views(&key.value);
                    views.len() - usize::from(views.contains(&view))
                });
                (others, column.is_none())
            });
            let key = best.expect("scan_keys returns no scan without a key");
            let at = match self.columns.iter().position(|c| c.is_of(key)) {
                Some(at) => at,
                None => {
                    self.columns.push(KeyedColumn::new(key));
                    self.columns.len() - 1
                }
            };
            let views = self.columns[at].views_mut(&key.value);
            if !views.contains(&view) {
                views.push(view);
            }
        }
    }

    pub(super) fn remove(&mut self, view: ViewId) {
        self.all.retain(|v| *v != view);
        self.always.retain(|v| *v != view);
        self.functions.retain(|v| *v != view);
        for column in &mut self.columns {
            column.remove(view);
        }
        self.columns.retain(|column| column.len() > 0);
    }

    /// Add the views that `delta` can change. It has the old and the new version of each row, so
    /// that a view also learns that a row has left it.
    pub(super) fn reached_by(
        &self,
        delta: &RecordBatch,
        reached: &mut HashSet<ViewId>,
    ) -> Result<()> {
        if delta.num_rows() == 0 {
            return Ok(());
        }
        reached.extend(&self.always);
        for column in &self.columns {
            column.reached_by(delta, reached)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, Int64Array};

    use super::*;

    fn list(value: i128) -> ScanKey {
        key(1, value)
    }

    fn key(column: usize, value: i128) -> ScanKey {
        ScanKey {
            column,
            data_type: DataType::Int64,
            value: KeyValue::Fixed(value),
        }
    }

    fn reached(readers: &TableReaders, columns: Vec<ArrayRef>) -> Vec<u32> {
        let named = columns.into_iter().map(|c| ("c", c));
        let batch = RecordBatch::try_from_iter(named).unwrap();
        let mut reached = HashSet::new();
        readers.reached_by(&batch, &mut reached).unwrap();
        let mut reached: Vec<u32> = reached.into_iter().map(|v| v.0).collect();
        reached.sort_unstable();
        reached
    }

    fn ints(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    #[test]
    fn a_column_that_a_change_does_not_have_as_expected_reaches_all_views() {
        let mut readers = TableReaders::default();
        readers.add(ViewId(1), Some(&[vec![list(3)]]), false);
        readers.add(ViewId(2), Some(&[vec![list(4)]]), false);
        let id = ints(&[0]);
        assert_eq!(reached(&readers, vec![id.clone(), ints(&[4])]), [2]);
        assert_eq!(reached(&readers, vec![id.clone()]), [1, 2]);
        let other_type: ArrayRef = Arc::new(Int32Array::from(vec![9]));
        assert_eq!(reached(&readers, vec![id, other_type]), [1, 2]);
        // Without rows, nothing has changed.
        assert!(reached(&readers, vec![ints(&[])]).is_empty());
    }

    /// Queries of an app all have the condition of its rights. It says nothing about which of them
    /// a change concerns.
    #[test]
    fn views_are_found_by_the_condition_that_few_others_share() {
        let mut readers = TableReaders::default();
        for view in 0..100 {
            let of_app = key(0, 7);
            readers.add(
                ViewId(view),
                Some(&[vec![of_app, list(view.into())]]),
                false,
            );
        }
        let of = |list| reached(&readers, vec![ints(&[7]), ints(&[list])]);
        // Only the first one could not know.
        assert_eq!(of(50), [0, 50]);
        assert_eq!(of(1000), [0]);
        assert_eq!(readers.columns.len(), 2);

        for view in 0..100 {
            readers.remove(ViewId(view));
        }
        assert!(readers.is_empty() && readers.always.is_empty() && readers.columns.is_empty());
    }
}
