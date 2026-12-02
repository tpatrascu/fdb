//! Live DBSP `MaterializedView`s subscribed to transactional `ArrowZSetBatch` commit streams.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use crate::dbsp::AbelianGroup;
use crate::dbsp::operator::{AggSpec, AggValue, IncrementalDistinct, IncrementalGroupBy, IncrementalJoin};
use crate::dbsp::zset::{ArrowZSetBatch, IndexedZSet, ZSet};
use crate::error::Result;
use crate::exec::ColumnPredicate;
use crate::types::{OrdValue, RowTuple, TableId};

/// Live DBSP Incremental Distinct View over a table (with optional Arrow predicate + projection).
pub struct DistinctView {
    pub name: String,
    pub table_id: TableId,
    pub predicate: Option<ColumnPredicate>,
    pub projection: Option<Vec<usize>>,
    inner: RwLock<DistinctViewState>,
}

struct DistinctViewState {
    op: IncrementalDistinct<RowTuple>,
    last_delta: ZSet<RowTuple>,
    steps: u64,
}

impl DistinctView {
    pub fn new(
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        projection: Option<Vec<usize>>,
    ) -> Self {
        Self {
            name: name.into(),
            table_id,
            predicate,
            projection,
            inner: RwLock::new(DistinctViewState {
                op: IncrementalDistinct::new(),
                last_delta: ZSet::new(),
                steps: 0,
            }),
        }
    }

    pub fn apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()> {
        self.apply_prepared(self.prepare_delta(batch)?);
        Ok(())
    }

    fn prepare_delta(&self, batch: &ArrowZSetBatch) -> Result<ZSet<RowTuple>> {
        let filtered = match &self.predicate {
            Some(p) => batch.filter_by_predicate(p)?,
            None => batch.clone(),
        };
        match &self.projection {
            Some(cols) => filtered.project(cols)?.to_zset(),
            None => filtered.to_zset(),
        }
    }

    fn apply_prepared(&self, delta: ZSet<RowTuple>) {
        if delta.is_zero() {
            return;
        }
        let mut st = self.inner.write().unwrap();
        st.last_delta = st.op.step(&delta);
        st.steps += 1;
    }

    pub fn snapshot(&self) -> ZSet<RowTuple> {
        self.inner.read().unwrap().op.current_distinct()
    }

    pub fn last_delta(&self) -> ZSet<RowTuple> {
        self.inner.read().unwrap().last_delta.clone()
    }

    pub fn steps(&self) -> u64 {
        self.inner.read().unwrap().steps
    }
}

/// Live DBSP Incremental Group-By / Aggregation Materialized View.
pub struct GroupByView {
    pub name: String,
    pub table_id: TableId,
    pub predicate: Option<ColumnPredicate>,
    pub group_cols: Vec<usize>,
    pub specs: Vec<AggSpec>,
    inner: RwLock<GroupByViewState>,
}

struct GroupByViewState {
    op: IncrementalGroupBy,
    last_delta: ZSet<(RowTuple, Vec<AggValue>)>,
    steps: u64,
}

impl GroupByView {
    pub fn new(
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        group_cols: Vec<usize>,
        specs: Vec<AggSpec>,
    ) -> Self {
        Self {
            name: name.into(),
            table_id,
            predicate,
            group_cols: group_cols.clone(),
            specs: specs.clone(),
            inner: RwLock::new(GroupByViewState {
                op: IncrementalGroupBy::new(group_cols, specs),
                last_delta: ZSet::new(),
                steps: 0,
            }),
        }
    }

    pub fn apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()> {
        self.apply_prepared(self.prepare_delta(batch)?);
        Ok(())
    }

    fn prepare_delta(&self, batch: &ArrowZSetBatch) -> Result<ZSet<RowTuple>> {
        match &self.predicate {
            Some(p) => batch.filter_by_predicate(p)?.to_zset(),
            None => batch.to_zset(),
        }
    }

    fn apply_prepared(&self, delta: ZSet<RowTuple>) {
        if delta.is_zero() {
            return;
        }
        let mut st = self.inner.write().unwrap();
        st.last_delta = st.op.step(&delta);
        st.steps += 1;
    }

    pub fn snapshot(&self) -> BTreeMap<RowTuple, Vec<AggValue>> {
        self.inner.read().unwrap().op.snapshot()
    }

    pub fn last_delta(&self) -> ZSet<(RowTuple, Vec<AggValue>)> {
        self.inner.read().unwrap().last_delta.clone()
    }

    pub fn steps(&self) -> u64 {
        self.inner.read().unwrap().steps
    }
}

/// Live DBSP Incremental Equi-Join Materialized View across two tables.
pub struct JoinView {
    pub name: String,
    pub left_table_id: TableId,
    pub left_key_col: usize,
    pub right_table_id: TableId,
    pub right_key_col: usize,
    inner: RwLock<JoinViewState>,
}

type JoinInput = IndexedZSet<OrdValue, RowTuple>;

struct JoinViewState {
    op: IncrementalJoin<OrdValue, RowTuple, RowTuple>,
    materialized: ZSet<(OrdValue, RowTuple, RowTuple)>,
    last_delta: ZSet<(OrdValue, RowTuple, RowTuple)>,
    steps: u64,
}

impl JoinView {
    pub fn new(
        name: impl Into<String>,
        left_table_id: TableId,
        left_key_col: usize,
        right_table_id: TableId,
        right_key_col: usize,
    ) -> Self {
        Self {
            name: name.into(),
            left_table_id,
            left_key_col,
            right_table_id,
            right_key_col,
            inner: RwLock::new(JoinViewState {
                op: IncrementalJoin::new(),
                materialized: ZSet::new(),
                last_delta: ZSet::new(),
                steps: 0,
            }),
        }
    }

    pub fn apply_deltas(
        &self,
        left_batch: Option<&ArrowZSetBatch>,
        right_batch: Option<&ArrowZSetBatch>,
    ) -> Result<()> {
        let (left, right) = self.prepare_deltas(left_batch, right_batch)?;
        self.apply_prepared(left, right);
        Ok(())
    }

    fn prepare_deltas(
        &self,
        left_batch: Option<&ArrowZSetBatch>,
        right_batch: Option<&ArrowZSetBatch>,
    ) -> Result<(JoinInput, JoinInput)> {
        let d_left = match left_batch {
            Some(b) if !b.is_empty() => b.to_indexed_zset(self.left_key_col)?,
            _ => IndexedZSet::new(),
        };
        let d_right = match right_batch {
            Some(b) if !b.is_empty() => b.to_indexed_zset(self.right_key_col)?,
            _ => IndexedZSet::new(),
        };
        Ok((d_left, d_right))
    }

    fn apply_prepared(&self, d_left: JoinInput, d_right: JoinInput) {
        if d_left.is_zero() && d_right.is_zero() {
            return;
        }
        let mut st = self.inner.write().unwrap();
        let out_delta = st.op.step(&d_left, &d_right);
        st.materialized.add_assign(&out_delta);
        st.last_delta = out_delta;
        st.steps += 1;
    }

    pub fn snapshot(&self) -> ZSet<(OrdValue, RowTuple, RowTuple)> {
        self.inner.read().unwrap().materialized.clone()
    }

    pub fn last_delta(&self) -> ZSet<(OrdValue, RowTuple, RowTuple)> {
        self.inner.read().unwrap().last_delta.clone()
    }

    pub fn steps(&self) -> u64 {
        self.inner.read().unwrap().steps
    }
}

/// Registry owned by `Database` that dispatches committed transaction `ArrowZSetBatch` deltas
/// to all registered DBSP materialized views in commit order.
#[derive(Default)]
pub struct ViewRegistry {
    inner: RwLock<ViewRegistryInner>,
}

#[derive(Default)]
struct ViewRegistryInner {
    distinct_views: Vec<Arc<DistinctView>>,
    group_by_views: Vec<Arc<GroupByView>>,
    join_views: Vec<Arc<JoinView>>,
    sql_column_names: HashMap<String, Vec<String>>,
}

pub(crate) enum PreparedViewDelta {
    Distinct(Arc<DistinctView>, ZSet<RowTuple>),
    GroupBy(Arc<GroupByView>, ZSet<RowTuple>),
    Join(Arc<JoinView>, JoinInput, JoinInput),
}

impl PreparedViewDelta {
    pub(crate) fn apply(self) {
        match self {
            Self::Distinct(view, delta) => view.apply_prepared(delta),
            Self::GroupBy(view, delta) => view.apply_prepared(delta),
            Self::Join(view, left, right) => view.apply_prepared(left, right),
        }
    }
}

/// Handle to any registered DBSP materialized view.
#[derive(Clone)]
pub enum RegisteredView {
    Distinct(Arc<DistinctView>),
    GroupBy(Arc<GroupByView>),
    Join(Arc<JoinView>),
}

impl RegisteredView {
    pub fn name(&self) -> &str {
        match self {
            RegisteredView::Distinct(v) => &v.name,
            RegisteredView::GroupBy(v) => &v.name,
            RegisteredView::Join(v) => &v.name,
        }
    }
}

impl ViewRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_distinct(&self, view: Arc<DistinctView>) {
        self.inner.write().unwrap().distinct_views.push(view);
    }

    pub fn register_group_by(&self, view: Arc<GroupByView>) {
        self.inner.write().unwrap().group_by_views.push(view);
    }

    pub fn register_join(&self, view: Arc<JoinView>) {
        self.inner.write().unwrap().join_views.push(view);
    }

    pub fn get_view(&self, name: &str) -> Option<RegisteredView> {
        let guard = self.inner.read().unwrap();
        if let Some(v) = guard.distinct_views.iter().find(|v| v.name == name) {
            return Some(RegisteredView::Distinct(Arc::clone(v)));
        }
        if let Some(v) = guard.group_by_views.iter().find(|v| v.name == name) {
            return Some(RegisteredView::GroupBy(Arc::clone(v)));
        }
        if let Some(v) = guard.join_views.iter().find(|v| v.name == name) {
            return Some(RegisteredView::Join(Arc::clone(v)));
        }
        None
    }

    pub fn list_views(&self) -> Vec<String> {
        let guard = self.inner.read().unwrap();
        let mut names: Vec<String> = guard
            .distinct_views
            .iter()
            .map(|v| v.name.clone())
            .chain(guard.group_by_views.iter().map(|v| v.name.clone()))
            .chain(guard.join_views.iter().map(|v| v.name.clone()))
            .collect();
        names.sort();
        names
    }

    pub fn drop_view(&self, name: &str) -> bool {
        let mut guard = self.inner.write().unwrap();
        let before =
            guard.distinct_views.len() + guard.group_by_views.len() + guard.join_views.len();
        guard.distinct_views.retain(|v| v.name != name);
        guard.group_by_views.retain(|v| v.name != name);
        guard.join_views.retain(|v| v.name != name);
        guard.sql_column_names.remove(name);
        let after =
            guard.distinct_views.len() + guard.group_by_views.len() + guard.join_views.len();
        after < before
    }

    pub fn set_sql_column_names(&self, name: impl Into<String>, cols: Vec<String>) {
        self.inner
            .write()
            .unwrap()
            .sql_column_names
            .insert(name.into(), cols);
    }

    pub fn sql_column_names(&self, name: &str) -> Option<Vec<String>> {
        self.inner
            .read()
            .unwrap()
            .sql_column_names
            .get(name)
            .cloned()
    }

    pub fn has_views_for_table(&self, table_id: TableId) -> bool {
        let guard = self.inner.read().unwrap();
        guard.distinct_views.iter().any(|v| v.table_id == table_id)
            || guard.group_by_views.iter().any(|v| v.table_id == table_id)
            || guard
                .join_views
                .iter()
                .any(|v| v.left_table_id == table_id || v.right_table_id == table_id)
    }

    /// Dispatch a committed transaction's per-table deltas to all subscribed views.
    pub fn dispatch_commit_deltas(&self, deltas: &HashMap<TableId, ArrowZSetBatch>) -> Result<()> {
        for delta in self.prepare_commit_deltas(deltas)? {
            delta.apply();
        }
        Ok(())
    }

    /// Run fallible conversions before publishing a transaction or changing a view.
    pub(crate) fn prepare_commit_deltas(
        &self,
        deltas: &HashMap<TableId, ArrowZSetBatch>,
    ) -> Result<Vec<PreparedViewDelta>> {
        let mut prepared = Vec::new();
        if deltas.is_empty() {
            return Ok(prepared);
        }

        let guard = self.inner.read().unwrap();
        for view in &guard.distinct_views {
            if let Some(batch) = deltas.get(&view.table_id) {
                prepared.push(PreparedViewDelta::Distinct(
                    Arc::clone(view),
                    view.prepare_delta(batch)?,
                ));
            }
        }
        for view in &guard.group_by_views {
            if let Some(batch) = deltas.get(&view.table_id) {
                prepared.push(PreparedViewDelta::GroupBy(
                    Arc::clone(view),
                    view.prepare_delta(batch)?,
                ));
            }
        }
        for view in &guard.join_views {
            let left = deltas.get(&view.left_table_id);
            let right = deltas.get(&view.right_table_id);
            if left.is_some() || right.is_some() {
                let (left, right) = view.prepare_deltas(left, right)?;
                prepared.push(PreparedViewDelta::Join(Arc::clone(view), left, right));
            }
        }
        Ok(prepared)
    }
}
