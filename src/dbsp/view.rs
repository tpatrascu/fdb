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
        let filtered = match &self.predicate {
            Some(p) => batch.filter_by_predicate(p)?,
            None => batch.clone(),
        };
        let projected = match &self.projection {
            Some(cols) => filtered.project(cols)?,
            None => filtered,
        };
        if projected.is_empty() {
            return Ok(());
        }
        let z = projected.to_zset()?;
        if z.is_zero() {
            return Ok(());
        }
        let mut st = self.inner.write().unwrap();
        let out_delta = st.op.step(&z);
        st.last_delta = out_delta;
        st.steps += 1;
        Ok(())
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
            inner: RwLock::new(GroupByViewState {
                op: IncrementalGroupBy::new(group_cols, specs),
                last_delta: ZSet::new(),
                steps: 0,
            }),
        }
    }

    pub fn apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()> {
        let filtered = match &self.predicate {
            Some(p) => batch.filter_by_predicate(p)?,
            None => batch.clone(),
        };
        if filtered.is_empty() {
            return Ok(());
        }
        let z = filtered.to_zset()?;
        if z.is_zero() {
            return Ok(());
        }
        let mut st = self.inner.write().unwrap();
        let out_delta = st.op.step(&z);
        st.last_delta = out_delta;
        st.steps += 1;
        Ok(())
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
        let d_left = match left_batch {
            Some(b) if !b.is_empty() => b.to_indexed_zset(self.left_key_col)?,
            _ => IndexedZSet::new(),
        };
        let d_right = match right_batch {
            Some(b) if !b.is_empty() => b.to_indexed_zset(self.right_key_col)?,
            _ => IndexedZSet::new(),
        };
        if d_left.is_zero() && d_right.is_zero() {
            return Ok(());
        }
        let mut st = self.inner.write().unwrap();
        let out_delta = st.op.step(&d_left, &d_right);
        st.materialized.add_assign(&out_delta);
        st.last_delta = out_delta;
        st.steps += 1;
        Ok(())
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

    /// Dispatch a committed transaction's per-table `ArrowZSetBatch` deltas to all subscribed views.
    pub fn dispatch_commit_deltas(&self, deltas: &HashMap<TableId, ArrowZSetBatch>) -> Result<()> {
        if deltas.is_empty() {
            return Ok(());
        }
        let (distinct_views, group_by_views, join_views) = {
            let guard = self.inner.read().unwrap();
            (
                guard.distinct_views.clone(),
                guard.group_by_views.clone(),
                guard.join_views.clone(),
            )
        };

        for v in &distinct_views {
            if let Some(batch) = deltas.get(&v.table_id) {
                v.apply_delta(batch)?;
            }
        }
        for v in &group_by_views {
            if let Some(batch) = deltas.get(&v.table_id) {
                v.apply_delta(batch)?;
            }
        }
        for v in &join_views {
            let left = deltas.get(&v.left_table_id);
            let right = deltas.get(&v.right_table_id);
            if left.is_some() || right.is_some() {
                v.apply_deltas(left, right)?;
            }
        }
        Ok(())
    }
}
