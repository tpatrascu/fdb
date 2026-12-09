//! Live DBSP `MaterializedView`s subscribed to transactional `ArrowZSetBatch` commit streams.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};

use arrow_buffer::i256;

use crate::dbsp::AbelianGroup;
use crate::dbsp::operator::{
    AggSpec, AggValue, IncrementalDistinct, IncrementalGroupBy, IncrementalJoin,
    PreparedGroupByStep,
};
use crate::dbsp::zset::{ArrowZSetBatch, IndexedZSet, ZSet, extract_row_tuple};
use crate::error::{Error, Result};
use crate::exec::ColumnPredicate;
use crate::types::{OrdValue, RowTuple, TableId};

// A prepared statement can be passed between sessions and databases.
static NEXT_VIEW_ID: AtomicU64 = AtomicU64::new(1);

/// Live DBSP Incremental Distinct View over a table (with optional Arrow predicate + projection).
pub struct DistinctView {
    pub name: String,
    pub table_id: TableId,
    pub predicate: Option<ColumnPredicate>,
    pub projection: Option<Vec<usize>>,
    pub(crate) full_projection: Option<Vec<usize>>,
    pub(crate) sql_column_names: Option<Vec<String>>,
    registration_id: u64,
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
            full_projection: None,
            sql_column_names: None,
            registration_id: NEXT_VIEW_ID.fetch_add(1, Ordering::Relaxed),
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

    fn prepare_delta(&self, batch: &ArrowZSetBatch) -> Result<BTreeMap<RowTuple, i128>> {
        if batch.num_rows() != batch.weights.values().len() {
            return Err(Error::InvalidSchema(
                "distinct batch and weights have different lengths".into(),
            ));
        }
        let filtered = match &self.predicate {
            Some(p) => batch.filter_by_predicate(p)?,
            None => batch.clone(),
        };
        let projected = match self.bound_projection() {
            Some(cols)
                if self.projection.is_some() || cols.len() != filtered.batch.num_columns() =>
            {
                filtered.project(cols)?
            }
            _ => filtered,
        };
        let mut rows = BTreeMap::new();
        for (index, &weight) in projected.weights.values().iter().enumerate() {
            if weight != 0 {
                let row = extract_row_tuple(&projected.batch, index)?;
                *rows.entry(row).or_insert(0) += i128::from(weight);
            }
        }
        rows.retain(|_, weight| *weight != 0);
        Ok(rows)
    }

    pub(crate) fn bound_projection(&self) -> Option<&[usize]> {
        self.projection
            .as_deref()
            .or(self.full_projection.as_deref())
    }

    fn apply_prepared(&self, delta: BTreeMap<RowTuple, i128>) {
        if delta.is_empty() {
            return;
        }
        let mut st = self.inner.write().unwrap();
        st.last_delta = st
            .op
            .step_weights(delta.iter().map(|(key, &weight)| (key, weight)));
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
    pub(crate) sql_column_names: Option<Vec<String>>,
    registration_id: u64,
    // Lock order: `reservations` -> `inner` (strictly acyclic).
    reservations: Mutex<GroupByReservationState>,
    reservations_cv: Condvar,
    inner: RwLock<GroupByViewState>,
}

struct GroupByReservationState {
    in_flight: usize,
    reserved_pos: Vec<i256>,
    reserved_neg: Vec<i256>,
}

struct GroupByViewState {
    op: IncrementalGroupBy,
    last_delta: ZSet<(RowTuple, Vec<AggValue>)>,
    steps: u64,
}

struct PreparedGroupByViewDelta<'a> {
    view: &'a GroupByView,
    // Excludes competing writers until the validated step applies. Readers can
    // still take the state lock during the WAL sync.
    _reservations: MutexGuard<'a, GroupByReservationState>,
    step: PreparedGroupByStep,
    rows: BTreeMap<RowTuple, i128>,
}

impl PreparedGroupByViewDelta<'_> {
    fn apply(self) {
        let mut state = self.view.inner.write().unwrap();
        state.last_delta = state.op.apply_step(
            self.step,
            self.rows.iter().map(|(row, &weight)| (row, weight)),
        );
        state.steps += 1;
    }
}

/// Lock-free headroom reservation held across WAL group commit `fdatasync` and applied in Stage 3.
struct ReservedGroupByDelta {
    view: Arc<GroupByView>,
    rows: BTreeMap<RowTuple, i128>,
    max_pos: Vec<i256>,
    max_neg: Vec<i256>,
    released: bool,
}

impl ReservedGroupByDelta {
    fn release_locked(
        res: &mut GroupByReservationState,
        max_pos: &[i256],
        max_neg: &[i256],
        cv: &Condvar,
    ) {
        for (slot, &delta) in res.reserved_pos.iter_mut().zip(max_pos.iter()) {
            *slot -= delta;
        }
        for (slot, &delta) in res.reserved_neg.iter_mut().zip(max_neg.iter()) {
            *slot -= delta;
        }
        res.in_flight = res.in_flight.saturating_sub(1);
        if res.in_flight == 0 {
            cv.notify_all();
        }
    }

    fn apply(mut self) {
        let mut res = self.view.reservations.lock().unwrap();
        {
            let mut state = self.view.inner.write().unwrap();
            let prepared = state
                .op
                .prepare_step(self.rows.iter().map(|(row, &weight)| (row, weight)))
                .expect("reserved group-by headroom guarantees valid output");
            state.last_delta = state.op.apply_step(
                prepared,
                self.rows.iter().map(|(row, &weight)| (row, weight)),
            );
            state.steps += 1;
        }
        Self::release_locked(
            &mut res,
            &self.max_pos,
            &self.max_neg,
            &self.view.reservations_cv,
        );
        self.released = true;
    }
}

impl Drop for ReservedGroupByDelta {
    fn drop(&mut self) {
        if !self.released
            && let Ok(mut res) = self.view.reservations.lock()
        {
            Self::release_locked(
                &mut res,
                &self.max_pos,
                &self.max_neg,
                &self.view.reservations_cv,
            );
            self.released = true;
        }
    }
}

enum GroupByReserveOutcome {
    Empty,
    Reserved(ReservedGroupByDelta),
    NeedsExactFallback,
}

impl GroupByView {
    pub fn new(
        name: impl Into<String>,
        table_id: TableId,
        predicate: Option<ColumnPredicate>,
        group_cols: Vec<usize>,
        specs: Vec<AggSpec>,
    ) -> Self {
        let checked_len = IncrementalGroupBy::checked_spec_count(&specs);
        Self {
            name: name.into(),
            table_id,
            predicate,
            group_cols: group_cols.clone(),
            specs: specs.clone(),
            sql_column_names: None,
            registration_id: NEXT_VIEW_ID.fetch_add(1, Ordering::Relaxed),
            reservations: Mutex::new(GroupByReservationState {
                in_flight: 0,
                reserved_pos: vec![i256::ZERO; checked_len],
                reserved_neg: vec![i256::ZERO; checked_len],
            }),
            reservations_cv: Condvar::new(),
            inner: RwLock::new(GroupByViewState {
                op: IncrementalGroupBy::new(group_cols, specs),
                last_delta: ZSet::new(),
                steps: 0,
            }),
        }
    }

    pub fn apply_delta(&self, batch: &ArrowZSetBatch) -> Result<()> {
        self.apply_batches(std::slice::from_ref(batch))
    }

    pub(crate) fn apply_batches(&self, batches: &[ArrowZSetBatch]) -> Result<()> {
        if let Some(prepared) = self.prepare_batches(batches)? {
            prepared.apply();
        }
        Ok(())
    }

    fn extract_rows(&self, batches: &[ArrowZSetBatch]) -> Result<BTreeMap<RowTuple, i128>> {
        let mut rows = BTreeMap::new();
        for batch in batches {
            if batch.num_rows() != batch.weights.values().len() {
                return Err(Error::InvalidSchema(
                    "group-by batch and weights have different lengths".into(),
                ));
            }
            let filtered = match &self.predicate {
                Some(predicate) => batch.filter_by_predicate(predicate)?,
                None => batch.clone(),
            };
            for (index, &weight) in filtered.weights.values().iter().enumerate() {
                if weight != 0 {
                    let row = extract_row_tuple(&filtered.batch, index)?;
                    *rows.entry(row).or_insert(0) += i128::from(weight);
                }
            }
        }
        rows.retain(|_, weight| *weight != 0);
        Ok(rows)
    }

    fn prepare_batches(
        &self,
        batches: &[ArrowZSetBatch],
    ) -> Result<Option<PreparedGroupByViewDelta<'_>>> {
        let rows = self.extract_rows(batches)?;
        if rows.is_empty() {
            return Ok(None);
        }

        // Wait for any lock-free group-commit headroom reservations on this view to finish
        // before locking `inner` so validated inputs and published state remain paired.
        let mut res = self.reservations.lock().unwrap();
        while res.in_flight > 0 {
            res = self.reservations_cv.wait(res).unwrap();
        }
        let step = self
            .inner
            .read()
            .unwrap()
            .op
            .prepare_step(rows.iter().map(|(row, &weight)| (row, weight)))?;
        Ok(Some(PreparedGroupByViewDelta {
            view: self,
            _reservations: res,
            step,
            rows,
        }))
    }

    fn try_reserve_for_group_commit(
        self: &Arc<Self>,
        batches: &[ArrowZSetBatch],
    ) -> Result<GroupByReserveOutcome> {
        let rows = self.extract_rows(batches)?;
        if rows.is_empty() {
            return Ok(GroupByReserveOutcome::Empty);
        }
        let bounds = IncrementalGroupBy::compute_checked_bounds(
            &self.group_cols,
            &self.specs,
            rows.iter().map(|(row, &weight)| (row, weight)),
        )?;

        let mut res = self.reservations.lock().unwrap();
        let state = self.inner.read().unwrap();
        if !state
            .op
            .can_reserve_checked(&bounds, &res.reserved_pos, &res.reserved_neg)
        {
            return Ok(GroupByReserveOutcome::NeedsExactFallback);
        }
        let mut next_pos = Vec::with_capacity(res.reserved_pos.len());
        let mut next_neg = Vec::with_capacity(res.reserved_neg.len());
        for (&cur, &delta) in res.reserved_pos.iter().zip(bounds.max_pos.iter()) {
            let Some(sum) = cur.checked_add(delta) else {
                return Ok(GroupByReserveOutcome::NeedsExactFallback);
            };
            next_pos.push(sum);
        }
        for (&cur, &delta) in res.reserved_neg.iter().zip(bounds.max_neg.iter()) {
            let Some(sum) = cur.checked_add(delta) else {
                return Ok(GroupByReserveOutcome::NeedsExactFallback);
            };
            next_neg.push(sum);
        }
        res.reserved_pos = next_pos;
        res.reserved_neg = next_neg;
        res.in_flight += 1;
        drop(state);
        drop(res);

        Ok(GroupByReserveOutcome::Reserved(ReservedGroupByDelta {
            view: Arc::clone(self),
            rows,
            max_pos: bounds.max_pos,
            max_neg: bounds.max_neg,
            released: false,
        }))
    }

    pub fn snapshot(&self) -> BTreeMap<RowTuple, Vec<AggValue>> {
        self.inner.read().unwrap().op.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn in_flight_reservations(&self) -> usize {
        self.reservations.lock().unwrap().in_flight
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
    pub(crate) source_projections: Option<[Vec<usize>; 2]>,
    pub(crate) sql_column_names: Option<Vec<String>>,
    pub(crate) map_key: Option<JoinKeyTransform>,
    registration_id: u64,
    // As with GroupByView, all state writers take the reservation lock first.
    reservations: Mutex<JoinReservations>,
    reservations_cv: Condvar,
    inner: RwLock<JoinViewState>,
}

type JoinInput = IndexedZSet<OrdValue, RowTuple>;
type JoinRow = (OrdValue, RowTuple, RowTuple);
pub(crate) type JoinKeyTransform = fn(OrdValue) -> Result<Option<OrdValue>>;

#[derive(Default)]
struct JoinReservations {
    current: [u128; 2],
    pending: [u128; 2],
    in_flight: usize,
}

struct JoinViewState {
    op: IncrementalJoin<OrdValue, RowTuple, RowTuple>,
    materialized: ZSet<JoinRow>,
    last_delta: ZSet<JoinRow>,
    steps: u64,
}

impl JoinViewState {
    fn projected_weights(&self, deltas: &[JoinInput; 2], current: [u128; 2]) -> Result<[u128; 2]> {
        let mut projected = current;
        for (side, input) in [self.op.left_state(), self.op.right_state()]
            .into_iter()
            .enumerate()
        {
            for (key, rows) in deltas[side].iter_groups() {
                let old_rows = input.get_group(key);
                for (row, weight) in rows.iter() {
                    let old = old_rows.map_or(0, |rows| rows.weight(row));
                    let new = old
                        .checked_add(weight)
                        .ok_or_else(|| Error::SqlExec("join input weight overflow".into()))?;
                    projected[side] -= u128::from(old.unsigned_abs());
                    projected[side] += u128::from(new.unsigned_abs());
                }
            }
        }
        Ok(projected)
    }

    fn checked_delta(&self, [left, right]: &[JoinInput; 2]) -> Result<ZSet<JoinRow>> {
        // Check the final products and the delta separately. The three bilinear
        // terms can exceed i64 and cancel even when both exposed weights fit.
        let mut wide = BTreeMap::new();
        for (left, right) in [
            (left, right),
            (left, self.op.right_state()),
            (self.op.left_state(), right),
        ] {
            for (key, left_rows) in left.iter_groups() {
                if let Some(right_rows) = right.get_group(key) {
                    for (left_row, left_weight) in left_rows.iter() {
                        for (right_row, right_weight) in right_rows.iter() {
                            *wide
                                .entry((key.clone(), left_row.clone(), right_row.clone()))
                                .or_insert(i256::ZERO) +=
                                i256::from(left_weight) * i256::from(right_weight);
                        }
                    }
                }
            }
        }
        let mut delta = ZSet::new();
        for (row, weight) in wide {
            let weight = weight
                .to_i128()
                .and_then(|w| i64::try_from(w).ok())
                .ok_or_else(|| Error::SqlExec("join output delta weight overflow".into()))?;
            self.materialized
                .weight(&row)
                .checked_add(weight)
                .ok_or_else(|| Error::SqlExec("join output weight overflow".into()))?;
            delta.insert(row, weight);
        }
        Ok(delta)
    }

    fn apply(&mut self, [left, right]: &[JoinInput; 2], checked: Option<ZSet<JoinRow>>) {
        let delta = if let Some(checked) = checked {
            self.op.apply_inputs(left, right);
            checked
        } else {
            self.op.step(left, right)
        };
        self.materialized.add_assign(&delta);
        self.last_delta = delta;
        self.steps += 1;
    }
}

struct PreparedJoinViewDelta<'a> {
    view: &'a JoinView,
    reservations: MutexGuard<'a, JoinReservations>,
    deltas: [JoinInput; 2],
    projected_weights: [u128; 2],
    checked: Option<ZSet<JoinRow>>,
}

impl PreparedJoinViewDelta<'_> {
    fn apply(mut self) {
        self.view
            .inner
            .write()
            .unwrap()
            .apply(&self.deltas, self.checked);
        self.reservations.current = self.projected_weights;
    }
}

struct ReservedJoinDelta {
    view: Arc<JoinView>,
    deltas: [JoinInput; 2],
    weights: [u128; 2],
}

impl ReservedJoinDelta {
    fn apply(self) {
        let mut reservations = self.view.reservations.lock().unwrap();
        let mut state = self.view.inner.write().unwrap();
        let projected = state
            .projected_weights(&self.deltas, reservations.current)
            .expect("reserved join mass bounds input weights");
        state.apply(&self.deltas, None);
        reservations.current = projected;
    }
}

impl Drop for ReservedJoinDelta {
    fn drop(&mut self) {
        let mut reservations = self
            .view
            .reservations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (pending, weight) in reservations.pending.iter_mut().zip(self.weights) {
            *pending -= weight;
        }
        reservations.in_flight -= 1;
        if reservations.in_flight == 0 {
            self.view.reservations_cv.notify_all();
        }
    }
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
            source_projections: None,
            sql_column_names: None,
            map_key: None,
            registration_id: NEXT_VIEW_ID.fetch_add(1, Ordering::Relaxed),
            reservations: Mutex::default(),
            reservations_cv: Condvar::new(),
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
        self.apply_batches(left_batch, right_batch)
    }

    pub(crate) fn apply_batches<'a>(
        &self,
        left: impl IntoIterator<Item = &'a ArrowZSetBatch>,
        right: impl IntoIterator<Item = &'a ArrowZSetBatch>,
    ) -> Result<()> {
        let deltas = self.prepare_deltas(left, right)?;
        if let Some(prepared) = self.prepare_exact(deltas)? {
            prepared.apply();
        }
        Ok(())
    }

    fn prepare_deltas<'a>(
        &self,
        left: impl IntoIterator<Item = &'a ArrowZSetBatch>,
        right: impl IntoIterator<Item = &'a ArrowZSetBatch>,
    ) -> Result<[JoinInput; 2]> {
        Ok([
            self.prepare_input(left, 0, self.left_key_col)?,
            self.prepare_input(right, 1, self.right_key_col)?,
        ])
    }

    fn prepare_input<'a>(
        &self,
        batches: impl IntoIterator<Item = &'a ArrowZSetBatch>,
        side: usize,
        key_col: usize,
    ) -> Result<JoinInput> {
        let mut rows = BTreeMap::new();
        for batch in batches.into_iter().filter(|batch| !batch.is_empty()) {
            let projected;
            let batch = if let Some(projections) = &self.source_projections
                && let columns = &projections[side]
                && columns.len() != batch.batch.num_columns()
            {
                projected = batch.project(columns)?;
                &projected
            } else {
                batch
            };
            let map_key = self.map_key.unwrap_or(|key| Ok(Some(key)));
            batch.collect_indexed_weights(key_col, map_key, &mut rows)?;
        }
        ArrowZSetBatch::index_weights(rows)
    }

    fn delta_weights(deltas: &[JoinInput; 2]) -> [u128; 2] {
        std::array::from_fn(|side| {
            deltas[side]
                .iter_groups()
                .flat_map(|(_, group)| group.iter())
                .map(|(_, weight)| u128::from(weight.unsigned_abs()))
                .sum()
        })
    }

    fn weights_fit(current: [u128; 2], pending: [u128; 2], weights: [u128; 2]) -> bool {
        let [left, right] =
            std::array::from_fn(|side| current[side] + pending[side] + weights[side]);
        let max = i64::MAX as u128;
        // The product bounds the sum of absolute contributions from all three
        // bilinear terms, for any order in which the current reservations apply.
        left <= max && right <= max && left * right <= max
    }

    fn try_reserve(self: &Arc<Self>, deltas: [JoinInput; 2]) -> Option<ReservedJoinDelta> {
        let weights = Self::delta_weights(&deltas);
        let mut reservations = self.reservations.lock().unwrap();
        if !Self::weights_fit(reservations.current, reservations.pending, weights) {
            return None;
        }
        reservations.in_flight += 1;
        for (pending, weight) in reservations.pending.iter_mut().zip(weights) {
            *pending += weight;
        }
        Some(ReservedJoinDelta {
            view: Arc::clone(self),
            deltas,
            weights,
        })
    }

    fn prepare_exact(&self, deltas: [JoinInput; 2]) -> Result<Option<PreparedJoinViewDelta<'_>>> {
        if deltas.iter().all(IndexedZSet::is_empty) {
            return Ok(None);
        }
        let mut reservations = self.reservations.lock().unwrap();
        while reservations.in_flight > 0 {
            reservations = self.reservations_cv.wait(reservations).unwrap();
        }
        let state = self.inner.read().unwrap();
        let projected_weights = state.projected_weights(&deltas, reservations.current)?;
        let checked =
            if Self::weights_fit(reservations.current, [0; 2], Self::delta_weights(&deltas)) {
                None
            } else {
                Some(state.checked_delta(&deltas)?)
            };
        Ok(Some(PreparedJoinViewDelta {
            view: self,
            reservations,
            deltas,
            projected_weights,
            checked,
        }))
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

enum DeferredViewDelta {
    Distinct(Arc<DistinctView>, BTreeMap<RowTuple, i128>),
    GroupBy(ReservedGroupByDelta),
    Join(ReservedJoinDelta),
}

impl DeferredViewDelta {
    fn apply(self) {
        match self {
            Self::Distinct(view, delta) => view.apply_prepared(delta),
            Self::GroupBy(delta) => delta.apply(),
            Self::Join(delta) => delta.apply(),
        }
    }
}

/// Validated, lock-free view deltas carried across WAL group commit `fdatasync` and applied
/// in strict `commit_ts` order during Stage 3 publication.
#[derive(Default)]
pub(crate) struct PreparedGroupCommitViews {
    deltas: Vec<DeferredViewDelta>,
}

impl PreparedGroupCommitViews {
    pub(crate) fn apply(self) {
        for delta in self.deltas {
            delta.apply();
        }
    }
}

enum PreparedViewDelta<'a> {
    Distinct(Arc<DistinctView>, BTreeMap<RowTuple, i128>),
    GroupBy(PreparedGroupByViewDelta<'a>),
    Join(PreparedJoinViewDelta<'a>),
}

impl PreparedViewDelta<'_> {
    fn apply(self) {
        match self {
            Self::Distinct(view, delta) => view.apply_prepared(delta),
            Self::GroupBy(delta) => delta.apply(),
            Self::Join(delta) => delta.apply(),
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

    pub(crate) fn registration_id(&self) -> u64 {
        match self {
            Self::Distinct(v) => v.registration_id,
            Self::GroupBy(v) => v.registration_id,
            Self::Join(v) => v.registration_id,
        }
    }

    pub(crate) fn sql_column_names(&self) -> Option<&[String]> {
        match self {
            Self::Distinct(v) => v.sql_column_names.as_deref(),
            Self::GroupBy(v) => v.sql_column_names.as_deref(),
            Self::Join(v) => v.sql_column_names.as_deref(),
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

    /// Whether *any* view is registered, regardless of source table.
    ///
    /// Used to initialise `Database::delta_recording_armed`: a transaction may only skip
    /// buffering its logical deltas when nothing at all could consume them.
    pub(crate) fn has_any_views(&self) -> bool {
        let guard = self.inner.read().unwrap();
        !guard.distinct_views.is_empty()
            || !guard.group_by_views.is_empty()
            || !guard.join_views.is_empty()
    }

    pub(crate) fn has_views_for_any(&self, tables: impl IntoIterator<Item = TableId>) -> bool {
        let guard = self.inner.read().unwrap();
        if guard.distinct_views.is_empty()
            && guard.group_by_views.is_empty()
            && guard.join_views.is_empty()
        {
            return false;
        }
        for table_id in tables {
            if guard.distinct_views.iter().any(|v| v.table_id == table_id)
                || guard.group_by_views.iter().any(|v| v.table_id == table_id)
                || guard
                    .join_views
                    .iter()
                    .any(|v| v.left_table_id == table_id || v.right_table_id == table_id)
            {
                return true;
            }
        }
        false
    }

    /// Validate and reserve all view deltas without holding view locks across WAL `fdatasync`.
    ///
    /// Returns:
    /// - `Ok(Some(prepared))` when all subscribed views passed validation and (for `GroupByView`)
    ///   have safe `i64` headroom for concurrent group commit.
    /// - `Ok(None)` when at least one `GroupByView` is near `i64::MIN`/`i64::MAX` and requires
    ///   the serialized exact-validation fallback (`commit_deltas`).
    pub(crate) fn prepare_for_group_commit(
        &self,
        deltas: &HashMap<TableId, ArrowZSetBatch>,
    ) -> Result<Option<PreparedGroupCommitViews>> {
        if deltas.is_empty() {
            return Ok(Some(PreparedGroupCommitViews::default()));
        }

        // Snapshot subscribed Arc handles briefly under `inner.read()` so no registry lock is
        // held during delta conversion or headroom reservation.
        let (distinct_views, mut group_by_views, mut join_views) = {
            let guard = self.inner.read().unwrap();
            let distinct: Vec<Arc<DistinctView>> = guard
                .distinct_views
                .iter()
                .filter(|v| deltas.contains_key(&v.table_id))
                .cloned()
                .collect();
            let group_by: Vec<Arc<GroupByView>> = guard
                .group_by_views
                .iter()
                .filter(|v| deltas.contains_key(&v.table_id))
                .cloned()
                .collect();
            let joins: Vec<Arc<JoinView>> = guard
                .join_views
                .iter()
                .filter(|v| {
                    deltas.contains_key(&v.left_table_id) || deltas.contains_key(&v.right_table_id)
                })
                .cloned()
                .collect();
            (distinct, group_by, joins)
        };

        if distinct_views.is_empty() && group_by_views.is_empty() && join_views.is_empty() {
            return Ok(Some(PreparedGroupCommitViews::default()));
        }

        let mut prepared =
            Vec::with_capacity(distinct_views.len() + group_by_views.len() + join_views.len());

        for view in distinct_views {
            if let Some(batch) = deltas.get(&view.table_id) {
                prepared.push(DeferredViewDelta::Distinct(
                    Arc::clone(&view),
                    view.prepare_delta(batch)?,
                ));
            }
        }

        // Acquire optimistic reservations in canonical `Arc::as_ptr` order and deduplicate shared
        // native handles, matching `commit_deltas`.
        group_by_views.sort_unstable_by_key(Arc::as_ptr);
        group_by_views.dedup_by_key(|v| Arc::as_ptr(v));
        for view in group_by_views {
            if let Some(batch) = deltas.get(&view.table_id) {
                match view.try_reserve_for_group_commit(std::slice::from_ref(batch))? {
                    GroupByReserveOutcome::Empty => {}
                    GroupByReserveOutcome::Reserved(reserved) => {
                        prepared.push(DeferredViewDelta::GroupBy(reserved));
                    }
                    GroupByReserveOutcome::NeedsExactFallback => {
                        // Dropping `prepared` automatically releases any earlier reservations.
                        return Ok(None);
                    }
                }
            }
        }

        join_views.sort_unstable_by_key(Arc::as_ptr);
        join_views.dedup_by_key(|view| Arc::as_ptr(view));
        for view in join_views {
            let left = deltas.get(&view.left_table_id);
            let right = deltas.get(&view.right_table_id);
            if left.is_some() || right.is_some() {
                let inputs = view.prepare_deltas(left, right)?;
                if inputs.iter().all(IndexedZSet::is_empty) {
                    continue;
                }
                let Some(reserved) = view.try_reserve(inputs) else {
                    return Ok(None);
                };
                prepared.push(DeferredViewDelta::Join(reserved));
            }
        }

        Ok(Some(PreparedGroupCommitViews { deltas: prepared }))
    }

    /// Dispatch a committed transaction's per-table deltas to all subscribed views.
    pub fn dispatch_commit_deltas(&self, deltas: &HashMap<TableId, ArrowZSetBatch>) -> Result<()> {
        self.commit_deltas(deltas, || Ok(()))
    }

    /// Validate view work before committing, then publish the prepared changes on success.
    pub(crate) fn commit_deltas<T>(
        &self,
        deltas: &HashMap<TableId, ArrowZSetBatch>,
        commit: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.commit_deltas_with_publish(deltas, |apply_views| {
            let result = commit()?;
            apply_views();
            Ok(result)
        })
    }

    /// Validate view work before committing and hand the infallible apply closure to `commit`
    /// so Stage 3 publication can apply views while holding the publish sequencer lock.
    /// The registry read guard keeps subscriptions stable. Exact group-by preparation drains
    /// optimistic reservations first, so an earlier publish slot cannot need a reservation
    /// lock held by this batch. The state lock itself is only taken during prepare and apply.
    pub(crate) fn commit_deltas_with_publish<T>(
        &self,
        deltas: &HashMap<TableId, ArrowZSetBatch>,
        commit: impl FnOnce(Box<dyn FnOnce() + '_>) -> Result<T>,
    ) -> Result<T> {
        if deltas.is_empty() {
            return commit(Box::new(|| {}));
        }
        let guard = self.inner.read().unwrap();
        let mut prepared = Vec::new();
        for view in &guard.distinct_views {
            if let Some(batch) = deltas.get(&view.table_id) {
                prepared.push(PreparedViewDelta::Distinct(
                    Arc::clone(view),
                    view.prepare_delta(batch)?,
                ));
            }
        }
        let mut groups = guard
            .group_by_views
            .iter()
            .filter_map(|view| {
                let batch = deltas.get(&view.table_id)?;
                Some((view, batch))
            })
            .collect::<Vec<_>>();
        // Registries can share native view handles. Take their write locks in a consistent
        // order and prepare a shared view only once per commit.
        groups.sort_unstable_by_key(|(view, _)| Arc::as_ptr(view));
        groups.dedup_by_key(|(view, _)| Arc::as_ptr(view));
        for (view, batch) in groups {
            if let Some(delta) = view.prepare_batches(std::slice::from_ref(batch))? {
                prepared.push(PreparedViewDelta::GroupBy(delta));
            }
        }
        let mut joins = guard.join_views.iter().collect::<Vec<_>>();
        joins.sort_unstable_by_key(|view| Arc::as_ptr(view));
        joins.dedup_by_key(|view| Arc::as_ptr(view));
        for view in joins {
            let left = deltas.get(&view.left_table_id);
            let right = deltas.get(&view.right_table_id);
            if left.is_some() || right.is_some() {
                let inputs = view.prepare_deltas(left, right)?;
                if let Some(delta) = view.prepare_exact(inputs)? {
                    prepared.push(PreparedViewDelta::Join(delta));
                }
            }
        }
        commit(Box::new(move || {
            for delta in prepared {
                delta.apply();
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;

    fn ord(value: i64) -> OrdValue {
        OrdValue(Value::Int64(value))
    }

    fn join_state() -> JoinViewState {
        JoinViewState {
            op: IncrementalJoin::new(),
            materialized: ZSet::new(),
            last_delta: ZSet::new(),
            steps: 0,
        }
    }

    fn side(key: i64, value: i64, weight: i64) -> JoinInput {
        let mut input = IndexedZSet::new();
        input.insert(ord(key), vec![ord(value)], weight);
        input
    }

    /// `checked_delta` only runs when the reservation bound says the bilinear terms
    /// may leave `i64`, which +-1 Z-set weights from the public write path can never
    /// do. Drive it directly so both of its adjacent guards are exercised.
    #[test]
    fn join_checked_delta_rejects_a_step_weight_outside_i64() {
        let state = join_state();
        // i64::MAX * 2 is a representable i128 but not a representable i64 weight.
        match state.checked_delta(&[side(1, 10, i64::MAX), side(1, 20, 2)]) {
            Err(Error::SqlExec(message)) => {
                assert_eq!(message, "join output delta weight overflow");
            }
            other => panic!("expected a delta weight overflow, got {other:?}"),
        }
        // One less on each side and the same product is publishable.
        let delta = state
            .checked_delta(&[side(1, 10, i64::MAX), side(1, 20, 1)])
            .unwrap();
        assert_eq!(
            delta.weight(&(ord(1), vec![ord(10)], vec![ord(20)])),
            i64::MAX
        );
    }

    #[test]
    fn join_checked_delta_rejects_a_materialized_weight_outside_i64() {
        let mut state = join_state();
        let joined = (ord(1), vec![ord(10)], vec![ord(20)]);
        // The right side already holds the match and the published join weight is
        // already at the ceiling, so a perfectly representable +1 delta still
        // pushes the materialized total out of i64.
        state.op.apply_inputs(&IndexedZSet::new(), &side(1, 20, 1));
        state.materialized.insert(joined.clone(), i64::MAX);
        match state.checked_delta(&[side(1, 10, 1), IndexedZSet::new()]) {
            Err(Error::SqlExec(message)) => assert_eq!(message, "join output weight overflow"),
            other => panic!("expected a materialized weight overflow, got {other:?}"),
        }

        // One below the ceiling the same step is accepted, so the guard keys off
        // the sum and not merely off the presence of a large weight.
        state.materialized.insert(joined.clone(), -1);
        let delta = state
            .checked_delta(&[side(1, 10, 1), IndexedZSet::new()])
            .unwrap();
        assert_eq!(delta.weight(&joined), 1);
    }
}
