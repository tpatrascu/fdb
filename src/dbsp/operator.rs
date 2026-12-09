//! Core DBSP stream operators:
//! - Primitive stream operators: `Delay` ($z^{-1}$), `Integrate` ($I$), `Differentiate` ($D$)
//! - Stateless linear operators: `IncrementalFilter`, `IncrementalMap`
//! - Incremental `Distinct`
//! - Bilinear `IncrementalJoin` ($\Delta(A \bowtie B) = \Delta A \bowtie \Delta B + I(A)_{t-1} \bowtie \Delta B + \Delta A \bowtie I(B)_{t-1}$)
//! - Retraction-safe `IncrementalGroupBy` (`Count`, `SumI64`, `SumF64`, `AvgF64`, `Min`, `Max`)

use std::collections::BTreeMap;

use arrow_buffer::i256;

use crate::dbsp::AbelianGroup;
use crate::dbsp::zset::{IndexedZSet, ZSet};
use crate::error::{Error, Result};
use crate::types::{OrdValue, RowTuple, Value};

/// DBSP Delay operator ($z^{-1}$): outputs the previous step's value (starting at `zero`).
#[derive(Debug, Clone)]
pub struct Delay<T: AbelianGroup> {
    prev: T,
}

impl<T: AbelianGroup> Default for Delay<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: AbelianGroup> Delay<T> {
    pub fn new() -> Self {
        Self { prev: T::zero() }
    }

    pub fn step(&mut self, input: T) -> T {
        std::mem::replace(&mut self.prev, input)
    }

    pub fn peek(&self) -> &T {
        &self.prev
    }
}

/// DBSP Integration operator ($I(s)_t = \sum_{i \le t} s_i$).
#[derive(Debug, Clone)]
pub struct Integrate<T: AbelianGroup> {
    acc: T,
}

impl<T: AbelianGroup> Default for Integrate<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: AbelianGroup> Integrate<T> {
    pub fn new() -> Self {
        Self { acc: T::zero() }
    }

    pub fn step(&mut self, delta: &T) -> &T {
        self.acc.add_assign(delta);
        &self.acc
    }

    pub fn state(&self) -> &T {
        &self.acc
    }
}

/// DBSP Differentiation operator ($D(s)_t = s_t - s_{t-1}$).
#[derive(Debug, Clone)]
pub struct Differentiate<T: AbelianGroup> {
    delay: Delay<T>,
}

impl<T: AbelianGroup> Default for Differentiate<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: AbelianGroup> Differentiate<T> {
    pub fn new() -> Self {
        Self {
            delay: Delay::new(),
        }
    }

    pub fn step(&mut self, snapshot: &T) -> T {
        let prev = self.delay.step(snapshot.clone());
        snapshot.sub(&prev)
    }
}

/// Stateless linear incremental filter: $\Delta(\sigma_P(Z)) = \sigma_P(\Delta Z)$.
pub struct IncrementalFilter<K: Ord + Clone, F: Fn(&K) -> bool> {
    pred: F,
    _marker: std::marker::PhantomData<K>,
}

impl<K: Ord + Clone, F: Fn(&K) -> bool> IncrementalFilter<K, F> {
    pub fn new(pred: F) -> Self {
        Self {
            pred,
            _marker: std::marker::PhantomData,
        }
    }

    pub fn step(&self, delta: &ZSet<K>) -> ZSet<K> {
        delta.filter(|k| (self.pred)(k))
    }
}

/// Stateless linear incremental map: $\Delta(\text{map}(f, Z)) = \text{map}(f, \Delta Z)$.
pub struct IncrementalMap<K1: Ord + Clone, K2: Ord + Clone, F: Fn(&K1) -> K2> {
    mapper: F,
    _marker: std::marker::PhantomData<(K1, K2)>,
}

impl<K1: Ord + Clone, K2: Ord + Clone, F: Fn(&K1) -> K2> IncrementalMap<K1, K2, F> {
    pub fn new(mapper: F) -> Self {
        Self {
            mapper,
            _marker: std::marker::PhantomData,
        }
    }

    pub fn step(&self, delta: &ZSet<K1>) -> ZSet<K2> {
        delta.map(|k| (self.mapper)(k))
    }
}

/// DBSP Incremental Distinct operator ($(\text{distinct})^\Delta$).
/// Maintains integrated input multiplicities $I(z)$ and emits exact $\Delta \in \{-1, 0, +1\}$
/// in $O(|\Delta|)$ time whenever a key crosses the $0 \leftrightarrow >0$ boundary.
#[derive(Debug, Clone)]
pub struct IncrementalDistinct<K: Ord + Clone> {
    // Consolidating several physical rows can exceed the public Z-set weight type.
    // DISTINCT only emits the sign transition, so retain the wider input sum here.
    integral: BTreeMap<K, i128>,
}

impl<K: Ord + Clone> Default for IncrementalDistinct<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord + Clone> IncrementalDistinct<K> {
    pub fn new() -> Self {
        Self {
            integral: BTreeMap::new(),
        }
    }

    pub fn step(&mut self, delta: &ZSet<K>) -> ZSet<K> {
        self.step_weights(delta.iter().map(|(key, weight)| (key, i128::from(weight))))
    }

    pub(crate) fn step_weights<'a>(
        &mut self,
        delta: impl IntoIterator<Item = (&'a K, i128)>,
    ) -> ZSet<K>
    where
        K: 'a,
    {
        let mut out_delta = ZSet::new();
        for (k, dw) in delta {
            let old_w = self.integral.get(k).copied().unwrap_or(0);
            let new_w = old_w + dw;
            if new_w == 0 {
                self.integral.remove(k);
            } else {
                self.integral.insert(k.clone(), new_w);
            }
            let old_present = if old_w > 0 { 1 } else { 0 };
            let new_present = if new_w > 0 { 1 } else { 0 };
            let diff = new_present - old_present;
            if diff != 0 {
                out_delta.insert(k.clone(), diff);
            }
        }
        out_delta
    }

    /// Return the current distinct set snapshot (keys with integrated weight > 0, weight = 1).
    pub fn current_distinct(&self) -> ZSet<K> {
        ZSet::from_pairs(
            self.integral
                .iter()
                .filter(|&(_, weight)| *weight > 0)
                .map(|(key, _)| (key.clone(), 1)),
        )
    }
}

/// DBSP Bilinear Incremental Equi-Join operator:
/// $$\Delta(A \bowtie B)_t = (\Delta A_t \bowtie \Delta B_t) + (I(A)_{t-1} \bowtie \Delta B_t) + (\Delta A_t \bowtie I(B)_{t-1})$$
#[derive(Debug, Clone)]
pub struct IncrementalJoin<K: Ord + Clone, V1: Ord + Clone, V2: Ord + Clone> {
    left_integral: IndexedZSet<K, V1>,
    right_integral: IndexedZSet<K, V2>,
}

impl<K: Ord + Clone, V1: Ord + Clone, V2: Ord + Clone> Default for IncrementalJoin<K, V1, V2> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord + Clone, V1: Ord + Clone, V2: Ord + Clone> IncrementalJoin<K, V1, V2> {
    pub fn new() -> Self {
        Self {
            left_integral: IndexedZSet::new(),
            right_integral: IndexedZSet::new(),
        }
    }

    /// Process simultaneous deltas $(\Delta A, \Delta B)$ and emit exact $\Delta(A \bowtie B)$.
    pub fn step(
        &mut self,
        d_left: &IndexedZSet<K, V1>,
        d_right: &IndexedZSet<K, V2>,
    ) -> ZSet<(K, V1, V2)> {
        let mut out = ZSet::new();
        if !d_left.is_empty() && !d_right.is_empty() {
            out.add_assign(&d_left.equi_join(d_right));
        }
        if !self.left_integral.is_empty() && !d_right.is_empty() {
            out.add_assign(&self.left_integral.equi_join(d_right));
        }
        if !d_left.is_empty() && !self.right_integral.is_empty() {
            out.add_assign(&d_left.equi_join(&self.right_integral));
        }
        self.apply_inputs(d_left, d_right);
        out
    }

    pub(crate) fn apply_inputs(&mut self, left: &IndexedZSet<K, V1>, right: &IndexedZSet<K, V2>) {
        self.left_integral.add_assign(left);
        self.right_integral.add_assign(right);
    }

    pub fn left_state(&self) -> &IndexedZSet<K, V1> {
        &self.left_integral
    }

    pub fn right_state(&self) -> &IndexedZSet<K, V2> {
        &self.right_integral
    }
}

/// Aggregate specification for `IncrementalGroupBy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggSpec {
    Count,
    CountNonNull { col: usize },
    SumI64 { col: usize },
    SumF64 { col: usize },
    AvgF64 { col: usize },
    Min { col: usize },
    Max { col: usize },
}

impl AggSpec {
    pub(crate) fn column(&self) -> Option<usize> {
        match *self {
            Self::Count => None,
            Self::CountNonNull { col }
            | Self::SumI64 { col }
            | Self::SumF64 { col }
            | Self::AvgF64 { col }
            | Self::Min { col }
            | Self::Max { col } => Some(col),
        }
    }
}

/// Materialized aggregate output value (totally ordered so it can live in a `ZSet`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum AggValue {
    Count(i64),
    SumI64(i64),
    /// Stored via `OrdValue(Value::Float64(_))` for deterministic `Ord`/`Eq`.
    SumF64(OrdValue),
    AvgF64(Option<OrdValue>),
    Min(Option<OrdValue>),
    Max(Option<OrdValue>),
}

#[derive(Debug, Clone)]
enum AggAcc {
    Count(i128),
    CountNonNull {
        col: usize,
        count: i128,
    },
    SumI64 {
        col: usize,
        sum: i256,
    },
    SumF64 {
        col: usize,
        sum: f64,
    },
    AvgF64 {
        col: usize,
        int_sum: i256,
        float_sum: f64,
        non_null_weight: i128,
    },
    Min {
        col: usize,
        multiset: BTreeMap<OrdValue, i128>,
    },
    Max {
        col: usize,
        multiset: BTreeMap<OrdValue, i128>,
    },
}

impl AggAcc {
    fn from_spec(spec: &AggSpec) -> Self {
        match *spec {
            AggSpec::Count => AggAcc::Count(0),
            AggSpec::CountNonNull { col } => AggAcc::CountNonNull { col, count: 0 },
            AggSpec::SumI64 { col } => AggAcc::SumI64 {
                col,
                sum: i256::ZERO,
            },
            AggSpec::SumF64 { col } => AggAcc::SumF64 { col, sum: 0.0 },
            AggSpec::AvgF64 { col } => AggAcc::AvgF64 {
                col,
                int_sum: i256::ZERO,
                float_sum: 0.0,
                non_null_weight: 0,
            },
            AggSpec::Min { col } => AggAcc::Min {
                col,
                multiset: BTreeMap::new(),
            },
            AggSpec::Max { col } => AggAcc::Max {
                col,
                multiset: BTreeMap::new(),
            },
        }
    }

    fn has_checked_output(&self) -> bool {
        matches!(
            self,
            Self::Count(_) | Self::CountNonNull { .. } | Self::SumI64 { .. }
        )
    }

    fn checked_i256_value(&self) -> Option<i256> {
        match self {
            Self::Count(c) | Self::CountNonNull { count: c, .. } => Some(i256::from_i128(*c)),
            Self::SumI64 { sum, .. } => Some(*sum),
            _ => None,
        }
    }

    fn apply(&mut self, row: &RowTuple, weight: i128) {
        match self {
            AggAcc::Count(c) => *c += weight,
            AggAcc::CountNonNull { col, count } => {
                if !matches!(row[*col].0, Value::Null) {
                    *count += weight;
                }
            }
            AggAcc::SumI64 { col, sum } => match row[*col].0 {
                Value::Int32(v) => *sum += i256::from(v) * i256::from(weight),
                Value::Int64(v) => *sum += i256::from(v) * i256::from(weight),
                _ => {}
            },
            AggAcc::SumF64 { col, sum } => {
                if let Value::Float64(v) = row[*col].0 {
                    *sum += v * (weight as f64);
                } else if let Value::Float32(v) = row[*col].0 {
                    *sum += (v as f64) * (weight as f64);
                } else if let Value::Int64(v) = row[*col].0 {
                    *sum += (v as f64) * (weight as f64);
                }
            }
            AggAcc::AvgF64 {
                col,
                int_sum,
                float_sum,
                non_null_weight,
            } => {
                // Wide signed weights can cancel in the denominator while contributing
                // large integer terms to the numerator.
                match row[*col].0 {
                    Value::Int32(v) => *int_sum += i256::from(v) * i256::from(weight),
                    Value::Int64(v) => *int_sum += i256::from(v) * i256::from(weight),
                    Value::UInt64(v) => *int_sum += i256::from(i128::from(v)) * i256::from(weight),
                    Value::Float32(v) => *float_sum += f64::from(v) * weight as f64,
                    Value::Float64(v) => *float_sum += v * weight as f64,
                    _ => return,
                }
                *non_null_weight += weight;
            }
            AggAcc::Min { col, multiset } | AggAcc::Max { col, multiset } => {
                if !matches!(row[*col].0, Value::Null) {
                    let key = row[*col].clone();
                    let new_w = multiset.get(&key).copied().unwrap_or(0) + weight;
                    if new_w == 0 {
                        multiset.remove(&key);
                    } else {
                        multiset.insert(key, new_w);
                    }
                }
            }
        }
    }

    fn value(&self) -> Result<AggValue> {
        Ok(match self {
            AggAcc::Count(count) | AggAcc::CountNonNull { count, .. } => AggValue::Count(
                i64::try_from(*count).map_err(|_| Error::SqlExec("COUNT overflow".into()))?,
            ),
            AggAcc::SumI64 { sum, .. } => AggValue::SumI64(
                sum.to_i128()
                    .and_then(|sum| i64::try_from(sum).ok())
                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?,
            ),
            AggAcc::SumF64 { sum, .. } => AggValue::SumF64(OrdValue(Value::Float64(*sum))),
            AggAcc::AvgF64 {
                int_sum,
                float_sum,
                non_null_weight,
                ..
            } => {
                if *non_null_weight <= 0 {
                    AggValue::AvgF64(None)
                } else {
                    let int_sum = match int_sum.to_i128() {
                        Some(sum) => sum as f64,
                        None => int_sum
                            .to_string()
                            .parse::<f64>()
                            .expect("a decimal i256 fits in f64"),
                    };
                    AggValue::AvgF64(Some(OrdValue(Value::Float64(
                        (int_sum + *float_sum) / *non_null_weight as f64,
                    ))))
                }
            }
            AggAcc::Min { multiset, .. } => {
                let mn = multiset
                    .iter()
                    .find(|&(_, &w)| w > 0)
                    .map(|(k, _)| k.clone());
                AggValue::Min(mn)
            }
            AggAcc::Max { multiset, .. } => {
                let mx = multiset
                    .iter()
                    .rev()
                    .find(|&(_, &w)| w > 0)
                    .map(|(k, _)| k.clone());
                AggValue::Max(mx)
            }
        })
    }
}

#[derive(Debug, Clone)]
struct GroupEntry {
    total_weight: i128,
    accs: Vec<AggAcc>,
}

impl GroupEntry {
    fn new(specs: &[AggSpec]) -> Self {
        Self {
            total_weight: 0,
            accs: specs.iter().map(AggAcc::from_spec).collect(),
        }
    }

    fn current_values(&self) -> Vec<AggValue> {
        self.accs
            .iter()
            .map(|acc| {
                acc.value()
                    .expect("group outputs were validated before publication")
            })
            .collect()
    }
}

pub(crate) struct PreparedGroupByStep {
    old_outputs: BTreeMap<RowTuple, Option<Vec<AggValue>>>,
}

/// Per-group net deltas and worst-case positive/negative bounds for checked (`COUNT`/`SUM(INT64)`)
/// aggregates, used to safely reserve `i64` headroom during concurrent group commits.
pub(crate) struct GroupByCheckedBounds {
    pub(crate) group_deltas: BTreeMap<RowTuple, Vec<i256>>,
    pub(crate) max_pos: Vec<i256>,
    pub(crate) max_neg: Vec<i256>,
}

/// Retraction-safe DBSP Incremental Group-By / Aggregation operator.
/// Processes only groups touched by `delta` in $O(|\Delta| \log |G|)$ time and emits exact
/// output deltas `(-1, (key, old_agg)) + (+1, (key, new_agg))`.
#[derive(Debug, Clone)]
pub struct IncrementalGroupBy {
    group_cols: Vec<usize>,
    specs: Vec<AggSpec>,
    groups: BTreeMap<RowTuple, GroupEntry>,
}

impl IncrementalGroupBy {
    pub fn new(group_cols: Vec<usize>, specs: Vec<AggSpec>) -> Self {
        Self {
            group_cols,
            specs,
            groups: BTreeMap::new(),
        }
    }

    pub(crate) fn checked_spec_count(specs: &[AggSpec]) -> usize {
        specs
            .iter()
            .filter(|spec| {
                matches!(
                    spec,
                    AggSpec::Count | AggSpec::CountNonNull { .. } | AggSpec::SumI64 { .. }
                )
            })
            .count()
    }

    /// Compute checked-aggregate net deltas per touched group without locking view state.
    pub(crate) fn compute_checked_bounds<'a>(
        group_cols: &[usize],
        specs: &[AggSpec],
        rows: impl Iterator<Item = (&'a RowTuple, i128)>,
    ) -> Result<GroupByCheckedBounds> {
        let last_column = group_cols
            .iter()
            .copied()
            .chain(specs.iter().filter_map(AggSpec::column))
            .max();
        let checked_specs: Vec<&AggSpec> = specs
            .iter()
            .filter(|spec| {
                matches!(
                    spec,
                    AggSpec::Count | AggSpec::CountNonNull { .. } | AggSpec::SumI64 { .. }
                )
            })
            .collect();
        let checked_len = checked_specs.len();
        let mut group_deltas: BTreeMap<RowTuple, Vec<i256>> = BTreeMap::new();

        for (row, weight) in rows {
            if last_column.is_some_and(|index| index >= row.len()) {
                return Err(Error::InvalidSchema("group-by column out of bounds".into()));
            }
            if checked_len == 0 {
                continue;
            }
            let key: RowTuple = group_cols.iter().map(|&c| row[c].clone()).collect();
            let entry = group_deltas
                .entry(key)
                .or_insert_with(|| vec![i256::ZERO; checked_len]);
            for (i, spec) in checked_specs.iter().enumerate() {
                let term = match spec {
                    AggSpec::Count => i256::from_i128(weight),
                    AggSpec::CountNonNull { col } => {
                        if matches!(row[*col].0, Value::Null) {
                            i256::ZERO
                        } else {
                            i256::from_i128(weight)
                        }
                    }
                    AggSpec::SumI64 { col } => match row[*col].0 {
                        Value::Int32(v) => i256::from(v) * i256::from_i128(weight),
                        Value::Int64(v) => i256::from(v) * i256::from_i128(weight),
                        _ => i256::ZERO,
                    },
                    _ => i256::ZERO,
                };
                entry[i] += term;
            }
        }

        let mut max_pos = vec![i256::ZERO; checked_len];
        let mut max_neg = vec![i256::ZERO; checked_len];
        for deltas in group_deltas.values() {
            for (i, &d) in deltas.iter().enumerate() {
                if d > max_pos[i] {
                    max_pos[i] = d;
                }
                if d < max_neg[i] {
                    max_neg[i] = d;
                }
            }
        }

        Ok(GroupByCheckedBounds {
            group_deltas,
            max_pos,
            max_neg,
        })
    }

    /// Return `true` iff every touched group's checked accumulators remain strictly within
    /// `i64::MIN..=i64::MAX` under any subset/ordering of already-reserved in-flight commits
    /// plus `bounds`.
    pub(crate) fn can_reserve_checked(
        &self,
        bounds: &GroupByCheckedBounds,
        reserved_pos: &[i256],
        reserved_neg: &[i256],
    ) -> bool {
        if bounds.max_pos.is_empty() {
            return true;
        }
        let min_i64 = i256::from(i64::MIN);
        let max_i64 = i256::from(i64::MAX);

        for (key, deltas) in &bounds.group_deltas {
            if let Some(group) = self.groups.get(key) {
                let mut checked_idx = 0usize;
                for acc in &group.accs {
                    let Some(cur) = acc.checked_i256_value() else {
                        continue;
                    };
                    let d = deltas[checked_idx];
                    let my_pos = if d > i256::ZERO { d } else { i256::ZERO };
                    let my_neg = if d < i256::ZERO { d } else { i256::ZERO };
                    let Some(hi) = cur
                        .checked_add(reserved_pos[checked_idx])
                        .and_then(|v| v.checked_add(my_pos))
                    else {
                        return false;
                    };
                    let Some(lo) = cur
                        .checked_add(reserved_neg[checked_idx])
                        .and_then(|v| v.checked_add(my_neg))
                    else {
                        return false;
                    };
                    if hi > max_i64 || lo < min_i64 {
                        return false;
                    }
                    checked_idx += 1;
                }
            } else {
                for (i, &d) in deltas.iter().enumerate() {
                    let my_pos = if d > i256::ZERO { d } else { i256::ZERO };
                    let my_neg = if d < i256::ZERO { d } else { i256::ZERO };
                    let Some(hi) = reserved_pos[i].checked_add(my_pos) else {
                        return false;
                    };
                    let Some(lo) = reserved_neg[i].checked_add(my_neg) else {
                        return false;
                    };
                    if hi > max_i64 || lo < min_i64 {
                        return false;
                    }
                }
            }
        }
        true
    }

    pub fn step(&mut self, delta: &ZSet<RowTuple>) -> ZSet<(RowTuple, Vec<AggValue>)> {
        self.try_step(delta)
            .expect("invalid incremental group-by delta")
    }

    /// Apply a group-by delta only if all changed groups have representable outputs.
    pub fn try_step(&mut self, delta: &ZSet<RowTuple>) -> Result<ZSet<(RowTuple, Vec<AggValue>)>> {
        let rows = || delta.iter().map(|(row, weight)| (row, i128::from(weight)));
        let prepared = self.prepare_step(rows())?;
        Ok(self.apply_step(prepared, rows()))
    }

    pub(crate) fn prepare_step<'a>(
        &self,
        rows: impl Iterator<Item = (&'a RowTuple, i128)>,
    ) -> Result<PreparedGroupByStep> {
        let last_column = self
            .group_cols
            .iter()
            .copied()
            .chain(self.specs.iter().filter_map(AggSpec::column))
            .max();
        let mut candidates = BTreeMap::new();
        let mut old_outputs = BTreeMap::new();
        for (row, weight) in rows {
            if last_column.is_some_and(|index| index >= row.len()) {
                return Err(Error::InvalidSchema("group-by column out of bounds".into()));
            }
            let key: RowTuple = self.group_cols.iter().map(|&c| row[c].clone()).collect();
            let candidate = candidates.entry(key).or_insert_with_key(|key| {
                let existing = self.groups.get(key);
                old_outputs.insert(
                    key.clone(),
                    existing
                        .filter(|group| group.total_weight > 0)
                        .map(GroupEntry::current_values),
                );
                // Only COUNT and integer SUM can fail output validation. Copy their small
                // accumulators and leave the large MIN/MAX multisets in the published state.
                let accs = match existing {
                    Some(group) => group
                        .accs
                        .iter()
                        .filter(|acc| acc.has_checked_output())
                        .cloned()
                        .collect(),
                    None => self
                        .specs
                        .iter()
                        .map(AggAcc::from_spec)
                        .filter(AggAcc::has_checked_output)
                        .collect(),
                };
                GroupEntry {
                    total_weight: existing.map_or(0, |group| group.total_weight),
                    accs,
                }
            });
            candidate.total_weight += weight;
            for acc in &mut candidate.accs {
                acc.apply(row, weight);
            }
        }
        for candidate in candidates.values().filter(|group| group.total_weight > 0) {
            for acc in &candidate.accs {
                acc.value()?;
            }
        }
        Ok(PreparedGroupByStep { old_outputs })
    }

    /// Apply the same rows against the same group state used during preparation.
    pub(crate) fn apply_step<'a>(
        &mut self,
        prepared: PreparedGroupByStep,
        rows: impl Iterator<Item = (&'a RowTuple, i128)>,
    ) -> ZSet<(RowTuple, Vec<AggValue>)> {
        for (row, weight) in rows {
            let key: RowTuple = self.group_cols.iter().map(|&c| row[c].clone()).collect();
            let entry = self
                .groups
                .entry(key)
                .or_insert_with(|| GroupEntry::new(&self.specs));
            entry.total_weight += weight;
            for acc in &mut entry.accs {
                acc.apply(row, weight);
            }
        }

        let mut out_delta = ZSet::new();
        for (key, old) in prepared.old_outputs {
            let new_val = match self.groups.get(&key) {
                Some(group) if group.total_weight > 0 => Some(group.current_values()),
                Some(group) if group.total_weight == 0 => {
                    self.groups.remove(&key);
                    None
                }
                _ => None,
            };
            if old != new_val {
                if let Some(old) = old {
                    out_delta.insert((key.clone(), old), -1);
                }
                if let Some(new) = new_val {
                    out_delta.insert((key, new), 1);
                }
            }
        }

        out_delta
    }

    /// Query the current materialized group-by results.
    pub fn snapshot(&self) -> BTreeMap<RowTuple, Vec<AggValue>> {
        self.groups
            .iter()
            .filter(|(_, g)| g.total_weight > 0)
            .map(|(k, g)| (k.clone(), g.current_values()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(value: i64) -> RowTuple {
        vec![OrdValue(Value::Int64(value))]
    }

    fn avg_of(int_sum: i256, float_sum: f64, non_null_weight: i128) -> f64 {
        let acc = AggAcc::AvgF64 {
            col: 0,
            int_sum,
            float_sum,
            non_null_weight,
        };
        match acc.value() {
            Ok(AggValue::AvgF64(Some(OrdValue(Value::Float64(avg))))) => avg,
            other => panic!("expected a float average, got {other:?}"),
        }
    }

    /// `AggAcc::Count` accumulates in `i128` but publishes `i64`, so the guard is
    /// only reachable with a running count outside `i64` — far beyond what +-1
    /// Z-set weights can reach through the public write path.
    #[test]
    fn count_accumulator_rejects_totals_outside_i64() {
        for acc in [
            AggAcc::Count(i128::from(i64::MAX) + 1),
            AggAcc::Count(i128::from(i64::MIN) - 1),
            AggAcc::CountNonNull {
                col: 0,
                count: i128::from(i64::MAX) + 1,
            },
            AggAcc::CountNonNull {
                col: 0,
                count: i128::from(i64::MIN) - 1,
            },
        ] {
            match acc.value() {
                Err(Error::SqlExec(message)) => assert_eq!(message, "COUNT overflow"),
                other => panic!("expected COUNT overflow, got {other:?}"),
            }
        }

        // Both `i64` boundaries themselves stay representable, so the guard is not
        // rejecting the whole top of the range.
        assert_eq!(
            AggAcc::Count(i128::from(i64::MAX)).value().unwrap(),
            AggValue::Count(i64::MAX)
        );
        assert_eq!(
            AggAcc::Count(i128::from(i64::MIN)).value().unwrap(),
            AggValue::Count(i64::MIN)
        );
    }

    #[test]
    fn count_accumulator_overflows_only_after_crossing_i64_max() {
        let mut acc = AggAcc::from_spec(&AggSpec::Count);
        acc.apply(&row(1), i128::from(i64::MAX));
        assert_eq!(acc.value().unwrap(), AggValue::Count(i64::MAX));
        acc.apply(&row(1), 1);
        match acc.value() {
            Err(Error::SqlExec(message)) => assert_eq!(message, "COUNT overflow"),
            other => panic!("expected COUNT overflow, got {other:?}"),
        }
        // The accumulator is retraction-safe: coming back inside the range republishes.
        acc.apply(&row(1), -2);
        assert_eq!(acc.value().unwrap(), AggValue::Count(i64::MAX - 1));
    }

    /// `AVG` keeps its numerator in `i256`; once that leaves `i128` the value is
    /// routed through a decimal-string -> `f64` conversion. Assert the fallback
    /// produces the right number, which is the whole point of having it.
    /// The group-commit path rejects an unpublishable `COUNT` during `prepare_step`,
    /// before any state is mutated. `SUM(INT64)` has the same guard and is covered
    /// end to end in `group_commit_tests`; `COUNT` cannot be, because +-1 weights
    /// would need 2^63 rows.
    #[test]
    fn group_by_rejects_a_count_step_that_would_overflow_i64() {
        let mut op = IncrementalGroupBy::new(vec![], vec![AggSpec::Count]);
        let at_ceiling = (RowTuple::new(), vec![AggValue::Count(i64::MAX)]);
        let seeded = op
            .try_step(&ZSet::from_pairs([(row(1), i64::MAX)]))
            .unwrap();
        assert_eq!(seeded.weight(&at_ceiling), 1);

        match op.try_step(&ZSet::from_pairs([(row(2), 1)])) {
            Err(Error::SqlExec(message)) => assert_eq!(message, "COUNT overflow"),
            other => panic!("expected COUNT overflow, got {other:?}"),
        }
        // Nothing was published and nothing was mutated.
        assert_eq!(
            op.snapshot(),
            BTreeMap::from([(RowTuple::new(), vec![AggValue::Count(i64::MAX)])])
        );

        // A retraction back under the ceiling still applies.
        let freed = op.try_step(&ZSet::from_pairs([(row(1), -1)])).unwrap();
        assert_eq!(freed.weight(&at_ceiling), -1);
        assert_eq!(
            freed.weight(&(RowTuple::new(), vec![AggValue::Count(i64::MAX - 1)])),
            1
        );
    }

    #[test]
    fn avg_decimal_fallback_is_exact_for_representable_magnitudes() {
        // 2^130 / 2^10 == 2^120, and all three are exact in f64.
        let int_sum = i256::from_i128(1i128 << 100) * i256::from_i128(1i128 << 30);
        assert!(
            int_sum.to_i128().is_none(),
            "the fallback path requires a numerator outside i128"
        );
        let avg = avg_of(int_sum, 0.0, 1i128 << 10);
        assert!(avg.is_finite());
        assert_eq!(avg, 2f64.powi(120));

        // The same magnitude on the negative side, with a float term folded in:
        // (-2^130 + -2^130) / 4 == -2^129.
        let negated = i256::ZERO - int_sum;
        assert!(negated.to_i128().is_none());
        let avg = avg_of(negated, -(2f64.powi(130)), 4);
        assert!(avg.is_finite());
        assert_eq!(avg, -(2f64.powi(129)));
    }

    #[test]
    fn avg_decimal_fallback_keeps_f64_relative_precision() {
        // 3 * i128::MAX is not a power of two, so the decimal round trip has to
        // land within one f64 rounding of the exact quotient.
        let int_sum = i256::from_i128(i128::MAX) * i256::from_i128(3);
        assert!(int_sum.to_i128().is_none());
        let avg = avg_of(int_sum, 0.0, 7);
        let expected = 3.0 * (i128::MAX as f64) / 7.0;
        assert!(avg.is_finite());
        assert!(
            (avg - expected).abs() <= expected.abs() * 1e-15,
            "{avg} is not within tolerance of {expected}"
        );

        // Reached through `apply`, not just by construction: a single Int64 row at
        // weight i128::MAX puts ~2^129 in the numerator.
        let mut acc = AggAcc::from_spec(&AggSpec::AvgF64 { col: 0 });
        acc.apply(&row(4), i128::MAX);
        let AggAcc::AvgF64 { int_sum, .. } = &acc else {
            panic!("expected an AvgF64 accumulator");
        };
        assert!(int_sum.to_i128().is_none());
        match acc.value() {
            Ok(AggValue::AvgF64(Some(OrdValue(Value::Float64(avg))))) => {
                assert!(avg.is_finite());
                assert_eq!(avg, 4.0);
            }
            other => panic!("expected a float average, got {other:?}"),
        }
    }

    #[test]
    fn avg_in_i128_range_does_not_use_the_decimal_fallback() {
        let int_sum = i256::from_i128(i128::MAX);
        assert!(int_sum.to_i128().is_some());
        assert_eq!(avg_of(int_sum, 0.0, 1), i128::MAX as f64);
        assert_eq!(avg_of(i256::from_i128(10), 5.0, 3), 5.0);
    }
}
