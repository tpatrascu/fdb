//! Core DBSP stream operators:
//! - Primitive stream operators: `Delay` ($z^{-1}$), `Integrate` ($I$), `Differentiate` ($D$)
//! - Stateless linear operators: `IncrementalFilter`, `IncrementalMap`
//! - Incremental `Distinct`
//! - Bilinear `IncrementalJoin` ($\Delta(A \bowtie B) = \Delta A \bowtie \Delta B + I(A)_{t-1} \bowtie \Delta B + \Delta A \bowtie I(B)_{t-1}$)
//! - Retraction-safe `IncrementalGroupBy` (`Count`, `SumI64`, `SumF64`, `AvgF64`, `Min`, `Max`)

use std::collections::{BTreeMap, BTreeSet};

use crate::dbsp::AbelianGroup;
use crate::dbsp::zset::{IndexedZSet, ZSet};
use crate::types::{OrdValue, RowTuple, Value, Weight};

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
    integral: ZSet<K>,
}

impl<K: Ord + Clone> Default for IncrementalDistinct<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord + Clone> IncrementalDistinct<K> {
    pub fn new() -> Self {
        Self {
            integral: ZSet::new(),
        }
    }

    pub fn step(&mut self, delta: &ZSet<K>) -> ZSet<K> {
        let mut out_delta = ZSet::new();
        for (k, dw) in delta.iter() {
            let old_w = self.integral.weight(k);
            let new_w = old_w + dw;
            self.integral.insert(k.clone(), dw);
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
        self.integral.distinct()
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
        self.left_integral.add_assign(d_left);
        self.right_integral.add_assign(d_right);
        out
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
    SumI64 { col: usize },
    SumF64 { col: usize },
    AvgF64 { col: usize },
    Min { col: usize },
    Max { col: usize },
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
    Count(i64),
    SumI64 { col: usize, sum: i64 },
    SumF64 { col: usize, sum: f64 },
    AvgF64 { col: usize, sum: f64, non_null_weight: i64 },
    Min { col: usize, multiset: BTreeMap<OrdValue, Weight> },
    Max { col: usize, multiset: BTreeMap<OrdValue, Weight> },
}

impl AggAcc {
    fn from_spec(spec: &AggSpec) -> Self {
        match *spec {
            AggSpec::Count => AggAcc::Count(0),
            AggSpec::SumI64 { col } => AggAcc::SumI64 { col, sum: 0 },
            AggSpec::SumF64 { col } => AggAcc::SumF64 { col, sum: 0.0 },
            AggSpec::AvgF64 { col } => AggAcc::AvgF64 {
                col,
                sum: 0.0,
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

    fn apply(&mut self, row: &RowTuple, weight: Weight) {
        match self {
            AggAcc::Count(c) => *c += weight,
            AggAcc::SumI64 { col, sum } => {
                if let Value::Int64(v) = row[*col].0 {
                    *sum += v * weight;
                } else if let Value::Int32(v) = row[*col].0 {
                    *sum += (v as i64) * weight;
                }
            }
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
                sum,
                non_null_weight,
            } => {
                let maybe_v = match row[*col].0 {
                    Value::Float64(v) => Some(v),
                    Value::Float32(v) => Some(v as f64),
                    Value::Int64(v) => Some(v as f64),
                    Value::Int32(v) => Some(v as f64),
                    _ => None,
                };
                if let Some(v) = maybe_v {
                    *sum += v * (weight as f64);
                    *non_null_weight += weight;
                }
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

    fn value(&self) -> AggValue {
        match self {
            AggAcc::Count(c) => AggValue::Count(*c),
            AggAcc::SumI64 { sum, .. } => AggValue::SumI64(*sum),
            AggAcc::SumF64 { sum, .. } => AggValue::SumF64(OrdValue(Value::Float64(*sum))),
            AggAcc::AvgF64 {
                sum,
                non_null_weight,
                ..
            } => {
                if *non_null_weight <= 0 {
                    AggValue::AvgF64(None)
                } else {
                    AggValue::AvgF64(Some(OrdValue(Value::Float64(
                        *sum / (*non_null_weight as f64),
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
        }
    }
}

#[derive(Debug, Clone)]
struct GroupEntry {
    total_weight: Weight,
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
        self.accs.iter().map(AggAcc::value).collect()
    }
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

    pub fn step(&mut self, delta: &ZSet<RowTuple>) -> ZSet<(RowTuple, Vec<AggValue>)> {
        // Snapshot old aggregate values for every group key touched by this delta.
        let mut touched_keys: BTreeSet<RowTuple> = BTreeSet::new();
        let mut old_outputs: BTreeMap<RowTuple, Option<Vec<AggValue>>> = BTreeMap::new();

        for (row, _) in delta.iter() {
            let key: RowTuple = self.group_cols.iter().map(|&c| row[c].clone()).collect();
            if touched_keys.insert(key.clone()) {
                let prev = self
                    .groups
                    .get(&key)
                    .filter(|g| g.total_weight > 0)
                    .map(GroupEntry::current_values);
                old_outputs.insert(key, prev);
            }
        }

        // Apply all weighted row updates to affected groups.
        for (row, w) in delta.iter() {
            let key: RowTuple = self.group_cols.iter().map(|&c| row[c].clone()).collect();
            let entry = self
                .groups
                .entry(key)
                .or_insert_with(|| GroupEntry::new(&self.specs));
            entry.total_weight += w;
            for acc in &mut entry.accs {
                acc.apply(row, w);
            }
        }

        // Emit exact output delta Z-set and prune vanished groups (`total_weight == 0`).
        let mut out_delta = ZSet::new();
        for key in touched_keys {
            let old = old_outputs.remove(&key).flatten();
            let new_val = match self.groups.get(&key) {
                Some(g) if g.total_weight > 0 => Some(g.current_values()),
                Some(g) if g.total_weight == 0 => {
                    self.groups.remove(&key);
                    None
                }
                _ => None,
            };
            if old != new_val {
                if let Some(o) = old {
                    out_delta.insert((key.clone(), o), -1);
                }
                if let Some(n) = new_val {
                    out_delta.insert((key, n), 1);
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
