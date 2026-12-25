//! Worst-case optimal multiway join (ENG-8, Decision D6): Generic Join over lazily built tries.
//!
//! Every input arrives materialized in a spool. Loading an input keeps the rows whose join
//! variables are all non-NULL (and whose columns bound to one variable agree), encodes each
//! variable as a `u64` key (order-preserving for `INT`/`BIGINT` and `UINT64`, interned
//! canonical join-key bytes otherwise), and sorts the rows by their variables in the global
//! variable order. A trie node is then a row range sharing a key prefix: its children are the
//! runs of the next key column inside the range.
//!
//! Generic Join binds the variables one at a time. For variable `v`, the relation holding
//! `v` with the smallest current range proposes candidate values (its runs), pruned by the
//! bounds of pushed variable predicates such as `a < b`; every other relation holding `v`
//! must contain the value in its own range. That membership probe binary-searches a small
//! node and, for a node of [`LAZY_HASH_MIN_ROWS`] or more rows, builds a hash map of the
//! node's children on its first probe (per worker, charged to the worker's reservation, and
//! skipped under memory pressure). After the last variable, every combination of the
//! relations' remaining rows is one output row, gathered from the inputs by `take`.
//!
//! In memory, one worker loads the inputs and all workers then claim chunks of the first
//! variable's candidate values. When the inputs do not fit the memory budget, the join is
//! HyperCube (shares) partitioned: a few grid variables that every input holds one of are
//! hashed into `side` buckets each, every input is split on one of its grid variables into
//! `.run` files, and each worker joins whole grid cells, filtering the stripe it reads on the
//! input's other grid variables. Every output row belongs to exactly one cell.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType as ArrowDataType, SchemaRef};

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, extract_value_at};
use crate::exec::group_index::KeyHash;
use crate::exec::join_core::encode_join_key_value;
use crate::exec::pipeline::spool::{SpoolBuffer, SpoolSource};
use crate::exec::pipeline::{ExecContext, PipelineSource};
use crate::exec::spill::run_file::{RunFileReader, hash_bytes_seeded, splitmix64};
use crate::exec::spill::{MemoryReservation, RadixPartitionWriter};
use crate::exec::stop;

/// Order-preserving map of `i64` onto `u64`.
const SIGN: u64 = 1 << 63;
/// Nodes this large get a lazily built child hash map; smaller ones are binary-searched.
const LAZY_HASH_MIN_ROWS: u32 = 64;
/// Bytes charged per cached child entry (key, range, and hash-table overhead).
const LAZY_ENTRY_BYTES: usize = 48;
/// Most bytes one worker's lazy child maps may hold before the cache is dropped.
const LAZY_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Partition-routing seed (any fixed constant: partitions only need to agree).
const PARTITION_SEED: u64 = 0x6d77_6a5f_7061_7274;
/// Most grid variables of out-of-core HyperCube partitioning.
const MAX_GRID_DIMS: usize = 3;
/// Limit the initial grid. Finer cells reuse the same files.
const MAX_GRID_CELLS: usize = 256;
/// Maximum extra hash bits per coordinate when a skewed cell cannot be loaded.
const MAX_CELL_SPLITS: u32 = 5;

/// How a join variable's values are encoded (chosen by the optimizer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MultiwayDomain {
    /// `INT`/`BIGINT`: `i64` with the sign bit flipped, so key order is integer order.
    Signed,
    /// `UINT64`: the value itself.
    Unsigned,
    /// Any other family: canonical join-key bytes interned to dense ids (no order).
    Encoded,
}

/// Comparison between two bound join variables, checked inside the attribute loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VarCmp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl VarCmp {
    #[inline]
    fn holds(self, a: u64, b: u64) -> bool {
        match self {
            VarCmp::Eq => a == b,
            VarCmp::Ne => a != b,
            VarCmp::Lt => a < b,
            VarCmp::Le => a <= b,
            VarCmp::Gt => a > b,
            VarCmp::Ge => a >= b,
        }
    }

    /// The same comparison with its operands swapped.
    fn flip(self) -> Self {
        match self {
            VarCmp::Lt => VarCmp::Gt,
            VarCmp::Le => VarCmp::Ge,
            VarCmp::Gt => VarCmp::Lt,
            VarCmp::Ge => VarCmp::Le,
            other => other,
        }
    }

    pub fn symbol(self) -> &'static str {
        match self {
            VarCmp::Eq => "=",
            VarCmp::Ne => "<>",
            VarCmp::Lt => "<",
            VarCmp::Le => "<=",
            VarCmp::Gt => ">",
            VarCmp::Ge => ">=",
        }
    }
}

/// One input of a multiway join.
#[derive(Debug, Clone)]
pub struct MultiwayInputDesc {
    pub spool_id: usize,
    /// Spool columns this input reads, in its output order.
    pub projection: Vec<usize>,
    /// Schema of the projected input.
    pub schema: SchemaRef,
    /// For every variable this input holds, in ascending variable order, the projected
    /// columns bound to it (all equal in a matching row).
    pub var_cols: Vec<(usize, Vec<usize>)>,
}

#[derive(Debug, Clone)]
pub struct MultiwayJoinDesc {
    pub inputs: Vec<MultiwayInputDesc>,
    /// Encoding of each variable, in evaluation order.
    pub domains: Vec<MultiwayDomain>,
    /// Display names of the variables, for `EXPLAIN`.
    pub var_names: Vec<String>,
    /// `(lhs var, op, rhs var)` comparisons of variables of one ordered domain.
    pub predicates: Vec<(usize, VarCmp, usize)>,
    /// Every input's columns, concatenated in input order.
    pub output_schema: SchemaRef,
}

/// Rows of one input as loaded for a partition.
struct RelInput {
    batch: RecordBatch,
    weights: Option<Int64Array>,
}

/// One input as a sorted trie.
struct Rel {
    batch: RecordBatch,
    weights: Option<Int64Array>,
    /// Variables of this relation in ascending order: level `j` holds `vars[j]`.
    vars: Vec<usize>,
    /// `keys[j][k]`: key of `vars[j]` for the `k`-th row in trie order.
    keys: Vec<Vec<u64>>,
    /// Row of `batch` at each trie position.
    perm: Vec<u32>,
}

impl Rel {
    fn len(&self) -> u32 {
        self.perm.len() as u32
    }

    fn level_of(&self, var: usize) -> usize {
        self.vars.iter().position(|&v| v == var).expect("var held")
    }
}

/// Inputs loaded and sorted for one partition (all rows when the join fits in memory).
struct Partition {
    /// Unique id: lazily built child maps belong to one partition.
    id: u64,
    rels: Vec<Rel>,
    /// Relations holding each variable.
    holders: Vec<Vec<usize>>,
    /// Relation proposing the first variable's values.
    driver: usize,
    /// `(value, lo, hi)` runs of the driver's first key column.
    driver_runs: Vec<(u64, u32, u32)>,
    _reservation: MemoryReservation,
}

/// Canonical key of a value under `domain` (`None` for NULL).
fn encode_key(
    array: &ArrayRef,
    row: usize,
    domain: MultiwayDomain,
    dict: &mut HashMap<Vec<u8>, u64>,
    buf: &mut Vec<u8>,
) -> Result<Option<u64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    Ok(Some(match domain {
        MultiwayDomain::Signed => {
            let v = match array.data_type() {
                ArrowDataType::Int32 => i64::from(array.as_primitive::<Int32Type>().value(row)),
                ArrowDataType::Int64 => array.as_primitive::<Int64Type>().value(row),
                other => {
                    return Err(Error::InvalidSchema(format!(
                        "multiway join: signed key column has type {other}"
                    )));
                }
            };
            (v as u64) ^ SIGN
        }
        MultiwayDomain::Unsigned => match array.data_type() {
            ArrowDataType::UInt64 => array.as_primitive::<UInt64Type>().value(row),
            other => {
                return Err(Error::InvalidSchema(format!(
                    "multiway join: unsigned key column has type {other}"
                )));
            }
        },
        MultiwayDomain::Encoded => {
            buf.clear();
            let value = extract_value_at(array.as_ref(), row)?;
            if !encode_join_key_value(&value, false, buf, false) {
                return Ok(None);
            }
            let next = dict.len() as u64;
            *dict.entry(buf.clone()).or_insert(next)
        }
    }))
}

/// The grid cell a worker loads: its bucket of every grid dimension.
struct CellSpec<'a> {
    buckets: &'a [usize],
    stripe_side: usize,
    side: usize,
    domains: &'a [MultiwayDomain],
}

impl CellSpec<'_> {
    /// Rows of `batch` in this cell's buckets of the `(dimension, column)` pairs.
    fn keep(
        &self,
        batch: ExecBatch,
        dims: &[(usize, usize)],
        buf: &mut Vec<u8>,
    ) -> Result<ExecBatch> {
        let n = batch.num_rows();
        let mut mask = Vec::with_capacity(n);
        for row in 0..n {
            let mut keep = true;
            for &(j, col) in dims {
                let key = route_key(
                    batch.batch.column(col),
                    row,
                    self.domains[j],
                    grid_seed(j),
                    buf,
                )?;
                if key.is_none_or(|h| h as usize & (self.side - 1) != self.buckets[j]) {
                    keep = false;
                    break;
                }
            }
            mask.push(keep);
        }
        let mask = arrow_array::BooleanArray::from(mask);
        let records = arrow_select::filter::filter_record_batch(&batch.batch, &mask)?;
        let weights = match &batch.weights {
            Some(w) => Some(
                arrow_select::filter::filter(w, &mask)?
                    .as_primitive::<Int64Type>()
                    .clone(),
            ),
            None => None,
        };
        ExecBatch::from_optional_weights(records, weights)
    }
}

/// Routing seed of grid dimension `j` (independent buckets per dimension).
fn grid_seed(j: usize) -> u64 {
    PARTITION_SEED ^ (j as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Partition of a grid-variable value: integer keys mix their `u64` key, encoded keys hash
/// their canonical bytes, so every relation routes a value the same way.
fn route_key(
    array: &ArrayRef,
    row: usize,
    domain: MultiwayDomain,
    seed: u64,
    buf: &mut Vec<u8>,
) -> Result<Option<u64>> {
    if array.is_null(row) {
        return Ok(None);
    }
    Ok(Some(match domain {
        MultiwayDomain::Encoded => {
            buf.clear();
            let value = extract_value_at(array.as_ref(), row)?;
            if !encode_join_key_value(&value, false, buf, false) {
                return Ok(None);
            }
            hash_bytes_seeded(buf, seed)
        }
        _ => {
            let mut unused = HashMap::new();
            let key = encode_key(array, row, domain, &mut unused, buf)?.expect("non-null");
            splitmix64(key ^ seed)
        }
    }))
}

impl Partition {
    fn build(
        desc: &MultiwayJoinDesc,
        inputs: Vec<RelInput>,
        mut reservation: MemoryReservation,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let num_vars = desc.domains.len();
        let mut dicts: Vec<HashMap<Vec<u8>, u64>> = vec![HashMap::new(); num_vars];
        let mut buf = Vec::new();
        let mut rels = Vec::with_capacity(inputs.len());
        for (input, rel_desc) in inputs.into_iter().zip(&desc.inputs) {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let n = input.batch.num_rows();
            let vars: Vec<usize> = rel_desc.var_cols.iter().map(|(v, _)| *v).collect();
            if vars.is_empty() || vars.len() > 16 {
                return Err(Error::InvalidSchema(format!(
                    "multiway join input holds {} variables (1..=16 supported)",
                    vars.len()
                )));
            }
            // Raw keys, sorted keys, row order and permutation.
            let raw_bytes = n.saturating_mul(8 * vars.len());
            reservation.try_grow(
                raw_bytes
                    .saturating_mul(2)
                    .saturating_add(n.saturating_mul(8)),
            )?;
            let mut raw: Vec<Vec<u64>> = vec![Vec::with_capacity(n); vars.len()];
            let mut keep: Vec<u32> = Vec::with_capacity(n);
            let mut poller = stop::Poller::default();
            'row: for row in 0..n {
                poller.spend(raw_bytes / n)?;
                let mut keys = [0u64; 16];
                for (j, (var, cols)) in rel_desc.var_cols.iter().enumerate() {
                    let domain = desc.domains[*var];
                    let mut key = None;
                    for &c in cols {
                        let k = encode_key(
                            input.batch.column(c),
                            row,
                            domain,
                            &mut dicts[*var],
                            &mut buf,
                        )?;
                        match (k, key) {
                            (None, _) => continue 'row,
                            (Some(k), None) => key = Some(k),
                            (Some(k), Some(prev)) if k != prev => continue 'row,
                            _ => {}
                        }
                    }
                    keys[j] = key.expect("bound column");
                }
                keep.push(row as u32);
                for (j, col) in raw.iter_mut().enumerate() {
                    col.push(keys[j]);
                }
            }
            // Sort kept rows by their keys, variable by variable.
            let mut order: Vec<u32> = (0..keep.len() as u32).collect();
            stop::sort(&mut order, raw_bytes, |&a, &b| {
                for col in &raw {
                    let ord = col[a as usize].cmp(&col[b as usize]);
                    if ord.is_ne() {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            })?;
            let keys: Vec<Vec<u64>> = raw
                .iter()
                .map(|col| order.iter().map(|&i| col[i as usize]).collect())
                .collect();
            let perm: Vec<u32> = order.iter().map(|&i| keep[i as usize]).collect();
            drop(raw);
            drop(order);
            reservation.shrink(raw_bytes.saturating_add(n.saturating_mul(4)));
            rels.push(Rel {
                batch: input.batch,
                weights: input.weights,
                vars,
                keys,
                perm,
            });
        }
        let mut holders = vec![Vec::new(); num_vars];
        for (r, rel) in rels.iter().enumerate() {
            for &v in &rel.vars {
                holders[v].push(r);
            }
        }
        let driver = *holders[0]
            .iter()
            .min_by_key(|&&r| rels[r].len())
            .ok_or_else(|| Error::InvalidSchema("multiway join: first variable unheld".into()))?;
        let col = &rels[driver].keys[0];
        let mut driver_runs = Vec::new();
        let mut pos = 0u32;
        let n = rels[driver].len();
        while pos < n {
            let end = run_end(col, pos, n);
            driver_runs.push((col[pos as usize], pos, end));
            pos = end;
        }
        reservation.try_grow(driver_runs.len().saturating_mul(16))?;
        static NEXT_PARTITION_ID: AtomicU64 = AtomicU64::new(1);
        Ok(Self {
            id: NEXT_PARTITION_ID.fetch_add(1, Ordering::Relaxed),
            rels,
            holders,
            driver,
            driver_runs,
            _reservation: reservation,
        })
    }
}

/// End of the run of equal keys starting at `pos` (exclusive), within `..hi`.
#[inline]
fn run_end(col: &[u64], pos: u32, hi: u32) -> u32 {
    let x = col[pos as usize];
    // Gallop, then binary search the last step.
    let mut step = 1u32;
    let mut lo = pos + 1;
    while lo < hi && col[lo as usize] == x {
        let next = lo.saturating_add(step).min(hi);
        if next == hi || col[(next - 1) as usize] != x {
            break;
        }
        lo = next;
        step = step.saturating_mul(2);
    }
    let bound = lo.saturating_add(step).min(hi);
    lo + col[lo as usize..bound as usize].partition_point(|&k| k == x) as u32
}

/// Child ranges of one large trie node, keyed by value.
type ChildMap = HashMap<u64, (u32, u32), KeyHash>;

/// Per-worker lazily built child maps of large trie nodes.
struct LazyCache {
    maps: HashMap<(u32, u32, u32), ChildMap>,
    /// Set when memory refused a map: binary search for the rest of the partition.
    refused: bool,
    reservation: MemoryReservation,
    /// Partition these maps index; reset when the worker moves on.
    owner: u64,
}

impl LazyCache {
    fn reset(&mut self, owner: u64) {
        if self.owner != owner {
            self.maps.clear();
            self.refused = false;
            self.reservation.resize(0).ok();
            self.owner = owner;
        }
    }

    /// Range of `x` among the children of node `range` of relation `r` at `level`.
    fn seek(
        &mut self,
        rel: &Rel,
        r: usize,
        level: usize,
        range: (u32, u32),
        x: u64,
    ) -> Option<(u32, u32)> {
        let (lo, hi) = range;
        let col = &rel.keys[level];
        if hi - lo >= LAZY_HASH_MIN_ROWS && !self.refused {
            let key = (r as u32, level as u32, lo);
            if let Some(map) = self.maps.get(&key) {
                return map.get(&x).copied();
            }
            if let Some(map) = self.build(col, range) {
                let found = map.get(&x).copied();
                self.maps.insert(key, map);
                return found;
            }
        }
        let slice = &col[lo as usize..hi as usize];
        let start = slice.partition_point(|&k| k < x);
        if start == slice.len() || slice[start] != x {
            return None;
        }
        let end = start + slice[start..].partition_point(|&k| k == x);
        Some((lo + start as u32, lo + end as u32))
    }

    fn build(&mut self, col: &[u64], (lo, hi): (u32, u32)) -> Option<ChildMap> {
        let mut runs = Vec::new();
        let mut pos = lo;
        while pos < hi {
            let end = run_end(col, pos, hi);
            runs.push((col[pos as usize], pos, end));
            pos = end;
        }
        let bytes = runs.len().saturating_mul(LAZY_ENTRY_BYTES);
        if self.reservation.reserved().saturating_add(bytes) > LAZY_CACHE_MAX_BYTES {
            self.maps.clear();
            self.reservation.resize(0).ok();
        }
        if self.reservation.try_grow_optional(bytes).is_err() {
            self.refused = true;
            return None;
        }
        let mut map = ChildMap::with_capacity_and_hasher(runs.len(), KeyHash::random());
        for (v, s, e) in runs {
            map.insert(v, (s, e));
        }
        Some(map)
    }
}

/// Candidate iterator of one depth: runs of `rel`'s column at `level` within `pos..hi`.
#[derive(Clone, Copy, Default)]
struct Cursor {
    rel: usize,
    level: usize,
    pos: u32,
    hi: u32,
    /// Inclusive upper bound on candidate values.
    upper: u64,
}

/// Resumable Generic Join over one task (a chunk of first-variable runs).
struct Search {
    depth: usize,
    values: Vec<u64>,
    /// `ranges[d][r]`: range of relation `r` on entering depth `d`; `ranges[m]` is final.
    ranges: Vec<Vec<(u32, u32)>>,
    cursors: Vec<Cursor>,
    chunk_pos: usize,
    chunk_end: usize,
    /// Odometer over the final ranges while emitting the combinations of one binding.
    odometer: Option<Vec<u32>>,
}

impl Search {
    fn new(part: &Partition, chunk: (usize, usize)) -> Self {
        let m = part.holders.len();
        let roots: Vec<(u32, u32)> = part.rels.iter().map(|r| (0, r.len())).collect();
        Self {
            depth: 0,
            values: vec![0; m],
            ranges: vec![roots; m + 1],
            cursors: vec![Cursor::default(); m],
            chunk_pos: chunk.0,
            chunk_end: chunk.1,
            odometer: None,
        }
    }
}

/// Row indices gathered per relation for the next output batch.
struct OutBuf {
    idx: Vec<Vec<u32>>,
    len: usize,
}

impl OutBuf {
    fn new(rels: usize) -> Self {
        Self {
            idx: vec![Vec::new(); rels],
            len: 0,
        }
    }
}

/// Predicates checked once `depth` binds the later of their two variables, as
/// `(earlier var, op applied as values[depth] op values[earlier])`.
fn predicates_by_depth(desc: &MultiwayJoinDesc) -> Vec<Vec<(usize, VarCmp)>> {
    let mut out = vec![Vec::new(); desc.domains.len()];
    for &(a, op, b) in &desc.predicates {
        if a > b {
            out[a].push((b, op));
        } else if b > a {
            out[b].push((a, op.flip()));
        }
    }
    out
}

struct Engine<'a> {
    part: &'a Partition,
    preds: &'a [Vec<(usize, VarCmp)>],
    cache: &'a mut LazyCache,
    bindings: &'a mut [u64],
    target: usize,
}

impl Engine<'_> {
    /// Advance `s`, appending output rows to `out`. Returns `true` when `out` reached the
    /// target batch size (call again to resume) and `false` when the task is exhausted.
    fn run(&mut self, s: &mut Search, out: &mut OutBuf, ctx: &ExecContext<'_>) -> Result<bool> {
        let part = self.part;
        let m = part.holders.len();
        let mut polls = 0u32;
        loop {
            if let Some(pos) = s.odometer.as_mut() {
                let finals = &s.ranges[m];
                loop {
                    for (r, &p) in pos.iter().enumerate() {
                        out.idx[r].push(part.rels[r].perm[p as usize]);
                    }
                    out.len += 1;
                    // Advance the odometer, last relation fastest.
                    let mut r = pos.len();
                    let mut done = true;
                    while r > 0 {
                        r -= 1;
                        pos[r] += 1;
                        if pos[r] < finals[r].1 {
                            done = false;
                            break;
                        }
                        pos[r] = finals[r].0;
                    }
                    if done {
                        s.odometer = None;
                        break;
                    }
                    if out.len >= self.target {
                        return Ok(true);
                    }
                }
                if out.len >= self.target {
                    return Ok(true);
                }
                continue;
            }

            polls = polls.wrapping_add(1);
            if polls & 0x3ff == 0 && ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }

            let d = s.depth;
            let (cand_rel, x, cand_range) = if d == 0 {
                if s.chunk_pos >= s.chunk_end {
                    return Ok(false);
                }
                let (x, lo, hi) = part.driver_runs[s.chunk_pos];
                s.chunk_pos += 1;
                (part.driver, x, (lo, hi))
            } else {
                let c = &mut s.cursors[d];
                if c.pos >= c.hi {
                    s.depth -= 1;
                    continue;
                }
                let col = &part.rels[c.rel].keys[c.level];
                let x = col[c.pos as usize];
                if x > c.upper {
                    c.pos = c.hi;
                    s.depth -= 1;
                    continue;
                }
                let end = run_end(col, c.pos, c.hi);
                let range = (c.pos, end);
                c.pos = end;
                (c.rel, x, range)
            };
            s.values[d] = x;
            if !self.preds[d]
                .iter()
                .all(|&(earlier, op)| op.holds(x, s.values[earlier]))
            {
                continue;
            }
            let (head, tail) = s.ranges.split_at_mut(d + 1);
            let next = &mut tail[0];
            next.copy_from_slice(&head[d]);
            next[cand_rel] = cand_range;
            let mut matched = true;
            for &r in &part.holders[d] {
                if r == cand_rel {
                    continue;
                }
                let rel = &part.rels[r];
                match self.cache.seek(rel, r, rel.level_of(d), head[d][r], x) {
                    Some(range) => next[r] = range,
                    None => {
                        matched = false;
                        break;
                    }
                }
            }
            if !matched {
                continue;
            }
            self.bindings[d] += 1;
            if d + 1 == m {
                s.odometer = Some(s.ranges[m].iter().map(|&(lo, _)| lo).collect());
                continue;
            }
            // Enter the next variable: the holder with the smallest range proposes values.
            let nd = d + 1;
            let ranges = &s.ranges[nd];
            let rel = *part.holders[nd]
                .iter()
                .min_by_key(|&&r| ranges[r].1 - ranges[r].0)
                .expect("every variable has holders");
            let level = part.rels[rel].level_of(nd);
            let (mut lo, hi) = ranges[rel];
            let col = &part.rels[rel].keys[level];
            let mut upper = u64::MAX;
            for &(earlier, op) in &self.preds[nd] {
                let v = s.values[earlier];
                let slice = &col[lo as usize..hi as usize];
                match op {
                    VarCmp::Gt => lo += slice.partition_point(|&k| k <= v) as u32,
                    VarCmp::Ge | VarCmp::Eq => lo += slice.partition_point(|&k| k < v) as u32,
                    _ => {}
                }
                match op {
                    VarCmp::Lt => upper = upper.min(v.saturating_sub(1)),
                    VarCmp::Le | VarCmp::Eq => upper = upper.min(v),
                    _ => {}
                }
                if matches!(op, VarCmp::Lt) && v == 0 {
                    lo = hi;
                }
            }
            s.cursors[nd] = Cursor {
                rel,
                level,
                pos: lo,
                hi,
                upper,
            };
            s.depth = nd;
        }
    }
}

/// Gather the buffered rows into one output batch.
fn gather(part: &Partition, schema: &SchemaRef, out: &mut OutBuf) -> Result<ExecBatch> {
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    let mut weights: Option<Vec<i64>> = None;
    for (r, rel) in part.rels.iter().enumerate() {
        let idx = UInt32Array::from(std::mem::take(&mut out.idx[r]));
        for col in rel.batch.columns() {
            columns.push(arrow_select::take::take(col.as_ref(), &idx, None)?);
        }
        if let Some(w) = &rel.weights {
            let acc = weights.get_or_insert_with(|| vec![1; idx.len()]);
            for (slot, &i) in acc.iter_mut().zip(idx.values().iter()) {
                *slot = slot.checked_mul(w.value(i as usize)).ok_or_else(|| {
                    Error::SqlExec("multiway join row weight overflows BIGINT".into())
                })?;
            }
        }
    }
    let len = out.len;
    out.len = 0;
    let batch = RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(len)),
    )?;
    match weights {
        Some(w) => ExecBatch::with_weights(batch, Int64Array::from(w)),
        None => Ok(ExecBatch::new(batch)),
    }
}

/// How the join runs, decided by the first worker.
enum Plan {
    InMemory {
        part: Arc<Partition>,
        next_chunk: AtomicUsize,
        chunk: usize,
    },
    Partitioned {
        /// Per input: its partition files, or `None` for an input shared by every partition.
        runs: Vec<Option<Vec<Option<Arc<RunFileReader>>>>>,
        /// Inputs holding no grid variable, loaded once.
        shared: Vec<Option<Arc<RelInput>>>,
        /// Per input, `(grid dimension, column)` of each grid variable it holds: files are
        /// split on the first, and a cell keeps the rows matching its buckets of the rest.
        routing: Vec<Vec<(usize, usize)>>,
        /// Encoding of each grid dimension's variable.
        grid_domains: Vec<MultiwayDomain>,
        /// Buckets per grid dimension.
        side: usize,
        /// Workers still allowed to join cells (each holds one cell in memory at a time).
        cell_slots: AtomicUsize,
        next_part: AtomicUsize,
        num_parts: usize,
        _shared_reservation: MemoryReservation,
    },
}

enum Phase {
    Pending,
    Ready(Arc<Plan>),
    Failed,
}

pub struct MultiwayJoinSource {
    desc: Arc<MultiwayJoinDesc>,
    spools: Vec<Arc<SpoolBuffer>>,
    preds: Vec<Vec<(usize, VarCmp)>>,
    phase: Mutex<Phase>,
    /// Bindings found at each variable, summed over finished workers.
    level_rows: Vec<AtomicU64>,
}

pub struct MultiwayJoinLocal {
    task: Option<(Arc<Partition>, Search)>,
    /// Holds one of the out-of-core plan's cell slots.
    has_slot: bool,
    /// Finer cells of a skewed stripe, in depth-first order.
    pending: Vec<(Vec<usize>, usize)>,
    /// Partition the rows in `out` index.
    out_part: Option<Arc<Partition>>,
    out: OutBuf,
    cache: Option<LazyCache>,
    bindings: Vec<u64>,
    done: bool,
}

impl MultiwayJoinSource {
    pub fn new(desc: Arc<MultiwayJoinDesc>, spools: Vec<Arc<SpoolBuffer>>) -> Self {
        let preds = predicates_by_depth(&desc);
        let level_rows = (0..desc.domains.len()).map(|_| AtomicU64::new(0)).collect();
        Self {
            desc,
            spools,
            preds,
            phase: Mutex::new(Phase::Pending),
            level_rows,
        }
    }

    /// Read every batch of input `i`, projected.
    fn read_input(
        &self,
        i: usize,
        ctx: &ExecContext<'_>,
        mut each: impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        let input = &self.desc.inputs[i];
        let source = SpoolSource::new(Arc::clone(&self.spools[input.spool_id]));
        let mut local = source.init_local(ctx)?;
        while let Some(batch) = source.next_batch(&mut local, ctx)? {
            if batch.is_empty() {
                continue;
            }
            let projected = batch.batch.project(&input.projection)?;
            each(ExecBatch::from_optional_weights(
                projected,
                batch.weights.clone(),
            )?)?;
        }
        Ok(())
    }

    /// Concatenate batches into one input, charging the copy to `reservation`.
    fn concat_input(
        schema: &SchemaRef,
        batches: Vec<ExecBatch>,
        reservation: &mut MemoryReservation,
    ) -> Result<RelInput> {
        let weighted = batches.iter().any(|b| b.weights.is_some());
        let mut weights: Option<Vec<i64>> = weighted.then(Vec::new);
        let mut records = Vec::with_capacity(batches.len());
        for b in batches {
            if let Some(w) = weights.as_mut() {
                match &b.weights {
                    Some(bw) => w.extend(bw.values().iter().copied()),
                    None => w.extend(std::iter::repeat_n(1, b.num_rows())),
                }
            }
            records.push(b.batch);
        }
        let batch = arrow_select::concat::concat_batches(schema, &records)?;
        drop(records);
        reservation.try_grow(
            batch
                .get_array_memory_size()
                .saturating_add(weights.as_ref().map_or(0, |w| w.len() * 8)),
        )?;
        Ok(RelInput {
            batch,
            weights: weights.map(Int64Array::from),
        })
    }

    /// Estimated bytes of input `i` once loaded and keyed.
    fn input_footprint(&self, i: usize) -> usize {
        let input = &self.desc.inputs[i];
        let rows = self.spools[input.spool_id].total_rows() as usize;
        let row_bytes: usize = input
            .schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                ArrowDataType::Boolean | ArrowDataType::Int8 | ArrowDataType::UInt8 => 2,
                ArrowDataType::Int32 | ArrowDataType::UInt32 | ArrowDataType::Float32 => 4,
                ArrowDataType::Int64
                | ArrowDataType::UInt64
                | ArrowDataType::Float64
                | ArrowDataType::Timestamp(..) => 8,
                _ => 32,
            })
            .sum();
        rows.saturating_mul(row_bytes + 4 + 16 * input.var_cols.len())
    }

    fn plan(&self, ctx: &ExecContext<'_>) -> Result<Arc<Plan>> {
        let mut phase = self.phase.lock().unwrap_or_else(|e| e.into_inner());
        match &*phase {
            Phase::Ready(plan) => return Ok(Arc::clone(plan)),
            Phase::Failed => {
                return Err(Error::SqlExec(
                    "multiway join input build failed in another worker".into(),
                ));
            }
            Phase::Pending => {}
        }
        let built = self.build_plan(ctx);
        match built {
            Ok(plan) => {
                let plan = Arc::new(plan);
                *phase = Phase::Ready(Arc::clone(&plan));
                Ok(plan)
            }
            Err(err) => {
                *phase = Phase::Failed;
                Err(err)
            }
        }
    }

    fn build_plan(&self, ctx: &ExecContext<'_>) -> Result<Plan> {
        ctx.stats.record_multiway_join();
        let mm = ctx.memory_manager();
        let room = mm.spill_trigger_bytes().saturating_sub(mm.used_bytes());
        let footprint: usize = (0..self.desc.inputs.len())
            .map(|i| self.input_footprint(i))
            .sum();
        if footprint <= room {
            match self.load_in_memory(ctx) {
                Ok(plan) => return Ok(plan),
                Err(Error::MemoryLimitExceeded { .. }) => {}
                Err(err) => return Err(err),
            }
        }
        self.partition(ctx)
    }

    fn load_in_memory(&self, ctx: &ExecContext<'_>) -> Result<Plan> {
        let mut reservation = ctx.reserve_memory("multiway_join");
        let mut inputs = Vec::with_capacity(self.desc.inputs.len());
        for (i, input) in self.desc.inputs.iter().enumerate() {
            let mut batches = Vec::new();
            self.read_input(i, ctx, |b| {
                batches.push(b);
                Ok(())
            })?;
            inputs.push(Self::concat_input(
                &input.schema,
                batches,
                &mut reservation,
            )?);
        }
        let part = Partition::build(&self.desc, inputs, reservation, ctx)?;
        let workers = ctx.worker_threads().max(1);
        let chunk = (part.driver_runs.len() / (workers * 16)).clamp(1, 4096);
        Ok(Plan::InMemory {
            part: Arc::new(part),
            next_chunk: AtomicUsize::new(0),
            chunk,
        })
    }

    /// Partition variables: a small variable set every input holds one of (greedy cover by
    /// variable order), at most [`MAX_GRID_DIMS`]. Inputs holding none are shared.
    fn grid_vars(&self) -> Vec<usize> {
        let held = |i: usize, v: usize| self.desc.inputs[i].var_cols.iter().any(|(x, _)| *x == v);
        let n = self.desc.inputs.len();
        let mut covered = vec![false; n];
        let mut dims = Vec::new();
        while dims.len() < MAX_GRID_DIMS && covered.iter().any(|c| !c) {
            let best = (0..self.desc.domains.len())
                .filter(|v| !dims.contains(v))
                .max_by_key(|&v| {
                    let gain = (0..n).filter(|&i| !covered[i] && held(i, v)).count();
                    (gain, std::cmp::Reverse(v))
                });
            let Some(v) = best else { break };
            if (0..n).all(|i| covered[i] || !held(i, v)) {
                break;
            }
            for (i, c) in covered.iter_mut().enumerate() {
                *c |= held(i, v);
            }
            dims.push(v);
        }
        dims
    }

    /// HyperCube (shares) partitioning: hash every grid variable into `side` buckets; a row
    /// goes to every cell matching the buckets of the grid variables its input holds, so each
    /// output row is produced by exactly one cell.
    fn partition(&self, ctx: &ExecContext<'_>) -> Result<Plan> {
        let mm = ctx.memory_manager();
        let room = mm.limit_bytes().saturating_sub(mm.used_bytes());
        let dims = self.grid_vars();
        let k = dims.len().max(1) as u32;
        let held_dims: Vec<Vec<usize>> = self
            .desc
            .inputs
            .iter()
            .map(|input| {
                (0..dims.len())
                    .filter(|&j| input.var_cols.iter().any(|(v, _)| *v == dims[j]))
                    .collect()
            })
            .collect();
        let footprints: Vec<usize> = (0..self.desc.inputs.len())
            .map(|i| self.input_footprint(i))
            .collect();
        // Smallest power-of-two side whose cells fit a third of the room per cell worker,
        // with fewer cell workers when even the largest grid does not fit them all.
        let mut max_side = 1usize << (MAX_GRID_CELLS.trailing_zeros() / k);
        // Every nonempty stripe retains its reader until all cells finish. Limit
        // that overhead to about an eighth of free memory, with at least two stripes.
        let file_budget = room / 8 / self.desc.inputs.len();
        while max_side > 2 && max_side * size_of::<RunFileReader>() > file_budget {
            max_side /= 2;
        }
        let per_cell = |side: usize| -> usize {
            let bytes: usize = footprints
                .iter()
                .zip(&held_dims)
                .map(|(&fp, held)| fp / side.pow(held.len() as u32).max(1))
                .sum();
            bytes.saturating_add(bytes / 2)
        };
        let mut cell_workers = ctx.worker_threads().max(1);
        let mut side = 2usize;
        loop {
            let budget = room / (3 * cell_workers);
            while side < max_side && per_cell(side) > budget {
                side *= 2;
            }
            if per_cell(side) <= budget || cell_workers == 1 {
                break;
            }
            cell_workers /= 2;
        }
        let cells = side.pow(k);
        let mut runs = Vec::with_capacity(self.desc.inputs.len());
        let mut shared = Vec::with_capacity(self.desc.inputs.len());
        let mut shared_reservation = ctx.reserve_memory("multiway_join_shared");
        let mut routing = Vec::with_capacity(self.desc.inputs.len());
        for (i, input) in self.desc.inputs.iter().enumerate() {
            let held = &held_dims[i];
            if held.is_empty() {
                let mut batches = Vec::new();
                self.read_input(i, ctx, |b| {
                    batches.push(b);
                    Ok(())
                })?;
                let rel = Self::concat_input(&input.schema, batches, &mut shared_reservation)?;
                runs.push(None);
                shared.push(Some(Arc::new(rel)));
                routing.push(Vec::new());
                continue;
            }
            // (grid dimension, routing column) of each held dimension.
            let routes: Vec<(usize, usize)> = held
                .iter()
                .map(|&j| {
                    let col = input
                        .var_cols
                        .iter()
                        .find(|(v, _)| *v == dims[j])
                        .map(|(_, cols)| cols[0])
                        .expect("held dimension");
                    (j, col)
                })
                .collect();
            // Files hold one grid dimension; a cell filters the others when it loads.
            let parts = side;
            let (route_dim, route_col) = routes[0];
            let mut writer: Option<(RadixPartitionWriter, bool)> = None;
            let mut buf = Vec::new();
            self.read_input(i, ctx, |batch| {
                if ctx.is_cancelled() {
                    return Err(Error::Cancelled);
                }
                let (w, weighted) = writer.get_or_insert_with(|| {
                    let weighted = batch.weights.is_some();
                    let w = RadixPartitionWriter::new(
                        Arc::clone(&input.schema),
                        weighted,
                        parts,
                        ctx.query_id(),
                        Arc::clone(ctx.spill_manager()),
                        ctx.reserve_memory("multiway_join_partition"),
                        room / 4,
                    )
                    .with_coalesced_blocks()
                    .with_compact_index();
                    (w, weighted)
                });
                debug_assert_eq!(w.num_partitions(), parts);
                let batch = match (*weighted, batch.weights.is_some()) {
                    (true, false) => {
                        let n = batch.num_rows();
                        ExecBatch::with_weights(batch.batch, Int64Array::from(vec![1i64; n]))?
                    }
                    (false, true) => {
                        return Err(Error::Unsupported(
                            "multiway join input mixes weighted and unweighted batches".into(),
                        ));
                    }
                    _ => batch,
                };
                // This input's file: its bucket of the routing dimension (NULL keys drop).
                let domain = self.desc.domains[dims[route_dim]];
                let column = batch.batch.column(route_col);
                let mut ids = Vec::with_capacity(batch.num_rows());
                for row in 0..batch.num_rows() {
                    ids.push(
                        match route_key(column, row, domain, grid_seed(route_dim), &mut buf)? {
                            Some(hash) => (hash as usize & (side - 1)) as u16,
                            None => u16::MAX,
                        },
                    );
                }
                w.write_batch_by_partitions(&batch, &ids, ctx.stats)
            })?;
            let readers = match writer {
                Some((w, _)) => w.finish(ctx.stats)?,
                None => Vec::new(),
            };
            runs.push(Some(readers));
            shared.push(None);
            routing.push(routes);
        }
        Ok(Plan::Partitioned {
            runs,
            shared,
            routing,
            grid_domains: dims.iter().map(|&v| self.desc.domains[v]).collect(),
            side,
            next_part: AtomicUsize::new(0),
            num_parts: cells,
            cell_slots: AtomicUsize::new(cell_workers),
            _shared_reservation: shared_reservation,
        })
    }

    /// Load partition `p`: its rows of every partitioned input, plus the shared inputs.
    fn load_partition(
        &self,
        runs: &[Option<Vec<Option<Arc<RunFileReader>>>>],
        shared: &[Option<Arc<RelInput>>],
        routing: &[Vec<(usize, usize)>],
        cell: &CellSpec<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<Partition> {
        let mut reservation = ctx.reserve_memory("multiway_join_partition_build");
        let mut inputs = Vec::with_capacity(self.desc.inputs.len());
        for (i, input) in self.desc.inputs.iter().enumerate() {
            if let Some(rel) = &shared[i] {
                inputs.push(RelInput {
                    batch: rel.batch.clone(),
                    weights: rel.weights.clone(),
                });
                continue;
            }
            let mut batches = Vec::new();
            let routes = &routing[i];
            let file = routes
                .first()
                .map_or(0, |&(j, _)| cell.buckets[j] % cell.stripe_side);
            // The file already selects the first coordinate, except when a retry
            // subdivides that file using additional hash bits.
            let check = if cell.side == cell.stripe_side {
                &routes[1..]
            } else {
                routes
            };
            let reader = runs[i]
                .as_ref()
                .and_then(|readers| readers.get(file).cloned().flatten());
            if let Some(reader) = reader {
                let mut buf = Vec::new();
                for block in 0..reader.block_count() {
                    if ctx.is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let (batch, _) = reader.read_block(block)?;
                    let batch = if !check.is_empty() {
                        cell.keep(batch, check, &mut buf)?
                    } else {
                        batch
                    };
                    if !batch.is_empty() {
                        batches.push(batch);
                    }
                }
            }
            inputs.push(Self::concat_input(
                &input.schema,
                batches,
                &mut reservation,
            )?);
        }
        Partition::build(&self.desc, inputs, reservation, ctx)
    }

    /// Claim the next task, or `None` when every chunk or partition is taken.
    fn claim(
        &self,
        plan: &Plan,
        local: &mut MultiwayJoinLocal,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<(Arc<Partition>, Search)>> {
        match plan {
            Plan::InMemory {
                part,
                next_chunk,
                chunk,
            } => {
                let start = next_chunk.fetch_add(*chunk, Ordering::Relaxed);
                if start >= part.driver_runs.len() {
                    return Ok(None);
                }
                let end = (start + chunk).min(part.driver_runs.len());
                Ok(Some((Arc::clone(part), Search::new(part, (start, end)))))
            }
            Plan::Partitioned {
                runs,
                shared,
                routing,
                grid_domains,
                side,
                next_part,
                num_parts,
                cell_slots,
                ..
            } => {
                if !local.has_slot {
                    let taken = cell_slots
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
                        .is_ok();
                    if !taken {
                        return Ok(None);
                    }
                    local.has_slot = true;
                }
                let part = loop {
                    let (buckets, width) = if let Some(subcell) = local.pending.pop() {
                        subcell
                    } else {
                        let cell = next_part.fetch_add(1, Ordering::Relaxed);
                        if cell >= *num_parts {
                            return Ok(None);
                        }
                        let buckets = (0..grid_domains.len())
                            .map(|j| cell / side.pow(j as u32) % side)
                            .collect();
                        (buckets, *side)
                    };
                    let cell = CellSpec {
                        buckets: &buckets,
                        stripe_side: *side,
                        side: width,
                        domains: grid_domains,
                    };
                    match self.load_partition(runs, shared, routing, &cell, ctx) {
                        Ok(part) => break Arc::new(part),
                        // No rows have escaped. Split each coordinate on one more bit
                        // without adding spill files. Bound retries for unsplittable keys.
                        Err(Error::MemoryLimitExceeded { .. })
                            if width < (*side << MAX_CELL_SPLITS) =>
                        {
                            for child in 0..1usize << buckets.len() {
                                let coords = buckets
                                    .iter()
                                    .enumerate()
                                    .map(|(i, b)| b + ((child >> i) & 1) * width)
                                    .collect();
                                local.pending.push((coords, width * 2));
                            }
                        }
                        Err(e) => return Err(e),
                    }
                };
                ctx.stats.record_multiway_partition();
                let n = part.driver_runs.len();
                let search = Search::new(&part, (0, n));
                Ok(Some((part, search)))
            }
        }
    }

    fn finish(&self, local: &mut MultiwayJoinLocal, ctx: &ExecContext<'_>) {
        local.done = true;
        local.task = None;
        let mut peak = 0;
        for (shared, mine) in self.level_rows.iter().zip(local.bindings.iter_mut()) {
            let total = shared.fetch_add(*mine, Ordering::Relaxed) + *mine;
            *mine = 0;
            peak = peak.max(total);
        }
        ctx.stats.record_multiway_peak_rows(peak);
    }
}

impl PipelineSource for MultiwayJoinSource {
    type LocalState = MultiwayJoinLocal;

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        Ok(MultiwayJoinLocal {
            task: None,
            has_slot: false,
            pending: Vec::new(),
            out_part: None,
            out: OutBuf::new(self.desc.inputs.len()),
            cache: None,
            bindings: vec![0; self.desc.domains.len()],
            done: false,
        })
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if local.done {
            return Ok(None);
        }
        let plan = self.plan(ctx)?;
        let target = ctx.target_batch_size().max(1);
        loop {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            if local.task.is_none() {
                match self.claim(&plan, local, ctx)? {
                    Some(task) => local.task = Some(task),
                    None => {
                        if let Some(part) = local.out_part.take()
                            && local.out.len > 0
                        {
                            return gather(&part, &self.desc.output_schema, &mut local.out)
                                .map(Some);
                        }
                        self.finish(local, ctx);
                        return Ok(None);
                    }
                }
            }
            let (part, search) = local.task.as_mut().expect("claimed task");
            let cache = local.cache.get_or_insert_with(|| LazyCache {
                maps: HashMap::new(),
                refused: false,
                reservation: ctx.reserve_memory("multiway_join_lazy_trie"),
                owner: 0,
            });
            cache.reset(part.id);
            let mut engine = Engine {
                part,
                preds: &self.preds,
                cache,
                bindings: &mut local.bindings,
                target,
            };
            let full = engine.run(search, &mut local.out, ctx)?;
            let part = Arc::clone(part);
            if full {
                return gather(&part, &self.desc.output_schema, &mut local.out).map(Some);
            }
            local.task = None;
            if matches!(*plan, Plan::Partitioned { .. }) {
                // Release the cell and its optional maps even when it yielded no rows.
                local.cache = None;
                if local.out.len > 0 {
                    return gather(&part, &self.desc.output_schema, &mut local.out).map(Some);
                }
            } else {
                // Every in-memory task shares one partition. Keep filling this batch.
                local.out_part = Some(part);
            }
        }
    }

    fn max_parallelism(&self, ctx: &ExecContext<'_>) -> usize {
        ctx.worker_threads().max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_end_finds_the_end_of_long_and_short_runs() {
        let col: Vec<u64> = [1, 1, 1, 2, 3, 3]
            .into_iter()
            .chain(std::iter::repeat_n(4, 1000))
            .chain([5])
            .collect();
        assert_eq!(run_end(&col, 0, col.len() as u32), 3);
        assert_eq!(run_end(&col, 3, col.len() as u32), 4);
        assert_eq!(run_end(&col, 4, col.len() as u32), 6);
        assert_eq!(run_end(&col, 6, col.len() as u32), 1006);
        assert_eq!(run_end(&col, 6, 500), 500);
        assert_eq!(run_end(&col, 1006, col.len() as u32), 1007);
    }

    #[test]
    fn signed_keys_keep_integer_order() {
        let keys: Vec<u64> = [-5i64, -1, 0, 1, i64::MAX]
            .iter()
            .map(|&v| (v as u64) ^ SIGN)
            .collect();
        assert!(keys.windows(2).all(|w| w[0] < w[1]));
        assert!(((i64::MIN as u64) ^ SIGN) < keys[0]);
    }
}
