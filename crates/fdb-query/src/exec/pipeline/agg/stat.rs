//! `VAR_*` / `STDDEV_*` and `MODE() WITHIN GROUP` accumulators (AGG-5).
//!
//! The variance keeps the exact sums of `x` and `x * x`. Exact addition is associative, so the
//! result is the same for every thread count, batch size and spill schedule, which a running
//! mean (Welford, Chan) does not give. The final step works on the exact sums as well, so
//! close values with a large mean lose no digits to cancellation.
//!
//! `MODE` keeps the frequency of each distinct value. Its state grows with the number of
//! distinct values, and partial maps merge by adding counts.

use std::collections::BTreeMap;

use super::*;
use crate::types::{OrdValue, value_heap_bytes};

/// Exact sums of one group. All inputs are finite unless `sum` holds a special value.
#[derive(Clone, Default)]
pub(super) struct Moments {
    count: u64,
    sum: ExactFloatSum,
    /// Exact sum of the squares. Special only if a square overflowed.
    squares: ExactFloatSum,
}

/// Add `a * b` exactly, as the rounded product and its error.
fn add_product(sum: &mut ExactFloatSum, a: f64, b: f64) {
    let p = a * b;
    sum.add(p);
    if p.is_finite() {
        sum.add(a.mul_add(b, -p));
    }
}

impl Moments {
    fn add(&mut self, x: f64) {
        self.count += 1;
        self.sum.add(x);
        if x.is_finite() {
            add_product(&mut self.squares, x, x);
        }
    }

    fn merge(&mut self, other: &Self) {
        self.count += other.count;
        self.sum.merge(&other.sum);
        self.squares.merge(&other.squares);
    }

    /// `None` when there are too few rows.
    fn variance(&self, sample: bool) -> Result<Option<f64>> {
        let denominator = self.count.saturating_sub(u64::from(sample));
        if denominator == 0 {
            return Ok(None);
        }
        if self.sum.is_special() {
            // Infinities have no finite distance from their mean.
            return Ok(Some(f64::from_bits(CANONICAL_NAN_BITS)));
        }
        if self.squares.is_special() {
            return Err(Error::SqlExec("variance is out of range: overflow".into()));
        }
        let n = self.count as f64;
        let mean = self.sum.round() / n;
        // Sum of (x - mean)^2 = sum(x^2) - 2 * mean * sum(x) + n * mean^2, evaluated exactly.
        let mut deviations = self.squares.clone();
        let mut rest = self.sum.clone();
        loop {
            // Each pass takes the leading 53 bits, so this ends after a few.
            let part = rest.round();
            if part == 0.0 {
                break;
            }
            rest.add(-part);
            add_product(&mut deviations, -2.0 * mean, part);
        }
        let n_mean = n * mean;
        let n_mean_err = n.mul_add(mean, -n_mean);
        add_product(&mut deviations, mean, n_mean);
        add_product(&mut deviations, mean, n_mean_err);
        // `mean` is rounded. Correct for its distance from the exact mean.
        let mut shift = self.sum.clone();
        shift.add(-n_mean);
        shift.add(-n_mean_err);
        let shift = shift.round();
        let total = deviations.round() - shift * shift / n;
        Ok(Some(total.max(0.0) / denominator as f64))
    }

    /// The variance, or its square root for the standard deviation.
    fn finish(&self, sample: bool, sqrt: bool) -> Result<Option<f64>> {
        // Leave NaN alone: the encoding of a computed NaN is unspecified.
        Ok(self
            .variance(sample)?
            .map(|v| if sqrt && !v.is_nan() { v.sqrt() } else { v }))
    }

    fn encode(&self, out: &mut Vec<u8>, scratch: &mut Vec<u8>) {
        out.clear();
        out.extend_from_slice(&self.count.to_le_bytes());
        self.sum.encode(scratch);
        out.extend_from_slice(&(scratch.len() as u32).to_le_bytes());
        out.extend_from_slice(scratch);
        self.squares.encode(scratch);
        out.extend_from_slice(scratch);
    }

    fn decode(mut input: &[u8]) -> Result<Self> {
        let count = u64::from_le_bytes(read_slice(&mut input, 8)?.try_into().unwrap());
        let len = read_u32(&mut input)? as usize;
        let sum = ExactFloatSum::decode(read_slice(&mut input, len)?)?;
        let squares = ExactFloatSum::decode(input)?;
        Ok(Self {
            count,
            sum,
            squares,
        })
    }
}

/// [`Moments`] from which rows can also be removed, for materialized views. Both keep the same
/// exact sums and share the final step, so a view returns the same bits as its query.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RetractableMoments {
    count: i128,
    sum: RetractableFloatSum,
    squares: RetractableFloatSum,
}

impl RetractableMoments {
    /// Upper bound on the bytes [`Self::encode_canonical`] appends.
    pub(crate) const MAX_ENCODED_BYTES: usize = 16 + 2 * (6 + size_of::<RetractableFloatSum>());

    /// Add `weight` copies of `x`, or remove them if `weight` is negative.
    pub(crate) fn add_weighted(&mut self, x: f64, weight: i128) -> Result<()> {
        self.count = (self.count.checked_add(weight))
            .ok_or_else(|| Error::SqlExec("variance count overflow".into()))?;
        self.sum.add_weighted(x, weight)?;
        if x.is_finite() {
            // As `add_product`: the rounded square, then its error.
            let p = x * x;
            self.squares.add_weighted(p, weight)?;
            if p.is_finite() {
                self.squares.add_weighted(x.mul_add(x, -p), weight)?;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(&self, sample: bool, sqrt: bool) -> Result<Option<f64>> {
        if self.count <= 0 {
            return Ok(None);
        }
        let moments = Moments {
            count: u64::try_from(self.count)
                .map_err(|_| Error::SqlExec("variance count overflow".into()))?,
            sum: self.sum.to_exact()?,
            squares: self.squares.to_exact()?,
        };
        moments.finish(sample, sqrt)
    }

    /// Append `[count: i128]`, then each sum as `[len: u32][canonical bytes]`.
    pub(crate) fn encode_canonical(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.count.to_le_bytes());
        let mut buf = Vec::new();
        for sum in [&self.sum, &self.squares] {
            sum.encode_canonical(&mut buf);
            out.extend_from_slice(&(buf.len() as u32).to_le_bytes());
            out.extend_from_slice(&buf);
        }
    }

    /// Read one encoded state and advance `input` past it.
    pub(crate) fn decode_canonical(input: &mut &[u8]) -> Result<Self> {
        let count = i128::from_le_bytes(read_slice(input, 16)?.try_into().unwrap());
        let mut sum = || {
            let len = read_u32(input)? as usize;
            RetractableFloatSum::decode_canonical(read_slice(input, len)?)
        };
        Ok(Self {
            count,
            sum: sum()?,
            squares: sum()?,
        })
    }
}

pub(super) struct VarianceState {
    sample: bool,
    sqrt: bool,
    pub(super) groups: Vec<Option<Box<Moments>>>,
}

impl VarianceState {
    pub(super) fn new(sample: bool, sqrt: bool) -> Self {
        Self {
            sample,
            sqrt,
            groups: Vec::new(),
        }
    }

    pub(super) fn add(&mut self, gid: usize, x: f64) {
        self.groups[gid].get_or_insert_with(Box::default).add(x);
    }

    pub(super) fn update_from_array(&mut self, arr: &Float64Array, gids: &[usize]) {
        for (row, &gid) in gids.iter().enumerate() {
            if arr.is_valid(row) {
                self.add(gid, arr.value(row));
            }
        }
    }

    pub(super) fn merge_slot(&mut self, dst_gid: usize, src: &mut Self, src_gid: usize) {
        let Some(src) = src.groups[src_gid].take() else {
            return;
        };
        match &mut self.groups[dst_gid] {
            Some(dst) => dst.merge(&src),
            dst => *dst = Some(src),
        }
    }

    pub(super) fn payload_bytes_range(&self, start: usize, end: usize) -> usize {
        self.groups[start..end]
            .iter()
            .flatten()
            .count()
            .saturating_mul(size_of::<Moments>())
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        self.groups
            .capacity()
            .saturating_mul(size_of::<Option<Box<Moments>>>())
            .saturating_add(self.payload_bytes_range(0, self.groups.len()))
    }

    pub(super) fn partial_array_range(&self, start: usize, end: usize) -> ArrayRef {
        let groups = &self.groups[start..end];
        let block_size =
            aggregate_view_block_size(groups.iter().flatten().map(|_| size_of::<Moments>()));
        let mut builder =
            BinaryViewBuilder::with_capacity(groups.len()).with_fixed_block_size(block_size);
        let (mut buf, mut scratch) = (Vec::new(), Vec::new());
        for group in groups {
            match group {
                Some(m) => {
                    m.encode(&mut buf, &mut scratch);
                    builder.append_value(&buf);
                }
                None => builder.append_null(),
            }
        }
        Arc::new(builder.finish())
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        let array = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if array.is_valid(row) {
                let incoming = Moments::decode(array.value(row))?;
                match &mut self.groups[gid] {
                    Some(dst) => dst.merge(&incoming),
                    dst => *dst = Some(Box::new(incoming)),
                }
            }
        }
        Ok(())
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        let mut out = Vec::with_capacity(self.groups.len());
        for group in &self.groups {
            out.push(match group {
                Some(m) => m.finish(self.sample, self.sqrt)?,
                None => None,
            });
        }
        Ok(Arc::new(Float64Array::from(out)))
    }
}

pub(super) struct ModeState {
    pub(super) output_type: DataType,
    /// Prefer the largest of equally frequent values (`ORDER BY ... DESC`).
    descending: bool,
    pub(super) groups: Vec<BTreeMap<OrdValue, u64>>,
    pub(super) group_bytes: Vec<usize>,
    pub(super) total_bytes: usize,
}

impl ModeState {
    pub(super) fn new(spec: &VecAggSpec) -> Self {
        Self {
            output_type: spec.output_type,
            descending: spec.order_by.first().is_some_and(|o| !o.asc),
            groups: Vec::new(),
            group_bytes: Vec::new(),
            total_bytes: 0,
        }
    }

    pub(super) fn push_empty(&mut self) {
        self.groups.push(BTreeMap::new());
        self.group_bytes.push(0);
    }

    /// Bytes charged for one distinct value. Doubled for partly filled tree nodes.
    pub(super) fn entry_bytes(heap: usize) -> usize {
        (2 * size_of::<(OrdValue, u64)>()).saturating_add(heap)
    }

    fn add(&mut self, gid: usize, value: OrdValue, count: u64) {
        if let Some(n) = self.groups[gid].get_mut(&value) {
            *n += count;
            return;
        }
        let bytes = Self::entry_bytes(value_heap_bytes(&value.0));
        self.group_bytes[gid] = self.group_bytes[gid].saturating_add(bytes);
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.groups[gid].insert(value, count);
    }

    pub(super) fn update_from_array(&mut self, arr: &dyn Array, gids: &[usize]) -> Result<()> {
        let reader = ColumnReader::from_array(arr)?;
        for (row, &gid) in gids.iter().enumerate() {
            if !arr.is_null(row) {
                self.add(gid, OrdValue(reader.get(row)), 1);
            }
        }
        Ok(())
    }

    pub(super) fn merge_slot(&mut self, dst_gid: usize, src: &mut Self, src_gid: usize) {
        let moved = std::mem::take(&mut src.group_bytes[src_gid]);
        src.total_bytes = src.total_bytes.saturating_sub(moved);
        for (value, count) in std::mem::take(&mut src.groups[src_gid]) {
            self.add(dst_gid, value, count);
        }
    }

    /// Each group as `[count: u32][charged bytes: u64]([value][frequency: u64])*`, the header
    /// shared with the other bag partials.
    pub(super) fn partial_array_range(&self, start: usize, end: usize) -> ArrayRef {
        let block_size = self.group_bytes[start..end]
            .iter()
            .fold(0usize, |total, &b| total.saturating_add(b))
            .clamp(1, 64 * 1024 * 1024) as u32;
        let mut builder =
            BinaryViewBuilder::with_capacity(end - start).with_fixed_block_size(block_size);
        let mut buf = Vec::new();
        for gid in start..end {
            let group = &self.groups[gid];
            if group.is_empty() {
                builder.append_null();
                continue;
            }
            buf.clear();
            buf.extend_from_slice(&(group.len() as u32).to_le_bytes());
            buf.extend_from_slice(&(self.group_bytes[gid] as u64).to_le_bytes());
            for (value, count) in group {
                value.0.encode(&mut buf);
                buf.extend_from_slice(&count.to_le_bytes());
            }
            builder.append_value(&buf);
        }
        Arc::new(builder.finish())
    }

    pub(super) fn merge_partial_column(&mut self, array: &dyn Array, gids: &[usize]) -> Result<()> {
        let bags = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
        for (row, &gid) in gids.iter().enumerate() {
            if bags.is_null(row) {
                continue;
            }
            let mut input = bags.value(row);
            let entries = read_u32(&mut input)?;
            read_slice(&mut input, 8)?;
            for _ in 0..entries {
                let value = Value::decode(&mut input)?;
                let count = u64::from_le_bytes(read_slice(&mut input, 8)?.try_into().unwrap());
                self.add(gid, OrdValue(value), count);
            }
            if !input.is_empty() {
                return Err(Error::InvalidSchema(
                    "trailing bytes in MODE partial state".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn into_arrow_array(self) -> Result<ArrayRef> {
        let descending = self.descending;
        let modes: Vec<Value> = self
            .groups
            .into_iter()
            .map(|group| {
                let mut best: Option<(OrdValue, u64)> = None;
                for (value, count) in group {
                    // Values arrive in ascending order.
                    let better = best
                        .as_ref()
                        .is_none_or(|(_, n)| count > *n || (descending && count == *n));
                    if better {
                        best = Some((value, count));
                    }
                }
                best.map_or(Value::Null, |(value, _)| value.0)
            })
            .collect();
        crate::exec::batch::values_to_arrow_array(&modes, self.output_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn moments(xs: &[f64]) -> Moments {
        let mut m = Moments::default();
        xs.iter().for_each(|&x| m.add(x));
        m
    }

    #[test]
    fn variance_is_exact_for_close_values_with_a_large_mean() {
        // The textbook formula and even Welford's lose digits here.
        let xs = [1e9 + 4.0, 1e9 + 7.0, 1e9 + 13.0, 1e9 + 16.0];
        assert_eq!(moments(&xs).variance(true).unwrap(), Some(30.0));
        assert_eq!(moments(&xs).variance(false).unwrap(), Some(22.5));
        let xs = [1e15 + 1.0, 1e15 + 2.0, 1e15 + 3.0];
        assert_eq!(moments(&xs).variance(true).unwrap(), Some(1.0));
        assert_eq!(moments(&[0.1; 1000]).variance(false).unwrap(), Some(0.0));
    }

    #[test]
    fn variance_does_not_depend_on_order_or_grouping() {
        let xs: Vec<f64> = (0..500)
            .map(|i| f64::from(i * 7919 % 503).sin() * 10f64.powi(i % 40 - 20))
            .collect();
        let want = moments(&xs).variance(true).unwrap().unwrap().to_bits();
        let mut reversed = xs.clone();
        reversed.reverse();
        assert_eq!(
            moments(&reversed)
                .variance(true)
                .unwrap()
                .unwrap()
                .to_bits(),
            want
        );
        for split in [1, 77, 499] {
            let (mut buf, mut scratch) = (Vec::new(), Vec::new());
            let mut left = moments(&xs[..split]);
            moments(&xs[split..]).encode(&mut buf, &mut scratch);
            left.merge(&Moments::decode(&buf).unwrap());
            assert_eq!(left.variance(true).unwrap().unwrap().to_bits(), want);
        }
    }

    #[test]
    fn variance_handles_short_special_and_overflowing_groups() {
        assert_eq!(moments(&[]).variance(false).unwrap(), None);
        assert_eq!(moments(&[3.0]).variance(true).unwrap(), None);
        assert_eq!(moments(&[3.0]).variance(false).unwrap(), Some(0.0));
        for x in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(
                moments(&[1.0, x])
                    .variance(false)
                    .unwrap()
                    .unwrap()
                    .is_nan()
            );
        }
        assert!(moments(&[1e200, 1.0]).variance(false).is_err());
    }

    /// After any mix of insertions and removals, the retractable state must give the same bits
    /// as a fresh batch aggregation of the remaining values, and survive its encoding.
    #[test]
    fn retractable_moments_match_batch_moments_bit_for_bit() {
        let pool = [
            0.1,
            -0.0,
            1e9 + 0.25,
            -3.5e150,
            f64::from_bits(1),
            1e-170,
            7.0,
            f64::INFINITY,
            f64::NAN,
            1e200,
        ];
        let mut live: Vec<f64> = Vec::new();
        let mut state = RetractableMoments::default();
        let mut seed = 9u64;
        for step in 0..4000 {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let pick = (seed >> 33) as usize;
            if live.len() > 12 || (pick.is_multiple_of(2) && !live.is_empty()) {
                let x = live.swap_remove(pick / 2 % live.len());
                state.add_weighted(x, -1).unwrap();
            } else {
                // Rarely pick the values that make the result NaN or an error.
                let n = if step % 10 == 0 { pool.len() } else { 7 };
                let x = pool[pick / 2 % n];
                live.push(x);
                state.add_weighted(x, 1).unwrap();
            }
            let mut encoded = Vec::new();
            state.encode_canonical(&mut encoded);
            assert!(encoded.len() <= RetractableMoments::MAX_ENCODED_BYTES);
            let mut input = encoded.as_slice();
            assert_eq!(
                RetractableMoments::decode_canonical(&mut input).unwrap(),
                state
            );
            assert!(input.is_empty());

            let mut batch = Moments::default();
            live.iter().for_each(|&x| batch.add(x));
            for (sample, sqrt) in [(false, false), (true, false), (true, true)] {
                let bits = |r: Result<Option<f64>>| {
                    r.map(|v| v.map(f64::to_bits)).map_err(|e| e.to_string())
                };
                assert_eq!(
                    bits(state.finish(sample, sqrt)),
                    bits(batch.finish(sample, sqrt)),
                    "step {step}: {live:?}"
                );
            }
        }
        for x in live {
            state.add_weighted(x, -1).unwrap();
        }
        assert_eq!(state, RetractableMoments::default());
    }
}
