//! Exact integer sums of one Arrow array.
//!
//! Each 64-bit value is split into 32-bit halves that are summed in separate 64-bit lanes. The
//! compiler vectorizes both lanes, which it does not do for 128-bit additions. A lane holds
//! [`LANE_VALUES`] halves without overflow, and the lanes are combined in 128 bits.

use arrow_buffer::NullBuffer;

/// A block this long cannot overflow a lane: `2^31 * (2^32 - 1) < 2^63`.
const LANE_VALUES: usize = 1 << 31;

/// Sum `lanes(value, mask)` per block and combine, where `mask` is all ones for a valid row and
/// zero for a NULL, whose slot may hold any value.
macro_rules! wide_sum {
    ($values:expr, $nulls:expr, $ty:ty, $wide:ty, $half:ty) => {{
        let mut total: $wide = 0;
        for (block, values) in $values.chunks(LANE_VALUES).enumerate() {
            let (mut low, mut high) = (0u64, 0 as $half);
            let mut add = |v: $ty| {
                low += v as u64 & 0xffff_ffff;
                high += v >> 32;
            };
            match $nulls.filter(|n| n.null_count() > 0) {
                None => values.iter().for_each(|&v| add(v)),
                Some(nulls) => {
                    let valid = nulls.inner().slice(block * LANE_VALUES, values.len());
                    let words = valid.bit_chunks();
                    for (word, values) in words.iter_padded().zip(values.chunks(64)) {
                        for (bit, &v) in values.iter().enumerate() {
                            add(v & (0 as $ty).wrapping_sub((word >> bit & 1) as $ty));
                        }
                    }
                }
            }
            total += ((high as $wide) << 32) + low as $wide;
        }
        total
    }};
}

pub(super) fn i64s(values: &[i64], nulls: Option<&NullBuffer>) -> i128 {
    wide_sum!(values, nulls, i64, i128, i64)
}

pub(super) fn u64s(values: &[u64], nulls: Option<&NullBuffer>) -> u128 {
    wide_sum!(values, nulls, u64, u128, u64)
}

pub(super) fn i32s(values: &[i32], nulls: Option<&NullBuffer>) -> i128 {
    match nulls.filter(|n| n.null_count() > 0) {
        None => values
            .chunks(LANE_VALUES)
            .map(|block| i128::from(block.iter().map(|&v| i64::from(v)).sum::<i64>()))
            .sum(),
        Some(nulls) => nulls
            .valid_slices()
            .map(|(start, end)| i32s(&values[start..end], None))
            .sum(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int32Array, Int64Array, UInt64Array};

    /// Extreme values, every validity shape and unaligned slices sum like 128-bit addition.
    #[test]
    fn wide_sums_match_scalar_addition() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for null_every in [0u64, 1, 2, 7] {
            let values: Vec<Option<u64>> = (0..1_000)
                .map(|i| {
                    let r = next();
                    let v = match i % 5 {
                        0 => i64::MIN as u64,
                        1 => i64::MAX as u64,
                        2 => u64::MAX,
                        _ => r,
                    };
                    (null_every == 0 || !r.is_multiple_of(null_every)).then_some(v)
                })
                .collect();
            let signed: Int64Array = values.iter().map(|v| v.map(|v| v as i64)).collect();
            let unsigned: UInt64Array = values.iter().copied().collect();
            let narrow: Int32Array = values.iter().map(|v| v.map(|v| v as i32)).collect();
            for (offset, len) in [(0, 1_000), (3, 130), (64, 64), (65, 0), (999, 1)] {
                let a = signed.slice(offset, len);
                let want: i128 = a.iter().flatten().map(i128::from).sum();
                assert_eq!(i64s(a.values(), a.nulls()), want);
                let a = unsigned.slice(offset, len);
                let want: u128 = a.iter().flatten().map(u128::from).sum();
                assert_eq!(u64s(a.values(), a.nulls()), want);
                let a = narrow.slice(offset, len);
                let want: i128 = a.iter().flatten().map(i128::from).sum();
                assert_eq!(i32s(a.values(), a.nulls()), want);
            }
        }
    }
}
