//! Out-of-core spine-backed incremental `GROUP BY` / aggregate operator (`SpineGroupByOp`).
//!
//! Supports `CountStar`, `Count`, `Sum` (`Int32`/`Int64` -> `Int64`, `UInt64` -> `UInt64`,
//! `Float32`/`Float64` -> `Float64`), `Avg` (-> `Float64`), `Min`, `Max` — both with
//! `distinct = false` and `distinct = true`, and both grouped and ungrouped (including
//! empty-table ungrouped SQL semantics).
//!
//! Uses:
//! - `state_spine`: keyed by `group_key` (`SortPrefix([(VarBytes, ASC)])`), storing canonical
//!   per-group accumulator state (`I256` integer sums, [`RetractableFloatSum`] exact signed
//!   binary64 subtotals, `i128` weights/counts).
//! - `extremum_spines`: per-`Min`/`Max` sorted spine keyed by `(group_key ASC, val ASC|DESC)`
//!   for O(log B) `first_positive_under_prefix` lookups after retractions.
//! - `distinct_spines`: per-`DISTINCT` (`Count`/`Sum`/`Avg`) spine tracking `(group_key, val)`
//!   multiplicities and feeding `+1`/`-1` transitions on `0 <-> >0` crossings.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::{Array, ArrayRef, BinaryViewArray, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::ops::{DeltaConsolidator, SpineFactory};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, extract_value_at, rows_to_record_batch};
use crate::exec::pipeline::agg::{CANONICAL_NAN_BITS, RetractableFloatSum, VecAggSpec};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, MemoryReservation, PreparedSpineUpdate, ReservationKind,
    RetiredSpineResources, SortKeyDir, SpineBacking, SpineKeySpec, SpinePrefixCursor,
    SpineSnapshot, SpineStats, SpineWeightProbe,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{encode_row_key_columns, encode_value_ordered};
use crate::sql::binder::AggKind;
use crate::sql::types::coerce_value;
use crate::types::{DataType, OrdValue, Value};

/// Leading cancelled-key threshold on a `MIN`/`MAX` prefix probe above which
/// `SpineGroupByOp` proactively compacts `extremum_spines[i]` before Stage 3 (`F-022`).
const EXTREMUM_TOMBSTONE_COMPACT_THRESHOLD: u64 = 64;

// ============================================================================
// Exact 256-bit signed integer (`I256`) for retractable integer sums & AVG
// ============================================================================

/// Exact two's-complement 256-bit signed integer stored in little-endian `u64` limbs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct I256([u64; 4]);

impl I256 {
    pub(crate) const ZERO: Self = Self([0, 0, 0, 0]);

    #[inline]
    pub(crate) fn is_zero(self) -> bool {
        self.0 == [0, 0, 0, 0]
    }

    #[inline]
    pub(crate) fn is_negative(self) -> bool {
        (self.0[3] as i64) < 0
    }

    pub(crate) fn checked_neg(self) -> Option<Self> {
        // Only -2^255 overflows negation.
        if self.0 == [0, 0, 0, 1u64 << 63] {
            return None;
        }
        let mut out = [0u64; 4];
        let mut carry = 1u128;
        for i in 0..4 {
            let sum = u128::from(!self.0[i]) + carry;
            out[i] = sum as u64;
            carry = sum >> 64;
        }
        Some(Self(out))
    }

    pub(crate) fn checked_add(self, rhs: Self) -> Option<Self> {
        let a_neg = self.is_negative();
        let b_neg = rhs.is_negative();
        let mut out = [0u64; 4];
        let mut carry = 0u128;
        for i in 0..4 {
            let sum = u128::from(self.0[i]) + u128::from(rhs.0[i]) + carry;
            out[i] = sum as u64;
            carry = sum >> 64;
        }
        let res = Self(out);
        if a_neg == b_neg && res.is_negative() != a_neg {
            None
        } else {
            Some(res)
        }
    }

    /// Compute `self + (val * weight)` with exact 256-bit signed arithmetic.
    pub(crate) fn checked_add_mul_i64(self, val: i64, weight: i128) -> Option<Self> {
        if val == 0 || weight == 0 {
            return Some(self);
        }
        let neg = (val < 0) ^ (weight < 0);
        let mag = mul_u64_u128(val.unsigned_abs(), weight.unsigned_abs());
        let term = if neg { mag.checked_neg()? } else { mag };
        self.checked_add(term)
    }

    /// Compute `self + (val * weight)` where `val: u64` and `weight: i128`.
    pub(crate) fn checked_add_mul_u64(self, val: u64, weight: i128) -> Option<Self> {
        if val == 0 || weight == 0 {
            return Some(self);
        }
        let neg = weight < 0;
        let mag = mul_u64_u128(val, weight.unsigned_abs());
        let term = if neg { mag.checked_neg()? } else { mag };
        self.checked_add(term)
    }

    pub(crate) fn to_i64(self) -> Option<i64> {
        let low = self.0[0] as i64;
        let expected_ext = if low < 0 { u64::MAX } else { 0 };
        if self.0[1] == expected_ext && self.0[2] == expected_ext && self.0[3] == expected_ext {
            Some(low)
        } else {
            None
        }
    }

    pub(crate) fn to_u64(self) -> Option<u64> {
        if self.0[1] == 0 && self.0[2] == 0 && self.0[3] == 0 {
            Some(self.0[0])
        } else {
            None
        }
    }

    /// Convert to `f64`, matching `i128 as f64` exactly for values fitting in `i128` and
    /// rounding cleanly for larger magnitudes.
    pub(crate) fn to_f64(self) -> f64 {
        if self.is_zero() {
            return 0.0;
        }
        // Fast exact path when fitting in `i128`.
        let low_i128 = ((u128::from(self.0[1]) << 64) | u128::from(self.0[0])) as i128;
        let ext = if low_i128 < 0 { u64::MAX } else { 0 };
        if self.0[2] == ext && self.0[3] == ext {
            return low_i128 as f64;
        }
        let neg = self.is_negative();
        let abs = if neg {
            match self.checked_neg() {
                Some(v) => v.0,
                None => {
                    // Exact -2^255.
                    return -(2.0f64.powi(255));
                }
            }
        } else {
            self.0
        };
        // Round-to-nearest-even from 256-bit unsigned integer to binary64.
        let top_idx = (0..4).rev().find(|&i| abs[i] != 0).unwrap();
        let top_word = abs[top_idx];
        let msb = top_idx * 64 + (63 - top_word.leading_zeros() as usize);
        if msb < 53 {
            let val = abs[0] as f64;
            return if neg { -val } else { val };
        }
        let shift = msb - 52;
        let mut sig = extract_u64_at_bit(&abs, shift);
        let half = bit_is_set(&abs, shift - 1);
        let sticky = any_bit_below(&abs, shift - 1);
        if half && (sticky || (sig & 1) != 0) {
            sig += 1;
            if sig == (1u64 << 53) {
                sig >>= 1;
                let exp = (msb + 1) as i32;
                let f = build_f64_from_sig_exp(neg, sig, exp);
                return f;
            }
        }
        build_f64_from_sig_exp(neg, sig, msb as i32)
    }

    pub(crate) fn to_le_bytes(self) -> [u8; 32] {
        let mut out = [0u8; 32];
        for (i, &w) in self.0.iter().enumerate() {
            out[i * 8..(i + 1) * 8].copy_from_slice(&w.to_le_bytes());
        }
        out
    }

    pub(crate) fn from_le_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 32 {
            return Err(Error::InvalidSchema("invalid I256 byte length".into()));
        }
        let mut limbs = [0u64; 4];
        for (i, limb) in limbs.iter_mut().enumerate() {
            *limb = u64::from_le_bytes(bytes[i * 8..(i + 1) * 8].try_into().unwrap());
        }
        Ok(Self(limbs))
    }
}

fn mul_u64_u128(a: u64, b: u128) -> I256 {
    let b_lo = b as u64;
    let b_hi = (b >> 64) as u64;
    let p0 = u128::from(a) * u128::from(b_lo);
    let p1 = u128::from(a) * u128::from(b_hi);
    let w0 = p0 as u64;
    let mid = (p0 >> 64) + (p1 & u128::from(u64::MAX));
    let w1 = mid as u64;
    let w2 = ((p1 >> 64) + (mid >> 64)) as u64;
    // Max value: (2^64 - 1) * (2^128 - 1) < 2^192 < 2^255, so limb 3 is always 0.
    I256([w0, w1, w2, 0])
}

fn extract_u64_at_bit(limbs: &[u64; 4], bit: usize) -> u64 {
    let word = bit / 64;
    let off = bit % 64;
    let lo = limbs.get(word).copied().unwrap_or(0) >> off;
    let hi = if off == 0 {
        0
    } else {
        limbs.get(word + 1).copied().unwrap_or(0) << (64 - off)
    };
    lo | hi
}

fn bit_is_set(limbs: &[u64; 4], bit: usize) -> bool {
    let word = bit / 64;
    let off = bit % 64;
    (limbs.get(word).copied().unwrap_or(0) >> off) & 1 != 0
}

fn any_bit_below(limbs: &[u64; 4], bit: usize) -> bool {
    let word = bit / 64;
    let off = bit % 64;
    for limb in limbs.iter().take(word) {
        if *limb != 0 {
            return true;
        }
    }
    if off > 0 && word < 4 {
        let mask = (1u64 << off) - 1;
        if (limbs[word] & mask) != 0 {
            return true;
        }
    }
    false
}

fn build_f64_from_sig_exp(neg: bool, sig: u64, exp: i32) -> f64 {
    let biased = (exp + 1023) as u64;
    let bits = (u64::from(neg) << 63) | (biased << 52) | (sig & ((1u64 << 52) - 1));
    f64::from_bits(bits)
}

// ============================================================================
// Per-Group Accumulator State & Canonical Codec
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
enum AggAccState {
    CountStar,
    Count {
        non_null: i128,
    },
    SumI64 {
        sum: I256,
        non_null: i128,
    },
    SumU64 {
        sum: I256,
        non_null: i128,
    },
    SumF64 {
        sum: RetractableFloatSum,
        non_null: i128,
    },
    Avg {
        int_sum: I256,
        float_sum: RetractableFloatSum,
        non_null: i128,
    },
    /// Cached current extremum value and its exact consolidated multiplicity (`> 0`) for this
    /// group (`None` iff no positive-weight non-null values exist in `extremum_spines[i]`).
    Extremum {
        cached: Option<(OrdValue, i128)>,
    },
}

impl AggAccState {
    fn empty_for(spec: &VecAggSpec) -> Self {
        match spec.kind {
            AggKind::CountStar => Self::CountStar,
            AggKind::Count => Self::Count { non_null: 0 },
            AggKind::Sum => match spec.output_type {
                DataType::Float64 | DataType::Float32 => Self::SumF64 {
                    sum: RetractableFloatSum::default(),
                    non_null: 0,
                },
                DataType::UInt64 => Self::SumU64 {
                    sum: I256::ZERO,
                    non_null: 0,
                },
                _ => Self::SumI64 {
                    sum: I256::ZERO,
                    non_null: 0,
                },
            },
            AggKind::Avg => Self::Avg {
                int_sum: I256::ZERO,
                float_sum: RetractableFloatSum::default(),
                non_null: 0,
            },
            AggKind::Min | AggKind::Max => Self::Extremum { cached: None },
        }
    }

    fn is_zero(&self) -> bool {
        match self {
            Self::CountStar => true,
            Self::Extremum { cached } => cached.is_none(),
            Self::Count { non_null } => *non_null == 0,
            Self::SumI64 { sum, non_null } | Self::SumU64 { sum, non_null } => {
                *non_null == 0 && sum.is_zero()
            }
            Self::SumF64 { sum, non_null } => {
                *non_null == 0 && *sum == RetractableFloatSum::default()
            }
            Self::Avg {
                int_sum,
                float_sum,
                non_null,
            } => {
                *non_null == 0 && int_sum.is_zero() && *float_sum == RetractableFloatSum::default()
            }
        }
    }

    /// Apply a weighted non-null argument value (coerced/evaluated identically to OLAP).
    fn apply_weighted(&mut self, val: &Value, weight: i128, spec: &VecAggSpec) -> Result<()> {
        if weight == 0 || matches!(val, Value::Null) {
            return Ok(());
        }
        match self {
            Self::CountStar | Self::Extremum { .. } => Ok(()),
            Self::Count { non_null } => {
                *non_null = non_null.checked_add(weight).ok_or_else(|| {
                    Error::SqlExec(if spec.distinct {
                        "COUNT(DISTINCT) overflow".into()
                    } else {
                        "COUNT overflow".into()
                    })
                })?;
                Ok(())
            }
            Self::SumI64 { sum, non_null } => {
                let coerced = coerce_value(val.clone(), DataType::Int64)?;
                let Value::Int64(x) = coerced else {
                    return Err(Error::InvalidSchema(
                        "SUM(INT64) argument did not coerce to INT64".into(),
                    ));
                };
                *sum = sum
                    .checked_add_mul_i64(x, weight)
                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                *non_null = non_null
                    .checked_add(weight)
                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                Ok(())
            }
            Self::SumU64 { sum, non_null } => {
                let coerced = coerce_value(val.clone(), DataType::UInt64)?;
                let Value::UInt64(x) = coerced else {
                    return Err(Error::InvalidSchema(
                        "SUM(UINT64) argument did not coerce to UINT64".into(),
                    ));
                };
                *sum = sum
                    .checked_add_mul_u64(x, weight)
                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                *non_null = non_null
                    .checked_add(weight)
                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                Ok(())
            }
            Self::SumF64 { sum, non_null } => {
                let coerced = coerce_value(val.clone(), DataType::Float64)?;
                let Value::Float64(x) = coerced else {
                    return Err(Error::InvalidSchema(
                        "SUM(FLOAT64) argument did not coerce to FLOAT64".into(),
                    ));
                };
                sum.add_weighted(x, weight)?;
                *non_null = non_null
                    .checked_add(weight)
                    .ok_or_else(|| Error::SqlExec("SUM(FLOAT64) count overflow".into()))?;
                Ok(())
            }
            Self::Avg {
                int_sum,
                float_sum,
                non_null,
            } => {
                match val {
                    Value::Int32(x) => {
                        *int_sum = int_sum
                            .checked_add_mul_i64(i64::from(*x), weight)
                            .ok_or_else(|| {
                                Error::SqlExec("AVG integer subtotal overflow".into())
                            })?;
                    }
                    Value::Int64(x) => {
                        *int_sum = int_sum.checked_add_mul_i64(*x, weight).ok_or_else(|| {
                            Error::SqlExec("AVG integer subtotal overflow".into())
                        })?;
                    }
                    Value::UInt64(x) => {
                        *int_sum = int_sum.checked_add_mul_u64(*x, weight).ok_or_else(|| {
                            Error::SqlExec("AVG integer subtotal overflow".into())
                        })?;
                    }
                    Value::Float32(x) => {
                        float_sum.add_weighted(f64::from(*x), weight)?;
                    }
                    Value::Float64(x) => {
                        float_sum.add_weighted(*x, weight)?;
                    }
                    other => {
                        let Value::Float64(x) = coerce_value(other.clone(), DataType::Float64)?
                        else {
                            unreachable!()
                        };
                        float_sum.add_weighted(x, weight)?;
                    }
                }
                *non_null = non_null
                    .checked_add(weight)
                    .ok_or_else(|| Error::SqlExec("AVG count overflow".into()))?;
                Ok(())
            }
        }
    }

    fn finalize_value(&self, total_weight: i128, spec: &VecAggSpec) -> Result<Value> {
        match self {
            Self::CountStar => {
                let c = i64::try_from(total_weight)
                    .map_err(|_| Error::SqlExec("COUNT overflow".into()))?;
                Ok(Value::Int64(c))
            }
            Self::Count { non_null } => {
                let c = i64::try_from(*non_null).map_err(|_| {
                    Error::SqlExec(if spec.distinct {
                        "COUNT(DISTINCT) overflow".into()
                    } else {
                        "COUNT overflow".into()
                    })
                })?;
                Ok(Value::Int64(c))
            }
            Self::SumI64 { sum, non_null } => {
                if *non_null <= 0 {
                    return Ok(Value::Null);
                }
                let s = sum
                    .to_i64()
                    .ok_or_else(|| Error::SqlExec("SUM(INT64) overflow".into()))?;
                Ok(Value::Int64(s))
            }
            Self::SumU64 { sum, non_null } => {
                if *non_null <= 0 {
                    return Ok(Value::Null);
                }
                let s = sum
                    .to_u64()
                    .ok_or_else(|| Error::SqlExec("SUM(UINT64) overflow".into()))?;
                Ok(Value::UInt64(s))
            }
            Self::SumF64 { sum, non_null } => {
                if *non_null <= 0 {
                    return Ok(Value::Null);
                }
                Ok(Value::Float64(sum.finalize()))
            }
            Self::Avg {
                int_sum,
                float_sum,
                non_null,
            } => {
                if *non_null <= 0 {
                    return Ok(Value::Null);
                }
                let count_u64 = u64::try_from(*non_null)
                    .map_err(|_| Error::SqlExec("AVG count overflow".into()))?;
                let f = float_sum.finalize();
                if f.is_nan() {
                    return Ok(Value::Float64(f64::from_bits(CANONICAL_NAN_BITS)));
                }
                let res = (int_sum.to_f64() + f) / (count_u64 as f64);
                let out = if res.is_nan() {
                    f64::from_bits(CANONICAL_NAN_BITS)
                } else {
                    res
                };
                Ok(Value::Float64(out))
            }
            Self::Extremum { cached } => {
                Ok(cached.as_ref().map_or(Value::Null, |(v, _)| v.0.clone()))
            }
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::CountStar => out.push(0),
            Self::Count { non_null } => {
                out.push(1);
                out.extend_from_slice(&non_null.to_le_bytes());
            }
            Self::SumI64 { sum, non_null } => {
                out.push(2);
                out.extend_from_slice(&sum.to_le_bytes());
                out.extend_from_slice(&non_null.to_le_bytes());
            }
            Self::SumU64 { sum, non_null } => {
                out.push(3);
                out.extend_from_slice(&sum.to_le_bytes());
                out.extend_from_slice(&non_null.to_le_bytes());
            }
            Self::SumF64 { sum, non_null } => {
                out.push(4);
                out.extend_from_slice(&non_null.to_le_bytes());
                let mut fbuf = Vec::new();
                sum.encode_canonical(&mut fbuf);
                out.extend_from_slice(&(fbuf.len() as u32).to_le_bytes());
                out.extend_from_slice(&fbuf);
            }
            Self::Avg {
                int_sum,
                float_sum,
                non_null,
            } => {
                out.push(5);
                out.extend_from_slice(&int_sum.to_le_bytes());
                out.extend_from_slice(&non_null.to_le_bytes());
                let mut fbuf = Vec::new();
                float_sum.encode_canonical(&mut fbuf);
                out.extend_from_slice(&(fbuf.len() as u32).to_le_bytes());
                out.extend_from_slice(&fbuf);
            }
            Self::Extremum { cached } => {
                out.push(6);
                match cached {
                    None => out.push(0),
                    Some((val, weight)) => {
                        out.push(1);
                        val.0.encode(out);
                        out.extend_from_slice(&weight.to_le_bytes());
                    }
                }
            }
        }
    }

    fn decode(bytes: &[u8], pos: &mut usize) -> Result<Self> {
        let invalid = || Error::InvalidSchema("truncated group accumulator state".into());
        let tag = *bytes.get(*pos).ok_or_else(invalid)?;
        *pos += 1;
        match tag {
            0 => Ok(Self::CountStar),
            1 => {
                let slice = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                *pos += 16;
                Ok(Self::Count {
                    non_null: i128::from_le_bytes(slice.try_into().unwrap()),
                })
            }
            2 => {
                let s = bytes.get(*pos..*pos + 32).ok_or_else(invalid)?;
                *pos += 32;
                let c = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                *pos += 16;
                Ok(Self::SumI64 {
                    sum: I256::from_le_bytes(s)?,
                    non_null: i128::from_le_bytes(c.try_into().unwrap()),
                })
            }
            3 => {
                let s = bytes.get(*pos..*pos + 32).ok_or_else(invalid)?;
                *pos += 32;
                let c = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                *pos += 16;
                Ok(Self::SumU64 {
                    sum: I256::from_le_bytes(s)?,
                    non_null: i128::from_le_bytes(c.try_into().unwrap()),
                })
            }
            4 => {
                let c = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                *pos += 16;
                let len_b = bytes.get(*pos..*pos + 4).ok_or_else(invalid)?;
                *pos += 4;
                let len = u32::from_le_bytes(len_b.try_into().unwrap()) as usize;
                let fslice = bytes.get(*pos..*pos + len).ok_or_else(invalid)?;
                *pos += len;
                Ok(Self::SumF64 {
                    sum: RetractableFloatSum::decode_canonical(fslice)?,
                    non_null: i128::from_le_bytes(c.try_into().unwrap()),
                })
            }
            5 => {
                let is = bytes.get(*pos..*pos + 32).ok_or_else(invalid)?;
                *pos += 32;
                let c = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                *pos += 16;
                let len_b = bytes.get(*pos..*pos + 4).ok_or_else(invalid)?;
                *pos += 4;
                let len = u32::from_le_bytes(len_b.try_into().unwrap()) as usize;
                let fslice = bytes.get(*pos..*pos + len).ok_or_else(invalid)?;
                *pos += len;
                Ok(Self::Avg {
                    int_sum: I256::from_le_bytes(is)?,
                    float_sum: RetractableFloatSum::decode_canonical(fslice)?,
                    non_null: i128::from_le_bytes(c.try_into().unwrap()),
                })
            }
            6 => {
                let present = *bytes.get(*pos).ok_or_else(invalid)?;
                *pos += 1;
                match present {
                    0 => Ok(Self::Extremum { cached: None }),
                    1 => {
                        let mut slice = &bytes[*pos..];
                        let start_len = slice.len();
                        let val = Value::decode(&mut slice)?;
                        *pos += start_len - slice.len();
                        let w_slice = bytes.get(*pos..*pos + 16).ok_or_else(invalid)?;
                        *pos += 16;
                        let weight = i128::from_le_bytes(w_slice.try_into().unwrap());
                        Ok(Self::Extremum {
                            cached: Some((OrdValue(val), weight)),
                        })
                    }
                    other => Err(Error::InvalidSchema(format!(
                        "invalid extremum cache tag {other}"
                    ))),
                }
            }
            other => Err(Error::InvalidSchema(format!(
                "invalid group accumulator tag {other}"
            ))),
        }
    }
}

fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(value) => value.len(),
        Value::VarBytes(value) => value.len(),
        _ => 0,
    }
}

#[derive(Debug, Clone)]
struct GroupState {
    group_values: Vec<Value>,
    total_weight: i128,
    aggs: Vec<AggAccState>,
}

impl GroupState {
    fn empty(group_values: Vec<Value>, specs: &[VecAggSpec]) -> Self {
        Self {
            group_values,
            total_weight: 0,
            aggs: specs.iter().map(AggAccState::empty_for).collect(),
        }
    }

    fn is_all_zero(&self) -> bool {
        self.total_weight == 0 && self.aggs.iter().all(AggAccState::is_zero)
    }

    fn output_bytes(&self) -> usize {
        let heap = self.group_values.iter().fold(0usize, |bytes, value| {
            bytes.saturating_add(value_heap_bytes(value))
        });
        self.aggs
            .iter()
            .fold(heap, |bytes, acc| {
                if let AggAccState::Extremum {
                    cached: Some((value, _)),
                } = acc
                {
                    bytes.saturating_add(value_heap_bytes(&value.0))
                } else {
                    bytes
                }
            })
            .saturating_add(
                self.group_values
                    .len()
                    .saturating_add(self.aggs.len())
                    .saturating_mul(size_of::<Value>()),
            )
            .saturating_add(size_of::<Vec<Value>>() + size_of::<i64>())
    }

    fn encode_bytes(&self) -> usize {
        let keys = self.group_values.iter().fold(24usize, |bytes, value| {
            bytes
                .saturating_add(value_heap_bytes(value))
                .saturating_add(9)
        });
        self.aggs.iter().fold(keys, |bytes, acc| {
            let extra = match acc {
                AggAccState::CountStar => 1,
                AggAccState::Count { .. } => 17,
                AggAccState::SumI64 { .. } | AggAccState::SumU64 { .. } => 49,
                AggAccState::SumF64 { .. } | AggAccState::Avg { .. } => {
                    // Three i128 counters, the canonical limb header and all possible limbs.
                    55 + size_of::<RetractableFloatSum>()
                }
                AggAccState::Extremum { cached: None } => 2,
                AggAccState::Extremum {
                    cached: Some((value, _)),
                } => 27usize.saturating_add(value_heap_bytes(&value.0)),
            };
            bytes.saturating_add(extra)
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encode_bytes());
        out.extend_from_slice(&(self.group_values.len() as u32).to_le_bytes());
        for v in &self.group_values {
            v.encode(&mut out);
        }
        out.extend_from_slice(&self.total_weight.to_le_bytes());
        out.extend_from_slice(&(self.aggs.len() as u32).to_le_bytes());
        for a in &self.aggs {
            a.encode(&mut out);
        }
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Error::InvalidSchema("truncated GroupState blob".into());
        let mut pos = 0usize;
        let ng_b = bytes.get(pos..pos + 4).ok_or_else(invalid)?;
        pos += 4;
        let ng = u32::from_le_bytes(ng_b.try_into().unwrap()) as usize;
        let mut group_values = Vec::with_capacity(ng);
        for _ in 0..ng {
            let mut slice = &bytes[pos..];
            let start_len = slice.len();
            let v = Value::decode(&mut slice)?;
            pos += start_len - slice.len();
            group_values.push(v);
        }
        let tw_b = bytes.get(pos..pos + 16).ok_or_else(invalid)?;
        pos += 16;
        let total_weight = i128::from_le_bytes(tw_b.try_into().unwrap());
        let na_b = bytes.get(pos..pos + 4).ok_or_else(invalid)?;
        pos += 4;
        let na = u32::from_le_bytes(na_b.try_into().unwrap()) as usize;
        let mut aggs = Vec::with_capacity(na);
        for _ in 0..na {
            aggs.push(AggAccState::decode(bytes, &mut pos)?);
        }
        Ok(Self {
            group_values,
            total_weight,
            aggs,
        })
    }

    fn finalize_row(&self, specs: &[VecAggSpec]) -> Result<Vec<Value>> {
        let mut row = Vec::with_capacity(self.group_values.len() + specs.len());
        row.extend(self.group_values.iter().cloned());
        for (acc, spec) in self.aggs.iter().zip(specs.iter()) {
            row.push(acc.finalize_value(self.total_weight, spec)?);
        }
        Ok(row)
    }
}

// ============================================================================
// SpineGroupByOp
// ============================================================================

fn state_spine_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("group_key", ArrowDataType::BinaryView, false),
        Field::new("state_blob", ArrowDataType::BinaryView, false),
    ]))
}

fn distinct_spine_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("group_key", ArrowDataType::BinaryView, false),
        Field::new("arg_val", ArrowDataType::BinaryView, false),
    ]))
}

fn extremum_spine_schema(dt: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("group_key", ArrowDataType::BinaryView, false),
        Field::new("arg_val", dt.to_arrow_type(), false),
    ]))
}

fn encode_group_key_prefix(group_key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(group_key.len() + 4);
    encode_value_ordered(&Value::VarBytes(group_key.to_vec()), true, false, &mut out);
    out
}

fn encode_group_keys_for_batch(
    batch: &RecordBatch,
    group_by: &[VecExpr],
    group_types: &[DataType],
) -> Result<(Vec<Vec<u8>>, Vec<ColumnarValue>)> {
    let n = batch.num_rows();
    if group_by.is_empty() {
        return Ok((vec![Vec::new(); n], Vec::new()));
    }
    let mut evaled = Vec::with_capacity(group_by.len());
    for expr in group_by {
        evaled.push(expr.eval(batch, &[])?);
    }
    let mut raw_keys = vec![Vec::new(); n];
    for (row, key_buf) in raw_keys.iter_mut().enumerate().take(n) {
        for (col_idx, cv) in evaled.iter().enumerate() {
            let v = cv.value_at(row)?;
            let coerced = if matches!(v, Value::Null) {
                Value::Null
            } else {
                coerce_value(v, group_types[col_idx])?
            };
            encode_value_ordered(&coerced, true, false, key_buf);
        }
    }
    Ok((raw_keys, evaled))
}

fn extract_group_values_at(
    evaled: &[ColumnarValue],
    group_types: &[DataType],
    row: usize,
) -> Result<Vec<Value>> {
    let mut vals = Vec::with_capacity(evaled.len());
    for (col_idx, cv) in evaled.iter().enumerate() {
        let v = cv.value_at(row)?;
        let coerced = if matches!(v, Value::Null) {
            Value::Null
        } else {
            coerce_value(v, group_types[col_idx])?
        };
        vals.push(coerced);
    }
    Ok(vals)
}

fn normalize_distinct_arg(val: Value, spec: &VecAggSpec) -> Result<Value> {
    if matches!(val, Value::Null) {
        return Ok(Value::Null);
    }
    match spec.kind {
        AggKind::Sum => coerce_value(val, spec.output_type),
        AggKind::Count | AggKind::Avg => Ok(val),
        _ => Ok(val),
    }
}

fn build_two_binary_batch(
    schema: &SchemaRef,
    col0: &[Vec<u8>],
    col1: &[Vec<u8>],
    weights: &[i64],
) -> Result<ExecBatch> {
    let n = col0.len();
    let mut b0 = BinaryViewBuilder::with_capacity(n);
    let mut b1 = BinaryViewBuilder::with_capacity(n);
    for i in 0..n {
        b0.append_value(&col0[i]);
        b1.append_value(&col1[i]);
    }
    let rb = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(b0.finish()) as ArrayRef,
            Arc::new(b1.finish()) as ArrayRef,
        ],
    )?;
    ExecBatch::with_weights(rb, Int64Array::from(weights.to_vec()))
}

pub struct PreparedGroupByStep {
    state_update: PreparedSpineUpdate,
    extremum_updates: Vec<Option<PreparedSpineUpdate>>,
    distinct_updates: Vec<Option<PreparedSpineUpdate>>,
    out_delta: SpineSnapshot,
}

impl PreparedGroupByStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    /// Upper bound on the retired spine owners [`SpineGroupByOp::apply_prepared_into`] pushes.
    #[inline]
    pub fn retired_spine_count(&self) -> usize {
        1 + self.extremum_updates.len() + self.distinct_updates.len()
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        let ext: u64 = self
            .extremum_updates
            .iter()
            .flatten()
            .map(PreparedSpineUpdate::added_compactions)
            .fold(0u64, u64::saturating_add);
        let dist: u64 = self
            .distinct_updates
            .iter()
            .flatten()
            .map(PreparedSpineUpdate::added_compactions)
            .fold(0u64, u64::saturating_add);
        self.state_update
            .added_compactions()
            .saturating_add(ext)
            .saturating_add(dist)
    }
}

pub struct SpineGroupByOp {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    group_by: Vec<VecExpr>,
    group_types: Vec<DataType>,
    aggs: Vec<VecAggSpec>,
    state_spine: ColumnarSpine,
    extremum_spines: Vec<Option<ColumnarSpine>>,
    distinct_spines: Vec<Option<ColumnarSpine>>,
}

impl SpineGroupByOp {
    pub fn new(
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        group_by: Vec<VecExpr>,
        group_types: Vec<DataType>,
        aggs: Vec<VecAggSpec>,
        factory: &SpineFactory,
    ) -> Self {
        let state_schema = state_spine_schema();
        let state_key_spec = SpineKeySpec::SortPrefix {
            prefix_cols: vec![(0, SortKeyDir::asc())],
            prefix_types: vec![DataType::VarBytes],
            append_row_tiebreaker: true,
        };
        let state_spine = factory
            .create_spine(state_schema, state_key_spec)
            .expect("state_spine SpineKeySpec is always valid");

        let mut extremum_spines = Vec::with_capacity(aggs.len());
        let mut distinct_spines = Vec::with_capacity(aggs.len());
        for spec in &aggs {
            match spec.kind {
                AggKind::Min | AggKind::Max => {
                    let is_min = spec.kind == AggKind::Min;
                    let ext_schema = extremum_spine_schema(spec.output_type);
                    let ext_key_spec = SpineKeySpec::External {
                        sort_dirs: vec![
                            SortKeyDir::asc(),
                            SortKeyDir {
                                asc: is_min,
                                nulls_first: false,
                            },
                        ],
                        bloom_extractor: BloomKeyExtractor::SortPrefix(vec![(
                            DataType::VarBytes,
                            SortKeyDir::asc(),
                        )]),
                    };
                    extremum_spines.push(Some(
                        factory
                            .create_spine(ext_schema, ext_key_spec)
                            .expect("extremum_spine SpineKeySpec is always valid"),
                    ));
                    distinct_spines.push(None);
                }
                AggKind::Count | AggKind::Sum | AggKind::Avg if spec.distinct => {
                    extremum_spines.push(None);
                    let dist_schema = distinct_spine_schema();
                    let dist_key_spec = SpineKeySpec::SortPrefix {
                        prefix_cols: vec![(0, SortKeyDir::asc())],
                        prefix_types: vec![DataType::VarBytes],
                        append_row_tiebreaker: true,
                    };
                    distinct_spines.push(Some(
                        factory
                            .create_spine(dist_schema, dist_key_spec)
                            .expect("distinct_spine SpineKeySpec is always valid"),
                    ));
                }
                _ => {
                    extremum_spines.push(None);
                    distinct_spines.push(None);
                }
            }
        }

        Self {
            input_schema,
            output_schema,
            group_by,
            group_types,
            aggs,
            state_spine,
            extremum_spines,
            distinct_spines,
        }
    }

    #[inline]
    pub fn is_ungrouped(&self) -> bool {
        self.group_by.is_empty()
    }

    pub fn spine_count(&self) -> usize {
        1 + self.extremum_spines.iter().flatten().count()
            + self.distinct_spines.iter().flatten().count()
    }

    /// Initial empty-table output row for ungrouped aggregates (`SELECT COUNT(*), SUM(x)...`
    /// returns 1 row `(0, NULL, ...)` on an empty table). Returns `None` for grouped queries.
    pub fn initial_empty_output(&self, factory: &SpineFactory) -> Result<Option<SpineSnapshot>> {
        if !self.is_ungrouped() {
            return Ok(None);
        }
        let empty_state = GroupState::empty(Vec::new(), &self.aggs);
        let row = empty_state.finalize_row(&self.aggs)?;
        let rb = rows_to_record_batch(&self.output_schema, &[row])?;
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64]))?;
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.output_schema));
        consolidator.push_batch(&eb)?;
        Ok(Some(consolidator.finish()?))
    }

    fn lookup_old_state(
        state_cursor: &mut SpinePrefixCursor,
        group_key_prefix: &[u8],
    ) -> Result<Option<(Vec<u8>, GroupState)>> {
        let (first_pos, _) = state_cursor.first_positive_under_prefix(group_key_prefix)?;
        let Some((eb, row, _)) = first_pos else {
            return Ok(None);
        };
        let blob_col = eb
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryViewArray>()
            .ok_or_else(|| {
                Error::InvalidSchema("state_spine column 1 is not BinaryViewArray".into())
            })?;
        let blob = blob_col.value(row).to_vec();
        let state = GroupState::decode(&blob)?;
        Ok(Some((blob, state)))
    }

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedGroupByStep> {
        if delta.is_physically_empty() {
            let state_update = self
                .state_spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(self.state_spine.schema())))?;
            let extremum_updates = self
                .extremum_spines
                .iter()
                .map(|opt| {
                    opt.as_ref()
                        .map(|s| s.prepare_delta(&ExecBatch::empty(Arc::clone(s.schema()))))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            let distinct_updates = self
                .distinct_spines
                .iter()
                .map(|opt| {
                    opt.as_ref()
                        .map(|s| s.prepare_delta(&ExecBatch::empty(Arc::clone(s.schema()))))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            return Ok(PreparedGroupByStep {
                state_update,
                extremum_updates,
                distinct_updates,
                out_delta: factory.empty_snapshot(Arc::clone(&self.output_schema)),
            });
        }

        // 1. Stage all extremum_spines and distinct_spines in bounded memory without mutating live spines.
        let mut new_ext_snaps: Vec<Option<SpineSnapshot>> = Vec::with_capacity(self.aggs.len());
        let mut extremum_updates: Vec<Option<PreparedSpineUpdate>> =
            Vec::with_capacity(self.aggs.len());

        let mut old_dist_snaps: Vec<Option<SpineSnapshot>> = Vec::with_capacity(self.aggs.len());
        let mut staged_dist_snaps: Vec<Option<SpineSnapshot>> = Vec::with_capacity(self.aggs.len());
        let mut distinct_updates: Vec<Option<PreparedSpineUpdate>> =
            Vec::with_capacity(self.aggs.len());

        for (i, spec) in self.aggs.iter().enumerate() {
            if let Some(ext_spine) = &self.extremum_spines[i] {
                let is_min = spec.kind == AggKind::Min;
                let arg_expr = spec
                    .arg
                    .as_ref()
                    .ok_or_else(|| Error::InvalidSchema("MIN/MAX requires an argument".into()))?;
                let out_ty = spec.output_type;
                let ext_schema = Arc::clone(ext_spine.schema());
                let group_by = &self.group_by;
                let group_types = &self.group_types;

                let (staged_runs, _) = ext_spine.stage_snapshot_with_keys(delta, |eb| {
                    let n = eb.num_rows();
                    if n == 0 {
                        return Ok(None);
                    }
                    let (gkeys, _) = encode_group_keys_for_batch(&eb.batch, group_by, group_types)?;
                    let arg_cv = arg_expr.eval(&eb.batch, &[])?;
                    let ws = eb.weights_slice();
                    let mut kept_gkeys: Vec<Value> = Vec::new();
                    let mut kept_vals: Vec<Value> = Vec::new();
                    let mut kept_ws: Vec<i64> = Vec::new();
                    let mut enc_keys: Vec<Vec<u8>> = Vec::new();
                    for (row, gkey) in gkeys.into_iter().enumerate().take(n) {
                        let w = ws.map_or(1i64, |s| s[row]);
                        if w == 0 {
                            continue;
                        }
                        let raw_val = arg_cv.value_at(row)?;
                        if matches!(raw_val, Value::Null) {
                            continue;
                        }
                        let coerced = coerce_value(raw_val, out_ty)?;
                        let mut kbuf = Vec::with_capacity(gkey.len() + 16);
                        let gk_val = Value::VarBytes(gkey);
                        encode_value_ordered(&gk_val, true, false, &mut kbuf);
                        encode_value_ordered(&coerced, is_min, false, &mut kbuf);
                        kept_gkeys.push(gk_val);
                        kept_vals.push(coerced);
                        kept_ws.push(w);
                        enc_keys.push(kbuf);
                    }
                    if kept_ws.is_empty() {
                        return Ok(None);
                    }
                    let rows: Vec<Vec<Value>> = kept_gkeys
                        .into_iter()
                        .zip(kept_vals)
                        .map(|(g, v)| vec![g, v])
                        .collect();
                    let rb = rows_to_record_batch(&ext_schema, &rows)?;
                    let out_eb = ExecBatch::with_weights(rb, Int64Array::from(kept_ws))?;
                    let keys = EncodedKeys::from_row_keys(&enc_keys)?;
                    Ok(Some((out_eb, keys)))
                })?;

                let upd = ext_spine.prepare_from_staged_runs_inner(staged_runs, true)?;
                new_ext_snaps.push(Some(upd.snapshot()));
                extremum_updates.push(Some(upd));
            } else {
                new_ext_snaps.push(None);
                extremum_updates.push(None);
            }

            if let Some(dist_spine) = &self.distinct_spines[i] {
                let arg_expr = spec.arg.as_ref().ok_or_else(|| {
                    Error::InvalidSchema("DISTINCT aggregate requires an argument".into())
                })?;
                let dist_schema = Arc::clone(dist_spine.schema());
                let group_by = &self.group_by;
                let group_types = &self.group_types;
                let dist_key_spec = dist_spine.key_spec().clone();

                let (staged_runs, staged_snap) =
                    dist_spine.stage_snapshot_with_keys(delta, |eb| {
                        let n = eb.num_rows();
                        if n == 0 {
                            return Ok(None);
                        }
                        let (gkeys, _) =
                            encode_group_keys_for_batch(&eb.batch, group_by, group_types)?;
                        let arg_cv = arg_expr.eval(&eb.batch, &[])?;
                        let ws = eb.weights_slice();
                        let mut col0: Vec<Vec<u8>> = Vec::new();
                        let mut col1: Vec<Vec<u8>> = Vec::new();
                        let mut out_ws: Vec<i64> = Vec::new();
                        for (row, gkey) in gkeys.into_iter().enumerate().take(n) {
                            let w = ws.map_or(1i64, |s| s[row]);
                            if w == 0 {
                                continue;
                            }
                            let raw_val = arg_cv.value_at(row)?;
                            if matches!(raw_val, Value::Null) {
                                continue;
                            }
                            let norm = normalize_distinct_arg(raw_val, spec)?;
                            let mut vbuf = Vec::new();
                            norm.encode(&mut vbuf);
                            col0.push(gkey);
                            col1.push(vbuf);
                            out_ws.push(w);
                        }
                        if out_ws.is_empty() {
                            return Ok(None);
                        }
                        let out_eb = build_two_binary_batch(&dist_schema, &col0, &col1, &out_ws)?;
                        let keys = dist_key_spec.encode_keys(&out_eb.batch)?;
                        Ok(Some((out_eb, keys)))
                    })?;

                old_dist_snaps.push(Some(dist_spine.snapshot()));
                staged_dist_snaps.push(Some(staged_snap));
                let upd = dist_spine.prepare_from_staged_runs_inner(staged_runs, true)?;
                distinct_updates.push(Some(upd));
            } else {
                old_dist_snaps.push(None);
                staged_dist_snaps.push(None);
                distinct_updates.push(None);
            }
        }

        // 2. Sort incoming `delta` by `encoded_group_key || full_row` in a bounded ephemeral spine
        //    so we stream one group at a time in O(1) RAM regardless of group cardinality.
        let mut temp_sort_spine = ColumnarSpine::new(
            Arc::clone(&self.input_schema),
            SpineKeySpec::External {
                sort_dirs: vec![SortKeyDir::asc()],
                bloom_extractor: BloomKeyExtractor::SortPrefix(vec![(
                    DataType::VarBytes,
                    SortKeyDir::asc(),
                )]),
            },
            factory.mem_budget_bytes,
            Arc::clone(&factory.memory),
            SpineBacking::ephemeral(Arc::clone(&factory.spill)),
            factory.target_batch_size,
            None,
        )?;
        temp_sort_spine.set_enable_bloom(false);
        let group_by = &self.group_by;
        let group_types = &self.group_types;
        let (_, grouped_delta_snap) = temp_sort_spine.stage_snapshot_with_keys(delta, |eb| {
            let n = eb.num_rows();
            if n == 0 {
                return Ok(None);
            }
            let (gkeys, _) = encode_group_keys_for_batch(&eb.batch, group_by, group_types)?;
            let row_ties = encode_row_key_columns(&eb.batch)?;
            let mut full_keys = Vec::with_capacity(n);
            for (gkey, tie) in gkeys.into_iter().zip(row_ties) {
                let mut kbuf = Vec::with_capacity(gkey.len() + tie.len() + 4);
                encode_value_ordered(&Value::VarBytes(gkey), true, false, &mut kbuf);
                kbuf.extend_from_slice(&tie);
                full_keys.push(kbuf);
            }
            let enc = EncodedKeys::from_row_keys(&full_keys)?;
            Ok(Some((eb.clone(), enc)))
        })?;

        // 3. Stream `grouped_delta_snap` group-by-group, updating states & emitting exact output deltas.
        let old_state_snap = self.state_spine.snapshot();
        let mut old_state_cursor = old_state_snap.reusable_prefix_cursor(16)?;
        let mut new_ext_cursors: Vec<Option<SpinePrefixCursor>> =
            (0..self.aggs.len()).map(|_| None).collect();
        let mut ext_needs_compaction: Vec<bool> = vec![false; self.aggs.len()];
        let mut old_dist_probes: Vec<Option<SpineWeightProbe>> = old_dist_snaps
            .iter()
            .map(|opt| opt.as_ref().map(SpineSnapshot::weight_probe))
            .collect();
        let state_schema = Arc::clone(self.state_spine.schema());
        let mut state_delta_consolidator =
            factory.create_temp_consolidator(Arc::clone(&state_schema));
        let mut out_delta_consolidator =
            factory.create_temp_consolidator(Arc::clone(&self.output_schema));

        let mut state_col0_buf: Vec<Vec<u8>> = Vec::new();
        let mut state_col1_buf: Vec<Vec<u8>> = Vec::new();
        let mut state_w_buf: Vec<i64> = Vec::new();
        let mut out_rows_buf: Vec<Vec<Value>> = Vec::new();
        let mut out_w_buf: Vec<i64> = Vec::new();
        let flush_chunk = factory.target_batch_size.max(1);
        let flush_bytes_cap = (factory.memory.limit_bytes() / 16)
            .clamp(16 * 1024, 128 * 1024)
            .min((factory.memory.limit_bytes() / 4).max(1));
        let mut state_buf_res =
            factory
                .memory
                .reserve_with_kind("dbsp_agg_state_buf", ReservationKind::Spine, None);
        let mut out_buf_res =
            factory
                .memory
                .reserve_with_kind("dbsp_agg_out_buf", ReservationKind::Spine, None);

        let flush_state_buf = |state_col0: &mut Vec<Vec<u8>>,
                               state_col1: &mut Vec<Vec<u8>>,
                               state_ws: &mut Vec<i64>,
                               state_res: &mut MemoryReservation,
                               state_cons: &mut DeltaConsolidator|
         -> Result<()> {
            if state_ws.is_empty() {
                state_res.release_all();
                return Ok(());
            }
            // The Arrow copy coexists with the buffered rows until they are cleared.
            let _phase = crate::exec::spill::workspace::phase_scope("state_conversion");
            let convert_res = state_res.split_off(state_res.reserved() / 2);
            let eb = build_two_binary_batch(&state_schema, state_col0, state_col1, state_ws)?;
            state_col0.clear();
            state_col1.clear();
            state_ws.clear();
            let res = state_cons.push_batch(&eb);
            drop(eb);
            drop(convert_res);
            state_res.release_all();
            res
        };
        let flush_out_buf = |out_rows: &mut Vec<Vec<Value>>,
                             out_ws: &mut Vec<i64>,
                             out_res: &mut MemoryReservation,
                             out_cons: &mut DeltaConsolidator|
         -> Result<()> {
            if out_ws.is_empty() {
                out_res.release_all();
                return Ok(());
            }
            // The Arrow copy coexists with the buffered rows until they are cleared.
            let _phase = crate::exec::spill::workspace::phase_scope("output_conversion");
            let convert_res = out_res.split_off(out_res.reserved() / 2);
            let rb = rows_to_record_batch(&self.output_schema, out_rows)?;
            out_rows.clear();
            let eb = ExecBatch::with_weights(rb, Int64Array::from(std::mem::take(out_ws)))?;
            let res = out_cons.push_batch(&eb);
            drop(eb);
            drop(convert_res);
            out_res.release_all();
            res
        };

        #[derive(Debug, Clone, Copy, Default)]
        struct ExtremumDeltaTracker {
            /// True if any positive-weight non-null delta row for this group had a value
            /// strictly better than `old_cached` (or `old_cached` was `None` and `w > 0`).
            better_pos_touched: bool,
            /// Net delta weight on rows whose coerced non-null value equals `old_cached`.
            dw_at_old: i128,
        }

        struct ActiveGroup {
            raw_key: Vec<u8>,
            prefix_key: Vec<u8>,
            old_blob: Option<Vec<u8>>,
            old_state: GroupState,
            new_state: GroupState,
            ext_trackers: Vec<ExtremumDeltaTracker>,
        }

        #[allow(clippy::too_many_arguments)]
        let finalize_group = |active: ActiveGroup,
                              new_ext_cursors: &mut [Option<SpinePrefixCursor>],
                              ext_needs_compaction: &mut [bool],
                              old_dist_probes: &mut [Option<SpineWeightProbe>],
                              state_col0: &mut Vec<Vec<u8>>,
                              state_col1: &mut Vec<Vec<u8>>,
                              state_ws: &mut Vec<i64>,
                              state_res: &mut MemoryReservation,
                              out_rows: &mut Vec<Vec<Value>>,
                              out_ws: &mut Vec<i64>,
                              out_res: &mut MemoryReservation,
                              state_cons: &mut DeltaConsolidator,
                              out_cons: &mut DeltaConsolidator|
         -> Result<()> {
            let mut new_state = active.new_state;
            // Apply any DISTINCT aggregate crossings for this group from `staged_dist_snaps`
            // using a shared forward-sweeping `SpineWeightProbe`.
            for (i, spec) in self.aggs.iter().enumerate() {
                if let (Some(old_dist_probe), Some(staged_dist)) =
                    (&mut old_dist_probes[i], &staged_dist_snaps[i])
                {
                    let cancelled = AtomicBool::new(false);
                    let mut d_iter =
                        staged_dist.seek_prefix_iter(&active.prefix_key, &cancelled)?;
                    while let Some((deb, dkeys)) = d_iter.next_batch()? {
                        let dws = deb.weights_slice();
                        let val_col = deb
                            .batch
                            .column(1)
                            .as_any()
                            .downcast_ref::<BinaryViewArray>()
                            .unwrap();
                        for r in 0..deb.num_rows() {
                            let dw = i128::from(dws.map_or(1i64, |s| s[r]));
                            if dw == 0 {
                                continue;
                            }
                            let old_w = old_dist_probe.get_weight(dkeys.key_at(r))?;
                            let new_w = old_w.checked_add(dw).ok_or_else(|| {
                                Error::SqlExec("DISTINCT aggregate weight overflow".into())
                            })?;
                            let eff = if old_w <= 0 && new_w > 0 {
                                1i128
                            } else if old_w > 0 && new_w <= 0 {
                                -1i128
                            } else {
                                0i128
                            };
                            if eff != 0 {
                                let mut vslice = val_col.value(r);
                                let val = Value::decode(&mut vslice)?;
                                new_state.aggs[i].apply_weighted(&val, eff, spec)?;
                            }
                        }
                    }
                }
            }

            // Update cached `MIN`/`MAX` accumulators (`F-022`):
            // - Skip probing `new_ext_snap` entirely when the cached extremum survives untouched
            //   (0 blocks decoded).
            // - On miss (strictly better value inserted or old extremum retracted to `<= 0`),
            //   probe via the lazily-created reusable `SpinePrefixCursor`, and mark the spine
            //   for proactive compaction if skipped cancelled tombstones hit the threshold.
            for (i, ext_snap_opt) in new_ext_snaps.iter().enumerate() {
                let Some(ext_snap) = ext_snap_opt else {
                    continue;
                };
                let old_cached = match &active.old_state.aggs[i] {
                    AggAccState::Extremum { cached } => cached.as_ref(),
                    _ => None,
                };
                let tracker = active.ext_trackers[i];
                let fast_new = match old_cached {
                    Some((old_ov, old_w)) if !tracker.better_pos_touched => {
                        let new_w = old_w
                            .checked_add(tracker.dw_at_old)
                            .ok_or_else(|| Error::SqlExec("MIN/MAX weight overflow".into()))?;
                        if new_w > 0 {
                            Some(Some((old_ov.clone(), new_w)))
                        } else {
                            None
                        }
                    }
                    None if !tracker.better_pos_touched => Some(None),
                    _ => None,
                };
                let new_cached = match fast_new {
                    Some(hit) => hit,
                    None => {
                        if new_ext_cursors[i].is_none() {
                            new_ext_cursors[i] = Some(ext_snap.reusable_prefix_cursor(16)?);
                        }
                        let _scope = crate::exec::spill::workspace::admission_scope(
                            "dbsp_aggregate",
                            "extremum_probe",
                        );
                        let cursor = new_ext_cursors[i].as_mut().unwrap();
                        let (first_pos, skipped) =
                            match cursor.first_positive_under_prefix(&active.prefix_key) {
                                // As for the old-state read: release this step's buffered
                                // transitions, then re-seek once.
                                Err(Error::MemoryLimitExceeded { .. })
                                    if !state_ws.is_empty() || !out_ws.is_empty() =>
                                {
                                    flush_state_buf(
                                        state_col0, state_col1, state_ws, state_res, state_cons,
                                    )?;
                                    flush_out_buf(out_rows, out_ws, out_res, out_cons)?;
                                    cursor.first_positive_under_prefix(&active.prefix_key)?
                                }
                                probe => probe?,
                            };
                        if skipped >= EXTREMUM_TOMBSTONE_COMPACT_THRESHOLD {
                            ext_needs_compaction[i] = true;
                        }
                        match first_pos {
                            Some((eb, row, weight)) => {
                                let val = extract_value_at(eb.batch.column(1).as_ref(), row)?;
                                Some((OrdValue(val), i128::from(weight)))
                            }
                            None => None,
                        }
                    }
                };
                new_state.aggs[i] = AggAccState::Extremum { cached: new_cached };
            }

            let is_ungrouped = self.is_ungrouped();
            let old_emitted = is_ungrouped || active.old_state.total_weight > 0;
            let new_emitted = is_ungrouped || new_state.total_weight > 0;

            let _scope =
                crate::exec::spill::workspace::admission_scope("dbsp_aggregate", "finalize_group");
            let state_bytes = active
                .raw_key
                .len()
                .saturating_mul(2)
                .saturating_add(active.old_blob.as_ref().map_or(0, Vec::len))
                .saturating_add(new_state.encode_bytes())
                .saturating_add(2 * (size_of::<i64>() + 2 * size_of::<Vec<u8>>()))
                .saturating_add(768);
            let output_bytes = usize::from(old_emitted)
                .saturating_mul(active.old_state.output_bytes())
                .saturating_add(usize::from(new_emitted).saturating_mul(new_state.output_bytes()))
                .saturating_add(
                    self.output_schema
                        .fields()
                        .len()
                        .saturating_add(1)
                        .saturating_mul(384),
                );
            let mut state_transition = state_res.sibling("dbsp_agg_state_transition");
            let mut out_transition = out_res.sibling("dbsp_agg_out_transition");
            if state_transition
                .try_grow(state_bytes.saturating_mul(2))
                .is_err()
                || out_transition
                    .try_grow(output_bytes.saturating_mul(2))
                    .is_err()
            {
                state_transition.release_all();
                out_transition.release_all();
                flush_state_buf(state_col0, state_col1, state_ws, state_res, state_cons)?;
                flush_out_buf(out_rows, out_ws, out_res, out_cons)?;
                state_transition.try_grow(state_bytes.saturating_mul(2))?;
                out_transition.try_grow(output_bytes.saturating_mul(2))?;
            }

            let old_row = if old_emitted {
                Some(active.old_state.finalize_row(&self.aggs)?)
            } else {
                None
            };

            let new_row = if new_emitted {
                Some(new_state.finalize_row(&self.aggs)?)
            } else {
                None
            };

            // Emit state_spine transition.
            let new_blob_opt = if new_state.is_all_zero() {
                None
            } else {
                Some(new_state.encode())
            };
            if active.old_blob != new_blob_opt {
                let retained = state_bytes.saturating_mul(2);
                if !state_ws.is_empty()
                    && state_res.reserved().saturating_add(retained) > flush_bytes_cap
                {
                    flush_state_buf(state_col0, state_col1, state_ws, state_res, state_cons)?;
                }
                state_res.absorb(&mut state_transition);
                if let Some(old_blob) = active.old_blob {
                    state_col0.push(active.raw_key.clone());
                    state_col1.push(old_blob);
                    state_ws.push(-1);
                }
                if let Some(new_blob) = new_blob_opt {
                    state_col0.push(active.raw_key);
                    state_col1.push(new_blob);
                    state_ws.push(1);
                }
                if state_ws.len() >= flush_chunk
                    || state_res.reserved() >= flush_bytes_cap
                    || factory.memory.should_spill()
                {
                    flush_state_buf(state_col0, state_col1, state_ws, state_res, state_cons)?;
                }
            }

            // Emit output row transition (comparing bitwise via `OrdValue` so `-0.0` vs `+0.0`
            // transitions are preserved while identical canonical `NaN`s are skipped).
            let rows_identical = match (&old_row, &new_row) {
                (Some(a), Some(b)) => {
                    a.len() == b.len()
                        && a.iter().zip(b.iter()).all(|(x, y)| {
                            crate::types::OrdValue(x.clone()) == crate::types::OrdValue(y.clone())
                        })
                }
                (None, None) => true,
                _ => false,
            };
            if !rows_identical {
                let retained = output_bytes.saturating_mul(2);
                if !out_ws.is_empty()
                    && out_res.reserved().saturating_add(retained) > flush_bytes_cap
                {
                    flush_out_buf(out_rows, out_ws, out_res, out_cons)?;
                }
                out_res.absorb(&mut out_transition);
                if let Some(r) = old_row {
                    out_rows.push(r);
                    out_ws.push(-1);
                }
                if let Some(r) = new_row {
                    out_rows.push(r);
                    out_ws.push(1);
                }
                if out_ws.len() >= flush_chunk
                    || out_res.reserved() >= flush_bytes_cap
                    || factory.memory.should_spill()
                {
                    flush_out_buf(out_rows, out_ws, out_res, out_cons)?;
                }
            }
            Ok(())
        };

        let cancelled = AtomicBool::new(false);
        let mut iter = grouped_delta_snap.scan_all(&cancelled)?;
        let mut active: Option<ActiveGroup> = None;

        while let Some(eb) = iter.next_payload_batch()? {
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            let (raw_gkeys, group_evaled) =
                encode_group_keys_for_batch(&eb.batch, &self.group_by, &self.group_types)?;
            // Evaluate non-distinct aggregate arguments once per batch (including MIN/MAX so
            // cached extremum fast-path checks see exact coerced delta values).
            let mut arg_evals: Vec<Option<ColumnarValue>> = Vec::with_capacity(self.aggs.len());
            for (i, spec) in self.aggs.iter().enumerate() {
                if self.distinct_spines[i].is_some() {
                    arg_evals.push(None);
                } else if let Some(arg) = &spec.arg {
                    arg_evals.push(Some(arg.eval(&eb.batch, &[])?));
                } else {
                    arg_evals.push(None);
                }
            }
            let ws = eb.weights_slice();

            for (row, raw_key) in raw_gkeys.into_iter().enumerate().take(n) {
                let w = i128::from(ws.map_or(1i64, |s| s[row]));
                if w == 0 {
                    continue;
                }
                let switched = active
                    .as_ref()
                    .is_none_or(|g| g.raw_key.as_slice() != raw_key.as_slice());
                if switched {
                    if let Some(prev) = active.take() {
                        finalize_group(
                            prev,
                            &mut new_ext_cursors,
                            &mut ext_needs_compaction,
                            &mut old_dist_probes,
                            &mut state_col0_buf,
                            &mut state_col1_buf,
                            &mut state_w_buf,
                            &mut state_buf_res,
                            &mut out_rows_buf,
                            &mut out_w_buf,
                            &mut out_buf_res,
                            &mut state_delta_consolidator,
                            &mut out_delta_consolidator,
                        )?;
                    }
                    let prefix_key = encode_group_key_prefix(&raw_key);
                    let found = {
                        let _scope = crate::exec::spill::workspace::admission_scope(
                            "dbsp_aggregate",
                            "old_state_lookup",
                        );
                        match Self::lookup_old_state(&mut old_state_cursor, &prefix_key) {
                            // The read is mandatory and has no workspace. Release this step's
                            // own buffered transitions and retry once: the cursor re-seeks
                            // from scratch. A second refusal is the hard limit.
                            Err(Error::MemoryLimitExceeded { .. })
                                if !state_w_buf.is_empty() || !out_w_buf.is_empty() =>
                            {
                                flush_state_buf(
                                    &mut state_col0_buf,
                                    &mut state_col1_buf,
                                    &mut state_w_buf,
                                    &mut state_buf_res,
                                    &mut state_delta_consolidator,
                                )?;
                                flush_out_buf(
                                    &mut out_rows_buf,
                                    &mut out_w_buf,
                                    &mut out_buf_res,
                                    &mut out_delta_consolidator,
                                )?;
                                Self::lookup_old_state(&mut old_state_cursor, &prefix_key)?
                            }
                            found => found?,
                        }
                    };
                    let (old_blob, old_state) = match found {
                        Some((blob, st)) => (Some(blob), st),
                        None => {
                            let gvals =
                                extract_group_values_at(&group_evaled, &self.group_types, row)?;
                            (None, GroupState::empty(gvals, &self.aggs))
                        }
                    };
                    let new_state = old_state.clone();
                    active = Some(ActiveGroup {
                        raw_key,
                        prefix_key,
                        old_blob,
                        old_state,
                        new_state,
                        ext_trackers: vec![ExtremumDeltaTracker::default(); self.aggs.len()],
                    });
                }

                let grp = active.as_mut().unwrap();
                grp.new_state.total_weight = grp
                    .new_state
                    .total_weight
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("COUNT overflow".into()))?;
                for (i, spec) in self.aggs.iter().enumerate() {
                    let Some(ref arg_cv) = arg_evals[i] else {
                        continue;
                    };
                    let raw_val = arg_cv.value_at(row)?;
                    if self.extremum_spines[i].is_some() {
                        if matches!(raw_val, Value::Null) {
                            continue;
                        }
                        let coerced = coerce_value(raw_val, spec.output_type)?;
                        let ov = OrdValue(coerced);
                        let is_min = spec.kind == AggKind::Min;
                        match &grp.old_state.aggs[i] {
                            AggAccState::Extremum {
                                cached: Some((old_ov, _)),
                            } => {
                                let ord = ov.cmp(old_ov);
                                if ord.is_eq() {
                                    grp.ext_trackers[i].dw_at_old =
                                        grp.ext_trackers[i].dw_at_old.checked_add(w).ok_or_else(
                                            || Error::SqlExec("MIN/MAX weight overflow".into()),
                                        )?;
                                } else if w > 0
                                    && ((is_min && ord.is_lt()) || (!is_min && ord.is_gt()))
                                {
                                    grp.ext_trackers[i].better_pos_touched = true;
                                }
                            }
                            _ => {
                                if w > 0 {
                                    grp.ext_trackers[i].better_pos_touched = true;
                                }
                            }
                        }
                    } else {
                        grp.new_state.aggs[i].apply_weighted(&raw_val, w, spec)?;
                    }
                }
            }
        }
        if let Some(last) = active.take() {
            finalize_group(
                last,
                &mut new_ext_cursors,
                &mut ext_needs_compaction,
                &mut old_dist_probes,
                &mut state_col0_buf,
                &mut state_col1_buf,
                &mut state_w_buf,
                &mut state_buf_res,
                &mut out_rows_buf,
                &mut out_w_buf,
                &mut out_buf_res,
                &mut state_delta_consolidator,
                &mut out_delta_consolidator,
            )?;
        }

        drop(iter);
        drop(old_state_cursor);
        drop(new_ext_cursors);
        drop(old_dist_probes);
        drop(new_ext_snaps);
        drop(old_dist_snaps);
        drop(staged_dist_snaps);

        // Proactively compact any `extremum_spine` that encountered a deep leading tombstone run
        // so subsequent probes remain O(1) blocks (`F-022`).
        for (i, needs_compact) in ext_needs_compaction.into_iter().enumerate() {
            if needs_compact
                && let (Some(ext_spine), Some(upd)) =
                    (&self.extremum_spines[i], extremum_updates[i].take())
            {
                extremum_updates[i] = Some(ext_spine.compact_prepared_update(upd)?);
            }
        }

        flush_state_buf(
            &mut state_col0_buf,
            &mut state_col1_buf,
            &mut state_w_buf,
            &mut state_buf_res,
            &mut state_delta_consolidator,
        )?;
        flush_out_buf(
            &mut out_rows_buf,
            &mut out_w_buf,
            &mut out_buf_res,
            &mut out_delta_consolidator,
        )?;
        drop(state_buf_res);
        drop(out_buf_res);

        let state_delta_snap = state_delta_consolidator.finish()?;
        let state_update = self
            .state_spine
            .prepare_delta_snapshot(&state_delta_snap, true)?;
        let out_delta = out_delta_consolidator.finish()?;

        Ok(PreparedGroupByStep {
            state_update,
            extremum_updates,
            distinct_updates,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedGroupByStep,
    ) -> (SpineSnapshot, Vec<RetiredSpineResources>) {
        let mut retired = Vec::with_capacity(self.spine_count());
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage, which must
    /// have spare capacity for [`PreparedGroupByStep::retired_spine_count`] entries so Stage 3
    /// performs no allocation.
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedGroupByStep,
        retired: &mut Vec<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.state_spine.apply_prepared(step.state_update));
        for (spine_opt, upd_opt) in self.extremum_spines.iter_mut().zip(step.extremum_updates) {
            if let (Some(spine), Some(upd)) = (spine_opt, upd_opt) {
                retired.push(spine.apply_prepared(upd));
            }
        }
        for (spine_opt, upd_opt) in self.distinct_spines.iter_mut().zip(step.distinct_updates) {
            if let (Some(spine), Some(upd)) = (spine_opt, upd_opt) {
                retired.push(spine.apply_prepared(upd));
            }
        }
        step.out_delta
    }

    pub fn stats(&self) -> Vec<SpineStats> {
        let mut out = Vec::with_capacity(self.spine_count());
        out.push(self.state_spine.stats());
        for s in self.extremum_spines.iter().flatten() {
            out.push(s.stats());
        }
        for s in self.distinct_spines.iter().flatten() {
            out.push(s.stats());
        }
        out
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.state_spine.flush_all_to_disk(sync_data)?;
        for s in self.extremum_spines.iter_mut().flatten() {
            let _ = s.flush_all_to_disk(sync_data)?;
        }
        for s in self.distinct_spines.iter_mut().flatten() {
            let _ = s.flush_all_to_disk(sync_data)?;
        }
        Ok(())
    }
}
