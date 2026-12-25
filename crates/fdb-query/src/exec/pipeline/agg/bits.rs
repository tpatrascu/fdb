//! `BIT_AND` / `BIT_OR` / `BIT_XOR` accumulators (AGG-4).
//!
//! Arrow 60 has no bitwise aggregate kernels, so the fold is a plain loop over the values
//! buffer (justification for the custom kernel). Every input type (`INT`, `BIGINT`,
//! `UINT64`) is folded as a sign-extended `u64` bit pattern: AND, OR and XOR commute with
//! sign extension, so truncating the folded pattern back to the output type is exact. All
//! three folds are associative and commutative, which makes partial merges and spilled
//! replays order-independent. NULL inputs are ignored and an empty group yields NULL.

use arrow_array::cast::AsArray;

use super::*;

/// The bitwise fold of a [`BitAggState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BitFold {
    And,
    Or,
    Xor,
}

impl BitFold {
    pub(super) fn of(kind: AggKind) -> Self {
        match kind {
            AggKind::BitAnd => Self::And,
            AggKind::BitOr => Self::Or,
            AggKind::BitXor => Self::Xor,
            other => unreachable!("{other:?} is not a bitwise aggregate"),
        }
    }

    #[inline]
    fn apply(self, acc: u64, v: u64) -> u64 {
        match self {
            Self::And => acc & v,
            Self::Or => acc | v,
            Self::Xor => acc ^ v,
        }
    }
}

/// Per-group bitwise fold state, struct-of-arrays over group ids.
pub(super) struct BitAggState {
    fold: BitFold,
    output_type: DataType,
    bits: Vec<u64>,
    seen: Vec<bool>,
}

impl BitAggState {
    pub(super) fn new(kind: AggKind, output_type: DataType) -> Self {
        Self {
            fold: BitFold::of(kind),
            output_type,
            bits: Vec::new(),
            seen: Vec::new(),
        }
    }

    pub(super) fn output_type(&self) -> DataType {
        self.output_type
    }

    pub(super) fn push_empty(&mut self) {
        self.bits.push(0);
        self.seen.push(false);
    }

    #[inline]
    fn fold_into(&mut self, gid: usize, v: u64) {
        if self.seen[gid] {
            self.bits[gid] = self.fold.apply(self.bits[gid], v);
        } else {
            self.bits[gid] = v;
            self.seen[gid] = true;
        }
    }

    /// Fold one SQL value (used by `BIT_XOR(DISTINCT ...)`).
    pub(super) fn add_value(&mut self, gid: usize, value: &Value) -> Result<()> {
        let v = match *value {
            Value::Null => return Ok(()),
            Value::Int32(x) => i64::from(x) as u64,
            Value::Int64(x) => x as u64,
            Value::UInt64(x) => x,
            ref other => {
                return Err(Error::InvalidSchema(format!(
                    "invalid bitwise aggregate value type {}",
                    other.type_name()
                )));
            }
        };
        self.fold_into(gid, v);
        Ok(())
    }

    /// Fold `arr` (of the output type) into `gids`; an empty `gids` folds every row into group 0.
    pub(super) fn update_from_array(&mut self, arr: &dyn Array, gids: &[usize]) -> Result<()> {
        macro_rules! fold_typed {
            ($ty:ty, $conv:expr) => {{
                let a = arr.as_primitive::<$ty>();
                let values = a.values();
                for i in 0..a.len() {
                    if a.is_valid(i) {
                        let gid = if gids.is_empty() { 0 } else { gids[i] };
                        self.fold_into(gid, $conv(values[i]));
                    }
                }
            }};
        }
        match arr.data_type() {
            arrow_schema::DataType::Int32 => {
                fold_typed!(arrow_array::types::Int32Type, |x: i32| i64::from(x) as u64)
            }
            arrow_schema::DataType::Int64 => {
                fold_typed!(arrow_array::types::Int64Type, |x: i64| x as u64)
            }
            arrow_schema::DataType::UInt64 => {
                fold_typed!(arrow_array::types::UInt64Type, |x: u64| x)
            }
            arrow_schema::DataType::Null => {}
            other => {
                return Err(Error::InvalidSchema(format!(
                    "invalid bitwise aggregate input type {other}"
                )));
            }
        }
        Ok(())
    }

    pub(super) fn merge_slot(&mut self, dst_gid: usize, src: &Self, src_gid: usize) {
        if src.seen[src_gid] {
            self.fold_into(dst_gid, src.bits[src_gid]);
        }
    }

    pub(super) fn estimated_memory_bytes(&self) -> usize {
        self.bits
            .capacity()
            .saturating_mul(8)
            .saturating_add(self.seen.capacity())
    }

    /// Final (and partial) values of groups `[start..end)` as an array of the output type.
    pub(super) fn arrow_array_range(&self, start: usize, end: usize) -> ArrayRef {
        let seen = &self.seen[start..end];
        let bits = &self.bits[start..end];
        let nulls = build_seen_nulls(seen);
        match self.output_type {
            DataType::Int32 => Arc::new(Int32Array::new(
                bits.iter().map(|&b| b as i32).collect(),
                nulls,
            )),
            DataType::Int64 => Arc::new(Int64Array::new(
                bits.iter().map(|&b| b as i64).collect(),
                nulls,
            )),
            _ => Arc::new(UInt64Array::new(ScalarBuffer::from(bits.to_vec()), nulls)),
        }
    }

    pub(super) fn into_arrow_array(self) -> ArrayRef {
        self.arrow_array_range(0, self.bits.len())
    }
}
