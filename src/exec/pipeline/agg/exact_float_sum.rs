use crate::error::{Error, Result};

const LIMBS: usize = 34;
const FRACTION_BITS: usize = 52;
const FRACTION_MASK: u64 = (1 << FRACTION_BITS) - 1;
const EXPONENT_MASK: u64 = 0x7ff;
const SIGN_BIT: u64 = 1 << 63;
const POS_INF: u8 = 1;
const NEG_INF: u8 = 2;
const NAN: u8 = 4;
const NEGATIVE: u8 = 8;

/// Exact signed sum of finite binary64 values in units of 2^-1074.
///
/// The largest finite term occupies 2098 bits in these units. Even a full
/// 64-bit row count adds at most 64 magnitude bits, leaving room for the sign
/// in a 34-limb two's-complement integer. Limb carry/borrow past that width
/// implements two's-complement arithmetic, not overflow of the exact sum.
pub(super) struct ExactFloatSum {
    limbs: [u64; LIMBS],
    special: u8,
}

impl Default for ExactFloatSum {
    fn default() -> Self {
        Self {
            limbs: [0; LIMBS],
            special: 0,
        }
    }
}

impl ExactFloatSum {
    pub(super) fn add(&mut self, value: f64) {
        let bits = value.to_bits();
        let negative = bits & SIGN_BIT != 0;
        let exponent = ((bits >> FRACTION_BITS) & EXPONENT_MASK) as usize;
        let fraction = bits & FRACTION_MASK;
        if exponent == EXPONENT_MASK as usize {
            self.special |= if fraction != 0 {
                NAN
            } else if negative {
                NEG_INF
            } else {
                POS_INF
            };
            return;
        }
        if self.special != 0 {
            return;
        }
        let significand = if exponent == 0 {
            fraction
        } else {
            (1 << FRACTION_BITS) | fraction
        };
        let shift = exponent.saturating_sub(1);
        let index = shift / 64;
        let shifted = u128::from(significand) << (shift % 64);
        self.add_limb(index, shifted as u64, negative);
        self.add_limb(index + 1, (shifted >> 64) as u64, negative);
    }

    fn add_limb(&mut self, index: usize, mut term: u64, negative: bool) {
        for limb in &mut self.limbs[index..] {
            if term == 0 {
                break;
            }
            let (next, propagate) = if negative {
                limb.overflowing_sub(term)
            } else {
                limb.overflowing_add(term)
            };
            *limb = next;
            term = u64::from(propagate);
        }
    }

    pub(super) fn merge(&mut self, other: &Self) {
        self.special |= other.special;
        if self.special != 0 {
            return;
        }
        let mut carry = 0;
        for (sum, &term) in self.limbs.iter_mut().zip(&other.limbs) {
            let next = u128::from(*sum) + u128::from(term) + carry;
            *sum = next as u64;
            carry = next >> 64;
        }
    }

    fn is_negative(&self) -> bool {
        self.limbs[LIMBS - 1] & SIGN_BIT != 0
    }

    pub(super) fn round(&self) -> f64 {
        match self.special {
            0 => {}
            POS_INF => return f64::INFINITY,
            NEG_INF => return f64::NEG_INFINITY,
            _ => return f64::from_bits(0x7ff8_0000_0000_0000),
        }

        let mut magnitude = self.limbs;
        let mut sign = 0;
        if self.is_negative() {
            sign = SIGN_BIT;
            let mut carry = true;
            for limb in &mut magnitude {
                (*limb, carry) = (!*limb).overflowing_add(u64::from(carry));
            }
        }
        let Some(top) = magnitude.iter().rposition(|&limb| limb != 0) else {
            return 0.0;
        };
        let highest_bit = top * 64 + (63 - magnitude[top].leading_zeros() as usize);
        if highest_bit <= FRACTION_BITS {
            // Subnormals and the first normal binade are exact in the low limb.
            return f64::from_bits(sign | magnitude[0]);
        }

        let shift = highest_bit - FRACTION_BITS;
        let exponent = shift as u64 + 1;
        if exponent >= EXPONENT_MASK {
            return f64::from_bits(sign | (EXPONENT_MASK << FRACTION_BITS));
        }
        let index = shift / 64;
        let offset = shift % 64;
        let mut significand = magnitude[index] >> offset;
        if offset != 0 && index < top {
            significand |= magnitude[index + 1] << (64 - offset);
        }
        let half_index = (shift - 1) / 64;
        let half_bit = 1 << ((shift - 1) % 64);
        let halfway = magnitude[half_index] & half_bit != 0;
        if halfway
            && (significand & 1 != 0
                || magnitude[half_index] & (half_bit - 1) != 0
                || magnitude[..half_index].iter().any(|&limb| limb != 0))
        {
            significand += 1;
        }
        // A carry out of the significand increments the encoded exponent,
        // including the transition from the largest finite value to infinity.
        let bits = (exponent << FRACTION_BITS) + (significand - (1 << FRACTION_BITS));
        f64::from_bits(sign | bits)
    }

    /// Encode a private spill partial, omitting low zero limbs and high sign
    /// extension. An Arrow null represents an empty subtotal outside this codec.
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
        if self.special != 0 {
            out.extend_from_slice(&[self.special, 0]);
            return;
        }
        let negative = self.is_negative();
        let fill = if negative { u64::MAX } else { 0 };
        let end = self
            .limbs
            .iter()
            .rposition(|&limb| limb != fill)
            .map_or(0, |index| index + 1);
        let start = self.limbs[..end]
            .iter()
            .position(|&limb| limb != 0)
            .unwrap_or(end);
        out.push(if negative { NEGATIVE } else { 0 });
        out.push(start as u8);
        for limb in &self.limbs[start..end] {
            out.extend_from_slice(&limb.to_le_bytes());
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Error::InvalidSchema("invalid floating aggregate partial".into());
        let [flags, start, payload @ ..] = bytes else {
            return Err(invalid());
        };
        let start = usize::from(*start);
        let end = start + payload.len() / 8;
        if flags & !(POS_INF | NEG_INF | NAN | NEGATIVE) != 0
            || !payload.len().is_multiple_of(8)
            || end > LIMBS
        {
            return Err(invalid());
        }
        let mut sum = Self {
            special: flags & (POS_INF | NEG_INF | NAN),
            ..Self::default()
        };
        for (limb, bytes) in sum.limbs[start..end]
            .iter_mut()
            .zip(payload.chunks_exact(8))
        {
            *limb = u64::from_le_bytes(bytes.try_into().unwrap());
        }
        if flags & NEGATIVE != 0 {
            sum.limbs[end..].fill(u64::MAX);
        }
        Ok(sum)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_exact_binary64_sums_to_nearest_even() {
        let half_ulp = 2.0_f64.powi(-53);
        let one_up = f64::from_bits(1.0_f64.to_bits() + 1);
        let two_up = f64::from_bits(1.0_f64.to_bits() + 2);
        let tiny = f64::from_bits(1);
        let overflow_halfway = 2.0_f64.powi(970);
        for (terms, expected) in [
            (vec![1.0, half_ulp], 1.0),
            (vec![one_up, half_ulp], two_up),
            (vec![-1.0, -half_ulp], -1.0),
            (vec![1.0, half_ulp, tiny], one_up),
            (vec![1.0, tiny, -1.0], tiny),
            (vec![-tiny], -tiny),
            (vec![-0.0], 0.0),
            (vec![f64::MAX, f64::MAX, -f64::MAX], f64::MAX),
            (vec![f64::MAX, overflow_halfway, -tiny], f64::MAX),
            (vec![f64::MAX, overflow_halfway], f64::INFINITY),
            (vec![-f64::MAX, -overflow_halfway], f64::NEG_INFINITY),
        ] {
            let mut sum = ExactFloatSum::default();
            for &term in &terms {
                sum.add(term);
            }
            assert_eq!(sum.round().to_bits(), expected.to_bits(), "{terms:?}");
        }
    }

    #[test]
    fn spill_partials_preserve_sign_extension_and_special_values() {
        let tiny = f64::from_bits(1);
        let canonical_nan = f64::from_bits(0x7ff8_0000_0000_0000);
        for (left, right, expected, compact) in [
            (vec![-1.0], vec![1.0, tiny], tiny, true),
            (vec![-tiny], vec![tiny], 0.0, true),
            (vec![-f64::MAX, -tiny], vec![f64::MAX], -tiny, false),
            (
                vec![f64::INFINITY],
                vec![f64::NEG_INFINITY],
                canonical_nan,
                true,
            ),
            (
                vec![f64::NEG_INFINITY],
                vec![f64::MAX],
                f64::NEG_INFINITY,
                true,
            ),
            (
                vec![f64::from_bits(0xfff0_0000_0000_0001)],
                vec![1.0],
                canonical_nan,
                true,
            ),
        ] {
            let partial = |terms: Vec<f64>| {
                let mut sum = ExactFloatSum::default();
                for term in terms {
                    sum.add(term);
                }
                let mut bytes = Vec::new();
                sum.encode(&mut bytes);
                (bytes, sum.round().to_bits())
            };
            let (left, rounded) = partial(left);
            let (right, _) = partial(right);
            assert_eq!(left.len() <= 18, compact);
            let mut sum = ExactFloatSum::decode(&left).unwrap();
            assert_eq!(sum.round().to_bits(), rounded);
            sum.merge(&ExactFloatSum::decode(&right).unwrap());
            assert_eq!(sum.round().to_bits(), expected.to_bits());
        }
    }
}
