use crate::error::{Error, Result};

const LIMBS: usize = 34;
/// 36 limbs (2304 bits) accommodates `max_finite_f64` (2098 bits) multiplied by any
/// `i128` weight mass (up to 128 magnitude bits) plus generous carry/sign headroom.
const RETRACTABLE_LIMBS: usize = 36;
const FRACTION_BITS: usize = 52;
const FRACTION_MASK: u64 = (1 << FRACTION_BITS) - 1;
const EXPONENT_MASK: u64 = 0x7ff;
const SIGN_BIT: u64 = 1 << 63;
const POS_INF: u8 = 1;
const NEG_INF: u8 = 2;
const NAN: u8 = 4;
const NEGATIVE: u8 = 8;
pub(crate) const CANONICAL_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;

enum ClassifiedF64 {
    NaN,
    PosInf,
    NegInf,
    Finite {
        negative: bool,
        significand: u64,
        shift: usize,
    },
}

#[inline]
fn classify_f64(value: f64) -> ClassifiedF64 {
    let bits = value.to_bits();
    let negative = bits & SIGN_BIT != 0;
    let exponent = ((bits >> FRACTION_BITS) & EXPONENT_MASK) as usize;
    let fraction = bits & FRACTION_MASK;
    if exponent == EXPONENT_MASK as usize {
        if fraction != 0 {
            ClassifiedF64::NaN
        } else if negative {
            ClassifiedF64::NegInf
        } else {
            ClassifiedF64::PosInf
        }
    } else {
        let significand = if exponent == 0 {
            fraction
        } else {
            (1 << FRACTION_BITS) | fraction
        };
        let shift = exponent.saturating_sub(1);
        ClassifiedF64::Finite {
            negative,
            significand,
            shift,
        }
    }
}

#[inline]
fn add_limb<const N: usize>(limbs: &mut [u64; N], index: usize, mut term: u64, negative: bool) {
    for limb in &mut limbs[index..] {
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

#[inline]
fn limbs_is_negative<const N: usize>(limbs: &[u64; N]) -> bool {
    limbs[N - 1] & SIGN_BIT != 0
}

/// Round an exact signed two's-complement sum in units of `2^-1074` to IEEE-754 binary64
/// using round-to-nearest-even (returning `+0.0` for exact zero and `±inf` on exponent overflow).
fn round_limbs_to_f64<const N: usize>(limbs: &[u64; N]) -> f64 {
    let mut magnitude = *limbs;
    let mut sign = 0;
    if limbs_is_negative(limbs) {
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

fn encode_signed_limbs<const N: usize>(limbs: &[u64; N], out: &mut Vec<u8>) {
    let negative = limbs_is_negative(limbs);
    let fill = if negative { u64::MAX } else { 0 };
    let end = limbs
        .iter()
        .rposition(|&limb| limb != fill)
        .map_or(0, |index| index + 1);
    let start = limbs[..end]
        .iter()
        .position(|&limb| limb != 0)
        .unwrap_or(end);
    out.push(if negative { NEGATIVE } else { 0 });
    out.push(start as u8);
    for limb in &limbs[start..end] {
        out.extend_from_slice(&limb.to_le_bytes());
    }
}

fn decode_signed_limbs<const N: usize>(
    flags: u8,
    start: usize,
    payload: &[u8],
) -> Result<[u64; N]> {
    let invalid = || Error::InvalidSchema("invalid floating aggregate partial".into());
    if !payload.len().is_multiple_of(8) {
        return Err(invalid());
    }
    let end = start + payload.len() / 8;
    if end > N {
        return Err(invalid());
    }
    let mut limbs = [0u64; N];
    for (limb, &bytes) in limbs[start..end].iter_mut().zip(payload.as_chunks::<8>().0) {
        *limb = u64::from_le_bytes(bytes);
    }
    if flags & NEGATIVE != 0 {
        limbs[end..].fill(u64::MAX);
    }
    Ok(limbs)
}

/// Exact signed sum of finite binary64 values in units of 2^-1074.
///
/// The largest finite term occupies 2098 bits in these units. Even a full
/// 64-bit row count adds at most 64 magnitude bits, leaving room for the sign
/// in a 34-limb two's-complement integer. Limb carry/borrow past that width
/// implements two's-complement arithmetic, not overflow of the exact sum.
#[derive(Clone)]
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
    /// Whether an infinity or NaN was added.
    pub(super) fn is_special(&self) -> bool {
        self.special != 0
    }

    pub(super) fn add(&mut self, value: f64) {
        match classify_f64(value) {
            ClassifiedF64::NaN => {
                self.special |= NAN;
            }
            ClassifiedF64::PosInf => {
                self.special |= POS_INF;
            }
            ClassifiedF64::NegInf => {
                self.special |= NEG_INF;
            }
            ClassifiedF64::Finite {
                negative,
                significand,
                shift,
            } => {
                if self.special != 0 || significand == 0 {
                    return;
                }
                let index = shift / 64;
                let shifted = u128::from(significand) << (shift % 64);
                add_limb(&mut self.limbs, index, shifted as u64, negative);
                add_limb(&mut self.limbs, index + 1, (shifted >> 64) as u64, negative);
            }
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

    pub(super) fn round(&self) -> f64 {
        match self.special {
            0 => round_limbs_to_f64(&self.limbs),
            POS_INF => f64::INFINITY,
            NEG_INF => f64::NEG_INFINITY,
            _ => f64::from_bits(CANONICAL_NAN_BITS),
        }
    }

    /// Encode a private spill partial, omitting low zero limbs and high sign
    /// extension. An Arrow null represents an empty subtotal outside this codec.
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
        if self.special != 0 {
            out.extend_from_slice(&[self.special, 0]);
            return;
        }
        encode_signed_limbs(&self.limbs, out);
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        let invalid = || Error::InvalidSchema("invalid floating aggregate partial".into());
        let [flags, start, payload @ ..] = bytes else {
            return Err(invalid());
        };
        if flags & !(POS_INF | NEG_INF | NAN | NEGATIVE) != 0 {
            return Err(invalid());
        }
        let special = flags & (POS_INF | NEG_INF | NAN);
        let limbs = decode_signed_limbs(*flags, usize::from(*start), payload)?;
        Ok(Self { limbs, special })
    }
}

/// Retractable exact signed binary64 accumulator for DBSP incremental `SUM` and `AVG`.
///
/// Tracks all finite contributions in exact `2^-1074` units independently from non-finite
/// values, using checked `i128` counters for `NaN`, `+Inf`, and `-Inf` so retractions of
/// special values recover the exact finite subtotal bitwise identically to OLAP SQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetractableFloatSum {
    limbs: [u64; RETRACTABLE_LIMBS],
    nan_count: i128,
    pos_inf_count: i128,
    neg_inf_count: i128,
}

impl Default for RetractableFloatSum {
    fn default() -> Self {
        Self {
            limbs: [0; RETRACTABLE_LIMBS],
            nan_count: 0,
            pos_inf_count: 0,
            neg_inf_count: 0,
        }
    }
}

impl RetractableFloatSum {
    /// Apply `weight` copies (positive for insert, negative for retract) of `value`.
    pub(crate) fn add_weighted(&mut self, value: f64, weight: i128) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        match classify_f64(value) {
            ClassifiedF64::NaN => {
                self.nan_count = self.nan_count.checked_add(weight).ok_or_else(|| {
                    Error::SqlExec("floating aggregate NaN weight overflow".into())
                })?;
                Ok(())
            }
            ClassifiedF64::PosInf => {
                self.pos_inf_count = self.pos_inf_count.checked_add(weight).ok_or_else(|| {
                    Error::SqlExec("floating aggregate +Inf weight overflow".into())
                })?;
                Ok(())
            }
            ClassifiedF64::NegInf => {
                self.neg_inf_count = self.neg_inf_count.checked_add(weight).ok_or_else(|| {
                    Error::SqlExec("floating aggregate -Inf weight overflow".into())
                })?;
                Ok(())
            }
            ClassifiedF64::Finite {
                negative,
                significand,
                shift,
            } => {
                if significand == 0 {
                    return Ok(());
                }
                let eff_negative = negative ^ (weight < 0);
                let mag = weight.unsigned_abs();
                // Multiply 53-bit significand by 128-bit magnitude -> up to 181 bits (3 x u64).
                let lo = mag as u64;
                let hi = (mag >> 64) as u64;
                let p0 = u128::from(significand) * u128::from(lo);
                let p1 = u128::from(significand) * u128::from(hi);
                let w0 = p0 as u64;
                let mid = (p0 >> 64) + (p1 & u128::from(u64::MAX));
                let w1 = mid as u64;
                let w2 = ((p1 >> 64) + (mid >> 64)) as u64;

                let index = shift / 64;
                let bit_off = shift % 64;
                let mut words = [0u64; 4];
                if bit_off == 0 {
                    words[0] = w0;
                    words[1] = w1;
                    words[2] = w2;
                } else {
                    words[0] = w0 << bit_off;
                    words[1] = (w0 >> (64 - bit_off)) | (w1 << bit_off);
                    words[2] = (w1 >> (64 - bit_off)) | (w2 << bit_off);
                    words[3] = w2 >> (64 - bit_off);
                }

                // Signed overflow check on the 36-limb two's-complement accumulator.
                let was_neg = limbs_is_negative(&self.limbs);
                let mut next = self.limbs;
                for (offset, &w) in words.iter().enumerate() {
                    if w != 0 {
                        let dst = index + offset;
                        if dst >= RETRACTABLE_LIMBS {
                            return Err(Error::SqlExec(
                                "floating aggregate exact subtotal overflow".into(),
                            ));
                        }
                        add_limb(&mut next, dst, w, eff_negative);
                    }
                }
                let is_neg = limbs_is_negative(&next);
                if was_neg == eff_negative && is_neg != was_neg {
                    return Err(Error::SqlExec(
                        "floating aggregate exact subtotal overflow".into(),
                    ));
                }
                self.limbs = next;
                Ok(())
            }
        }
    }

    /// Finalize using SQL floating-point `SUM` semantics (canonical NaN for any NaN or opposing
    /// infinities, surviving infinity otherwise, round-to-nearest-even for finite totals with
    /// `+0.0` for exact zero).
    pub(crate) fn finalize(&self) -> f64 {
        if self.nan_count != 0 || (self.pos_inf_count != 0 && self.neg_inf_count != 0) {
            return f64::from_bits(CANONICAL_NAN_BITS);
        }
        if self.pos_inf_count != 0 {
            return f64::INFINITY;
        }
        if self.neg_inf_count != 0 {
            return f64::NEG_INFINITY;
        }
        round_limbs_to_f64(&self.limbs)
    }

    /// The current total as a plain exact sum, for final steps shared with batch aggregation.
    pub(super) fn to_exact(&self) -> Result<ExactFloatSum> {
        let mut special = 0;
        for (count, flag) in [
            (self.nan_count, NAN),
            (self.pos_inf_count, POS_INF),
            (self.neg_inf_count, NEG_INF),
        ] {
            if count != 0 {
                special |= flag;
            }
        }
        let mut limbs = [0; LIMBS];
        if special == 0 {
            limbs.copy_from_slice(&self.limbs[..LIMBS]);
            let fill = if limbs_is_negative(&limbs) {
                u64::MAX
            } else {
                0
            };
            if self.limbs[LIMBS..].iter().any(|&limb| limb != fill) {
                return Err(Error::SqlExec(
                    "floating aggregate exact subtotal overflow".into(),
                ));
            }
        }
        Ok(ExactFloatSum { limbs, special })
    }

    /// Canonical injective byte encoding for group state rows in `ColumnarSpine`.
    pub(crate) fn encode_canonical(&self, out: &mut Vec<u8>) {
        out.clear();
        out.extend_from_slice(&self.nan_count.to_le_bytes());
        out.extend_from_slice(&self.pos_inf_count.to_le_bytes());
        out.extend_from_slice(&self.neg_inf_count.to_le_bytes());
        encode_signed_limbs(&self.limbs, out);
    }

    pub(crate) fn decode_canonical(bytes: &[u8]) -> Result<Self> {
        let invalid = || Error::InvalidSchema("invalid retractable float aggregate state".into());
        if bytes.len() < 50 {
            return Err(invalid());
        }
        let nan_count = i128::from_le_bytes(bytes[0..16].try_into().unwrap());
        let pos_inf_count = i128::from_le_bytes(bytes[16..32].try_into().unwrap());
        let neg_inf_count = i128::from_le_bytes(bytes[32..48].try_into().unwrap());
        let flags = bytes[48];
        if flags & !NEGATIVE != 0 {
            return Err(invalid());
        }
        let start = usize::from(bytes[49]);
        let limbs = decode_signed_limbs(flags, start, &bytes[50..])?;
        Ok(Self {
            limbs,
            nan_count,
            pos_inf_count,
            neg_inf_count,
        })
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
        let canonical_nan = f64::from_bits(CANONICAL_NAN_BITS);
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

    #[test]
    fn retractable_float_sum_preserves_cancellation_special_retractions_and_canonical_encoding() {
        let mut acc = RetractableFloatSum::default();
        // Classic catastrophic cancellation: 1e16 + 1.0 - 1e16 == 1.0 exact!
        acc.add_weighted(1e16, 1).unwrap();
        acc.add_weighted(1.0, 1).unwrap();
        acc.add_weighted(1e16, -1).unwrap();
        assert_eq!(acc.finalize().to_bits(), 1.0f64.to_bits());

        // Insert NaN & +/-Inf, insert finite terms while specials are active, then retract specials.
        acc.add_weighted(f64::NAN, 1).unwrap();
        assert_eq!(acc.finalize().to_bits(), CANONICAL_NAN_BITS);
        acc.add_weighted(f64::INFINITY, 2).unwrap();
        acc.add_weighted(f64::NEG_INFINITY, 1).unwrap();
        acc.add_weighted(0.5, 4).unwrap(); // +2.0 finite -> total finite = 3.0
        assert_eq!(acc.finalize().to_bits(), CANONICAL_NAN_BITS);

        acc.add_weighted(f64::NAN, -1).unwrap();
        // Still both +Inf and -Inf -> canonical NaN.
        assert_eq!(acc.finalize().to_bits(), CANONICAL_NAN_BITS);
        acc.add_weighted(f64::NEG_INFINITY, -1).unwrap();
        // Only +Inf survives.
        assert_eq!(acc.finalize().to_bits(), f64::INFINITY.to_bits());
        acc.add_weighted(f64::INFINITY, -2).unwrap();
        // All specials retracted -> recovers exact finite sum 3.0!
        assert_eq!(acc.finalize().to_bits(), 3.0f64.to_bits());

        // Exact zero produces +0.0, even after negative terms.
        acc.add_weighted(-3.0, 1).unwrap();
        acc.add_weighted(-0.0, 5).unwrap();
        assert_eq!(acc.finalize().to_bits(), 0.0f64.to_bits());

        // Canonical encoding round-trips and produces identical bytes for equal states reached
        // via different paths.
        let mut a = RetractableFloatSum::default();
        a.add_weighted(f64::MAX, 100).unwrap();
        a.add_weighted(1.25, 3).unwrap();
        a.add_weighted(f64::MAX, -100).unwrap();
        let mut b = RetractableFloatSum::default();
        b.add_weighted(3.75, 1).unwrap();
        let mut enc_a = Vec::new();
        let mut enc_b = Vec::new();
        a.encode_canonical(&mut enc_a);
        b.encode_canonical(&mut enc_b);
        assert_eq!(enc_a, enc_b);
        assert_eq!(RetractableFloatSum::decode_canonical(&enc_a).unwrap(), b);
    }
}
