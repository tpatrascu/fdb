//! Pure-Rust spec-exact **XXH3-64** (`xxHash` v0.8.2, default 192-byte secret, seed 0) and
//! per-statement deterministic PRNG state for SQL `hash64()`, `random()`, and `setseed()`.
//!
//! Zero external dependencies: `xxh3_64` produces identical 64-bit digests across all platforms
//! and matches official `libxxhash` `XXH3_64bits` bit-for-bit across all length regimes
//! (`0`, `1..=3`, `4..=8`, `9..=16`, `17..=128`, `129..=240`, and `> 240` bytes).

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

const PRIME32_1: u64 = 0x9E37_79B1;
const PRIME32_2: u64 = 0x85EB_CA77;
const PRIME32_3: u64 = 0xC2B2_AE3D;

const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;

const PRIME_MX1: u64 = 0x1656_6791_9E37_79F9;
const PRIME_MX2: u64 = 0x9FB2_1C65_1E98_DF25;

const STRIPE_LEN: usize = 64;
const SECRET_CONSUME_RATE: usize = 8;
const SECRET_DEFAULT_SIZE: usize = 192;
const SECRET_LASTACC_START: usize = 7;
const SECRET_MERGEACCS_START: usize = 11;
const MIDSIZE_MAX: usize = 240;
const MIDSIZE_STARTOFFSET: usize = 3;
const MIDSIZE_LASTOFFSET: usize = 17;

/// Official XXH3 default 192-byte secret (`XXH3_kSecret` from `xxhash.h` v0.8.2).
const XXH3_K_SECRET: [u8; SECRET_DEFAULT_SIZE] = [
    0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
    0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
    0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
    0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
    0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
    0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
    0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
    0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
    0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
    0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
    0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
    0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
];

#[inline(always)]
fn read_le32(src: &[u8]) -> u32 {
    u32::from_le_bytes(src[..4].try_into().unwrap())
}

#[inline(always)]
fn read_le64(src: &[u8]) -> u64 {
    u64::from_le_bytes(src[..8].try_into().unwrap())
}

#[inline(always)]
fn mult32_to64(a: u32, b: u32) -> u64 {
    (a as u64).wrapping_mul(b as u64)
}

#[inline(always)]
fn mul128_fold64(lhs: u64, rhs: u64) -> u64 {
    let p = (lhs as u128).wrapping_mul(rhs as u128);
    (p as u64) ^ ((p >> 64) as u64)
}

#[inline(always)]
fn xorshift64(v: u64, shift: u32) -> u64 {
    v ^ (v >> shift)
}

#[inline(always)]
fn xxh64_avalanche(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(PRIME64_2);
    h ^= h >> 29;
    h = h.wrapping_mul(PRIME64_3);
    h ^ (h >> 32)
}

#[inline(always)]
fn xxh3_avalanche(mut h: u64) -> u64 {
    h = xorshift64(h, 37);
    h = h.wrapping_mul(PRIME_MX1);
    xorshift64(h, 32)
}

#[inline(always)]
fn rrmxmx(mut h: u64, len: u64) -> u64 {
    h ^= h.rotate_left(49) ^ h.rotate_left(24);
    h = h.wrapping_mul(PRIME_MX2);
    h ^= (h >> 35).wrapping_add(len);
    h = h.wrapping_mul(PRIME_MX2);
    xorshift64(h, 28)
}

#[inline(always)]
fn mix16b(input: &[u8], secret: &[u8]) -> u64 {
    let lo = read_le64(&input[0..8]);
    let hi = read_le64(&input[8..16]);
    let s0 = read_le64(&secret[0..8]);
    let s1 = read_le64(&secret[8..16]);
    mul128_fold64(lo ^ s0, hi ^ s1)
}

#[inline(always)]
fn accumulate_512(acc: &mut [u64; 8], stripe: &[u8], secret: &[u8]) {
    for i in 0..8 {
        let data_val = read_le64(&stripe[i * 8..]);
        let data_key = data_val ^ read_le64(&secret[i * 8..]);
        acc[i ^ 1] = acc[i ^ 1].wrapping_add(data_val);
        acc[i] = acc[i].wrapping_add(mult32_to64(data_key as u32, (data_key >> 32) as u32));
    }
}

#[inline(always)]
fn scramble_acc(acc: &mut [u64; 8], secret: &[u8]) {
    for i in 0..8 {
        let key64 = read_le64(&secret[i * 8..]);
        let mut v = xorshift64(acc[i], 47);
        v ^= key64;
        acc[i] = v.wrapping_mul(PRIME32_1);
    }
}

#[inline(always)]
fn merge_accs(acc: &[u64; 8], secret: &[u8], start: u64) -> u64 {
    let mut result = start;
    for i in 0..4 {
        let s0 = read_le64(&secret[i * 16..]);
        let s1 = read_le64(&secret[i * 16 + 8..]);
        result = result.wrapping_add(mul128_fold64(acc[i * 2] ^ s0, acc[i * 2 + 1] ^ s1));
    }
    xxh3_avalanche(result)
}

/// Compute the spec-exact **XXH3-64** digest (`XXH3_64bits`, default secret, seed `0`).
pub fn xxh3_64(input: &[u8]) -> u64 {
    let len = input.len();
    let secret = &XXH3_K_SECRET;

    if len <= 16 {
        if len > 8 {
            // 9..=16 bytes
            let bitflip1 = read_le64(&secret[24..32]) ^ read_le64(&secret[32..40]);
            let bitflip2 = read_le64(&secret[40..48]) ^ read_le64(&secret[48..56]);
            let input_lo = read_le64(&input[0..8]) ^ bitflip1;
            let input_hi = read_le64(&input[len - 8..len]) ^ bitflip2;
            let acc = (len as u64)
                .wrapping_add(input_lo.swap_bytes())
                .wrapping_add(input_hi)
                .wrapping_add(mul128_fold64(input_lo, input_hi));
            return xxh3_avalanche(acc);
        }
        if len >= 4 {
            // 4..=8 bytes
            let input1 = read_le32(&input[0..4]) as u64;
            let input2 = read_le32(&input[len - 4..len]) as u64;
            let bitflip = read_le64(&secret[8..16]) ^ read_le64(&secret[16..24]);
            let input64 = input2.wrapping_add(input1 << 32);
            return rrmxmx(input64 ^ bitflip, len as u64);
        }
        if len > 0 {
            // 1..=3 bytes
            let c1 = input[0] as u32;
            let c2 = input[len >> 1] as u32;
            let c3 = input[len - 1] as u32;
            let combined = (c1 << 16) | (c2 << 24) | c3 | ((len as u32) << 8);
            let bitflip = (read_le32(&secret[0..4]) ^ read_le32(&secret[4..8])) as u64;
            return xxh64_avalanche((combined as u64) ^ bitflip);
        }
        // 0 bytes
        return xxh64_avalanche(read_le64(&secret[56..64]) ^ read_le64(&secret[64..72]));
    }

    if len <= 128 {
        let mut acc = (len as u64).wrapping_mul(PRIME64_1);
        if len > 32 {
            if len > 64 {
                if len > 96 {
                    acc = acc
                        .wrapping_add(mix16b(&input[48..], &secret[96..]))
                        .wrapping_add(mix16b(&input[len - 64..], &secret[112..]));
                }
                acc = acc
                    .wrapping_add(mix16b(&input[32..], &secret[64..]))
                    .wrapping_add(mix16b(&input[len - 48..], &secret[80..]));
            }
            acc = acc
                .wrapping_add(mix16b(&input[16..], &secret[32..]))
                .wrapping_add(mix16b(&input[len - 32..], &secret[48..]));
        }
        acc = acc
            .wrapping_add(mix16b(&input[0..], &secret[0..]))
            .wrapping_add(mix16b(&input[len - 16..], &secret[16..]));
        return xxh3_avalanche(acc);
    }

    if len <= MIDSIZE_MAX {
        let mut acc = (len as u64).wrapping_mul(PRIME64_1);
        let nb_rounds = len / 16;
        for i in 0..8 {
            acc = acc.wrapping_add(mix16b(&input[16 * i..], &secret[16 * i..]));
        }
        acc = xxh3_avalanche(acc);
        for i in 8..nb_rounds {
            acc = acc.wrapping_add(mix16b(
                &input[16 * i..],
                &secret[16 * (i - 8) + MIDSIZE_STARTOFFSET..],
            ));
        }
        acc = acc.wrapping_add(mix16b(
            &input[len - 16..],
            &secret[136 - MIDSIZE_LASTOFFSET..],
        ));
        return xxh3_avalanche(acc);
    }

    // Long inputs (> 240 bytes): 8-accumulator stripe loop.
    let mut acc: [u64; 8] = [
        PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
    ];
    let nb_stripes_per_block = (SECRET_DEFAULT_SIZE - STRIPE_LEN) / SECRET_CONSUME_RATE;
    let block_len = STRIPE_LEN * nb_stripes_per_block;
    let nb_blocks = (len - 1) / block_len;

    for n in 0..nb_blocks {
        let block_start = n * block_len;
        for s in 0..nb_stripes_per_block {
            accumulate_512(
                &mut acc,
                &input[block_start + s * STRIPE_LEN..],
                &secret[s * SECRET_CONSUME_RATE..],
            );
        }
        scramble_acc(&mut acc, &secret[SECRET_DEFAULT_SIZE - STRIPE_LEN..]);
    }

    let nb_stripes = ((len - 1) - (block_len * nb_blocks)) / STRIPE_LEN;
    let tail_start = nb_blocks * block_len;
    for s in 0..nb_stripes {
        accumulate_512(
            &mut acc,
            &input[tail_start + s * STRIPE_LEN..],
            &secret[s * SECRET_CONSUME_RATE..],
        );
    }
    accumulate_512(
        &mut acc,
        &input[len - STRIPE_LEN..],
        &secret[SECRET_DEFAULT_SIZE - STRIPE_LEN - SECRET_LASTACC_START..],
    );

    merge_accs(
        &acc,
        &secret[SECRET_MERGEACCS_START..],
        (len as u64).wrapping_mul(PRIME64_1),
    )
}

// =========================================================================
// Per-Statement Deterministic PRNG (`random()` and `setseed(x)`)
// =========================================================================

static FALLBACK_ENTROPY_COUNTER: AtomicU64 = AtomicU64::new(1);

fn os_entropy_u64() -> u64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};

    let mut h = RandomState::new().build_hasher();
    let seq = FALLBACK_ENTROPY_COUNTER.fetch_add(1, Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u128, |d| d.as_nanos());
    h.write_u64(seq);
    h.write_u128(now);
    h.finish()
}

#[inline]
fn seed_from_f64(seed: f64) -> u64 {
    let canonical = if seed == 0.0 { 0.0 } else { seed };
    xxh3_64(&canonical.to_bits().to_le_bytes())
}

#[inline]
pub(crate) fn splitmix64_f64(seed: u64, idx: u64) -> f64 {
    const SCALE: f64 = 1.0 / ((1u64 << 53) as f64);
    let mut z = seed.wrapping_add(idx.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    ((z >> 11) as f64) * SCALE
}

/// Lock-free per-statement PRNG and `setseed()` capture shared across pipeline worker threads.
pub struct StatementExecState {
    seed: AtomicU64,
    counter: AtomicU64,
    pending_seed: Mutex<Option<f64>>,
}

impl StatementExecState {
    pub fn new(random_seed: Option<f64>) -> Self {
        let initial = match random_seed {
            Some(f) => seed_from_f64(f),
            None => os_entropy_u64(),
        };
        Self {
            seed: AtomicU64::new(initial),
            counter: AtomicU64::new(0),
            pending_seed: Mutex::new(None),
        }
    }

    /// Return the currently active thread-local statement state if installed, else create a new one.
    pub fn current_or_new(random_seed: Option<f64>) -> Arc<Self> {
        CURRENT_STMT_STATE.with(|slot| {
            if let Some(existing) = slot.borrow().as_ref() {
                Arc::clone(existing)
            } else {
                Arc::new(Self::new(random_seed))
            }
        })
    }

    #[inline]
    pub fn next_f64(&self) -> f64 {
        let seed = self.seed.load(Ordering::Relaxed);
        let idx = self.counter.fetch_add(1, Ordering::Relaxed);
        splitmix64_f64(seed, idx)
    }

    #[inline]
    pub fn fill_f64(&self, out: &mut Vec<f64>, n: usize) {
        let seed = self.seed.load(Ordering::Relaxed);
        let base = self.counter.fetch_add(n as u64, Ordering::Relaxed);
        out.reserve(n);
        for i in 0..n as u64 {
            out.push(splitmix64_f64(seed, base.wrapping_add(i)));
        }
    }

    /// Apply a validated `setseed(x)` value (`x` finite in `[-1.0, 1.0]`).
    pub fn apply_setseed(&self, canonical_seed: f64) {
        let derived = seed_from_f64(canonical_seed);
        self.seed.store(derived, Ordering::Relaxed);
        self.counter.store(0, Ordering::Relaxed);
        *self.pending_seed.lock().unwrap() = Some(canonical_seed);
    }

    pub fn take_pending_seed(&self) -> Option<f64> {
        self.pending_seed.lock().unwrap().take()
    }
}

thread_local! {
    static CURRENT_STMT_STATE: RefCell<Option<Arc<StatementExecState>>> = const { RefCell::new(None) };
    static FALLBACK_THREAD_RNG: StatementExecState = StatementExecState::new(None);
}

/// RAII guard binding a [`StatementExecState`] to the current thread for the duration of a
/// statement or worker invocation.
pub struct StatementExecGuard {
    prev: Option<Arc<StatementExecState>>,
}

impl StatementExecGuard {
    pub fn enter(state: &Arc<StatementExecState>) -> Self {
        let prev = CURRENT_STMT_STATE.with(|slot| slot.borrow_mut().replace(Arc::clone(state)));
        Self { prev }
    }
}

impl Drop for StatementExecGuard {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT_STMT_STATE.with(|slot| {
            *slot.borrow_mut() = prev;
        });
    }
}

/// Draw one `Float64` in `[0.0, 1.0)` from the active statement PRNG (or thread-local fallback).
#[inline]
pub fn next_random_f64() -> f64 {
    CURRENT_STMT_STATE.with(|slot| {
        if let Some(state) = slot.borrow().as_ref() {
            state.next_f64()
        } else {
            FALLBACK_THREAD_RNG.with(StatementExecState::next_f64)
        }
    })
}

/// Draw `n` `Float64`s in `[0.0, 1.0)` from the active statement PRNG.
#[inline]
pub fn fill_random_f64(out: &mut Vec<f64>, n: usize) {
    CURRENT_STMT_STATE.with(|slot| {
        if let Some(state) = slot.borrow().as_ref() {
            state.fill_f64(out, n);
        } else {
            FALLBACK_THREAD_RNG.with(|rng| rng.fill_f64(out, n));
        }
    });
}

/// Record a validated `setseed(x)` value on the active statement state (if any).
#[inline]
pub fn apply_current_setseed(canonical_seed: f64) {
    CURRENT_STMT_STATE.with(|slot| {
        if let Some(state) = slot.borrow().as_ref() {
            state.apply_setseed(canonical_seed);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xxh3_64_matches_official_reference_vectors_across_all_regimes() {
        // Official xxHash XSUM_fillTestBuffer sequence.
        const PRIME32: u64 = 2_654_435_761;
        const PRIME64: u64 = 11_400_714_785_074_694_797;
        let mut buf = vec![0u8; 4096];
        let mut byte_gen = PRIME32;
        for b in &mut buf {
            *b = (byte_gen >> 56) as u8;
            byte_gen = byte_gen.wrapping_mul(PRIME64);
        }

        const VECTORS: &[(usize, u64)] = &[
            (0, 0x2D06800538D394C2),
            (1, 0xC44BDFF4074EECDB),
            (2, 0x7A9978044CB8A8BB),
            (3, 0x54247382A8D6B94D),
            (4, 0xE5DC74BC51848A51),
            (8, 0x24CCC9ACAA9F65E4),
            (9, 0x14D5001C15DD3F2B),
            (16, 0x981B17D36C7498C9),
            (17, 0x796F5ACD3A60F862),
            (64, 0x9CB48487720EC49D),
            (128, 0xFCFF24126754D861),
            (129, 0x98F1B0A679A2CA29),
            (240, 0x81C3C2B67F568CCF),
            (241, 0xC5A639ECD2030E5E),
            (256, 0x55DE574AD89D0AC5),
            (512, 0x617E49599013CB6B),
            (1024, 0xDD85C9B5C1109C5C),
            (2048, 0xDD59E2C3A5F038E0),
            (4096, 0xE91206429D1F48F9),
        ];

        for &(len, expected) in VECTORS {
            let actual = xxh3_64(&buf[..len]);
            assert_eq!(
                actual, expected,
                "XXH3-64 mismatch at len={len}: got 0x{actual:016X}, expected 0x{expected:016X}"
            );
        }
    }

    #[test]
    fn statement_rng_is_deterministic_when_seeded_and_in_unit_interval() {
        let s1 = StatementExecState::new(Some(0.42));
        let s2 = StatementExecState::new(Some(0.42));
        let mut a = Vec::new();
        let mut b = Vec::new();
        s1.fill_f64(&mut a, 128);
        for _ in 0..128 {
            b.push(s2.next_f64());
        }
        assert_eq!(a, b);
        for &v in &a {
            assert!((0.0..1.0).contains(&v), "out of [0, 1): {v}");
        }
        // -0.0 and +0.0 canonicalize to the same seed.
        let z1 = StatementExecState::new(Some(0.0));
        let z2 = StatementExecState::new(Some(-0.0));
        assert_eq!(z1.next_f64(), z2.next_f64());
    }
}
