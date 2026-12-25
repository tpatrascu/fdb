//! Runtime-dispatched CRC32C (Castagnoli, polynomial 0x82F63B78) checksum.

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Compute CRC32C checksum of a byte slice.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_update(0, data)
}

/// Update an existing CRC32C checksum with additional bytes.
#[inline]
pub fn crc32c_update(prev: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("sse4.2") {
        // SAFETY: the runtime feature check covers both CRC32 intrinsics.
        // Slice chunks avoid any alignment or out-of-bounds load requirements.
        return unsafe { crc32c_sse42(prev, data) };
    }
    crc32c_portable(prev, data)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(prev: u32, data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let (words, tail) = data.as_chunks::<8>();
    let mut crc = u64::from(!prev);
    for &word in words {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(word));
    }
    !tail.iter().fold(crc as u32, |acc, &b| _mm_crc32_u8(acc, b))
}

#[inline]
fn crc32c_portable(prev: u32, data: &[u8]) -> u32 {
    let mut crc = !prev;
    for &b in data {
        let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[idx];
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatched_crc_matches_portable_for_unaligned_incremental_inputs() {
        let mut data = [0; 8193];
        let mut seed = 0x5eeda501_u32;
        for byte in &mut data {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            *byte = (seed >> 24) as u8;
        }
        for start in 0..16 {
            for len in (0..64).chain([511, 4096, 8177]) {
                let input = &data[start..start + len];
                let expected = crc32c_portable(seed, input);
                assert_eq!(crc32c_update(seed, input), expected);
                for split in [0, len / 3, len / 2, len] {
                    let prefix = crc32c_update(seed, &input[..split]);
                    assert_eq!(crc32c_update(prefix, &input[split..]), expected);
                }
            }
        }
    }

    #[test]
    fn crc32c_standard_vector() {
        // RFC 3720 / iSCSI check value for "123456789" is 0xE3069283.
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        let split = crc32c_update(crc32c(b"1234"), b"56789");
        assert_eq!(split, 0xE306_9283);
    }
}
