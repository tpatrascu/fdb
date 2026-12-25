use super::*;

/// Persisted Bloom key extraction policy for a sorted `.run` / `.spine` file.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum BloomKeyExtractor {
    /// Index the entire encoded key (`FullRow` spines, OLAP sorted runs).
    #[default]
    FullKey,
    /// Index the leading `SortKeyDir`-encoded prefix columns before the full-row tiebreaker.
    SortPrefix(Vec<(DataType, SortKeyDir)>),
    /// Index the leading canonical join-key prefix columns (or `JOIN_NULL_SENTINEL`).
    JoinPrefix(Vec<DataType>),
}

impl BloomKeyExtractor {
    /// Validate that the extractor specification is well-formed.
    pub fn validate(&self) -> Result<()> {
        match self {
            BloomKeyExtractor::FullKey => Ok(()),
            BloomKeyExtractor::SortPrefix(cols) if cols.is_empty() => Err(Error::InvalidSchema(
                "BloomKeyExtractor::SortPrefix requires at least one column".into(),
            )),
            BloomKeyExtractor::JoinPrefix(types) if types.is_empty() => Err(Error::InvalidSchema(
                "BloomKeyExtractor::JoinPrefix requires at least one column".into(),
            )),
            _ => Ok(()),
        }
    }

    /// Extra descriptor bytes beyond the 1-byte policy tag.
    pub(super) fn extra_encoded_bytes(&self) -> usize {
        match self {
            BloomKeyExtractor::FullKey => 0,
            BloomKeyExtractor::SortPrefix(cols) => cols.iter().fold(4usize, |acc, &(dt, _)| {
                acc.saturating_add(dt.encoded_len() + 1)
            }),
            BloomKeyExtractor::JoinPrefix(types) => types
                .iter()
                .fold(4usize, |acc, &dt| acc.saturating_add(dt.encoded_len())),
        }
    }

    /// Extract the indexed prefix slice from `full_key` in O(prefix_len) without allocating.
    ///
    /// Returns `Err` if `full_key` is malformed or truncated relative to this policy.
    pub fn extract_prefix<'a>(&self, full_key: &'a [u8]) -> Result<&'a [u8]> {
        match self {
            BloomKeyExtractor::FullKey => Ok(full_key),
            BloomKeyExtractor::SortPrefix(cols) => {
                if cols.is_empty() {
                    return Err(Error::InvalidSchema("empty SortPrefix Bloom policy".into()));
                }
                let mut pos = 0usize;
                for &(dt, dir) in cols {
                    let tag = *full_key.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated SortPrefix encoded key".into())
                    })?;
                    pos += 1;
                    let null_tag = if dir.nulls_first {
                        TAG_NULL_FIRST
                    } else {
                        TAG_NULL
                    };
                    if tag == null_tag {
                        continue;
                    }
                    if tag != TAG_NON_NULL {
                        return Err(Error::InvalidSchema(format!(
                            "invalid SortPrefix tag 0x{tag:02x}"
                        )));
                    }
                    pos = scan_ordered_payload(full_key, pos, dt, dir.asc)?;
                }
                Ok(&full_key[..pos])
            }
            BloomKeyExtractor::JoinPrefix(types) => {
                if types.is_empty() {
                    return Err(Error::InvalidSchema("empty JoinPrefix Bloom policy".into()));
                }
                if full_key.first() == Some(&JOIN_NULL_SENTINEL) {
                    return Ok(&full_key[..1]);
                }
                let mut pos = 0usize;
                for &dt in types {
                    let tag = *full_key.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated JoinPrefix encoded key".into())
                    })?;
                    pos += 1;
                    if tag == 0x00 {
                        // null_safe NULL component
                        continue;
                    }
                    pos = scan_join_prefix_non_null(full_key, pos, tag, dt)?;
                }
                Ok(&full_key[..pos])
            }
        }
    }
}

fn scan_join_prefix_non_null(
    full_key: &[u8],
    mut pos: usize,
    tag: u8,
    dt: DataType,
) -> Result<usize> {
    match dt {
        DataType::Int32
        | DataType::Int64
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => {
            if !matches!(tag, 0x10..=0x12) {
                return Err(Error::InvalidSchema(format!(
                    "invalid numeric JoinPrefix tag 0x{tag:02x}"
                )));
            }
            if pos.checked_add(8).is_none_or(|end| end > full_key.len()) {
                return Err(Error::InvalidSchema(
                    "truncated numeric JoinPrefix payload".into(),
                ));
            }
            Ok(pos + 8)
        }
        DataType::Bool | DataType::Timestamp | DataType::VarChar | DataType::VarBytes => {
            if tag != 0x20 {
                return Err(Error::InvalidSchema(format!(
                    "invalid non-numeric JoinPrefix tag 0x{tag:02x}"
                )));
            }
            let val_tag = *full_key
                .get(pos)
                .ok_or_else(|| Error::InvalidSchema("truncated JoinPrefix value tag".into()))?;
            if val_tag != TAG_NON_NULL {
                return Err(Error::InvalidSchema(format!(
                    "invalid JoinPrefix value tag 0x{val_tag:02x}"
                )));
            }
            pos += 1;
            scan_ordered_payload(full_key, pos, dt, true)
        }
        DataType::List { depth, .. } => {
            if tag != 0x21 {
                return Err(Error::InvalidSchema(format!(
                    "invalid list JoinPrefix tag 0x{tag:02x}"
                )));
            }
            let enc_depth = *full_key
                .get(pos)
                .ok_or_else(|| Error::InvalidSchema("truncated list JoinPrefix depth".into()))?;
            if enc_depth != depth.get() {
                return Err(Error::InvalidSchema(format!(
                    "mismatched list JoinPrefix depth {enc_depth} != {}",
                    depth.get()
                )));
            }
            pos += 1;
            let elem_dt = dt.element_type().unwrap();
            loop {
                let etag = *full_key.get(pos).ok_or_else(|| {
                    Error::InvalidSchema("unterminated list JoinPrefix payload".into())
                })?;
                pos += 1;
                match etag {
                    0x00 => return Ok(pos),
                    0x01 => {}
                    other => {
                        pos = scan_join_prefix_non_null(full_key, pos, other, elem_dt)?;
                    }
                }
            }
        }
    }
}

pub(crate) fn scan_ordered_payload(
    buf: &[u8],
    mut pos: usize,
    dt: DataType,
    asc: bool,
) -> Result<usize> {
    match dt {
        DataType::Bool => {
            let b = *buf
                .get(pos)
                .ok_or_else(|| Error::InvalidSchema("truncated Bool encoded key".into()))?;
            let valid = if asc { b <= 1 } else { b >= 0xFE };
            if !valid {
                return Err(Error::InvalidSchema(format!(
                    "invalid Bool encoded key byte 0x{b:02x}"
                )));
            }
            Ok(pos + 1)
        }
        DataType::Int32 | DataType::Float32 => {
            let end = pos
                .checked_add(4)
                .filter(|&e| e <= buf.len())
                .ok_or_else(|| Error::InvalidSchema("truncated 4-byte encoded key".into()))?;
            Ok(end)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
            let end = pos
                .checked_add(8)
                .filter(|&e| e <= buf.len())
                .ok_or_else(|| Error::InvalidSchema("truncated 8-byte encoded key".into()))?;
            Ok(end)
        }
        DataType::VarChar | DataType::VarBytes => {
            let esc = if asc { 0x00u8 } else { 0xFFu8 };
            let escaped_zero_second = if asc { 0xFFu8 } else { 0x00u8 };
            loop {
                let b = *buf.get(pos).ok_or_else(|| {
                    Error::InvalidSchema("unterminated varlen encoded key".into())
                })?;
                pos += 1;
                if b == esc {
                    let next = *buf.get(pos).ok_or_else(|| {
                        Error::InvalidSchema("truncated varlen escape in encoded key".into())
                    })?;
                    pos += 1;
                    if next == esc {
                        return Ok(pos);
                    }
                    if next != escaped_zero_second {
                        return Err(Error::InvalidSchema(format!(
                            "invalid varlen escape sequence 0x{b:02x} 0x{next:02x}"
                        )));
                    }
                }
            }
        }
        DataType::List { .. } => {
            let elem_present = if asc { 0x01u8 } else { 0xFEu8 };
            let list_end = if asc { 0x00u8 } else { 0xFFu8 };
            let inner_non_null = if asc { TAG_NON_NULL } else { !TAG_NON_NULL };
            let inner_null = if asc { TAG_NULL } else { !TAG_NULL };
            let inner_dt = dt.element_type().unwrap();
            loop {
                let marker = *buf
                    .get(pos)
                    .ok_or_else(|| Error::InvalidSchema("unterminated list encoded key".into()))?;
                pos += 1;
                if marker == list_end {
                    return Ok(pos);
                }
                if marker != elem_present {
                    return Err(Error::InvalidSchema(format!(
                        "invalid list element marker 0x{marker:02x}"
                    )));
                }
                let elem_tag = *buf.get(pos).ok_or_else(|| {
                    Error::InvalidSchema("truncated list element tag in encoded key".into())
                })?;
                pos += 1;
                if elem_tag == inner_null {
                    continue;
                }
                if elem_tag != inner_non_null {
                    return Err(Error::InvalidSchema(format!(
                        "invalid list element nullability tag 0x{elem_tag:02x}"
                    )));
                }
                pos = scan_ordered_payload(buf, pos, inner_dt, asc)?;
            }
        }
    }
}

/// Cache-line-aligned (64B = 512-bit) blocked Bloom filter for fast key-absence rejection.
#[derive(Debug, Clone)]
pub struct BlockedBloomFilter {
    pub(super) num_blocks: u32,
    hash_seed: u64,
    pub(super) data: Vec<u8>,
}

impl BlockedBloomFilter {
    const BITS_PER_KEY: usize = 10;
    const NUM_PROBES: usize = 8;
    pub(crate) const BLOCK_BYTES: usize = 64;
    const BLOCK_BITS: u64 = 512;

    pub(super) fn block_count(expected_keys: usize) -> usize {
        let total_bits = expected_keys.max(64).saturating_mul(Self::BITS_PER_KEY);
        total_bits
            .div_ceil(Self::BLOCK_BITS as usize)
            .clamp(1, (1 << 22) as usize)
    }

    pub fn new(expected_keys: usize, hash_seed: u64) -> Self {
        Self::with_blocks(Self::block_count(expected_keys), hash_seed)
    }

    pub(crate) fn with_blocks(num_blocks: usize, hash_seed: u64) -> Self {
        debug_assert!((1..=(1 << 22)).contains(&num_blocks));
        Self {
            num_blocks: num_blocks as u32,
            hash_seed,
            data: vec![0u8; num_blocks * Self::BLOCK_BYTES],
        }
    }

    #[inline]
    fn hash_pair(&self, key: &[u8]) -> (u64, u64) {
        let h1 = hash_bytes_seeded(key, self.hash_seed);
        let h2 = splitmix64(h1 ^ 0x9E37_79B9_7F4A_7C15);
        (h1, h2 | 1)
    }

    #[inline]
    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = self.hash_pair(key);
        let block_idx = (h1 % u64::from(self.num_blocks)) as usize;
        let base = block_idx * Self::BLOCK_BYTES;
        let mut bit = h1;
        for _ in 0..Self::NUM_PROBES {
            let pos = (bit & (Self::BLOCK_BITS - 1)) as usize;
            self.data[base + (pos >> 3)] |= 1u8 << (pos & 7);
            bit = bit.wrapping_add(h2);
        }
    }

    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = self.hash_pair(key);
        let block_idx = (h1 % u64::from(self.num_blocks)) as usize;
        let base = block_idx * Self::BLOCK_BYTES;
        let mut bit = h1;
        for _ in 0..Self::NUM_PROBES {
            let pos = (bit & (Self::BLOCK_BITS - 1)) as usize;
            if (self.data[base + (pos >> 3)] & (1u8 << (pos & 7))) == 0 {
                return false;
            }
            bit = bit.wrapping_add(h2);
        }
        true
    }

    pub(super) fn encoded_len(&self) -> u64 {
        16 + self.data.len() as u64
    }

    pub(super) fn write_to(&self, out: &mut impl Write) -> std::io::Result<u64> {
        let mut header = [0; 12];
        header[..4].copy_from_slice(&self.num_blocks.to_le_bytes());
        header[4..].copy_from_slice(&self.hash_seed.to_le_bytes());
        out.write_all(&header)?;
        out.write_all(&self.data)?;
        out.write_all(&crc32c_update(crc32c(&header), &self.data).to_le_bytes())?;
        Ok(self.encoded_len())
    }

    pub(super) fn decode(bytes: &[u8], path: &Path) -> Result<Self> {
        if bytes.len() < 16 {
            return Err(corrupt(path, "bloom filter section truncated"));
        }
        let body = &bytes[..bytes.len() - 4];
        let expected_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap());
        let actual_crc = crc32c(body);
        if actual_crc != expected_crc {
            return Err(corrupt(
                path,
                format!(
                    "bloom filter CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
                ),
            ));
        }
        let mut cur = body;
        let num_blocks = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        let hash_seed = read_u64(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if num_blocks == 0 {
            return Err(corrupt(path, "bloom filter num_blocks is 0"));
        }
        let expected_len = (num_blocks as usize)
            .checked_mul(Self::BLOCK_BYTES)
            .ok_or_else(|| corrupt(path, "bloom filter byte length overflow"))?;
        if cur.len() != expected_len {
            return Err(corrupt(
                path,
                format!(
                    "bloom filter length mismatch: expected {expected_len}, got {}",
                    cur.len()
                ),
            ));
        }
        Ok(Self {
            num_blocks,
            hash_seed,
            data: cur.to_vec(),
        })
    }
}

#[inline]
pub(crate) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = x;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Fast deterministic seeded 64-bit byte hash (used by `BlockedBloomFilter` and `PartitionHasher`).
#[inline]
pub(crate) fn hash_bytes_seeded(bytes: &[u8], seed: u64) -> u64 {
    let mut h = seed ^ ((bytes.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let (chunks, rem) = bytes.as_chunks::<8>();
    for &chunk in chunks {
        let v = u64::from_le_bytes(chunk);
        h = splitmix64(h ^ v);
    }
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            tail |= u64::from(b) << (i * 8);
        }
        h = splitmix64(h ^ tail);
    }
    splitmix64(h)
}
