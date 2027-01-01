use super::*;

pub(super) fn read_exact_at(file: &File, path: &Path, offset: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    let read = file.read_exact_at(&mut buf, offset);
    #[cfg(any(test, feature = "test-hooks"))]
    let read = read.and_then(|()| injected_run_read());
    read.map_err(|error| {
        map_spill_read_error(
            path,
            format_args!("reading {len} bytes at offset {offset}"),
            error,
        )
    })?;
    Ok(buf)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    pub(super) fn of(file: &File) -> std::io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }

    pub(super) fn check_path(self, path: &Path) -> std::io::Result<()> {
        let metadata = std::fs::symlink_metadata(path)?;
        if metadata.dev() != self.device || metadata.ino() != self.inode {
            return Err(std::io::Error::other("managed spill path changed"));
        }
        Ok(())
    }

    pub(super) fn reopen(self, path: &Path, write: bool) -> std::io::Result<File> {
        let file = OpenOptions::new().read(true).write(write).open(path)?;
        if Self::of(&file)? != self {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("managed spill path '{}' changed", path.display()),
            ));
        }
        Ok(file)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RunStatsMetadata {
    pub(super) total_abs_weight: u128,
    pub(super) max_key_abs_weight: u128,
    pub(super) net_weight: i128,
    pub(super) has_split_pieces: bool,
    pub(super) distinct_prefixes: Option<u64>,
}

pub(super) fn validate_sort_and_bloom_policy(
    sorted: bool,
    sort_dirs: &[SortKeyDir],
    bloom_extractor: &BloomKeyExtractor,
) -> Result<()> {
    bloom_extractor.validate()?;
    if !sorted {
        if !sort_dirs.is_empty() {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot declare sort_dirs".into(),
            ));
        }
        if *bloom_extractor != BloomKeyExtractor::FullKey {
            return Err(Error::InvalidSchema(
                "unsorted RunFileWriter cannot use a prefix BloomKeyExtractor".into(),
            ));
        }
        return Ok(());
    }
    if let BloomKeyExtractor::SortPrefix(cols) = bloom_extractor
        && !sort_dirs.is_empty()
    {
        if sort_dirs.len() < cols.len() {
            return Err(Error::InvalidSchema(format!(
                "SortPrefix Bloom policy has {} columns, exceeding sort_dirs len {}",
                cols.len(),
                sort_dirs.len()
            )));
        }
        for (idx, (&(_, bdir), &sdir)) in cols.iter().zip(sort_dirs.iter()).enumerate() {
            if bdir != sdir {
                return Err(Error::InvalidSchema(format!(
                    "SortPrefix Bloom direction at column {idx} disagrees with sort_dirs"
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn encode_schema_descriptor_prefix(
    schema: &SchemaRef,
    sort_dirs: &[SortKeyDir],
    bloom_extractor: &BloomKeyExtractor,
    capacity: usize,
) -> Result<Vec<u8>> {
    bloom_extractor.validate()?;
    let col_count = u32::try_from(schema.fields().len())
        .map_err(|_| Error::Unsupported("run file schema column count exceeds u32::MAX".into()))?;
    let sort_count = u32::try_from(sort_dirs.len())
        .map_err(|_| Error::Unsupported("run file sort key count exceeds u32::MAX".into()))?;
    let mut buf = Vec::with_capacity(capacity);
    buf.extend_from_slice(&col_count.to_le_bytes());
    for field in schema.fields() {
        let dt = arrow_type_to_fdb(field.data_type())?;
        let name_bytes = field.name().as_bytes();
        let name_len = u32::try_from(name_bytes.len())
            .map_err(|_| Error::Unsupported("column name length exceeds u32::MAX".into()))?;
        dt.encode(&mut buf);
        buf.push(u8::from(field.is_nullable()));
        buf.extend_from_slice(&name_len.to_le_bytes());
        buf.extend_from_slice(name_bytes);
    }
    buf.extend_from_slice(&sort_count.to_le_bytes());
    for dir in sort_dirs {
        let mut flags = 0u8;
        if dir.asc {
            flags |= 1 << 0;
        }
        if dir.nulls_first {
            flags |= 1 << 1;
        }
        buf.push(flags);
    }
    match bloom_extractor {
        BloomKeyExtractor::FullKey => {
            buf.push(BLOOM_POLICY_TAG_FULL_KEY);
        }
        BloomKeyExtractor::SortPrefix(cols) => {
            let count = u32::try_from(cols.len()).map_err(|_| {
                Error::Unsupported("run file bloom sort prefix count exceeds u32::MAX".into())
            })?;
            buf.push(BLOOM_POLICY_TAG_SORT_PREFIX);
            buf.extend_from_slice(&count.to_le_bytes());
            for &(dt, dir) in cols {
                dt.encode(&mut buf);
                let mut flags = 0u8;
                if dir.asc {
                    flags |= 1 << 0;
                }
                if dir.nulls_first {
                    flags |= 1 << 1;
                }
                buf.push(flags);
            }
        }
        BloomKeyExtractor::JoinPrefix(types) => {
            let count = u32::try_from(types.len()).map_err(|_| {
                Error::Unsupported("run file bloom join prefix count exceeds u32::MAX".into())
            })?;
            buf.push(BLOOM_POLICY_TAG_JOIN_PREFIX);
            buf.extend_from_slice(&count.to_le_bytes());
            for &dt in types {
                dt.encode(&mut buf);
            }
        }
    }
    Ok(buf)
}

pub(super) fn encode_run_stats_trailer(meta: RunStatsMetadata) -> [u8; RUN_STATS_TRAILER_LEN] {
    let mut out = [0u8; RUN_STATS_TRAILER_LEN];
    let mut flags = 0u8;
    if meta.has_split_pieces {
        flags |= META_FLAG_HAS_SPLIT_PIECES;
    }
    if meta.distinct_prefixes.is_some() {
        flags |= META_FLAG_HAS_DISTINCT_PREFIXES;
    }
    out[0] = flags;
    out[1..17].copy_from_slice(&meta.total_abs_weight.to_le_bytes());
    out[17..33].copy_from_slice(&meta.max_key_abs_weight.to_le_bytes());
    out[33..41].copy_from_slice(&meta.distinct_prefixes.unwrap_or(0).to_le_bytes());
    out[41..57].copy_from_slice(&meta.net_weight.to_le_bytes());
    out
}

pub(super) fn decode_schema_descriptor(
    bytes: &[u8],
    path: &Path,
) -> Result<(
    SchemaRef,
    Vec<SortKeyDir>,
    BloomKeyExtractor,
    RunStatsMetadata,
)> {
    let mut cur = bytes;
    let col_count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
    // Each column consumes at least 6 bytes (dt + nullable + name_len).
    if col_count > cur.len() / 6 {
        return Err(corrupt(
            path,
            format!("schema col_count {col_count} exceeds descriptor bounds"),
        ));
    }
    let mut fields = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let dt = DataType::decode(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        let nullable_byte = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if nullable_byte > 1 {
            return Err(corrupt(
                path,
                format!("invalid nullable flag {nullable_byte}"),
            ));
        }
        let name_len = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
        let name_bytes =
            read_slice(&mut cur, name_len).map_err(|e| corrupt(path, e.to_string()))?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|e| corrupt(path, format!("invalid column name UTF-8: {e}")))?;
        fields.push(Field::new(name, dt.to_arrow_type(), nullable_byte != 0));
    }
    let sort_count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
    if sort_count > cur.len() {
        return Err(corrupt(
            path,
            format!("sort_key_count {sort_count} exceeds descriptor bounds"),
        ));
    }
    let mut sort_dirs = Vec::with_capacity(sort_count);
    for _ in 0..sort_count {
        let f = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
        if (f & !0x03) != 0 {
            return Err(corrupt(path, format!("unknown sort key flags 0x{f:02x}")));
        }
        sort_dirs.push(SortKeyDir {
            asc: (f & 1) != 0,
            nulls_first: (f & 2) != 0,
        });
    }
    let bloom_tag = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
    let bloom_extractor = match bloom_tag {
        BLOOM_POLICY_TAG_FULL_KEY => BloomKeyExtractor::FullKey,
        BLOOM_POLICY_TAG_SORT_PREFIX => {
            let count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
            if count == 0 || count > cur.len() / 2 {
                return Err(corrupt(
                    path,
                    format!("bloom sort prefix count {count} out of descriptor bounds"),
                ));
            }
            let mut cols = Vec::with_capacity(count);
            for _ in 0..count {
                let dt = DataType::decode(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                let f = read_u8(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                if (f & !0x03) != 0 {
                    return Err(corrupt(
                        path,
                        format!("unknown bloom sort prefix flags 0x{f:02x}"),
                    ));
                }
                cols.push((
                    dt,
                    SortKeyDir {
                        asc: (f & 1) != 0,
                        nulls_first: (f & 2) != 0,
                    },
                ));
            }
            BloomKeyExtractor::SortPrefix(cols)
        }
        BLOOM_POLICY_TAG_JOIN_PREFIX => {
            let count = read_u32(&mut cur).map_err(|e| corrupt(path, e.to_string()))? as usize;
            if count == 0 || count > cur.len() {
                return Err(corrupt(
                    path,
                    format!("bloom join prefix count {count} out of descriptor bounds"),
                ));
            }
            let mut types = Vec::with_capacity(count);
            for _ in 0..count {
                let dt = DataType::decode(&mut cur).map_err(|e| corrupt(path, e.to_string()))?;
                types.push(dt);
            }
            BloomKeyExtractor::JoinPrefix(types)
        }
        other => {
            return Err(corrupt(
                path,
                format!("unknown bloom key policy tag 0x{other:02x}"),
            ));
        }
    };
    let trailer = read_slice(&mut cur, RUN_STATS_TRAILER_LEN)
        .map_err(|e| corrupt(path, format!("run stats metadata truncated: {e}")))?;
    if !cur.is_empty() {
        return Err(corrupt(
            path,
            format!("schema descriptor has {} trailing bytes", cur.len()),
        ));
    }
    let meta_flags = trailer[0];
    if (meta_flags & !KNOWN_META_FLAGS) != 0 {
        return Err(corrupt(
            path,
            format!("unknown run stats meta flags 0x{meta_flags:02x}"),
        ));
    }
    let has_split_pieces = (meta_flags & META_FLAG_HAS_SPLIT_PIECES) != 0;
    let has_distinct_prefixes = (meta_flags & META_FLAG_HAS_DISTINCT_PREFIXES) != 0;
    let total_abs_weight = u128::from_le_bytes(trailer[1..17].try_into().unwrap());
    let max_key_abs_weight = u128::from_le_bytes(trailer[17..33].try_into().unwrap());
    let distinct_prefixes_raw = u64::from_le_bytes(trailer[33..41].try_into().unwrap());
    let net_weight = i128::from_le_bytes(trailer[41..57].try_into().unwrap());
    if net_weight.unsigned_abs() > total_abs_weight {
        return Err(corrupt(
            path,
            format!(
                "run stats net_weight ({net_weight}) exceeds total_abs_weight ({total_abs_weight})"
            ),
        ));
    }
    if max_key_abs_weight > total_abs_weight {
        return Err(corrupt(
            path,
            format!(
                "run stats max_key_abs_weight ({max_key_abs_weight}) exceeds total_abs_weight ({total_abs_weight})"
            ),
        ));
    }
    if !has_distinct_prefixes && distinct_prefixes_raw != 0 {
        return Err(corrupt(
            path,
            "run stats distinct_prefixes non-zero when unset",
        ));
    }
    let meta = RunStatsMetadata {
        total_abs_weight,
        max_key_abs_weight,
        net_weight,
        has_split_pieces,
        distinct_prefixes: has_distinct_prefixes.then_some(distinct_prefixes_raw),
    };
    Ok((
        Arc::new(Schema::new(fields)),
        sort_dirs,
        bloom_extractor,
        meta,
    ))
}

// Callers have validated packed offsets through the block codec before inspecting rows.
pub(super) fn keys_are_sorted(keys: &EncodedKeys) -> bool {
    (1..keys.len()).all(|i| keys.key_at(i - 1) <= keys.key_at(i))
}

#[cfg(test)]
pub(super) fn validate_index_entry(
    entry: &BlockIndexEntry,
    next_offset: u64,
    index_offset: u64,
    previous_max: Option<&[u8]>,
    sorted: bool,
    path: &Path,
) -> Result<u64> {
    validate_index_fields(
        (entry.file_offset, entry.block_len, entry.row_count),
        &entry.min_key,
        &entry.max_key,
        next_offset,
        index_offset,
        previous_max,
        sorted,
        path,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn validate_index_fields(
    (file_offset, block_len, row_count): (u64, u32, u32),
    min_key: &[u8],
    max_key: &[u8],
    next_offset: u64,
    index_offset: u64,
    previous_max: Option<&[u8]>,
    sorted: bool,
    path: &Path,
) -> Result<u64> {
    let end_offset = file_offset
        .checked_add(u64::from(block_len))
        .ok_or_else(|| corrupt(path, "block end offset overflow"))?;
    if file_offset != next_offset
        || end_offset > index_offset
        || (block_len as usize) < BLOCK_HEADER_LEN
        || row_count == 0
    {
        return Err(corrupt(
            path,
            format!(
                "invalid block range [{file_offset}..{end_offset}), expected a nonempty block at {next_offset} ending by {index_offset}"
            ),
        ));
    }
    if sorted {
        if min_key > max_key || previous_max.is_some_and(|max| max > min_key) {
            return Err(corrupt(
                path,
                "sparse block index key fences are out of order",
            ));
        }
    } else if !min_key.is_empty() || !max_key.is_empty() {
        return Err(corrupt(
            path,
            "unsorted run has sparse block index key fences",
        ));
    }
    Ok(end_offset)
}
