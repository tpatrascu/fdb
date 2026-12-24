//! CDC entries and frames as bytes. Their rows are blocks of [`block`](crate::exec::block).

use std::collections::HashSet;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};

use crate::cdc::{CdcDdlEvent, CdcEntry};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, value_to_array};
pub use crate::exec::block::{
    BLOCK_HEADER_LEN, BLOCK_MAGIC, EncodedKeys, FLAG_HAS_KEYS, FLAG_HAS_WEIGHTS, decode_exec_batch,
    decode_exec_batch_with_names, decode_keyed_exec_batch, encode_exec_batch,
    encode_keyed_exec_batch,
};
use crate::exec::spill::{MemoryReservation, exec_batch_memory_bytes};
use crate::types::{
    ColumnDef, DataType, TableId, TableSchema, Value, decode_key_columns, encode_key_columns,
    read_slice, read_u8, read_u32,
};

pub(crate) const ENTRY_TAG_ZSET_DELTA: u8 = 1;
pub(crate) const ENTRY_TAG_DDL: u8 = 2;
/// Rows of a materialized view. Only `FDBZ` frames contain it. Every decoder of `.clog` files in
/// this module rejects it as unknown.
pub(crate) const ENTRY_TAG_VIEW_ROWS: u8 = 3;

/// Smallest number of bytes any `CdcEntry` can occupy, used to bound an untrusted entry count
/// before reserving for it.
///
/// Derived from `encode_cdc_entry` + `encode_cdc_ddl`: the cheapest variant is
/// `CdcEntry::Ddl(CdcDdlEvent::DropTable)` = entry tag (1) + DDL tag (1) + `table_id` u32 (4).
/// Every other variant is strictly larger (`ZSetDelta` alone carries a 24-byte `ColumnarBlock`
/// header), so this is a true lower bound.
pub(crate) const MIN_CDC_ENTRY_ENCODED_LEN: usize = 6;

const DDL_TAG_CREATE_TABLE: u8 = 1;
const DDL_TAG_ADD_COLUMN: u8 = 2;
const DDL_TAG_RENAME_TABLE: u8 = 4;
const DDL_TAG_DROP_TABLE: u8 = 3;

/// Refuse to encode a delta without weights or with a weight of 0.
///
/// Enforced here, not only in [`decode_zset_block`]: a 0-weight row is not a Z-set member, and
/// letting one be *written* produces a durable frame that every reader rejects forever --
/// poisoning the stream from that point instead of failing the offending commit (F-028). The
/// decode-side check stays as defence in depth against a foreign or corrupted producer.
pub(crate) fn check_weights(delta: &ExecBatch) -> Result<()> {
    let Some(weights) = delta.weights.as_ref() else {
        return Err(Error::InvalidSchema(
            "a Z-set delta must carry explicit weights".into(),
        ));
    };
    if let Some(row) = weights.values().iter().position(|&w| w == 0) {
        return Err(Error::InvalidSchema(format!(
            "row {row} has weight 0; a Z-set delta must not carry zero-weight rows"
        )));
    }
    Ok(())
}

/// Decode a block that must have weights, none of them 0.
pub(crate) fn decode_zset_block(
    input: &mut &[u8],
    col_names: Option<&[String]>,
) -> Result<ExecBatch> {
    let delta = decode_exec_batch_with_names(input, col_names)?;
    let weights = delta
        .weights_slice()
        .ok_or_else(|| Error::InvalidSchema("Z-set delta missing HAS_WEIGHTS flag".into()))?;
    if weights.contains(&0) {
        return Err(Error::InvalidSchema(
            "Z-set delta contains zero-weight row".into(),
        ));
    }
    Ok(delta)
}

/// Encode a single [`CdcEntry`] (`ZSetDelta` or `Ddl`) into `out`.
pub fn encode_cdc_entry(entry: &CdcEntry, out: &mut Vec<u8>) -> Result<()> {
    match entry {
        CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } => {
            check_weights(delta)?;
            out.push(ENTRY_TAG_ZSET_DELTA);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            encode_exec_batch(delta, out)
        }
        CdcEntry::Ddl(ddl) => {
            out.push(ENTRY_TAG_DDL);
            encode_cdc_ddl(ddl, out)
        }
        CdcEntry::ViewZSetDelta { .. } => Err(Error::Unsupported(
            "CdcEntry::ViewZSetDelta cannot be encoded into base-table .clog segments".into(),
        )),
    }
}

/// Encode a [`CdcDdlEvent`] into `out`.
pub fn encode_cdc_ddl(ddl: &CdcDdlEvent, out: &mut Vec<u8>) -> Result<()> {
    match ddl {
        CdcDdlEvent::CreateTable {
            table_id,
            schema,
            primary_key,
        } => {
            out.push(DDL_TAG_CREATE_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            schema.encode(out);
            encode_key_columns(primary_key, out);
            Ok(())
        }
        CdcDdlEvent::AddColumn {
            table_id,
            schema_version,
            column,
        } => {
            out.push(DDL_TAG_ADD_COLUMN);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            column.encode(out);
            Ok(())
        }
        CdcDdlEvent::RenameTable {
            table_id,
            schema_version,
            old_name,
            new_name,
        } => {
            out.push(DDL_TAG_RENAME_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            crate::types::encode_str(old_name, out);
            crate::types::encode_str(new_name, out);
            Ok(())
        }
        CdcDdlEvent::DropTable { table_id } => {
            out.push(DDL_TAG_DROP_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            Ok(())
        }
    }
}

/// Decode a [`CdcDdlEvent`] from `input`.
pub fn decode_cdc_ddl(input: &mut &[u8]) -> Result<CdcDdlEvent> {
    let tag = read_u8(input)?;
    match tag {
        DDL_TAG_CREATE_TABLE => {
            let table_id = TableId(read_u32(input)?);
            let schema = TableSchema::decode(input)?;
            let primary_key = decode_key_columns(input, &schema.columns)?;
            Ok(CdcDdlEvent::CreateTable {
                table_id,
                schema,
                primary_key,
            })
        }
        DDL_TAG_ADD_COLUMN => {
            let table_id = TableId(read_u32(input)?);
            let schema_version = read_u32(input)?;
            let column = ColumnDef::decode(input)?;
            Ok(CdcDdlEvent::AddColumn {
                table_id,
                schema_version,
                column,
            })
        }
        DDL_TAG_RENAME_TABLE => Ok(CdcDdlEvent::RenameTable {
            table_id: TableId(read_u32(input)?),
            schema_version: read_u32(input)?,
            old_name: crate::types::decode_str(input)?,
            new_name: crate::types::decode_str(input)?,
        }),
        DDL_TAG_DROP_TABLE => {
            let table_id = TableId(read_u32(input)?);
            Ok(CdcDdlEvent::DropTable { table_id })
        }
        other => Err(Error::InvalidSchema(format!(
            "unknown CdcDdlEvent tag {other}"
        ))),
    }
}

/// Decode a single [`CdcEntry`] from `input`, optionally resolving column names for
/// `(table_id, schema_version)` via `name_resolver`.
pub fn decode_cdc_entry<F>(input: &mut &[u8], mut name_resolver: F) -> Result<CdcEntry>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let tag = read_u8(input)?;
    match tag {
        ENTRY_TAG_ZSET_DELTA => {
            let table_id = TableId(read_u32(input)?);
            let schema_version = read_u32(input)?;
            let names = name_resolver(table_id, schema_version);
            let delta = decode_zset_block(input, names.as_deref())?;
            Ok(CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                delta,
            })
        }
        ENTRY_TAG_DDL => Ok(CdcEntry::Ddl(decode_cdc_ddl(input)?)),
        other => Err(Error::InvalidSchema(format!(
            "unknown CdcEntry tag {other}"
        ))),
    }
}

/// Assemble a `.clog` frame payload from one or more pre-encoded `CdcEntry` byte buffers.
///
/// Used identically on both the live commit path (from `LogicalDeltaChunk` payloads) and
/// during WAL crash-recovery tail projection.
pub fn pack_frame_entries(encoded_entries: &[Vec<u8>]) -> Result<Vec<u8>> {
    let count = u32::try_from(encoded_entries.len())
        .map_err(|_| Error::Unsupported("CDC frame entry count exceeds u32::MAX".into()))?;
    let total_len: usize = 4 + encoded_entries.iter().map(Vec::len).sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&count.to_le_bytes());
    for entry in encoded_entries {
        out.extend_from_slice(entry);
    }
    Ok(out)
}

/// Inspect one encoded `CdcEntry` at the start of `input` without decoding Arrow columns,
/// returning `(table_id, raw_entry_slice)` and advancing `input` past the entry.
fn split_raw_cdc_entry<'a>(input: &mut &'a [u8]) -> Result<(TableId, &'a [u8])> {
    let start = *input;
    let tag = read_u8(input)?;
    let table_id = match tag {
        ENTRY_TAG_ZSET_DELTA => {
            let tid = TableId(read_u32(input)?);
            let _schema_version = read_u32(input)?;
            let (block_len, _) = decoded_columnar_block_bound(input)?;
            let _ = read_slice(input, block_len)?;
            tid
        }
        ENTRY_TAG_DDL => decode_cdc_ddl(input)?.table_id(),
        other => {
            return Err(Error::InvalidSchema(format!(
                "unknown CdcEntry tag {other}"
            )));
        }
    };
    let consumed = start.len() - input.len();
    Ok((table_id, &start[..consumed]))
}

/// Merge `(TableId, bytes)` totals from `add` into sorted-unique `dst`.
pub(crate) fn merge_table_bytes(dst: &mut Vec<(TableId, u64)>, add: &[(TableId, u64)]) {
    for &(tid, bytes) in add {
        if bytes == 0 {
            continue;
        }
        match dst.binary_search_by_key(&tid, |&(id, _)| id) {
            Ok(idx) => dst[idx].1 = dst[idx].1.saturating_add(bytes),
            Err(idx) => dst.insert(idx, (tid, bytes)),
        }
    }
}

/// Compute sorted unique `(TableId, encoded_entry_bytes)` for a packed CDC frame payload without
/// decoding Arrow columns.
pub(crate) fn frame_table_bytes(payload: &[u8]) -> Result<Vec<(TableId, u64)>> {
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    let mut totals: Vec<(TableId, u64)> = Vec::new();
    for _ in 0..count {
        let (tid, raw) = split_raw_cdc_entry(&mut cur)?;
        merge_table_bytes(&mut totals, &[(tid, raw.len() as u64)]);
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing bytes",
            cur.len()
        )));
    }
    Ok(totals)
}

/// Filtered frame payload alongside its recomputed sorted per-table byte attribution.
pub(crate) type FilteredFramePayload = (Vec<u8>, Vec<(TableId, u64)>);

/// Strip entries whose `TableId` does not satisfy `keep_table` directly on raw encoded entry
/// boundaries (zero Arrow decode/re-encode). Returns `Ok(None)` if no entries remain.
pub(crate) fn filter_frame_payload(
    payload: &[u8],
    mut keep_table: impl FnMut(TableId) -> bool,
) -> Result<Option<FilteredFramePayload>> {
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    let mut kept_entries: Vec<&[u8]> = Vec::new();
    let mut totals: Vec<(TableId, u64)> = Vec::new();
    for _ in 0..count {
        let (tid, raw) = split_raw_cdc_entry(&mut cur)?;
        if keep_table(tid) {
            kept_entries.push(raw);
            merge_table_bytes(&mut totals, &[(tid, raw.len() as u64)]);
        }
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing bytes",
            cur.len()
        )));
    }
    if kept_entries.is_empty() {
        return Ok(None);
    }
    let kept_count = u32::try_from(kept_entries.len())
        .map_err(|_| Error::Unsupported("CDC frame entry count exceeds u32::MAX".into()))?;
    let total_len: usize = 4 + kept_entries.iter().map(|s| s.len()).sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&kept_count.to_le_bytes());
    for entry in kept_entries {
        out.extend_from_slice(entry);
    }
    Ok(Some((out, totals)))
}

/// Compute a conservative upper bound on the decoded Arrow `ExecBatch` memory bytes for the
/// `ColumnarBlock` at the start of `input` without decoding or allocating its columns.
pub(crate) fn decoded_columnar_block_bound(input: &[u8]) -> Result<(usize, usize)> {
    if input.len() < BLOCK_HEADER_LEN {
        return Err(Error::InvalidSchema(
            "truncated ColumnarBlock header".into(),
        ));
    }
    if input[0..4] != BLOCK_MAGIC {
        return Err(Error::InvalidSchema("invalid ColumnarBlock magic".into()));
    }
    let row_count = u32::from_le_bytes(input[4..8].try_into().unwrap()) as usize;
    let col_count = u32::from_le_bytes(input[8..12].try_into().unwrap()) as usize;
    let flags = u32::from_le_bytes(input[12..16].try_into().unwrap());
    let payload_len = u32::from_le_bytes(input[16..20].try_into().unwrap()) as usize;
    let total_encoded = BLOCK_HEADER_LEN
        .checked_add(payload_len)
        .ok_or_else(|| Error::InvalidSchema("ColumnarBlock length overflow".into()))?;
    if input.len() < total_encoded {
        return Err(Error::InvalidSchema(
            "truncated ColumnarBlock payload".into(),
        ));
    }
    let payload = &input[BLOCK_HEADER_LEN..total_encoded];
    let mut varlen_cols = 0usize;
    let mut list_levels = 0usize;
    let mut has_list_of_views = false;
    let mut cur = payload;
    let mut parsed_all = true;
    for _ in 0..col_count {
        match DataType::decode(&mut cur) {
            Ok(DataType::VarChar | DataType::VarBytes) => {
                varlen_cols += 1;
            }
            Ok(DataType::List { elem, depth }) => {
                list_levels = list_levels.saturating_add(usize::from(depth.get()));
                if matches!(
                    elem,
                    crate::types::ScalarType::VarChar | crate::types::ScalarType::VarBytes
                ) {
                    has_list_of_views = true;
                }
            }
            Ok(_) => {}
            Err(_) => {
                parsed_all = false;
                break;
            }
        }
    }
    if !parsed_all {
        varlen_cols = col_count;
    }
    let has_weights = (flags & FLAG_HAS_WEIGHTS) != 0;
    let view_and_offset_overhead =
        varlen_cols.saturating_mul(row_count.saturating_mul(20).saturating_add(4));
    let list_view_expansion = if has_list_of_views {
        payload_len.saturating_mul(4)
    } else {
        0
    };
    let struct_and_align = col_count
        .saturating_add(list_levels)
        .saturating_add(usize::from(has_weights))
        .saturating_mul(512);
    let zero_col = if col_count == 0 && row_count > 0 {
        row_count.saturating_mul(8).max(64)
    } else {
        0
    };
    let bound = payload_len
        .saturating_add(view_and_offset_overhead)
        .saturating_add(list_view_expansion)
        .saturating_add(struct_and_align)
        .saturating_add(zero_col)
        .max(64);
    Ok((total_encoded, bound))
}

/// [`decoded_columnar_block_bound`] for a block from an untrusted source. First rejects counts
/// that the block cannot hold, because the bound is proportional to them.
pub(crate) fn untrusted_zset_block_bound(input: &[u8]) -> Result<(usize, usize)> {
    let mut header = read_slice(&mut &input[..], BLOCK_HEADER_LEN)?;
    read_slice(&mut header, BLOCK_MAGIC.len())?;
    let rows = read_u32(&mut header)? as usize;
    let columns = read_u32(&mut header)? as usize;
    let flags = read_u32(&mut header)?;
    let payload_len = read_u32(&mut header)? as usize;
    if flags != FLAG_HAS_WEIGHTS {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock flags 0x{flags:x} are not those of a Z-set delta"
        )));
    }
    // Every column has a type, every row a weight and every variable-length value an offset.
    let fits = columns <= payload_len.min(usize::from(u16::MAX)) && rows <= payload_len / 8;
    let mut varlen = 0;
    let mut types = &input[BLOCK_HEADER_LEN..];
    for _ in 0..if fits { columns } else { 0 } {
        varlen += usize::from(DataType::decode(&mut types)?.is_varlen());
    }
    if !fits || varlen.saturating_mul(rows) > payload_len / 4 {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock with {payload_len} bytes cannot hold {columns} columns and {rows} rows"
        )));
    }
    decoded_columnar_block_bound(input)
}

/// Decode [`CdcEntry`] items from a `.clog` frame payload under `reservation`, pre-admitting
/// each matching `ZSetDelta` block before decoding Arrow columns and skipping non-matching tables
/// when `table_filter` is provided.
///
/// Tracks `peak_frame_needed` (the maximum single-frame admission required against `reservation`
/// while `payload` is live) so callers can distinguish temporary contention from a permanently
/// oversized frame.
pub(crate) fn unpack_frame_entries_admitted<F>(
    payload: &[u8],
    table_filter: Option<&HashSet<TableId>>,
    reservation: &mut MemoryReservation,
    peak_frame_needed: &mut usize,
    mut name_resolver: F,
) -> Result<Vec<CdcEntry>>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    if count > cur.len() / MIN_CDC_ENTRY_ENCODED_LEN {
        return Err(Error::InvalidSchema(format!(
            "CDC frame entry count {count} exceeds the {} bytes available",
            cur.len()
        )));
    }

    // Raw and coalesced entry vectors overlap. The group vector starts
    // with one slot and may grow geometrically while both are alive.
    let metadata = count.saturating_mul(2 * size_of::<CdcEntry>() + 2 * size_of::<ExecBatch>());
    *peak_frame_needed = (*peak_frame_needed).max(reservation.reserved().saturating_add(metadata));
    reservation.try_grow(metadata)?;
    let mut raw_entries: Vec<CdcEntry> = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = read_u8(&mut cur)?;
        match tag {
            ENTRY_TAG_ZSET_DELTA => {
                let table_id = TableId(read_u32(&mut cur)?);
                let schema_version = read_u32(&mut cur)?;
                let (encoded_len, decode_bound) = decoded_columnar_block_bound(cur)?;
                if table_filter.is_some_and(|f| !f.contains(&table_id)) {
                    cur = &cur[encoded_len..];
                    continue;
                }
                let needed_now = reservation.reserved().saturating_add(decode_bound);
                *peak_frame_needed = (*peak_frame_needed).max(needed_now);
                reservation.try_grow(decode_bound)?;
                let names = name_resolver(table_id, schema_version);
                let delta = decode_zset_block(&mut cur, names.as_deref())?;
                let actual = exec_batch_memory_bytes(&delta);
                if actual < decode_bound {
                    reservation.shrink(decode_bound - actual);
                } else if actual > decode_bound {
                    let extra = actual - decode_bound;
                    *peak_frame_needed =
                        (*peak_frame_needed).max(reservation.reserved().saturating_add(extra));
                    reservation.try_grow(extra)?;
                }
                raw_entries.push(CdcEntry::ZSetDelta {
                    table_id,
                    schema_version,
                    delta,
                });
            }
            ENTRY_TAG_DDL => {
                raw_entries.push(CdcEntry::Ddl(decode_cdc_ddl(&mut cur)?));
            }
            other => {
                return Err(Error::InvalidSchema(format!(
                    "unknown CdcEntry tag {other}"
                )));
            }
        }
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing unread bytes",
            cur.len()
        )));
    }

    // Coalesce consecutive ZSetDelta chunks from the same (table_id, schema_version) by moving
    // entries rather than cloning, pre-admitting concatenation workspace when >1 chunks merge.
    let mut entries: Vec<CdcEntry> = Vec::with_capacity(raw_entries.len());
    let mut iter = raw_entries.into_iter().peekable();
    while let Some(first) = iter.next() {
        match first {
            CdcEntry::ZSetDelta {
                table_id: tid,
                schema_version: ver,
                delta,
            } => {
                let mut group = vec![delta];
                while let Some(CdcEntry::ZSetDelta {
                    table_id: next_tid,
                    schema_version: next_ver,
                    ..
                }) = iter.peek()
                    && *next_tid == tid
                    && *next_ver == ver
                {
                    if let Some(CdcEntry::ZSetDelta { delta: d, .. }) = iter.next() {
                        group.push(d);
                    }
                }
                if group.len() == 1 {
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: group.pop().unwrap(),
                    });
                } else {
                    let in_bytes: usize = group.iter().map(exec_batch_memory_bytes).sum();
                    let total_rows: usize = group.iter().map(ExecBatch::num_rows).sum();
                    let concat_est = in_bytes
                        .saturating_add(total_rows.saturating_mul(std::mem::size_of::<i64>()))
                        .saturating_add(group[0].num_columns().saturating_mul(256))
                        .max(64);
                    *peak_frame_needed =
                        (*peak_frame_needed).max(reservation.reserved().saturating_add(concat_est));
                    reservation.try_grow(concat_est)?;
                    let schema = group[0].schema();
                    let merged = ExecBatch::concat(&schema, &group)?;
                    drop(group);
                    let merged_bytes = exec_batch_memory_bytes(&merged);
                    let old_plus_est = in_bytes.saturating_add(concat_est);
                    if merged_bytes < old_plus_est {
                        reservation.shrink(old_plus_est - merged_bytes);
                    } else if merged_bytes > old_plus_est {
                        let extra = merged_bytes - old_plus_est;
                        *peak_frame_needed =
                            (*peak_frame_needed).max(reservation.reserved().saturating_add(extra));
                        reservation.try_grow(extra)?;
                    }
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: merged,
                    });
                }
            }
            other => entries.push(other),
        }
    }
    Ok(entries)
}

/// Decode all [`CdcEntry`] items from a `.clog` frame payload, coalescing consecutive
/// `ZSetDelta` chunks belonging to the same `(table_id, schema_version)`.
pub fn unpack_frame_entries<F>(payload: &[u8], mut name_resolver: F) -> Result<Vec<CdcEntry>>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    // `decode_cdc_entry` consumes its bytes inside the loop, so the count must be bounded first.
    if count > cur.len() / MIN_CDC_ENTRY_ENCODED_LEN {
        return Err(Error::InvalidSchema(format!(
            "CDC frame entry count {count} exceeds the {} bytes available",
            cur.len()
        )));
    }
    let mut raw_entries = Vec::with_capacity(count);
    for _ in 0..count {
        raw_entries.push(decode_cdc_entry(&mut cur, &mut name_resolver)?);
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing unread bytes",
            cur.len()
        )));
    }

    // Coalesce consecutive ZSetDelta chunks from the same (table_id, schema_version).
    let mut entries: Vec<CdcEntry> = Vec::with_capacity(raw_entries.len());
    let mut iter = raw_entries.into_iter().peekable();
    while let Some(first) = iter.next() {
        match first {
            CdcEntry::ZSetDelta {
                table_id: tid,
                schema_version: ver,
                delta,
            } => {
                let mut group = vec![delta];
                while let Some(CdcEntry::ZSetDelta {
                    table_id: next_tid,
                    schema_version: next_ver,
                    ..
                }) = iter.peek()
                    && *next_tid == tid
                    && *next_ver == ver
                {
                    if let Some(CdcEntry::ZSetDelta { delta: d, .. }) = iter.next() {
                        group.push(d);
                    }
                }
                if group.len() == 1 {
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: group.pop().unwrap(),
                    });
                } else {
                    let schema = group[0].schema();
                    let merged = ExecBatch::concat(&schema, &group)?;
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: merged,
                    });
                }
            }
            other => entries.push(other),
        }
    }
    Ok(entries)
}

/// Normalize a historical `ZSetDelta` recorded under `recorded_schema` to a newer
/// `target_schema` (after `ALTER TABLE ADD COLUMN`) by appending constant default-value
/// columns in $O(1)$ per added column.
///
/// `recorded_schema` is what the delta was encoded with — `CdcEntry::ZSetDelta::schema_version`
/// identifies it — and `target_schema` is the shape the consumer wants. The shared prefix must
/// agree on **column name and type**, not merely on Arrow data type: without the recorded
/// schema this function could only normalize positionally, and would silently relabel columns
/// (adopting the target's names wholesale) if the two orders ever diverged.
///
/// Deliberately has no caller inside this crate. The target schema is inherently the
/// *consumer's* choice — a `CdcReader` decodes to whatever each frame recorded and has no target
/// to normalize toward — so this is a library function consumers call, not a read-path step.
pub fn normalize_delta_to_schema(
    delta: ExecBatch,
    recorded_schema: &TableSchema,
    target_schema: &TableSchema,
) -> Result<ExecBatch> {
    let cur_cols = delta.num_columns();
    let recorded_cols = recorded_schema.columns.len();
    if cur_cols != recorded_cols {
        return Err(Error::InvalidSchema(format!(
            "delta has {cur_cols} columns but its recorded schema '{}' declares {recorded_cols}",
            recorded_schema.name
        )));
    }
    let target_cols = target_schema.columns.len();
    if recorded_cols > target_cols {
        return Err(Error::InvalidSchema(format!(
            "cannot normalize delta with {recorded_cols} columns to narrower schema with {target_cols} columns"
        )));
    }
    // The shared prefix must be the *same columns*, by name and type. A rename or a reorder is
    // not a normalizable evolution: padding on top of it would hand the consumer data from one
    // column under another column's name.
    for i in 0..recorded_cols {
        let recorded = &recorded_schema.columns[i];
        let target = &target_schema.columns[i];
        if recorded.name != target.name || recorded.data_type != target.data_type {
            return Err(Error::InvalidSchema(format!(
                "schema mismatch normalizing column {i}: recorded '{}' {:?}, target '{}' {:?}",
                recorded.name, recorded.data_type, target.name, target.data_type
            )));
        }
    }
    let row_count = delta.num_rows();
    let target_arrow = target_schema.to_arrow_schema(None, false);
    let recorded_arrow = recorded_schema.to_arrow_schema(None, false);
    // ...and the delta's own Arrow types must match the schema it claims to have been recorded
    // under, so a mislabelled `schema_version` cannot slip through the prefix check above.
    for i in 0..cur_cols {
        let actual_dt = delta.batch.schema_ref().field(i).data_type();
        let expected_dt = recorded_arrow.field(i).data_type();
        if actual_dt != expected_dt {
            return Err(Error::InvalidSchema(format!(
                "schema mismatch normalizing column {i}: delta has {actual_dt}, recorded schema expects {expected_dt}"
            )));
        }
    }
    if cur_cols == target_cols && delta.batch.schema_ref() == &target_arrow {
        return Ok(delta);
    }

    let mut columns: Vec<ArrayRef> = delta.batch.columns().to_vec();
    for col_def in &target_schema.columns[cur_cols..target_cols] {
        // A NOT NULL column added without a default cannot be materialized for rows that
        // predate it. `Database::add_column` rejects this, so reaching it means the target
        // schema did not come from this engine.
        if col_def.default.is_none() && !col_def.nullable && row_count > 0 {
            return Err(Error::InvalidSchema(format!(
                "cannot normalize {row_count} historical rows to target column '{}': it is NOT \
                 NULL with no default",
                col_def.name
            )));
        }
        let default_val = col_def.default.as_ref().unwrap_or(&Value::Null);
        columns.push(value_to_array(default_val, col_def.data_type, row_count)?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    let rb = RecordBatch::try_new_with_options(target_arrow, columns, &options)?;
    match delta.weights {
        Some(w) => ExecBatch::with_weights(rb, w),
        None => Ok(ExecBatch::new(rb)),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Int64Array, StringViewArray};

    use super::*;
    use crate::exec::batch::rows_to_record_batch;

    /// Rows of views have a tag of their own in frames for other processes. A `.clog` file with
    /// that tag is damaged.
    #[test]
    fn clog_decoders_refuse_the_tag_of_view_rows() {
        let mut entry = vec![ENTRY_TAG_VIEW_ROWS];
        entry.extend_from_slice(&7u32.to_le_bytes());
        encode_exec_batch(&weighted_batch(&[1], vec![1]), &mut entry).unwrap();
        let refused = |result: Result<()>| {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("tag 3"), "{err}");
        };
        refused(decode_cdc_entry(&mut &entry[..], |_, _| None).map(drop));
        let payload = pack_frame_entries(&[entry]).unwrap();
        refused(unpack_frame_entries(&payload, |_, _| None).map(drop));
        refused(frame_table_bytes(&payload).map(drop));
    }

    /// Companion to the above for the frame-level entry count, which has no CRC of its own (the
    /// `.clog` frame CRC sits one layer out) and so is directly attacker-controlled.
    #[test]
    fn frame_entry_count_is_bounded_by_the_payload_before_allocating() {
        let mut payload = u32::MAX.to_le_bytes().to_vec();
        payload.extend_from_slice(&[0u8; 16]);
        match unpack_frame_entries(&payload, |_, _| None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("entry count 4294967295"), "{msg}");
                assert!(msg.contains("16 bytes"), "{msg}");
            }
            other => panic!("expected a bounded entry count error, got {other:?}"),
        }

        // The bound must not reject a legitimate frame: `MIN_CDC_ENTRY_ENCODED_LEN` is a true
        // lower bound, so a real single-entry frame still decodes.
        let mut entry = Vec::new();
        encode_cdc_entry(
            &CdcEntry::Ddl(CdcDdlEvent::DropTable {
                table_id: TableId(3),
            }),
            &mut entry,
        )
        .unwrap();
        let frame = pack_frame_entries(std::slice::from_ref(&entry)).unwrap();
        assert_eq!(unpack_frame_entries(&frame, |_, _| None).unwrap().len(), 1);
    }

    /// A minimal single-column `ExecBatch` with the given weights.
    fn weighted_batch(ids: &[i64], weights: Vec<i64>) -> ExecBatch {
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let rows: Vec<Vec<Value>> = ids.iter().map(|&i| vec![Value::Int64(i)]).collect();
        let rb = rows_to_record_batch(&schema.to_arrow_schema(None, false), &rows).unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(weights)).unwrap()
    }

    /// Regression for F-028: the no-zero-weight Z-set invariant was enforced only at decode, so
    /// a producer bug wrote a durable frame that every reader rejected forever -- poisoning the
    /// stream from that point instead of failing the offending commit.
    #[test]
    fn a_zero_weight_row_is_refused_at_encode_time_not_only_at_decode() {
        let entry = CdcEntry::ZSetDelta {
            table_id: TableId(1),
            schema_version: 1,
            delta: weighted_batch(&[1, 2, 3], vec![1, 0, -1]),
        };
        let mut out = Vec::new();
        match encode_cdc_entry(&entry, &mut out) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("row 1"), "the offending row is named: {msg}");
                assert!(msg.contains("weight 0"), "{msg}");
            }
            other => panic!("expected encode to refuse a zero weight, got {other:?}"),
        }

        // Paired decode-side rejection: still enforced, as defence in depth against a foreign
        // or corrupted producer that bypassed the encoder entirely.
        let mut hand_rolled = Vec::new();
        hand_rolled.push(ENTRY_TAG_ZSET_DELTA);
        hand_rolled.extend_from_slice(&1u32.to_le_bytes());
        hand_rolled.extend_from_slice(&1u32.to_le_bytes());
        encode_exec_batch(&weighted_batch(&[1, 2], vec![1, 0]), &mut hand_rolled).unwrap();
        match decode_cdc_entry(&mut hand_rolled.as_slice(), |_, _| None) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("zero-weight"), "{msg}"),
            other => panic!("expected decode to refuse a zero weight, got {other:?}"),
        }

        // A delta with no zero weights still encodes and round-trips.
        let ok = CdcEntry::ZSetDelta {
            table_id: TableId(1),
            schema_version: 1,
            delta: weighted_batch(&[1, 2], vec![2, -3]),
        };
        let mut out = Vec::new();
        encode_cdc_entry(&ok, &mut out).unwrap();
        assert!(decode_cdc_entry(&mut out.as_slice(), |_, _| None).is_ok());
    }

    /// Regression for F-027: without `recorded_schema` the helper normalized purely
    /// positionally, validating the shared prefix by Arrow data type only and then adopting the
    /// target's field names wholesale -- silently relabelling columns if the orders diverged.
    #[test]
    fn normalize_rejects_a_shared_prefix_that_is_not_the_same_columns() {
        let recorded = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let delta = weighted_batch(&[10, 20], vec![1, -1]);

        let renamed = TableSchema {
            version: 2,
            columns: vec![
                // Same Arrow type, different name: positional normalization accepted this and
                // handed the consumer `id` data labelled `account`.
                ColumnDef::new("account", DataType::Int64, false),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &renamed) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("'id'") && msg.contains("'account'"), "{msg}");
            }
            other => panic!("expected a renamed-prefix error, got {other:?}"),
        }

        let retyped = TableSchema {
            version: 2,
            columns: vec![
                ColumnDef::new("id", DataType::Int32, false),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
            ..recorded.clone()
        };
        assert!(matches!(
            normalize_delta_to_schema(delta.clone(), &recorded, &retyped),
            Err(Error::InvalidSchema(_))
        ));

        let narrower = TableSchema {
            version: 2,
            columns: Vec::new(),
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &narrower) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("narrower"), "{msg}"),
            other => panic!("expected a narrower-schema error, got {other:?}"),
        }

        // A NOT NULL column added with no default cannot be materialized for historical rows.
        let not_null_added = TableSchema {
            version: 2,
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("required", DataType::Int64, false),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &not_null_added) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("'required'") && msg.contains("NOT"), "{msg}");
            }
            other => panic!("expected a NOT NULL-without-default error, got {other:?}"),
        }

        // A delta whose column count disagrees with the schema it claims to be recorded under.
        let wrong_recorded = TableSchema {
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("extra", DataType::Int64, true),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta, &wrong_recorded, &not_null_added) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("recorded schema"), "{msg}"),
            other => panic!("expected a recorded-schema arity error, got {other:?}"),
        }
    }

    #[test]
    fn normalize_delta_pads_added_columns_with_defaults() {
        let mut schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let rb = rows_to_record_batch(
            &schema.to_arrow_schema(None, false),
            &[vec![Value::Int64(10)], vec![Value::Int64(20)]],
        )
        .unwrap();
        let delta = ExecBatch::with_weights(rb, Int64Array::from(vec![1, -1])).unwrap();
        // The delta was recorded under v1; keep it to pass as `recorded_schema`.
        let recorded = schema.clone();

        schema.version = 2;
        schema.columns.push(
            ColumnDef::new("tag", DataType::VarChar, false)
                .with_default(Value::VarChar("v2".into())),
        );
        schema
            .columns
            .push(ColumnDef::new("note", DataType::Int32, true));

        let normalized = normalize_delta_to_schema(delta, &recorded, &schema).unwrap();
        assert_eq!(normalized.num_columns(), 3);
        assert_eq!(normalized.weights_slice(), Some(&[1i64, -1][..]));
        let tags = normalized
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(tags.value(0), "v2");
        assert_eq!(tags.value(1), "v2");
        assert_eq!(normalized.batch.column(2).null_count(), 2);
    }
}
