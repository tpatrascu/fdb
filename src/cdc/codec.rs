//! Shared checksummed columnar block codec (`ColumnarBlock`) and CDC entry encoding.
//!
//! Wire layout (`ColumnarBlock`, Format v1):
//! ```text
//!   [0..4]   magic: "FDBB"
//!   [4..8]   row_count: u32
//!   [8..12]  col_count: u32
//!   [12..16] flags: u32  (bit 0: HAS_WEIGHTS, bit 1: HAS_KEYS [reserved])
//!   [16..20] payload_len: u32
//!   [20..24] payload_crc32c: u32  (CRC32C over [24 .. 24 + payload_len])
//!   [24..]   payload:
//!              col_types:       [DataType u8; col_count]
//!              nullable_bits:   [u8; ceil(col_count / 8)]
//!              has_nulls_bits:  [u8; ceil(col_count / 8)]
//!              for col in 0..col_count:
//!                if has_nulls_bits[col]:
//!                  validity:    [u8; ceil(row_count / 8)]  (LSB-first, 1 = valid)
//!                data:
//!                  Bool       => [u8; ceil(row_count / 8)] (LSB-first)
//!                  Int32      => [i32 LE; row_count]
//!                  Int64      => [i64 LE; row_count]
//!                  UInt64     => [u64 LE; row_count]
//!                  Float32    => [f32 LE; row_count]
//!                  Float64    => [f64 LE; row_count]
//!                  Timestamp  => [i64 LE; row_count]
//!                  VarChar / VarBytes =>
//!                    offsets: [u32 LE; row_count + 1]
//!                    bytes:   [u8; offsets[row_count]]
//!              if HAS_WEIGHTS:
//!                weights: [i64 LE; row_count]
//! ```
//!
//! Designed to be self-describing (data types and nullability are embedded in the header)
//! so CDC blocks remain decodable even after `DROP TABLE`, and reusable by Phases 4B-5
//! spill `.run` and `ColumnarSpine` `.spine` files.

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, RecordBatchOptions, StringViewArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{Field, Schema, SchemaRef};

use crate::cdc::{CdcDdlEvent, CdcEntry};
use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb, value_to_array, zero_col_record_batch};
use crate::types::{
    ColumnDef, DataType, TableId, TableSchema, Value, read_i64, read_slice, read_u8, read_u32,
};

pub const BLOCK_MAGIC: [u8; 4] = *b"FDBB";
pub const BLOCK_HEADER_LEN: usize = 24;
pub const FLAG_HAS_WEIGHTS: u32 = 1 << 0;
pub const FLAG_HAS_KEYS: u32 = 1 << 1;

const ENTRY_TAG_ZSET_DELTA: u8 = 1;
const ENTRY_TAG_DDL: u8 = 2;

const DDL_TAG_CREATE_TABLE: u8 = 1;
const DDL_TAG_ADD_COLUMN: u8 = 2;
const DDL_TAG_DROP_TABLE: u8 = 3;

#[inline]
fn bit_bytes(n: usize) -> usize {
    n.div_ceil(8)
}

#[inline]
fn set_bit(buf: &mut [u8], idx: usize) {
    buf[idx >> 3] |= 1u8 << (idx & 7);
}

#[inline]
fn get_bit(buf: &[u8], idx: usize) -> bool {
    (buf[idx >> 3] & (1u8 << (idx & 7))) != 0
}

/// Encode a `BooleanBuffer` (with arbitrary starting bit offset) into `ceil(len / 8)` LSB-first bytes.
fn encode_boolean_buffer(bb: &BooleanBuffer, out: &mut Vec<u8>) {
    let n = bb.len();
    let nbytes = bit_bytes(n);
    if nbytes == 0 {
        return;
    }
    let start = out.len();
    if bb.offset().is_multiple_of(8) {
        let byte_off = bb.offset() / 8;
        let raw = &bb.inner().as_slice()[byte_off..byte_off + nbytes];
        out.extend_from_slice(raw);
        let rem = n & 7;
        if rem != 0 {
            let mask = (1u8 << rem) - 1;
            out[start + nbytes - 1] &= mask;
        }
    } else {
        out.resize(start + nbytes, 0);
        let dst = &mut out[start..start + nbytes];
        for i in 0..n {
            if bb.value(i) {
                set_bit(dst, i);
            }
        }
    }
}

fn decode_boolean_buffer(bytes: &[u8], bit_len: usize) -> BooleanBuffer {
    let copied = Buffer::from_slice_ref(bytes);
    BooleanBuffer::new(copied, 0, bit_len)
}

fn decode_null_buffer(bytes: &[u8], row_count: usize) -> NullBuffer {
    NullBuffer::new(decode_boolean_buffer(bytes, row_count))
}

/// Encode an `ExecBatch` into a checksummed `ColumnarBlock`.
pub fn encode_exec_batch(batch: &ExecBatch, out: &mut Vec<u8>) -> Result<()> {
    let row_count = batch.num_rows();
    let col_count = batch.num_columns();
    let row_count_u32 = u32::try_from(row_count)
        .map_err(|_| Error::Unsupported("ColumnarBlock row count exceeds u32::MAX".into()))?;
    let col_count_u32 = u32::try_from(col_count)
        .map_err(|_| Error::Unsupported("ColumnarBlock column count exceeds u32::MAX".into()))?;

    let mut flags = 0u32;
    if let Some(weights) = &batch.weights {
        if weights.len() != row_count {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weights length {} != row_count {row_count}",
                weights.len()
            )));
        }
        if weights.null_count() != 0 {
            return Err(Error::InvalidSchema(
                "ExecBatch weights must not contain NULLs".into(),
            ));
        }
        flags |= FLAG_HAS_WEIGHTS;
    }

    let schema = batch.batch.schema_ref();
    let mut col_types = Vec::with_capacity(col_count);
    let mut nullable_bits = vec![0u8; bit_bytes(col_count)];
    let mut has_nulls_bits = vec![0u8; bit_bytes(col_count)];

    for (i, field) in schema.fields().iter().enumerate() {
        let dt = arrow_type_to_fdb(field.data_type())?;
        col_types.push(dt);
        if field.is_nullable() {
            set_bit(&mut nullable_bits, i);
        }
        let col = batch.batch.column(i);
        if col.null_count() > 0 {
            set_bit(&mut has_nulls_bits, i);
        }
    }

    let mut payload = Vec::new();
    for dt in &col_types {
        payload.push(*dt as u8);
    }
    payload.extend_from_slice(&nullable_bits);
    payload.extend_from_slice(&has_nulls_bits);

    for (i, &dt) in col_types.iter().enumerate() {
        let col = batch.batch.column(i);
        if get_bit(&has_nulls_bits, i) {
            let nulls = col
                .nulls()
                .expect("column with null_count > 0 must have NullBuffer");
            encode_boolean_buffer(nulls.inner(), &mut payload);
        }
        match dt {
            DataType::Bool => {
                let arr = col.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                    Error::InvalidSchema("expected BooleanArray for Bool column".into())
                })?;
                encode_boolean_buffer(arr.values(), &mut payload);
            }
            DataType::Int32 => {
                let arr = col.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                    Error::InvalidSchema("expected Int32Array for Int32 column".into())
                })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            DataType::Int64 => {
                let arr = col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    Error::InvalidSchema("expected Int64Array for Int64 column".into())
                })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            DataType::UInt64 => {
                let arr = col.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| {
                    Error::InvalidSchema("expected UInt64Array for UInt64 column".into())
                })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            DataType::Float32 => {
                let arr = col.as_any().downcast_ref::<Float32Array>().ok_or_else(|| {
                    Error::InvalidSchema("expected Float32Array for Float32 column".into())
                })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            }
            DataType::Float64 => {
                let arr = col.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                    Error::InvalidSchema("expected Float64Array for Float64 column".into())
                })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_bits().to_le_bytes());
                }
            }
            DataType::Timestamp => {
                let arr = col
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        Error::InvalidSchema(
                            "expected TimestampMicrosecondArray for Timestamp column".into(),
                        )
                    })?;
                for &v in arr.values().iter() {
                    payload.extend_from_slice(&v.to_le_bytes());
                }
            }
            DataType::VarChar => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| {
                        Error::InvalidSchema("expected StringViewArray for VarChar column".into())
                    })?;
                let mut total_bytes: u32 = 0;
                payload.extend_from_slice(&0u32.to_le_bytes());
                for r in 0..row_count {
                    let len = if arr.is_null(r) {
                        0u32
                    } else {
                        u32::try_from(arr.value(r).len()).map_err(|_| {
                            Error::Unsupported("VarChar value exceeds u32::MAX".into())
                        })?
                    };
                    total_bytes = total_bytes.checked_add(len).ok_or_else(|| {
                        Error::Unsupported("ColumnarBlock VarChar bytes exceed u32::MAX".into())
                    })?;
                    payload.extend_from_slice(&total_bytes.to_le_bytes());
                }
                for r in 0..row_count {
                    if !arr.is_null(r) {
                        payload.extend_from_slice(arr.value(r).as_bytes());
                    }
                }
            }
            DataType::VarBytes => {
                let arr = col
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .ok_or_else(|| {
                        Error::InvalidSchema("expected BinaryViewArray for VarBytes column".into())
                    })?;
                let mut total_bytes: u32 = 0;
                payload.extend_from_slice(&0u32.to_le_bytes());
                for r in 0..row_count {
                    let len = if arr.is_null(r) {
                        0u32
                    } else {
                        u32::try_from(arr.value(r).len()).map_err(|_| {
                            Error::Unsupported("VarBytes value exceeds u32::MAX".into())
                        })?
                    };
                    total_bytes = total_bytes.checked_add(len).ok_or_else(|| {
                        Error::Unsupported("ColumnarBlock VarBytes bytes exceed u32::MAX".into())
                    })?;
                    payload.extend_from_slice(&total_bytes.to_le_bytes());
                }
                for r in 0..row_count {
                    if !arr.is_null(r) {
                        payload.extend_from_slice(arr.value(r));
                    }
                }
            }
        }
    }

    if let Some(weights) = &batch.weights {
        for &w in weights.values().iter() {
            payload.extend_from_slice(&w.to_le_bytes());
        }
    }

    let payload_len = u32::try_from(payload.len())
        .map_err(|_| Error::Unsupported("ColumnarBlock payload exceeds u32::MAX".into()))?;
    let checksum = crc32c(&payload);

    out.reserve(BLOCK_HEADER_LEN + payload.len());
    out.extend_from_slice(&BLOCK_MAGIC);
    out.extend_from_slice(&row_count_u32.to_le_bytes());
    out.extend_from_slice(&col_count_u32.to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&checksum.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(())
}

/// Decode a `ColumnarBlock` into an `ExecBatch`.
///
/// If `expected_schema` is `Some`, validates that the encoded column count and types match
/// `expected_schema` and uses its field names/nullability.
/// If `expected_schema` is `None`, synthesizes column names (`c0`, `c1`, ...) from the
/// self-describing block header.
pub fn decode_exec_batch(
    input: &mut &[u8],
    expected_schema: Option<&SchemaRef>,
) -> Result<ExecBatch> {
    decode_exec_batch_inner(input, expected_schema, None)
}

/// Decode a `ColumnarBlock` using optional positional column names (falling back to `c{i}`
/// if a column name is unavailable, e.g. after `DROP TABLE`).
pub fn decode_exec_batch_with_names(
    input: &mut &[u8],
    col_names: Option<&[String]>,
) -> Result<ExecBatch> {
    decode_exec_batch_inner(input, None, col_names)
}

fn decode_exec_batch_inner(
    input: &mut &[u8],
    expected_schema: Option<&SchemaRef>,
    col_names: Option<&[String]>,
) -> Result<ExecBatch> {
    let magic = read_slice(input, 4)?;
    if magic != BLOCK_MAGIC {
        return Err(Error::InvalidSchema(format!(
            "invalid ColumnarBlock magic: {magic:?}"
        )));
    }
    let row_count = read_u32(input)? as usize;
    let col_count = read_u32(input)? as usize;
    let flags = read_u32(input)?;
    let unknown_flags = flags & !(FLAG_HAS_WEIGHTS | FLAG_HAS_KEYS);
    if unknown_flags != 0 {
        return Err(Error::InvalidSchema(format!(
            "unknown ColumnarBlock flags: 0x{unknown_flags:x}"
        )));
    }
    let payload_len = read_u32(input)? as usize;
    let expected_crc = read_u32(input)?;
    let payload_slice = read_slice(input, payload_len)?;
    let actual_crc = crc32c(payload_slice);
    if actual_crc != expected_crc {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
        )));
    }

    let mut cur = payload_slice;
    let mut col_types = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let tag = read_u8(&mut cur)?;
        let dt = DataType::from_u8(tag)?;
        col_types.push(dt);
    }
    let col_mask_bytes = bit_bytes(col_count);
    let nullable_bits = read_slice(&mut cur, col_mask_bytes)?;
    let has_nulls_bits = read_slice(&mut cur, col_mask_bytes)?;

    let schema = if let Some(exp) = expected_schema {
        if exp.fields().len() != col_count {
            return Err(Error::InvalidSchema(format!(
                "ColumnarBlock col_count {col_count} != expected {}",
                exp.fields().len()
            )));
        }
        for (i, field) in exp.fields().iter().enumerate() {
            let exp_dt = arrow_type_to_fdb(field.data_type())?;
            if exp_dt != col_types[i] {
                return Err(Error::InvalidSchema(format!(
                    "ColumnarBlock col {i} type {:?} != expected {:?}",
                    col_types[i], exp_dt
                )));
            }
        }
        Arc::clone(exp)
    } else {
        let mut fields = Vec::with_capacity(col_count);
        for (i, &dt) in col_types.iter().enumerate() {
            let name = col_names
                .and_then(|names| names.get(i))
                .cloned()
                .unwrap_or_else(|| format!("c{i}"));
            let nullable = get_bit(nullable_bits, i) || get_bit(has_nulls_bits, i);
            fields.push(Field::new(name, dt.to_arrow_type(), nullable));
        }
        Arc::new(Schema::new(fields))
    };

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_count);
    for (i, &dt) in col_types.iter().enumerate() {
        let nulls = if get_bit(has_nulls_bits, i) {
            let nb = read_slice(&mut cur, bit_bytes(row_count))?;
            Some(decode_null_buffer(nb, row_count))
        } else {
            None
        };
        let arr: ArrayRef = match dt {
            DataType::Bool => {
                let raw = read_slice(&mut cur, bit_bytes(row_count))?;
                let bb = decode_boolean_buffer(raw, row_count);
                Arc::new(BooleanArray::new(bb, nulls))
            }
            DataType::Int32 => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(4).ok_or_else(|| {
                        Error::InvalidSchema("Int32 column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(4) {
                    vals.push(i32::from_le_bytes(chunk.try_into().unwrap()));
                }
                Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls))
            }
            DataType::Int64 => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(8).ok_or_else(|| {
                        Error::InvalidSchema("Int64 column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(8) {
                    vals.push(i64::from_le_bytes(chunk.try_into().unwrap()));
                }
                Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls))
            }
            DataType::UInt64 => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(8).ok_or_else(|| {
                        Error::InvalidSchema("UInt64 column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(8) {
                    vals.push(u64::from_le_bytes(chunk.try_into().unwrap()));
                }
                Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls))
            }
            DataType::Float32 => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(4).ok_or_else(|| {
                        Error::InvalidSchema("Float32 column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(4) {
                    vals.push(f32::from_bits(u32::from_le_bytes(
                        chunk.try_into().unwrap(),
                    )));
                }
                Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls))
            }
            DataType::Float64 => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(8).ok_or_else(|| {
                        Error::InvalidSchema("Float64 column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(8) {
                    vals.push(f64::from_bits(u64::from_le_bytes(
                        chunk.try_into().unwrap(),
                    )));
                }
                Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls))
            }
            DataType::Timestamp => {
                let raw = read_slice(
                    &mut cur,
                    row_count.checked_mul(8).ok_or_else(|| {
                        Error::InvalidSchema("Timestamp column byte length overflow".into())
                    })?,
                )?;
                let mut vals = Vec::with_capacity(row_count);
                for chunk in raw.chunks_exact(8) {
                    vals.push(i64::from_le_bytes(chunk.try_into().unwrap()));
                }
                Arc::new(TimestampMicrosecondArray::new(
                    ScalarBuffer::from(vals),
                    nulls,
                ))
            }
            DataType::VarChar => {
                let offsets = read_offsets(&mut cur, row_count)?;
                let total_bytes = *offsets.last().unwrap() as usize;
                let data = read_slice(&mut cur, total_bytes)?;
                let mut builder = StringViewBuilder::with_capacity(row_count);
                for r in 0..row_count {
                    if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                        builder.append_null();
                    } else {
                        let s = offsets[r] as usize;
                        let e = offsets[r + 1] as usize;
                        let text = std::str::from_utf8(&data[s..e]).map_err(|err| {
                            Error::InvalidSchema(format!(
                                "invalid UTF-8 in ColumnarBlock VarChar row {r}: {err}"
                            ))
                        })?;
                        builder.append_value(text);
                    }
                }
                Arc::new(builder.finish())
            }
            DataType::VarBytes => {
                let offsets = read_offsets(&mut cur, row_count)?;
                let total_bytes = *offsets.last().unwrap() as usize;
                let data = read_slice(&mut cur, total_bytes)?;
                let mut builder = BinaryViewBuilder::with_capacity(row_count);
                for r in 0..row_count {
                    if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                        builder.append_null();
                    } else {
                        let s = offsets[r] as usize;
                        let e = offsets[r + 1] as usize;
                        builder.append_value(&data[s..e]);
                    }
                }
                Arc::new(builder.finish())
            }
        };
        arrays.push(arr);
    }

    let weights = if (flags & FLAG_HAS_WEIGHTS) != 0 {
        let mut ws = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            ws.push(read_i64(&mut cur)?);
        }
        Some(Int64Array::from(ws))
    } else {
        None
    };

    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock has {} trailing unread bytes",
            cur.len()
        )));
    }

    let rb = if col_count == 0 {
        zero_col_record_batch(schema, row_count)?
    } else {
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        RecordBatch::try_new_with_options(schema, arrays, &options)?
    };
    match weights {
        Some(w) => ExecBatch::with_weights(rb, w),
        None => Ok(ExecBatch::new(rb)),
    }
}

fn read_offsets(input: &mut &[u8], row_count: usize) -> Result<Vec<u32>> {
    let count = row_count
        .checked_add(1)
        .ok_or_else(|| Error::InvalidSchema("offset count overflow".into()))?;
    let mut offsets = Vec::with_capacity(count);
    let mut prev = 0u32;
    for i in 0..count {
        let off = read_u32(input)?;
        if i == 0 && off != 0 {
            return Err(Error::InvalidSchema(format!(
                "ColumnarBlock first offset must be 0, got {off}"
            )));
        }
        if off < prev {
            return Err(Error::InvalidSchema(format!(
                "ColumnarBlock offsets not monotonic: {off} < {prev}"
            )));
        }
        prev = off;
        offsets.push(off);
    }
    Ok(offsets)
}

/// Encode a single [`CdcEntry`] (`ZSetDelta` or `Ddl`) into `out`.
pub fn encode_cdc_entry(entry: &CdcEntry, out: &mut Vec<u8>) -> Result<()> {
    match entry {
        CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } => {
            if delta.weights.is_none() {
                return Err(Error::InvalidSchema(
                    "CdcEntry::ZSetDelta must carry explicit Z-set weights".into(),
                ));
            }
            out.push(ENTRY_TAG_ZSET_DELTA);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            encode_exec_batch(delta, out)
        }
        CdcEntry::Ddl(ddl) => {
            out.push(ENTRY_TAG_DDL);
            encode_cdc_ddl(ddl, out)
        }
    }
}

/// Encode a [`CdcDdlEvent`] into `out`.
pub fn encode_cdc_ddl(ddl: &CdcDdlEvent, out: &mut Vec<u8>) -> Result<()> {
    match ddl {
        CdcDdlEvent::CreateTable { table_id, schema } => {
            out.push(DDL_TAG_CREATE_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            schema.encode(out);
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
            Ok(CdcDdlEvent::CreateTable { table_id, schema })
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
            let delta = decode_exec_batch_with_names(input, names.as_deref())?;
            let weights = delta.weights_slice().ok_or_else(|| {
                Error::InvalidSchema("CdcEntry::ZSetDelta missing HAS_WEIGHTS flag".into())
            })?;
            if weights.contains(&0) {
                return Err(Error::InvalidSchema(
                    "CdcEntry::ZSetDelta contains zero-weight row".into(),
                ));
            }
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

/// Decode all [`CdcEntry`] items from a `.clog` frame payload, coalescing consecutive
/// `ZSetDelta` chunks belonging to the same `(table_id, schema_version)`.
pub fn unpack_frame_entries<F>(payload: &[u8], mut name_resolver: F) -> Result<Vec<CdcEntry>>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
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
    let mut i = 0;
    while i < raw_entries.len() {
        match &raw_entries[i] {
            CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                ..
            } => {
                let tid = *table_id;
                let ver = *schema_version;
                let mut end = i + 1;
                while end < raw_entries.len() {
                    if let CdcEntry::ZSetDelta {
                        table_id: next_tid,
                        schema_version: next_ver,
                        ..
                    } = &raw_entries[end]
                        && *next_tid == tid
                        && *next_ver == ver
                    {
                        end += 1;
                    } else {
                        break;
                    }
                }
                if end == i + 1 {
                    if let CdcEntry::ZSetDelta {
                        table_id,
                        schema_version,
                        delta,
                    } = &raw_entries[i]
                    {
                        entries.push(CdcEntry::ZSetDelta {
                            table_id: *table_id,
                            schema_version: *schema_version,
                            delta: delta.clone(),
                        });
                    }
                } else {
                    let mut batches = Vec::with_capacity(end - i);
                    for item in &raw_entries[i..end] {
                        if let CdcEntry::ZSetDelta { delta, .. } = item {
                            batches.push(delta.clone());
                        }
                    }
                    let merged = ExecBatch::concat(&batches[0].schema(), &batches)?;
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: merged,
                    });
                }
                i = end;
            }
            CdcEntry::Ddl(ddl) => {
                entries.push(CdcEntry::Ddl(ddl.clone()));
                i += 1;
            }
        }
    }
    Ok(entries)
}

/// Normalize a historical `ZSetDelta` recorded at an earlier `schema_version` to a newer
/// `target_schema` (after `ALTER TABLE ADD COLUMN`) by appending constant default-value
/// columns in $O(1)$ per added column.
pub fn normalize_delta_to_schema(
    delta: ExecBatch,
    target_schema: &TableSchema,
) -> Result<ExecBatch> {
    let cur_cols = delta.num_columns();
    let target_cols = target_schema.columns.len();
    if cur_cols > target_cols {
        return Err(Error::InvalidSchema(format!(
            "cannot normalize delta with {cur_cols} columns to narrower schema with {target_cols} columns"
        )));
    }
    let row_count = delta.num_rows();
    let target_arrow = target_schema.to_arrow_schema(None, false);
    for i in 0..cur_cols {
        let actual_dt = delta.batch.schema_ref().field(i).data_type();
        let expected_dt = target_arrow.field(i).data_type();
        if actual_dt != expected_dt {
            return Err(Error::InvalidSchema(format!(
                "schema mismatch normalizing column {i}: delta has {actual_dt}, target expects {expected_dt}"
            )));
        }
    }
    if cur_cols == target_cols && delta.batch.schema_ref() == &target_arrow {
        return Ok(delta);
    }

    let mut columns: Vec<ArrayRef> = delta.batch.columns().to_vec();
    for col_def in &target_schema.columns[cur_cols..target_cols] {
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
    use super::*;
    use crate::exec::batch::rows_to_record_batch;

    fn full_schema() -> TableSchema {
        TableSchema {
            table_id: TableId(7),
            name: "all_types".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("b", DataType::Bool, true),
                ColumnDef::new("i32", DataType::Int32, true),
                ColumnDef::new("i64", DataType::Int64, false),
                ColumnDef::new("u64", DataType::UInt64, true),
                ColumnDef::new("f32", DataType::Float32, true),
                ColumnDef::new("f64", DataType::Float64, true),
                ColumnDef::new("ts", DataType::Timestamp, true),
                ColumnDef::new("s", DataType::VarChar, true),
                ColumnDef::new("bin", DataType::VarBytes, true),
            ],
        }
    }

    #[test]
    fn columnar_block_roundtrip_all_types_nulls_floats_and_weights() {
        let schema = full_schema();
        let arrow_schema = schema.to_arrow_schema(None, false);
        let rows = vec![
            vec![
                Value::Bool(true),
                Value::Int32(-42),
                Value::Int64(i64::MIN),
                Value::UInt64(u64::MAX),
                Value::Float32(-0.0),
                Value::Float64(f64::NAN),
                Value::Timestamp(1_700_000_000_000_000),
                Value::VarChar("hello 🌍".into()),
                Value::VarBytes(vec![0, 1, 2, 255]),
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Int64(99),
                Value::Null,
                Value::Float32(0.0),
                Value::Float64(-0.0),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Bool(false),
                Value::Int32(7),
                Value::Int64(i64::MAX),
                Value::UInt64(0),
                Value::Float32(3.5),
                Value::Float64(f64::INFINITY),
                Value::Timestamp(-10),
                Value::VarChar("x".repeat(4096)),
                Value::VarBytes(vec![0xAB; 5000]),
            ],
        ];
        let rb = rows_to_record_batch(&arrow_schema, &rows).unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, -1, 5])).unwrap();

        let mut buf = Vec::new();
        encode_exec_batch(&eb, &mut buf).unwrap();

        // Decode with expected schema
        let mut slice = buf.as_slice();
        let decoded = decode_exec_batch(&mut slice, Some(&arrow_schema)).unwrap();
        assert!(slice.is_empty());
        assert_eq!(decoded.num_rows(), 3);
        assert_eq!(decoded.weights_slice(), Some(&[1i64, -1, 5][..]));
        // Preserve exact IEEE-754 bit patterns (-0.0 vs +0.0, NaN)
        let f32_col = decoded
            .batch
            .column(4)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(f32_col.value(0).to_bits(), (-0.0f32).to_bits());
        assert_eq!(f32_col.value(1).to_bits(), 0.0f32.to_bits());
        let f64_col = decoded
            .batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(f64_col.value(0).is_nan());
        assert_eq!(f64_col.value(1).to_bits(), (-0.0f64).to_bits());

        // Self-describing decode (None schema, e.g., post-DROP TABLE)
        let mut slice2 = buf.as_slice();
        let self_desc = decode_exec_batch(&mut slice2, None).unwrap();
        assert_eq!(self_desc.num_rows(), 3);
        assert_eq!(self_desc.batch.schema().field(0).name(), "c0");
        assert_eq!(self_desc.weights_slice(), Some(&[1i64, -1, 5][..]));

        // Corrupt a single payload byte -> CRC mismatch
        let mut bad = buf.clone();
        *bad.last_mut().unwrap() ^= 0x01;
        let mut bad_slice = bad.as_slice();
        assert!(decode_exec_batch(&mut bad_slice, None).is_err());
    }

    #[test]
    fn sliced_boolean_and_null_bitmaps_roundtrip_cleanly() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", arrow_schema::DataType::Boolean, true),
            Field::new("n", arrow_schema::DataType::Int64, false),
        ]));
        let rows: Vec<Vec<Value>> = (0..25)
            .map(|i| {
                let b = if i % 3 == 0 {
                    Value::Null
                } else {
                    Value::Bool(i % 2 == 1)
                };
                vec![b, Value::Int64(i)]
            })
            .collect();
        let rb = rows_to_record_batch(&schema, &rows).unwrap();
        let full = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 25])).unwrap();
        // Slice at non-byte-aligned offset 3!
        let sliced = full.slice(3, 13);
        let mut buf = Vec::new();
        encode_exec_batch(&sliced, &mut buf).unwrap();
        let mut cur = buf.as_slice();
        let decoded = decode_exec_batch(&mut cur, Some(&schema)).unwrap();
        assert_eq!(decoded.num_rows(), 13);
        let orig_b = sliced
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let dec_b = decoded
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for i in 0..13 {
            assert_eq!(orig_b.is_null(i), dec_b.is_null(i));
            if !orig_b.is_null(i) {
                assert_eq!(orig_b.value(i), dec_b.value(i));
            }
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

        schema.version = 2;
        schema.columns.push(
            ColumnDef::new("tag", DataType::VarChar, false)
                .with_default(Value::VarChar("v2".into())),
        );
        schema
            .columns
            .push(ColumnDef::new("note", DataType::Int32, true));

        let normalized = normalize_delta_to_schema(delta, &schema).unwrap();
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
