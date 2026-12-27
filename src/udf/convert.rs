//! Host-side conversion between Arrow `ColumnarValue` / `ArrayRef` and the dense
//! V1 `fdb_udf_worker` buffers, with `MemoryManager` accounting and NU-7/NU-12 safety.

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BinaryViewArray, BooleanArray, Float32Array, Float64Array,
    Int32Array, Int64Array, PrimitiveArray, StringViewArray, TimestampMicrosecondArray,
    UInt64Array, new_null_array,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, NullBufferBuilder, ScalarBuffer};

use crate::error::{Error, InvalidFunctionReason, Result, UdfFailure, UdfUnavailableReason};
use crate::exec::spill::{MemoryManager, MemoryReservation, ReservationKind};
use crate::exec::udf::{ActiveRows, UdfBatch};
use crate::exec::{ColumnarValue, stop};
use crate::types::{ScalarType, Value};
use fdb_udf_worker::{Input, Kind, MAX_BYTES, Output};

/// Map a `ScalarType` to its V1 channel representation.
#[inline]
pub(crate) const fn scalar_to_kind(ty: ScalarType) -> Kind {
    match ty {
        ScalarType::Bool => Kind::Bool,
        ScalarType::Int32 => Kind::Int32,
        ScalarType::Int64 => Kind::Int64,
        ScalarType::UInt64 => Kind::UInt64,
        ScalarType::Float32 => Kind::Float32,
        ScalarType::Float64 => Kind::Float64,
        ScalarType::Timestamp => Kind::Timestamp,
        ScalarType::VarChar => Kind::Text,
        ScalarType::VarBytes => Kind::Bytes,
    }
}

/// Map a worker-layer error to the typed `fdb::Error`.
pub(crate) fn map_worker_error(
    function: &str,
    err: fdb_udf_worker::Error,
    row_map: Option<&[u32]>,
) -> Error {
    match err {
        fdb_udf_worker::Error::UdfUnavailable => {
            let reason = if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
                UdfUnavailableReason::Launch
            } else {
                UdfUnavailableReason::UnsupportedPlatform
            };
            Error::UdfUnavailable { reason }
        }
        fdb_udf_worker::Error::Confinement => Error::UdfUnavailable {
            reason: UdfUnavailableReason::Confinement,
        },
        fdb_udf_worker::Error::InvalidFunction => Error::InvalidFunction {
            function: function.to_string(),
            reason: InvalidFunctionReason::InvalidFile,
        },
        fdb_udf_worker::Error::MissingExport => Error::InvalidFunction {
            function: function.to_string(),
            reason: InvalidFunctionReason::MissingExport,
        },
        fdb_udf_worker::Error::InvalidInput => Error::InvalidFunction {
            function: function.to_string(),
            reason: InvalidFunctionReason::InvalidSignature,
        },
        fdb_udf_worker::Error::InputTooLarge => Error::UdfFailed {
            function: function.to_string(),
            reason: UdfFailure::InputTooLarge,
        },
        fdb_udf_worker::Error::InvalidOutput => Error::UdfFailed {
            function: function.to_string(),
            reason: UdfFailure::InvalidOutput,
        },
        fdb_udf_worker::Error::Failed(dense_row) => {
            let row = match row_map {
                Some(indices) => indices
                    .get(dense_row)
                    .map(|&r| r as usize)
                    .unwrap_or(dense_row),
                None => dense_row,
            };
            Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::Row(row),
            }
        }
        fdb_udf_worker::Error::Crash => Error::UdfFailed {
            function: function.to_string(),
            reason: UdfFailure::Crash,
        },
        fdb_udf_worker::Error::Timeout => Error::UdfFailed {
            function: function.to_string(),
            reason: UdfFailure::Timeout,
        },
        fdb_udf_worker::Error::Cancelled => Error::Cancelled,
    }
}

/// Active lane selection after intersecting `batch.active` with argument validity (NU-7).
pub(crate) enum EffectiveRows<'a> {
    All(usize),
    Borrowed(&'a [u32]),
    Filtered(Vec<u32>),
}

impl<'a> EffectiveRows<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::Borrowed(s) => s.len(),
            Self::Filtered(v) => v.len(),
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn indices(&self) -> Option<&[u32]> {
        match self {
            Self::All(_) => None,
            Self::Borrowed(s) => Some(s),
            Self::Filtered(v) => Some(v.as_slice()),
        }
    }
}

/// Intersect `batch.active` with argument validity so no row behind a NULL ever reaches the
/// worker (NU-7). Fast path returns `All` or `Borrowed` without allocation when no argument has
/// NULLs.
pub(crate) fn resolve_active_rows<'a>(
    batch: &'a UdfBatch<'a>,
    reservation: &mut MemoryReservation,
) -> Result<EffectiveRows<'a>> {
    if batch.rows == 0 || matches!(batch.active, ActiveRows::Selected([])) {
        return Ok(EffectiveRows::Borrowed(&[]));
    }
    let mut has_array_nulls = false;
    for arg in batch.arguments {
        match arg {
            ColumnarValue::Scalar(Value::Null) => return Ok(EffectiveRows::Borrowed(&[])),
            ColumnarValue::Scalar(_) => {}
            ColumnarValue::Array(arr) => {
                if arr.null_count() > 0 {
                    has_array_nulls = true;
                }
            }
            ColumnarValue::Dynamic(vals) => {
                if vals.iter().any(|v| matches!(v, Value::Null)) {
                    has_array_nulls = true;
                }
            }
        }
    }
    if !has_array_nulls {
        return Ok(match batch.active {
            ActiveRows::All => EffectiveRows::All(batch.rows),
            ActiveRows::Selected(indices) => EffectiveRows::Borrowed(indices),
        });
    }

    let cap = match batch.active {
        ActiveRows::All => batch.rows,
        ActiveRows::Selected(indices) => indices.len(),
    };
    let bytes = cap.saturating_mul(std::mem::size_of::<u32>());
    reservation.try_grow(bytes)?;
    let mut filtered = Vec::with_capacity(cap);
    let is_valid = |row: usize| -> bool {
        batch.arguments.iter().all(|arg| match arg {
            ColumnarValue::Scalar(Value::Null) => false,
            ColumnarValue::Scalar(_) => true,
            ColumnarValue::Array(arr) => arr.is_valid(row),
            ColumnarValue::Dynamic(vals) => {
                vals.get(row).is_some_and(|v| !matches!(v, Value::Null))
            }
        })
    };
    match batch.active {
        ActiveRows::All => {
            for row in 0..batch.rows {
                if row % 4096 == 0 {
                    stop::check()?;
                }
                if is_valid(row) {
                    filtered.push(row as u32);
                }
            }
        }
        ActiveRows::Selected(indices) => {
            for (k, &row) in indices.iter().enumerate() {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                if is_valid(row as usize) {
                    filtered.push(row);
                }
            }
        }
    }
    Ok(EffectiveRows::Filtered(filtered))
}

/// Borrowed or host-staged dense column ready to pass to `Worker::call_until`.
pub(crate) enum StagedColumn<'a> {
    BorrowedFixed {
        kind: Kind,
        bytes: &'a [u8],
    },
    OwnedFixed {
        kind: Kind,
        bytes: Vec<u8>,
    },
    OwnedVar {
        kind: Kind,
        offsets: Vec<u32>,
        bytes: Vec<u8>,
    },
}

impl<'a> StagedColumn<'a> {
    pub(crate) fn as_input(&self) -> Input<'_> {
        match self {
            Self::BorrowedFixed { kind, bytes } => Input {
                kind: *kind,
                values: bytes,
                offsets: &[],
            },
            Self::OwnedFixed { kind, bytes } => Input {
                kind: *kind,
                values: bytes,
                offsets: &[],
            },
            Self::OwnedVar {
                kind,
                offsets,
                bytes,
            } => Input {
                kind: *kind,
                values: bytes,
                offsets,
            },
        }
    }
}

/// Pack all arguments for the active lanes into dense V1 buffers, charging staging memory to
/// `reservation`. Bulk-borrows dense primitive Arrow buffers directly when all rows are active.
pub(crate) fn pack_arguments<'a>(
    batch: &'a UdfBatch<'a>,
    active: &EffectiveRows<'a>,
    reservation: &mut MemoryReservation,
) -> Result<Vec<StagedColumn<'a>>> {
    let dense_rows = active.len();
    let params = batch.function.signature.parameters();
    let mut staged = Vec::with_capacity(params.len());
    for (arg, &ty) in batch.arguments.iter().zip(params) {
        stop::check()?;
        let col = pack_one(
            batch.function.name.as_ref(),
            arg,
            ty,
            dense_rows,
            active.indices(),
            reservation,
        )?;
        staged.push(col);
    }
    Ok(staged)
}

fn slice_as_le_bytes<T: Copy>(slice: &[T]) -> &[u8] {
    #[cfg(not(target_endian = "little"))]
    compile_error!("native UDF dense slice borrowing requires little-endian host");
    // SAFETY: `T` is a plain primitive integer or IEEE-754 float with no padding bits
    // and little-endian byte order matching the V1 ABI. `slice` is already offset- and
    // length-adjusted by Arrow's `ScalarBuffer`.
    unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<u8>(), std::mem::size_of_val(slice)) }
}

fn pack_primitive<'a, T>(
    array: &'a ArrayRef,
    kind: Kind,
    indices: Option<&[u32]>,
    reservation: &mut MemoryReservation,
) -> Result<StagedColumn<'a>>
where
    T: ArrowPrimitiveType,
    T::Native: Copy,
{
    let arr = array
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| Error::InvalidSchema("UDF argument Arrow type mismatch".into()))?;
    let values: &[T::Native] = arr.values().as_ref();
    match indices {
        None => Ok(StagedColumn::BorrowedFixed {
            kind,
            bytes: slice_as_le_bytes(values),
        }),
        Some(idx) => {
            let elem = std::mem::size_of::<T::Native>();
            let total = idx
                .len()
                .checked_mul(elem)
                .ok_or_else(|| Error::UdfFailed {
                    function: String::new(),
                    reason: UdfFailure::InputTooLarge,
                })?;
            reservation.try_grow(total)?;
            let mut out = Vec::with_capacity(total);
            for (k, &row) in idx.iter().enumerate() {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                let val = values[row as usize];
                out.extend_from_slice(slice_as_le_bytes(std::slice::from_ref(&val)));
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes: out })
        }
    }
}

fn pack_one<'a>(
    function: &str,
    arg: &'a ColumnarValue,
    ty: ScalarType,
    dense_rows: usize,
    indices: Option<&[u32]>,
    reservation: &mut MemoryReservation,
) -> Result<StagedColumn<'a>> {
    let kind = scalar_to_kind(ty);
    match arg {
        ColumnarValue::Scalar(val) => pack_scalar(function, val, ty, kind, dense_rows, reservation),
        ColumnarValue::Array(arr) => match ty {
            ScalarType::Bool => {
                let bools = arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| Error::InvalidSchema("UDF Bool argument mismatch".into()))?;
                reservation.try_grow(dense_rows)?;
                let mut out = Vec::with_capacity(dense_rows);
                match indices {
                    None => {
                        for row in 0..dense_rows {
                            if row % 4096 == 0 {
                                stop::check()?;
                            }
                            out.push(u8::from(bools.value(row)));
                        }
                    }
                    Some(idx) => {
                        for (k, &row) in idx.iter().enumerate() {
                            if k % 4096 == 0 {
                                stop::check()?;
                            }
                            out.push(u8::from(bools.value(row as usize)));
                        }
                    }
                }
                Ok(StagedColumn::OwnedFixed { kind, bytes: out })
            }
            ScalarType::Int32 => {
                pack_primitive::<arrow_array::types::Int32Type>(arr, kind, indices, reservation)
            }
            ScalarType::Int64 => {
                pack_primitive::<arrow_array::types::Int64Type>(arr, kind, indices, reservation)
            }
            ScalarType::UInt64 => {
                pack_primitive::<arrow_array::types::UInt64Type>(arr, kind, indices, reservation)
            }
            ScalarType::Float32 => {
                pack_primitive::<arrow_array::types::Float32Type>(arr, kind, indices, reservation)
            }
            ScalarType::Float64 => {
                pack_primitive::<arrow_array::types::Float64Type>(arr, kind, indices, reservation)
            }
            ScalarType::Timestamp => {
                pack_primitive::<arrow_array::types::TimestampMicrosecondType>(
                    arr,
                    kind,
                    indices,
                    reservation,
                )
            }
            ScalarType::VarChar => {
                let strings = arr
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| Error::InvalidSchema("UDF VarChar argument mismatch".into()))?;
                pack_varlen(function, kind, dense_rows, indices, reservation, |row| {
                    strings.value(row).as_bytes()
                })
            }
            ScalarType::VarBytes => {
                let bins = arr
                    .as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .ok_or_else(|| Error::InvalidSchema("UDF VarBytes argument mismatch".into()))?;
                pack_varlen(function, kind, dense_rows, indices, reservation, |row| {
                    bins.value(row)
                })
            }
        },
        ColumnarValue::Dynamic(vals) => {
            pack_dynamic(function, vals, ty, kind, dense_rows, indices, reservation)
        }
    }
}

fn pack_dynamic<'a>(
    function: &str,
    vals: &'a [Value],
    ty: ScalarType,
    kind: Kind,
    dense_rows: usize,
    indices: Option<&[u32]>,
    reservation: &mut MemoryReservation,
) -> Result<StagedColumn<'a>> {
    let get = |k: usize| -> &'a Value {
        let row = match indices {
            None => k,
            Some(idx) => idx[k] as usize,
        };
        &vals[row]
    };
    let sig_err = || Error::InvalidFunction {
        function: function.to_string(),
        reason: InvalidFunctionReason::InvalidSignature,
    };
    match ty {
        ScalarType::Bool => {
            reservation.try_grow(dense_rows)?;
            let mut bytes = Vec::with_capacity(dense_rows);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Bool(b) => bytes.push(u8::from(*b)),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::Int32 => {
            reservation.try_grow(dense_rows * 4)?;
            let mut bytes = Vec::with_capacity(dense_rows * 4);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Int32(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::Int64 => {
            reservation.try_grow(dense_rows * 8)?;
            let mut bytes = Vec::with_capacity(dense_rows * 8);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Int64(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::UInt64 => {
            reservation.try_grow(dense_rows * 8)?;
            let mut bytes = Vec::with_capacity(dense_rows * 8);
            for k in 0..dense_rows {
                match get(k) {
                    Value::UInt64(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::Float32 => {
            reservation.try_grow(dense_rows * 4)?;
            let mut bytes = Vec::with_capacity(dense_rows * 4);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Float32(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::Float64 => {
            reservation.try_grow(dense_rows * 8)?;
            let mut bytes = Vec::with_capacity(dense_rows * 8);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Float64(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::Timestamp => {
            reservation.try_grow(dense_rows * 8)?;
            let mut bytes = Vec::with_capacity(dense_rows * 8);
            for k in 0..dense_rows {
                match get(k) {
                    Value::Timestamp(v) => bytes.extend_from_slice(&v.to_le_bytes()),
                    _ => return Err(sig_err()),
                }
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        ScalarType::VarChar => {
            for k in 0..dense_rows {
                if !matches!(get(k), Value::VarChar(_)) {
                    return Err(sig_err());
                }
            }
            pack_varlen(
                function,
                kind,
                dense_rows,
                indices,
                reservation,
                |row| match &vals[row] {
                    Value::VarChar(s) => s.as_bytes(),
                    _ => unreachable!(),
                },
            )
        }
        ScalarType::VarBytes => {
            for k in 0..dense_rows {
                if !matches!(get(k), Value::VarBytes(_)) {
                    return Err(sig_err());
                }
            }
            pack_varlen(
                function,
                kind,
                dense_rows,
                indices,
                reservation,
                |row| match &vals[row] {
                    Value::VarBytes(b) => b.as_slice(),
                    _ => unreachable!(),
                },
            )
        }
    }
}

fn pack_scalar<'a>(
    function: &str,
    val: &Value,
    ty: ScalarType,
    kind: Kind,
    dense_rows: usize,
    reservation: &mut MemoryReservation,
) -> Result<StagedColumn<'a>> {
    match (ty, val) {
        (ScalarType::Bool, Value::Bool(b)) => {
            reservation.try_grow(dense_rows)?;
            Ok(StagedColumn::OwnedFixed {
                kind,
                bytes: vec![u8::from(*b); dense_rows],
            })
        }
        (ScalarType::Int32, Value::Int32(v)) => {
            let total = dense_rows.checked_mul(4).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::Int64, Value::Int64(v)) => {
            let total = dense_rows.checked_mul(8).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::UInt64, Value::UInt64(v)) => {
            let total = dense_rows.checked_mul(8).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::Float32, Value::Float32(v)) => {
            let total = dense_rows.checked_mul(4).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::Float64, Value::Float64(v)) => {
            let total = dense_rows.checked_mul(8).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::Timestamp, Value::Timestamp(v)) => {
            let total = dense_rows.checked_mul(8).ok_or_else(|| Error::UdfFailed {
                function: function.to_string(),
                reason: UdfFailure::InputTooLarge,
            })?;
            reservation.try_grow(total)?;
            let mut bytes = Vec::with_capacity(total);
            let raw = v.to_le_bytes();
            for _ in 0..dense_rows {
                bytes.extend_from_slice(&raw);
            }
            Ok(StagedColumn::OwnedFixed { kind, bytes })
        }
        (ScalarType::VarChar, Value::VarChar(s)) => {
            let slice = s.as_bytes();
            if slice.len() > MAX_BYTES {
                return Err(Error::UdfFailed {
                    function: function.to_string(),
                    reason: UdfFailure::InputTooLarge,
                });
            }
            let total_bytes =
                slice
                    .len()
                    .checked_mul(dense_rows)
                    .ok_or_else(|| Error::UdfFailed {
                        function: function.to_string(),
                        reason: UdfFailure::InputTooLarge,
                    })?;
            if total_bytes > u32::MAX as usize {
                return Err(Error::UdfFailed {
                    function: function.to_string(),
                    reason: UdfFailure::InputTooLarge,
                });
            }
            let off_bytes = (dense_rows + 1) * std::mem::size_of::<u32>();
            reservation.try_grow(off_bytes.saturating_add(total_bytes))?;
            let mut offsets = Vec::with_capacity(dense_rows + 1);
            let mut bytes = Vec::with_capacity(total_bytes);
            offsets.push(0);
            for k in 0..dense_rows {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                bytes.extend_from_slice(slice);
                offsets.push(bytes.len() as u32);
            }
            Ok(StagedColumn::OwnedVar {
                kind,
                offsets,
                bytes,
            })
        }
        (ScalarType::VarBytes, Value::VarBytes(b)) => {
            if b.len() > MAX_BYTES {
                return Err(Error::UdfFailed {
                    function: function.to_string(),
                    reason: UdfFailure::InputTooLarge,
                });
            }
            let total_bytes = b
                .len()
                .checked_mul(dense_rows)
                .ok_or_else(|| Error::UdfFailed {
                    function: function.to_string(),
                    reason: UdfFailure::InputTooLarge,
                })?;
            if total_bytes > u32::MAX as usize {
                return Err(Error::UdfFailed {
                    function: function.to_string(),
                    reason: UdfFailure::InputTooLarge,
                });
            }
            let off_bytes = (dense_rows + 1) * std::mem::size_of::<u32>();
            reservation.try_grow(off_bytes.saturating_add(total_bytes))?;
            let mut offsets = Vec::with_capacity(dense_rows + 1);
            let mut bytes = Vec::with_capacity(total_bytes);
            offsets.push(0);
            for k in 0..dense_rows {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                bytes.extend_from_slice(b);
                offsets.push(bytes.len() as u32);
            }
            Ok(StagedColumn::OwnedVar {
                kind,
                offsets,
                bytes,
            })
        }
        _ => Err(Error::InvalidFunction {
            function: function.to_string(),
            reason: InvalidFunctionReason::InvalidSignature,
        }),
    }
}

fn pack_varlen<'a, F>(
    function: &str,
    kind: Kind,
    dense_rows: usize,
    indices: Option<&[u32]>,
    reservation: &mut MemoryReservation,
    get: F,
) -> Result<StagedColumn<'a>>
where
    F: Fn(usize) -> &'a [u8],
{
    let mut total_bytes = 0usize;
    match indices {
        None => {
            for row in 0..dense_rows {
                if row % 4096 == 0 {
                    stop::check()?;
                }
                let len = get(row).len();
                if len > MAX_BYTES {
                    return Err(Error::UdfFailed {
                        function: function.to_string(),
                        reason: UdfFailure::InputTooLarge,
                    });
                }
                total_bytes = total_bytes
                    .checked_add(len)
                    .ok_or_else(|| Error::UdfFailed {
                        function: function.to_string(),
                        reason: UdfFailure::InputTooLarge,
                    })?;
            }
        }
        Some(idx) => {
            for (k, &row) in idx.iter().enumerate() {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                let len = get(row as usize).len();
                if len > MAX_BYTES {
                    return Err(Error::UdfFailed {
                        function: function.to_string(),
                        reason: UdfFailure::InputTooLarge,
                    });
                }
                total_bytes = total_bytes
                    .checked_add(len)
                    .ok_or_else(|| Error::UdfFailed {
                        function: function.to_string(),
                        reason: UdfFailure::InputTooLarge,
                    })?;
            }
        }
    }
    if total_bytes > u32::MAX as usize {
        return Err(Error::UdfFailed {
            function: function.to_string(),
            reason: UdfFailure::InputTooLarge,
        });
    }
    let off_bytes = (dense_rows + 1) * std::mem::size_of::<u32>();
    reservation.try_grow(off_bytes.saturating_add(total_bytes))?;
    let mut offsets = Vec::with_capacity(dense_rows + 1);
    let mut bytes = Vec::with_capacity(total_bytes);
    offsets.push(0);
    match indices {
        None => {
            for row in 0..dense_rows {
                if row % 4096 == 0 {
                    stop::check()?;
                }
                bytes.extend_from_slice(get(row));
                offsets.push(bytes.len() as u32);
            }
        }
        Some(idx) => {
            for (k, &row) in idx.iter().enumerate() {
                if k % 4096 == 0 {
                    stop::check()?;
                }
                bytes.extend_from_slice(get(row as usize));
                offsets.push(bytes.len() as u32);
            }
        }
    }
    Ok(StagedColumn::OwnedVar {
        kind,
        offsets,
        bytes,
    })
}

/// Convert owned `Output` from the worker into an owned Arrow `ArrayRef` of `total_rows`,
/// scattering active lanes back through `indices` and marking inactive lanes NULL.
pub(crate) fn output_to_arrow(
    total_rows: usize,
    result_type: ScalarType,
    indices: Option<&[u32]>,
    output: Output,
    memory: &Arc<MemoryManager>,
) -> Result<ArrayRef> {
    let mut res = memory.reserve_with_kind("udf_output_scatter", ReservationKind::Olap, None);
    let dense_rows = output.nulls.len();
    if dense_rows == 0 {
        return Ok(new_null_array(
            &result_type.to_data_type().to_arrow_type(),
            total_rows,
        ));
    }
    // Account for the owned Output received from the worker while converting to Arrow.
    let output_bytes = output
        .values
        .capacity()
        .saturating_add(output.offsets.capacity() * std::mem::size_of::<usize>())
        .saturating_add(output.nulls.capacity());
    res.try_grow(output_bytes)?;

    match result_type {
        ScalarType::Bool => scatter_bool(total_rows, indices, &output, &mut res),
        ScalarType::Int32 => scatter_fixed::<arrow_array::types::Int32Type, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| i32::from_le_bytes(chunk.try_into().unwrap()),
            Int32Array::new,
        ),
        ScalarType::Int64 => scatter_fixed::<arrow_array::types::Int64Type, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| i64::from_le_bytes(chunk.try_into().unwrap()),
            Int64Array::new,
        ),
        ScalarType::UInt64 => scatter_fixed::<arrow_array::types::UInt64Type, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| u64::from_le_bytes(chunk.try_into().unwrap()),
            UInt64Array::new,
        ),
        ScalarType::Float32 => scatter_fixed::<arrow_array::types::Float32Type, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| f32::from_le_bytes(chunk.try_into().unwrap()),
            Float32Array::new,
        ),
        ScalarType::Float64 => scatter_fixed::<arrow_array::types::Float64Type, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| f64::from_le_bytes(chunk.try_into().unwrap()),
            Float64Array::new,
        ),
        ScalarType::Timestamp => scatter_fixed::<arrow_array::types::TimestampMicrosecondType, _>(
            total_rows,
            indices,
            &output,
            &mut res,
            |chunk| i64::from_le_bytes(chunk.try_into().unwrap()),
            TimestampMicrosecondArray::new,
        ),
        ScalarType::VarChar => scatter_var_str(total_rows, indices, &output, &mut res),
        ScalarType::VarBytes => scatter_var_bin(total_rows, indices, &output, &mut res),
    }
}

fn dense_nulls(nulls: &[u8]) -> Option<NullBuffer> {
    if !nulls.contains(&1) {
        return None;
    }
    let mut builder = NullBufferBuilder::new(nulls.len());
    for &n in nulls {
        builder.append(n == 0);
    }
    builder.finish()
}

fn scatter_bool(
    total_rows: usize,
    indices: Option<&[u32]>,
    output: &Output,
    res: &mut MemoryReservation,
) -> Result<ArrayRef> {
    res.try_grow(total_rows.div_ceil(8) * 2)?;
    match indices {
        None => {
            let values = BooleanBuffer::collect_bool(total_rows, |i| output.values[i] != 0);
            let nulls = dense_nulls(&output.nulls);
            Ok(Arc::new(BooleanArray::new(values, nulls)))
        }
        Some(idx) => {
            let mut raw = vec![false; total_rows];
            let mut valid = vec![false; total_rows];
            for (k, &row) in idx.iter().enumerate() {
                if output.nulls[k] == 0 {
                    raw[row as usize] = output.values[k] != 0;
                    valid[row as usize] = true;
                }
            }
            let values = BooleanBuffer::from(raw);
            let nulls = NullBuffer::from(valid);
            Ok(Arc::new(BooleanArray::new(values, Some(nulls))))
        }
    }
}

fn scatter_fixed<T, F>(
    total_rows: usize,
    indices: Option<&[u32]>,
    output: &Output,
    res: &mut MemoryReservation,
    decode: F,
    build: fn(ScalarBuffer<T::Native>, Option<NullBuffer>) -> PrimitiveArray<T>,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType,
    T::Native: Copy + Default,
    PrimitiveArray<T>: Array + 'static,
    F: Fn(&[u8]) -> T::Native,
{
    let width = std::mem::size_of::<T::Native>();
    res.try_grow(
        total_rows
            .saturating_mul(width)
            .saturating_add(total_rows.div_ceil(8)),
    )?;
    match indices {
        None => {
            let mut vals = Vec::with_capacity(total_rows);
            for chunk in output.values.chunks_exact(width) {
                vals.push(decode(chunk));
            }
            let nulls = dense_nulls(&output.nulls);
            Ok(Arc::new(build(ScalarBuffer::from(vals), nulls)))
        }
        Some(idx) => {
            let mut vals = vec![T::Native::default(); total_rows];
            let mut valid = vec![false; total_rows];
            for (k, (&row, chunk)) in idx
                .iter()
                .zip(output.values.chunks_exact(width))
                .enumerate()
            {
                if output.nulls[k] == 0 {
                    vals[row as usize] = decode(chunk);
                    valid[row as usize] = true;
                }
            }
            let nulls = NullBuffer::from(valid);
            Ok(Arc::new(build(ScalarBuffer::from(vals), Some(nulls))))
        }
    }
}

fn scatter_var_str(
    total_rows: usize,
    indices: Option<&[u32]>,
    output: &Output,
    res: &mut MemoryReservation,
) -> Result<ArrayRef> {
    res.try_grow(
        total_rows
            .saturating_mul(16)
            .saturating_add(output.values.len()),
    )?;
    let mut builder = StringViewBuilder::with_capacity(total_rows);
    match indices {
        None => {
            for i in 0..total_rows {
                if output.nulls[i] != 0 {
                    builder.append_null();
                } else {
                    let s = &output.values[output.offsets[i]..output.offsets[i + 1]];
                    // Worker decoder already validated UTF-8 on its private copy; check again
                    // defensively rather than using unchecked conversion.
                    let text = std::str::from_utf8(s).map_err(|_| Error::UdfFailed {
                        function: String::new(),
                        reason: UdfFailure::InvalidOutput,
                    })?;
                    builder.append_value(text);
                }
            }
        }
        Some(idx) => {
            let mut next_active = 0usize;
            for row in 0..total_rows {
                if next_active < idx.len() && idx[next_active] as usize == row {
                    if output.nulls[next_active] != 0 {
                        builder.append_null();
                    } else {
                        let s = &output.values
                            [output.offsets[next_active]..output.offsets[next_active + 1]];
                        let text = std::str::from_utf8(s).map_err(|_| Error::UdfFailed {
                            function: String::new(),
                            reason: UdfFailure::InvalidOutput,
                        })?;
                        builder.append_value(text);
                    }
                    next_active += 1;
                } else {
                    builder.append_null();
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn scatter_var_bin(
    total_rows: usize,
    indices: Option<&[u32]>,
    output: &Output,
    res: &mut MemoryReservation,
) -> Result<ArrayRef> {
    res.try_grow(
        total_rows
            .saturating_mul(16)
            .saturating_add(output.values.len()),
    )?;
    let mut builder = BinaryViewBuilder::with_capacity(total_rows);
    match indices {
        None => {
            for i in 0..total_rows {
                if output.nulls[i] != 0 {
                    builder.append_null();
                } else {
                    let b = &output.values[output.offsets[i]..output.offsets[i + 1]];
                    builder.append_value(b);
                }
            }
        }
        Some(idx) => {
            let mut next_active = 0usize;
            for row in 0..total_rows {
                if next_active < idx.len() && idx[next_active] as usize == row {
                    if output.nulls[next_active] != 0 {
                        builder.append_null();
                    } else {
                        let b = &output.values
                            [output.offsets[next_active]..output.offsets[next_active + 1]];
                        builder.append_value(b);
                    }
                    next_active += 1;
                } else {
                    builder.append_null();
                }
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}
