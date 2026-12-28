//! Host-provided scalar functions. A logical batch can span several worker
//! calls. Neither workers nor storage are required by this interface.

use std::sync::Arc;

use arrow_array::{ArrayRef, new_null_array};

use super::ColumnarValue;
use crate::error::{Error, InvalidFunctionReason, Result, UdfFailure};
use crate::types::{DataType, ScalarType, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FunctionId(pub u64);

/// A validated V1 signature. TEXT and BYTES each consume two pointer entries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signature {
    parameters: Box<[ScalarType]>,
    result: ScalarType,
    entries: usize,
}

impl Signature {
    pub fn new(
        parameters: &[DataType],
        result: DataType,
    ) -> std::result::Result<Self, InvalidFunctionReason> {
        let invalid = InvalidFunctionReason::InvalidSignature;
        let mut entries = 0;
        for ty in parameters {
            entries += if ty.is_varlen() { 2 } else { 1 };
            if entries > 8 || ty.is_list() {
                return Err(invalid);
            }
        }
        Ok(Self {
            parameters: parameters
                .iter()
                .map(|&ty| ScalarType::from_data_type(ty).unwrap())
                .collect(),
            result: ScalarType::from_data_type(result).ok_or(invalid)?,
            entries,
        })
    }

    pub fn parameters(&self) -> &[ScalarType] {
        &self.parameters
    }

    pub fn result(&self) -> ScalarType {
        self.result
    }

    pub fn entries(&self) -> usize {
        self.entries
    }
}

/// Lookup in the host's current authorization context. An invisible name
/// resolves to None, just like an unknown name.
pub trait UdfProvider: Send + Sync {
    fn lookup(&self, name: &str) -> Result<Option<ResolvedUdf>>;
}

#[derive(Clone)]
pub struct ResolvedUdf {
    pub id: FunctionId,
    pub name: Arc<str>,
    pub signature: Signature,
    pub immutable: bool,
    pub implementation: Arc<dyn Udf>,
}

#[derive(Clone, Copy, Debug)]
pub enum ActiveRows<'a> {
    All,
    /// Strictly increasing, zero-based indices into the original batch.
    Selected(&'a [u32]),
}

/// At `Udf::call`, the caller has excluded inactive branches and rows with NULL
/// arguments. Read only active lanes. Constants broadcast to all `rows`,
/// including when there are no array arguments. Types are in `function.signature`.
pub struct UdfBatch<'a> {
    pub rows: usize,
    pub function: &'a ResolvedUdf,
    pub arguments: &'a [ColumnarValue],
    pub active: ActiveRows<'a>,
}

/// Identity of one bound call. Cloning a plan preserves its call sites. Separate
/// occurrences may compare equal only for the same immutable implementation
/// in the same authorization context.
#[derive(Clone)]
pub struct UdfCall(pub Arc<ResolvedUdf>);

impl PartialEq for UdfCall {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
            || (self.0.immutable
                && other.0.immutable
                && self.0.id == other.0.id
                && Arc::ptr_eq(&self.0.implementation, &other.0.implementation))
    }
}

impl std::fmt::Debug for UdfCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.name)
    }
}

impl UdfCall {
    pub(crate) fn check_arity(&self, count: usize) -> Result<()> {
        if count != self.0.signature.parameters().len() {
            return Err(Error::InvalidFunction {
                function: self.0.name.to_string(),
                reason: InvalidFunctionReason::InvalidSignature,
            });
        }
        Ok(())
    }

    pub fn result_type(&self) -> DataType {
        self.0.signature.result().to_data_type()
    }
}

pub trait Udf: Send + Sync {
    /// Return an owned column of `rows` values, NULL for inactive lanes.
    /// Report failures in original (zero-based) row coordinates.
    fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef>;

    /// Best-effort pre-wake of an idle worker matching this callable's security context (NU-5).
    #[doc(hidden)]
    fn pre_wake(&self) {}

    /// Intersect branch selection with validity before handing lanes to the provider.
    /// A host with memory accounting may do this inside its own staging reservation.
    #[doc(hidden)]
    fn call_nullable(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
        let active = resolve_active_rows(&batch, |_| Ok(()))?;
        if active.is_empty() {
            return Ok(new_null_array(
                &batch
                    .function
                    .signature
                    .result()
                    .to_data_type()
                    .to_arrow_type(),
                batch.rows,
            ));
        }
        self.call(UdfBatch {
            active: active
                .indices()
                .map_or(ActiveRows::All, ActiveRows::Selected),
            ..batch
        })
    }
}

impl ResolvedUdf {
    pub fn call(
        &self,
        rows: usize,
        arguments: &[ColumnarValue],
        active: ActiveRows<'_>,
    ) -> Result<ArrayRef> {
        let types = self.signature.parameters();
        if arguments.len() != types.len()
            || arguments.iter().zip(types).any(|(arg, ty)| {
                (!matches!(arg, ColumnarValue::Scalar(Value::Null))
                    && arg.data_type() != Some(ty.to_data_type()))
                    || matches!(arg, ColumnarValue::Array(a) if a.len() != rows)
            })
        {
            return Err(Error::InvalidFunction {
                function: self.name.to_string(),
                reason: InvalidFunctionReason::InvalidSignature,
            });
        }
        if let ActiveRows::Selected(indices) = active
            && (indices.last().is_some_and(|&i| i as usize >= rows)
                || indices.windows(2).any(|pair| pair[0] >= pair[1]))
        {
            return Err(Error::InvalidSchema("invalid active UDF rows".into()));
        }
        let result = self.signature.result.to_data_type();
        if rows == 0
            || matches!(active, ActiveRows::Selected([]))
            || arguments
                .iter()
                .any(|arg| matches!(arg, ColumnarValue::Scalar(Value::Null)))
        {
            return Ok(new_null_array(&result.to_arrow_type(), rows));
        }
        let column = self
            .implementation
            .call_nullable(UdfBatch {
                rows,
                function: self,
                arguments,
                active,
            })
            .map_err(|error| match error {
                Error::UdfFailed {
                    reason: UdfFailure::Row(row),
                    ..
                } if row >= rows => Error::UdfFailed {
                    function: self.name.to_string(),
                    reason: UdfFailure::InvalidOutput,
                },
                other => other,
            })?;
        if column.len() != rows || DataType::from_arrow_type(column.data_type()) != Some(result) {
            return Err(Error::UdfFailed {
                function: self.name.to_string(),
                reason: UdfFailure::InvalidOutput,
            });
        }
        Ok(column)
    }
}

/// Active lane selection after intersecting `batch.active` with argument validity (NU-7).
#[doc(hidden)]
pub enum EffectiveRows<'a> {
    All(usize),
    Borrowed(&'a [u32]),
    Filtered(Vec<u32>),
}

impl<'a> EffectiveRows<'a> {
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::All(n) => *n,
            Self::Borrowed(s) => s.len(),
            Self::Filtered(v) => v.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn indices(&self) -> Option<&[u32]> {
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
#[doc(hidden)]
pub fn resolve_active_rows<'a>(
    batch: &'a UdfBatch<'a>,
    reserve: impl FnOnce(usize) -> Result<()>,
) -> Result<EffectiveRows<'a>> {
    if batch.rows == 0 || matches!(batch.active, ActiveRows::Selected([])) {
        return Ok(EffectiveRows::Borrowed(&[]));
    }
    if batch.rows > u32::MAX as usize {
        return Err(Error::InvalidSchema("UDF batch exceeds u32".into()));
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
    reserve(bytes)?;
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
                    super::stop::check()?;
                }
                if is_valid(row) {
                    filtered.push(row as u32);
                }
            }
        }
        ActiveRows::Selected(indices) => {
            for (k, &row) in indices.iter().enumerate() {
                if k % 4096 == 0 {
                    super::stop::check()?;
                }
                if is_valid(row as usize) {
                    filtered.push(row);
                }
            }
        }
    }
    Ok(EffectiveRows::Filtered(filtered))
}

/// Undo one level of Arrow selection or slicing for a reported worker row.
pub(crate) fn map_row(error: Error, original: impl FnOnce(usize) -> usize) -> Error {
    match error {
        Error::UdfFailed {
            function,
            reason: UdfFailure::Row(row),
        } => Error::UdfFailed {
            function,
            reason: UdfFailure::Row(original(row)),
        },
        other => other,
    }
}

/// A strict identity on the first argument, for execution and circuit tests.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod recording {
    use super::*;
    use crate::exec::batch::values_to_arrow_array;
    use std::sync::Mutex;

    pub type RecordedCall = Vec<(usize, Vec<Value>)>;

    #[derive(Default)]
    pub struct Recorder {
        pub calls: Mutex<Vec<RecordedCall>>,
        pub fail_at: Option<usize>,
    }

    pub struct RecordingProvider {
        pub function: ResolvedUdf,
    }

    impl UdfProvider for RecordingProvider {
        fn lookup(&self, name: &str) -> Result<Option<ResolvedUdf>> {
            Ok((name == &*self.function.name).then(|| self.function.clone()))
        }
    }

    impl Udf for Recorder {
        fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef> {
            let mut result = vec![Value::Null; batch.rows];
            let mut lanes = Vec::new();
            let mut record = |row: usize| -> Result<()> {
                let args = batch
                    .arguments
                    .iter()
                    .map(|arg| arg.value_at(row))
                    .collect::<Result<Vec<_>>>()?;
                result[row] = args.first().cloned().unwrap_or(Value::Null);
                lanes.push((row, args));
                Ok(())
            };
            match batch.active {
                ActiveRows::All => (0..batch.rows).try_for_each(record)?,
                ActiveRows::Selected(rows) => {
                    for &row in rows {
                        record(row as usize)?;
                    }
                }
            }
            let failure = self
                .fail_at
                .filter(|&row| lanes.iter().any(|(i, _)| *i == row));
            self.calls.lock().unwrap().push(lanes);
            if let Some(row) = failure {
                return Err(Error::UdfFailed {
                    function: batch.function.name.to_string(),
                    reason: UdfFailure::Row(row),
                });
            }
            values_to_arrow_array(&result, batch.function.signature.result.to_data_type())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::recording::*;
    use super::*;
    use arrow_array::Int64Array;

    #[test]
    fn signatures_count_pointer_entries_and_reject_lists() {
        use DataType::*;
        let mixed = [Int32, VarChar, Bool, VarBytes, Timestamp, UInt64];
        assert_eq!(Signature::new(&mixed, VarBytes).unwrap().entries(), 8);
        assert!(Signature::new(&[Int64; 8], Bool).is_ok());
        assert!(Signature::new(&[Int64; 9], Bool).is_err());
        assert!(Signature::new(&[VarBytes, VarChar, VarBytes, VarChar, Bool], Bool).is_err());
        let list = DataType::list_of(Int32).unwrap();
        assert!(Signature::new(&[list], Bool).is_err());
        assert!(Signature::new(&[], list).is_err());
    }

    #[test]
    fn constants_have_explicit_rows_and_failures_use_original_lanes() {
        let recorder = Arc::new(Recorder {
            fail_at: Some(3),
            ..Default::default()
        });
        let provider = RecordingProvider {
            function: ResolvedUdf {
                id: FunctionId(17),
                name: "record".into(),
                signature: Signature::new(&[DataType::Int64], DataType::Int64).unwrap(),
                immutable: true,
                implementation: recorder.clone(),
            },
        };
        let host: &dyn UdfProvider = &provider;
        assert!(host.lookup("missing").unwrap().is_none());
        let f = host.lookup("record").unwrap().unwrap();
        let args = [ColumnarValue::Scalar(Value::Int64(42))];
        let null = [ColumnarValue::Scalar(Value::Null)];
        assert_eq!(f.call(4, &null, ActiveRows::All).unwrap().null_count(), 4);
        assert!(f.call(0, &args, ActiveRows::All).unwrap().is_empty());
        assert_eq!(
            f.call(4, &args, ActiveRows::Selected(&[]))
                .unwrap()
                .null_count(),
            4
        );
        for bad in [&[0, 4], &[2, 1], &[1, 1]] {
            assert!(f.call(4, &args, ActiveRows::Selected(bad)).is_err());
        }
        assert_eq!(f.call(1, &args, ActiveRows::All).unwrap().len(), 1);
        let sparse = f.call(4, &args, ActiveRows::Selected(&[0, 2])).unwrap();
        assert_eq!(sparse.null_count(), 2);
        let array = [ColumnarValue::Array(Arc::new(Int64Array::from(vec![
            1, 2, 3, 4,
        ])))];
        assert!(matches!(
            f.call(4, &array, ActiveRows::Selected(&[1, 3])),
            Err(Error::UdfFailed {
                reason: UdfFailure::Row(3),
                ..
            })
        ));
        let calls = recorder.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(
            calls[1],
            [(0, vec![Value::Int64(42)]), (2, vec![Value::Int64(42)])]
        );
        assert_eq!(
            calls[2],
            [(1, vec![Value::Int64(2)]), (3, vec![Value::Int64(4)])]
        );
    }
}
