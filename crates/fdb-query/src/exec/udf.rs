//! Host-provided scalar functions. A logical batch can span several worker
//! calls. Neither workers nor storage are required by this interface.

use std::sync::Arc;

use arrow_array::{ArrayRef, new_null_array};

use super::ColumnarValue;
use crate::error::{Error, InvalidFunctionReason, Result, UdfFailure};
use crate::types::{DataType, ScalarType, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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

/// The caller has already excluded inactive branches and rows with NULL
/// arguments. Read only active lanes. Constants broadcast to all `rows`,
/// including when there are no array arguments. Types are in `function.signature`.
pub struct UdfBatch<'a> {
    pub rows: usize,
    pub function: &'a ResolvedUdf,
    pub arguments: &'a [ColumnarValue],
    pub active: ActiveRows<'a>,
}

pub trait Udf: Send + Sync {
    /// Return an owned column of `rows` values, NULL for inactive lanes.
    /// Report failures in original (zero-based) row coordinates.
    fn call(&self, batch: UdfBatch<'_>) -> Result<ArrayRef>;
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
        let column = self.implementation.call(UdfBatch {
            rows,
            function: self,
            arguments,
            active,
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
