//! A RAM lookup strategy belongs to the build and every one of its probes.
//! Grace routes canonical bytes on both sides with the same PartitionHasher.
//! A typed RAM slot still compares its original integer on collisions. Neither
//! representation supplies index ordering or full-row DISTINCT equality.
use super::VecExpr;
use super::pipeline::plan::{OpDesc, PipelinePlan, SourceDesc, StreamingStageDesc};
use crate::types::DataType;
use arrow_schema::{DataType as ArrowType, SchemaRef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinKeys {
    Encoded,
    /// One Int32, Int64 or UInt64 build column, compared as integers.
    Fixed {
        build: usize,
    },
}

/// The slot of a key that is one plain Int32, Int64 or UInt64 column.
pub(crate) fn direct_fixed(keys: &[VecExpr]) -> Option<usize> {
    match keys {
        [
            VecExpr::Column {
                index,
                data_type: DataType::Int32 | DataType::Int64 | DataType::UInt64,
                ..
            },
        ] => Some(*index),
        _ => None,
    }
}

/// Whether 64-bit widening of these column types preserves SQL equality between them.
fn same_fixed_class(a: &ArrowType, b: &ArrowType) -> bool {
    let signed = |ty: &ArrowType| matches!(ty, ArrowType::Int32 | ArrowType::Int64);
    (signed(a) && signed(b)) || (a == &ArrowType::UInt64 && b == &ArrowType::UInt64)
}

impl JoinKeys {
    pub(crate) fn choose(
        plan: &PipelinePlan,
        id: usize,
        schema: &SchemaRef,
        keys: &[VecExpr],
        null_safe: &[bool],
    ) -> Self {
        #[cfg(test)]
        if super::profile::reference() {
            return Self::Encoded;
        }
        let Some(build) = direct_fixed(keys) else {
            return Self::Encoded;
        };
        let Some(build_type) = schema.fields().get(build).map(|f| f.data_type()) else {
            return Self::Encoded;
        };
        if null_safe != [false] || !same_fixed_class(build_type, build_type) {
            return Self::Encoded;
        }

        fn compatible(
            stage: &StreamingStageDesc,
            id: usize,
            right: &SchemaRef,
            build_type: &ArrowType,
            seen: &mut bool,
        ) -> bool {
            if let SourceDesc::Concat { branches } = &stage.source
                && !branches
                    .iter()
                    .all(|b| compatible(b, id, right, build_type, seen))
            {
                return false;
            }
            for op in &stage.ops {
                if let OpDesc::HashJoinProbe {
                    join_id,
                    left_keys,
                    combined_schema,
                    ..
                } = op
                    && *join_id == id
                {
                    *seen = true;
                    let Some(i) = direct_fixed(left_keys) else {
                        return false;
                    };
                    let Some(width) = combined_schema
                        .fields()
                        .len()
                        .checked_sub(right.fields().len())
                    else {
                        return false;
                    };
                    if i >= width
                        || !same_fixed_class(combined_schema.field(i).data_type(), build_type)
                        || combined_schema.fields()[width..]
                            .iter()
                            .zip(right.fields())
                            .any(|(a, b)| a.data_type() != b.data_type())
                    {
                        return false;
                    }
                }
            }
            true
        }
        let mut seen = false;
        if plan
            .stages
            .iter()
            .map(|s| &s.stage)
            .chain([&plan.final_stage])
            .all(|s| compatible(s, id, schema, build_type, &mut seen))
            && seen
        {
            Self::Fixed { build }
        } else {
            Self::Encoded
        }
    }
}

use crate::error::{Error, Result};
use crate::exec::spill::{BloomKeyExtractor, SortKeyDir, SpineKeySpec};
use crate::exec::vec_expr::SortKeyType;
use crate::index::key::{TAG_NON_NULL, TAG_NULL_FIRST};

/// Prefix of the canonical sort bytes, excluding all order and full-row
/// tie columns. A GROUP BY coerces to its output types and uses NULLS LAST.
/// PARTITION BY uses NULLS FIRST and preserves runtime family identity.
#[derive(Clone)]
pub(crate) struct OrderedPrefix {
    bloom: BloomKeyExtractor,
    dirs: Vec<SortKeyDir>,
    dynamic: Vec<SortKeyType>,
}

impl OrderedPrefix {
    fn fixed(types: impl Iterator<Item = DataType>, dir: SortKeyDir) -> Self {
        let cols = types.map(|t| (t, dir)).collect::<Vec<_>>();
        let dirs = vec![dir; cols.len()];
        let bloom = if cols.is_empty() {
            BloomKeyExtractor::FullKey
        } else {
            BloomKeyExtractor::SortPrefix(cols)
        };
        Self {
            bloom,
            dirs,
            dynamic: Vec::new(),
        }
    }

    pub(crate) fn group(types: &[DataType]) -> Self {
        Self::fixed(types.iter().copied(), SortKeyDir::asc())
    }

    pub(crate) fn partition(exprs: &[VecExpr], params: &[crate::types::Value]) -> Self {
        let dir = SortKeyDir {
            asc: true,
            nulls_first: true,
        };
        if let Some(types) = exprs
            .iter()
            .map(VecExpr::runtime_type)
            .collect::<Option<Vec<_>>>()
        {
            return Self::fixed(types.into_iter(), dir);
        }
        Self {
            bloom: BloomKeyExtractor::FullKey,
            dirs: vec![dir; exprs.len()],
            dynamic: exprs.iter().map(|e| e.sort_key_type(params)).collect(),
        }
    }

    pub(crate) fn spine(&self, tail: impl IntoIterator<Item = SortKeyDir>) -> SpineKeySpec {
        SpineKeySpec::External {
            sort_dirs: self.dirs.iter().copied().chain(tail).collect(),
            bloom_extractor: self.bloom.clone(),
        }
    }

    pub(crate) fn extract<'a>(&self, key: &'a [u8]) -> Result<&'a [u8]> {
        if self.dirs.is_empty() {
            return Ok(&[]);
        }
        if self.dynamic.is_empty() {
            return self.bloom.extract_prefix(key);
        }
        let invalid = || Error::InvalidSchema("invalid dynamic partition key".into());
        let mut pos = 0;
        for kind in &self.dynamic {
            let tag = *key.get(pos).ok_or_else(invalid)?;
            pos += 1;
            if tag == TAG_NULL_FIRST {
                continue;
            }
            if tag != TAG_NON_NULL {
                return Err(invalid());
            }
            let ty = match kind {
                SortKeyType::Null => return Err(invalid()),
                SortKeyType::Fixed(ty) => *ty,
                SortKeyType::LosslessNumeric(_) => {
                    // Ordered Float64 and the two-byte integer residual.
                    pos += 10;
                    if pos > key.len() {
                        return Err(invalid());
                    }
                    continue;
                }
                SortKeyType::Numeric | SortKeyType::Unknown => {
                    let ty = DataType::from_u8(*key.get(pos).ok_or_else(invalid)?)?;
                    if key.get(pos + 1) != Some(&TAG_NON_NULL) {
                        return Err(invalid());
                    }
                    pos += 2;
                    ty
                }
            };
            pos = crate::exec::spill::run_file::scan_ordered_payload(key, pos, ty, true)?;
        }
        Ok(&key[..pos])
    }
}

/// Equality is SQL numeric identity plus a per-component NULL policy.
/// Grace uses the same canonical representation at every radix depth.
/// Untyped spine prefixes also carry the type of non-numeric components
/// because their length cannot be recovered from a fixed schema.
#[derive(Clone, Copy)]
pub(crate) struct JoinLayout<'a> {
    pub null_safe: &'a [bool],
    pub tagged: bool,
}

impl<'a> JoinLayout<'a> {
    pub(crate) fn canonical(null_safe: &'a [bool]) -> Self {
        Self {
            null_safe,
            tagged: false,
        }
    }

    pub(crate) fn spine(
        arity: usize,
        null_safe: &'a [bool],
        types: Option<&[DataType]>,
    ) -> Result<Self> {
        if arity != null_safe.len() || types.is_some_and(|t| t.len() != arity) {
            return Err(Error::InvalidSchema(
                "join key policy arity mismatch".into(),
            ));
        }
        Ok(Self {
            null_safe,
            tagged: types.is_none(),
        })
    }
}

#[test]
fn ordered_prefix_stops_before_descending_order_and_full_row_ties() {
    use crate::index::key::encode_value_ordered;
    use crate::types::Value;
    let prefix = OrderedPrefix::group(&[DataType::VarChar, DataType::Int64]);
    let mut key = Vec::new();
    encode_value_ordered(&Value::VarChar("a\0b".into()), true, false, &mut key);
    encode_value_ordered(&Value::Null, true, false, &mut key);
    let len = key.len();
    encode_value_ordered(&Value::Int64(-4), false, true, &mut key);
    encode_value_ordered(&Value::VarChar("tie".into()), true, false, &mut key);
    assert_eq!(prefix.extract(&key).unwrap(), &key[..len]);
    assert!(prefix.extract(&key[..len - 1]).is_err());
    assert_eq!(OrderedPrefix::group(&[]).extract(&key).unwrap(), b"");
}
