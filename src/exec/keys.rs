//! A RAM lookup strategy belongs to the build and every one of its probes.
//! Grace routes canonical bytes on both sides with the same PartitionHasher.
//! A typed RAM slot still compares its original integer on collisions. Neither
//! representation supplies index ordering or full-row DISTINCT equality.
use super::VecExpr;
use super::pipeline::plan::{OpDesc, PipelinePlan, SinkDesc, SourceDesc, StreamingStageDesc};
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
        #[cfg(any(test, feature = "test-hooks"))]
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
        let all_ok = plan.stages.iter().all(|s| {
            compatible(&s.stage, id, schema, build_type, &mut seen)
                && match &s.sink {
                    SinkDesc::RecursiveGroup(desc) => desc.members.iter().all(|m| {
                        m.anchor_stages
                            .iter()
                            .all(|a| compatible(a, id, schema, build_type, &mut seen))
                    }),
                    _ => true,
                }
        }) && compatible(&plan.final_stage, id, schema, build_type, &mut seen);
        if all_ok && seen {
            Self::Fixed { build }
        } else {
            Self::Encoded
        }
    }
}

use crate::error::{Error, Result};
use crate::exec::block::EncodedKeys;
use crate::exec::spill::{BloomKeyExtractor, JOIN_NULL_SENTINEL, SortKeyDir, SpineKeySpec};
use crate::exec::vec_expr::{ColumnarValue, SortKeyType};
use crate::index::key::{
    TAG_NON_NULL, TAG_NULL, TAG_NULL_FIRST, encode_row_key_columns, encode_value_ordered,
    prefix_successor,
};
use crate::types::Value;
use arrow_array::RecordBatch;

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
                    let mut slice = key.get(pos..).ok_or_else(invalid)?;
                    let before = slice.len();
                    let ty = DataType::decode(&mut slice).map_err(|_| invalid())?;
                    pos += before - slice.len();
                    if key.get(pos) != Some(&TAG_NON_NULL) {
                        return Err(invalid());
                    }
                    pos += 1;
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

/// Half-open byte key interval `[lo, hi)` (where `hi == None` means `+∞`) plus an optional
/// Bloom-compatible exact prefix when the entire interval lies inside a single indexed prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EncodedKeyRange {
    pub lo: Vec<u8>,
    pub hi: Option<Vec<u8>>,
    pub bloom_prefix: Option<Vec<u8>>,
}

/// Encode half-open byte range bounds `[lo, hi)` for non-NULL order values under `prefix`
/// ordered by `dir` (`prefix || ordered_time || full_row_tie`).
///
/// - `lower`: optional `(val, inclusive)` value-domain lower bound (`>= val` or `> val`).
/// - `upper`: optional `(val, inclusive)` value-domain upper bound (`<= val` or `< val`).
/// - Handles `dir.asc == false` (reversed sort direction), extreme values (`i64::MIN`/`i64::MAX`),
///   empty prefixes (`&[]`), binary prefixes containing `0x00` and `0xFF`, and missing successors
///   explicitly while capping at the non-NULL domain end `prefix || [TAG_NON_NULL + 1]`.
/// - Returns `None` if a bound is `Value::Null` or the resulting byte range is empty.
pub(crate) fn encode_temporal_bounds(
    prefix: &[u8],
    dir: SortKeyDir,
    lower: Option<(&Value, bool)>,
    upper: Option<(&Value, bool)>,
    bloom_compatible: bool,
) -> Option<EncodedKeyRange> {
    if lower.is_some_and(|(v, _)| matches!(v, Value::Null))
        || upper.is_some_and(|(v, _)| matches!(v, Value::Null))
    {
        return None;
    }

    let mut domain_lo = Vec::with_capacity(prefix.len() + 1);
    domain_lo.extend_from_slice(prefix);
    domain_lo.push(TAG_NON_NULL);

    let mut domain_hi = Vec::with_capacity(prefix.len() + 1);
    domain_hi.extend_from_slice(prefix);
    domain_hi.push(TAG_NON_NULL + 1);

    let encode_at = |val: &Value| -> Vec<u8> {
        let mut buf = Vec::with_capacity(prefix.len() + 16);
        buf.extend_from_slice(prefix);
        encode_value_ordered(val, dir.asc, dir.nulls_first, &mut buf);
        buf
    };

    // Map value-domain (lower, upper) to byte-domain (byte_lo_bound, byte_hi_bound).
    let (byte_lo_spec, byte_hi_spec) = if dir.asc {
        (lower, upper)
    } else {
        (upper, lower)
    };

    let mut lo = match byte_lo_spec {
        Some((val, true)) => encode_at(val),
        Some((val, false)) => {
            let encoded = encode_at(val);
            prefix_successor(&encoded)?
        }
        None => domain_lo.clone(),
    };
    if lo < domain_lo {
        lo = domain_lo;
    }

    let raw_hi = match byte_hi_spec {
        Some((val, true)) => {
            let encoded = encode_at(val);
            prefix_successor(&encoded)
        }
        Some((val, false)) => Some(encode_at(val)),
        None => Some(domain_hi.clone()),
    };
    let hi = match raw_hi {
        Some(h) if h < domain_hi => h,
        _ => domain_hi,
    };

    if lo >= hi {
        return None;
    }

    Some(EncodedKeyRange {
        lo,
        hi: Some(hi),
        bloom_prefix: (bloom_compatible && !prefix.is_empty()).then(|| prefix.to_vec()),
    })
}

/// Encode half-open byte range bounds covering exclusively the `NULL` order-key group under
/// `prefix` for sort direction `dir`.
pub(crate) fn encode_temporal_null_range(
    prefix: &[u8],
    dir: SortKeyDir,
    bloom_compatible: bool,
) -> EncodedKeyRange {
    let null_tag = if dir.nulls_first {
        TAG_NULL_FIRST
    } else {
        TAG_NULL
    };
    let mut lo = Vec::with_capacity(prefix.len() + 1);
    lo.extend_from_slice(prefix);
    lo.push(null_tag);
    let mut hi = Vec::with_capacity(prefix.len() + 1);
    hi.extend_from_slice(prefix);
    hi.push(null_tag + 1);
    EncodedKeyRange {
        lo,
        hi: Some(hi),
        bloom_prefix: (bloom_compatible && !prefix.is_empty()).then(|| prefix.to_vec()),
    }
}

/// Encode half-open byte range bounds `[prefix_non_null_lo, upper)` for a predecessor seek
/// (`val <= target` if `inclusive`, `val < target` otherwise) in ascending order under `prefix`.
pub(crate) fn encode_temporal_predecessor_bounds(
    prefix: &[u8],
    dir: SortKeyDir,
    target: &Value,
    inclusive: bool,
    bloom_compatible: bool,
) -> Option<EncodedKeyRange> {
    if dir.asc {
        encode_temporal_bounds(
            prefix,
            dir,
            None,
            Some((target, inclusive)),
            bloom_compatible,
        )
    } else {
        encode_temporal_bounds(
            prefix,
            dir,
            Some((target, inclusive)),
            None,
            bloom_compatible,
        )
    }
}

/// Decode an ordered `TIMESTAMP` (or `INT64`) value encoded at `key[offset..]` with `asc`.
/// Returns `Ok(None)` for `NULL` tags (`TAG_NULL_FIRST` / `TAG_NULL`).
pub(crate) fn decode_ordered_timestamp_at(
    key: &[u8],
    offset: usize,
    asc: bool,
) -> Result<Option<i64>> {
    let tag = *key
        .get(offset)
        .ok_or_else(|| Error::InvalidSchema("truncated temporal key tag".into()))?;
    if tag == TAG_NULL_FIRST || tag == TAG_NULL {
        return Ok(None);
    }
    if tag != TAG_NON_NULL {
        return Err(Error::InvalidSchema(format!(
            "unexpected temporal key tag 0x{tag:02x}"
        )));
    }
    let slice = key
        .get(offset + 1..offset + 9)
        .ok_or_else(|| Error::InvalidSchema("truncated temporal timestamp bytes".into()))?;
    let mut ordered = u64::from_be_bytes(slice.try_into().unwrap());
    if !asc {
        ordered = !ordered;
    }
    Ok(Some((ordered ^ 0x8000_0000_0000_0000) as i64))
}

/// Encode temporal join full keys `join_prefix || ordered_time || full_row_tie` for a batch.
///
/// Keeps join equality normalization (`JoinLayout`) strictly separate from window partition
/// ordering (`OrderedPrefix`). Returns `(kept_row_indices, EncodedKeys)`. When
/// `retain_null_keys == true`, rows with a non-null-safe NULL equality key are retained under
/// `JOIN_NULL_SENTINEL` (used by left-preserving ASOF joins); otherwise they are omitted.
pub(crate) fn encode_temporal_join_keys(
    batch: &RecordBatch,
    layout: JoinLayout<'_>,
    eq_key_cols: &[ColumnarValue],
    time_col: &ColumnarValue,
    time_dir: SortKeyDir,
    retain_null_keys: bool,
) -> Result<(Vec<u32>, EncodedKeys)> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok((Vec::new(), EncodedKeys::new()));
    }
    let row_ties = encode_row_key_columns(batch)?;
    let mut kept = Vec::with_capacity(n);
    let mut keys = EncodedKeys::new();
    let mut buf = Vec::with_capacity(64);
    for (row, tie) in row_ties.iter().enumerate().take(n) {
        buf.clear();
        let has_eq = layout.encode(eq_key_cols, row, &mut buf, None)?;
        if !has_eq {
            if !retain_null_keys {
                continue;
            }
            buf.clear();
            buf.push(JOIN_NULL_SENTINEL);
        }
        let tv = time_col.value_at(row)?;
        encode_value_ordered(&tv, time_dir.asc, time_dir.nulls_first, &mut buf);
        buf.extend_from_slice(tie);
        keys.push_key(&buf)?;
        kept.push(row as u32);
    }
    Ok((kept, keys))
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

#[test]
fn temporal_key_bounds_cover_directions_extremes_nulls_and_binary_prefixes() {
    use arrow_array::builder::BinaryViewBuilder;
    use arrow_array::{Int64Array, TimestampMicrosecondArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use std::sync::Arc;

    let prefixes: &[&[u8]] = &[b"", b"\x00", b"\xff", b"\x00\xff\x00", b"\xff\xff\xff"];
    let timestamps = [
        i64::MIN,
        i64::MIN + 1,
        -1_000,
        0,
        1_000,
        i64::MAX - 1,
        i64::MAX,
    ];

    for &pfx in prefixes {
        for &asc in &[true, false] {
            for &nulls_first in &[true, false] {
                let dir = SortKeyDir { asc, nulls_first };
                // Encode sample keys: non-NULL timestamps + NULL + adjacent suffix bytes.
                let mut non_null_keys = Vec::new();
                for &ts in &timestamps {
                    for tie in [0u8, 0x7f, 0xff] {
                        let mut k = pfx.to_vec();
                        encode_value_ordered(&Value::Timestamp(ts), asc, nulls_first, &mut k);
                        k.push(tie);
                        assert_eq!(
                            decode_ordered_timestamp_at(&k, pfx.len(), asc).unwrap(),
                            Some(ts)
                        );
                        non_null_keys.push((ts, k));
                    }
                }
                let mut null_key = pfx.to_vec();
                encode_value_ordered(&Value::Null, asc, nulls_first, &mut null_key);
                null_key.push(0x42);
                assert_eq!(
                    decode_ordered_timestamp_at(&null_key, pfx.len(), asc).unwrap(),
                    None
                );

                // NULL range matches only the NULL key.
                let nr = encode_temporal_null_range(pfx, dir, true);
                assert!(null_key.as_slice() >= nr.lo.as_slice());
                assert!(nr.hi.as_deref().is_none_or(|h| null_key.as_slice() < h));
                for (_, k) in &non_null_keys {
                    let in_nr = k.as_slice() >= nr.lo.as_slice()
                        && nr.hi.as_deref().is_none_or(|h| k.as_slice() < h);
                    assert!(!in_nr);
                }

                // Every endpoint combination matches the exact value predicate and excludes NULLs.
                let opt_bounds: Vec<Option<(Value, bool)>> = [None]
                    .into_iter()
                    .chain(timestamps.iter().flat_map(|&t| {
                        [
                            Some((Value::Timestamp(t), true)),
                            Some((Value::Timestamp(t), false)),
                        ]
                    }))
                    .collect();
                for lo in &opt_bounds {
                    for hi in &opt_bounds {
                        let r = encode_temporal_bounds(
                            pfx,
                            dir,
                            lo.as_ref().map(|(v, inc)| (v, *inc)),
                            hi.as_ref().map(|(v, inc)| (v, *inc)),
                            true,
                        );
                        for &(ts, ref k) in &non_null_keys {
                            let want_lo = match lo {
                                None => true,
                                Some((Value::Timestamp(v), true)) => ts >= *v,
                                Some((Value::Timestamp(v), false)) => ts > *v,
                                _ => unreachable!(),
                            };
                            let want_hi = match hi {
                                None => true,
                                Some((Value::Timestamp(v), true)) => ts <= *v,
                                Some((Value::Timestamp(v), false)) => ts < *v,
                                _ => unreachable!(),
                            };
                            let want = want_lo && want_hi;
                            let got = r.as_ref().is_some_and(|rng| {
                                k.as_slice() >= rng.lo.as_slice()
                                    && rng.hi.as_deref().is_none_or(|h| k.as_slice() < h)
                            });
                            assert_eq!(
                                got, want,
                                "pfx={pfx:?} dir={dir:?} lo={lo:?} hi={hi:?} ts={ts}"
                            );
                        }
                        if let Some(rng) = &r {
                            assert_eq!(
                                rng.bloom_prefix.as_deref(),
                                (!pfx.is_empty()).then_some(pfx)
                            );
                            let null_in = null_key.as_slice() >= rng.lo.as_slice()
                                && rng.hi.as_deref().is_none_or(|h| null_key.as_slice() < h);
                            assert!(!null_in, "non-NULL temporal bounds must never match NULL");
                        }
                    }
                }

                // NULL endpoint always returns None.
                assert!(
                    encode_temporal_bounds(pfx, dir, Some((&Value::Null, true)), None, true)
                        .is_none()
                );
                assert!(
                    encode_temporal_bounds(pfx, dir, None, Some((&Value::Null, false)), true)
                        .is_none()
                );

                // Predecessor bounds cover <= target (ASC) or >= target (DESC).
                for &t in &timestamps {
                    for &inc in &[true, false] {
                        let pr = encode_temporal_predecessor_bounds(
                            pfx,
                            dir,
                            &Value::Timestamp(t),
                            inc,
                            true,
                        );
                        for &(ts, ref k) in &non_null_keys {
                            let want = match (asc, inc) {
                                (true, true) => ts <= t,
                                (true, false) => ts < t,
                                (false, true) => ts >= t,
                                (false, false) => ts > t,
                            };
                            let got = pr.as_ref().is_some_and(|rng| {
                                k.as_slice() >= rng.lo.as_slice()
                                    && rng.hi.as_deref().is_none_or(|h| k.as_slice() < h)
                            });
                            assert_eq!(got, want);
                        }
                    }
                }
            }
        }
    }

    // Exercise `encode_temporal_join_keys` with both `retain_null_keys = false` and `true`.
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", ArrowDataType::BinaryView, true),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            true,
        ),
        Field::new("id", ArrowDataType::Int64, false),
    ]));
    let mut kb = BinaryViewBuilder::new();
    kb.append_value(b"\x00\xff");
    kb.append_null();
    kb.append_value(b"\xff");
    let ts_arr = Arc::new(TimestampMicrosecondArray::from(vec![
        Some(10),
        Some(20),
        None,
    ]));
    let id_arr = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let k_arr = Arc::new(kb.finish());
    let rb = RecordBatch::try_new(
        schema,
        vec![Arc::clone(&k_arr) as _, Arc::clone(&ts_arr) as _, id_arr],
    )
    .unwrap();
    let eq_cols = [ColumnarValue::Array(k_arr)];
    let time_col = ColumnarValue::Array(ts_arr);
    let layout = JoinLayout::spine(1, &[false], Some(&[DataType::VarBytes])).unwrap();
    let (kept_drop, keys_drop) =
        encode_temporal_join_keys(&rb, layout, &eq_cols, &time_col, SortKeyDir::asc(), false)
            .unwrap();
    assert_eq!(kept_drop, vec![0, 2]);
    assert_eq!(keys_drop.len(), 2);
    let (kept_retain, keys_retain) =
        encode_temporal_join_keys(&rb, layout, &eq_cols, &time_col, SortKeyDir::asc(), true)
            .unwrap();
    assert_eq!(kept_retain, vec![0, 1, 2]);
    assert_eq!(keys_retain.len(), 3);
    assert_eq!(keys_retain.key_at(1)[0], JOIN_NULL_SENTINEL);
}
