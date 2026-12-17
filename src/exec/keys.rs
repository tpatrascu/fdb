//! A RAM lookup strategy belongs to the build and every one of its probes.
//! Grace always uses the canonical key representation on both sides.
use super::VecExpr;
use super::pipeline::plan::{OpDesc, PipelinePlan, SourceDesc, StreamingStageDesc};
use crate::sql::binder::JoinKind;
use crate::types::DataType;
use arrow_schema::{DataType as ArrowType, SchemaRef};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinKeys {
    Encoded,
    Int64 { build: usize },
}

pub(crate) fn direct_i64(keys: &[VecExpr]) -> Option<usize> {
    match keys {
        [
            VecExpr::Column {
                index,
                data_type: DataType::Int64,
                ..
            },
        ] => Some(*index),
        _ => None,
    }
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
        let Some(build) = direct_i64(keys) else {
            return Self::Encoded;
        };
        if null_safe != [false]
            || !schema
                .fields()
                .get(build)
                .is_some_and(|f| f.data_type() == &ArrowType::Int64)
        {
            return Self::Encoded;
        }

        fn compatible(
            stage: &StreamingStageDesc,
            id: usize,
            right: &SchemaRef,
            seen: &mut bool,
        ) -> bool {
            if let SourceDesc::Concat { branches } = &stage.source
                && !branches.iter().all(|b| compatible(b, id, right, seen))
            {
                return false;
            }
            for op in &stage.ops {
                if let OpDesc::HashJoinProbe {
                    join_id,
                    kind,
                    left_keys,
                    combined_schema,
                    ..
                } = op
                    && *join_id == id
                {
                    *seen = true;
                    let Some(i) = direct_i64(left_keys) else {
                        return false;
                    };
                    let Some(width) = combined_schema
                        .fields()
                        .len()
                        .checked_sub(right.fields().len())
                    else {
                        return false;
                    };
                    if !matches!(kind, JoinKind::Inner)
                        || i >= width
                        || combined_schema.field(i).data_type() != &ArrowType::Int64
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
            .all(|s| compatible(s, id, schema, &mut seen))
            && seen
        {
            Self::Int64 { build }
        } else {
            Self::Encoded
        }
    }
}
