//! Avoid creating partial and global group tables for a singleton frontier
//! expansion. For one input row grouped MIN/MAX are projections, including
//! a NULL argument. The second row switches to the ordinary spillable sink.
use super::agg::{HashAggLocal, HashAggregateSink};
use super::plan::SinkDesc;
use super::spool::SpoolBuffer;
use super::{ExecContext, PipelineSink};
use crate::error::Result;
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::AggKind;
use std::sync::Arc;

pub(super) struct ThinGroup {
    spec: Arc<SinkDesc>,
    output: Arc<SpoolBuffer>,
}

#[derive(Default)]
pub(super) struct Local {
    first: Option<StagedBatch>,
    general: Option<Box<(HashAggregateSink, HashAggLocal)>>,
}

impl ThinGroup {
    pub fn template(desc: &SinkDesc) -> Option<Arc<SinkDesc>> {
        let SinkDesc::HashAggregate { group_by, aggs, .. } = desc else {
            return None;
        };
        if group_by.is_empty()
            || !group_by.iter().all(|e| matches!(e, VecExpr::Column { .. }))
            || !aggs.iter().all(|a| {
                matches!(a.kind, AggKind::Min | AggKind::Max)
                    && a.filter.is_none()
                    && matches!(a.args.as_slice(), [VecExpr::Column { .. }])
            })
        {
            return None;
        }
        Some(Arc::new(desc.clone()))
    }
    pub fn new(spec: Arc<SinkDesc>, output: Arc<SpoolBuffer>) -> Self {
        Self { spec, output }
    }
}

impl PipelineSink for ThinGroup {
    type LocalState = Local;
    fn supports_parallel(&self) -> bool {
        false
    }
    fn init_local(&self, _: &ExecContext<'_>) -> Result<Local> {
        Ok(Local::default())
    }
    fn consume(
        &self,
        mut batch: ExecBatch,
        local: &mut Local,
        ctx: &ExecContext<'_>,
    ) -> Result<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        if local.general.is_none() {
            if local.first.is_none() && batch.num_rows() == 1 && batch.weights.is_none() {
                match StagedBatch::prepare(
                    batch,
                    &ctx.reserve_memory("recursive_singleton"),
                    0,
                    None,
                )? {
                    PrepareStage::Ready { staged, .. } => {
                        local.first = Some(staged);
                        return Ok(true);
                    }
                    PrepareStage::NeedCapacity { batch: b, .. } => batch = b,
                }
            }
            let SinkDesc::HashAggregate {
                group_by,
                group_types,
                aggs,
                output_schema,
                ..
            } = self.spec.as_ref()
            else {
                unreachable!()
            };
            let agg = HashAggregateSink::new(
                group_by.clone(),
                group_types.clone(),
                aggs.clone(),
                output_schema.clone(),
                self.output.clone(),
            );
            let mut state = agg.init_local(ctx)?;
            if let Some(first) = local.first.take() {
                agg.consume(first.into_charged_batch(), &mut state, ctx)?;
            }
            local.general = Some(Box::new((agg, state)));
        }
        let (agg, state) = local.general.as_deref_mut().unwrap();
        agg.consume(batch, state, ctx)
    }
    fn combine(&self, local: Local, ctx: &ExecContext<'_>) -> Result<()> {
        if let Some(general) = local.general {
            let (agg, state) = *general;
            agg.combine(state, ctx)?;
            return agg.finalize(ctx);
        }
        if let Some(first) = local.first {
            let SinkDesc::HashAggregate {
                group_by,
                aggs,
                output_schema,
                ..
            } = self.spec.as_ref()
            else {
                unreachable!()
            };
            let b = first.into_charged_batch();
            let arrays = group_by
                .iter()
                .chain(aggs.iter().map(|a| &a.args[0]))
                .map(|expr| {
                    let VecExpr::Column { index, .. } = expr else {
                        unreachable!()
                    };
                    b.batch.column(*index).clone()
                })
                .collect();
            let projected = arrow_array::RecordBatch::try_new(output_schema.clone(), arrays)?;
            self.output
                .publish_frontier(vec![b.into_projected(projected)]);
        } else {
            self.output.publish_frontier(vec![]);
        }
        Ok(())
    }
    fn finalize(&self, _: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }
}
