//! Durable external scopes. Predicate programs are process-local and never enter the log.
use super::{CdcBatch, CdcLog, CdcSlot};
use crate::exec::spill::{
    MemoryManager, ReservationKind, exec_batch_memory_bytes,
    run_file::{batch_reservation_overhead, retain_shared_batch_reservation},
};
use crate::exec::{batch::ExecBatch, vec_expr::VecExpr};
use crate::{Database, Error, OwnedTransaction, Result, RowId, TableId, TableSchema};
use arrow_array::{Int64Array, UInt32Array};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcSubscription {
    AllTables,
    Tables(Vec<CdcTableSubscription>),
    View {
        view_id: crate::ViewId,
        predicate: Option<String>,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcTableSubscription {
    pub table_id: TableId,
    pub predicate: Option<String>,
}
impl CdcSubscription {
    pub fn tables(ids: impl IntoIterator<Item = TableId>) -> Self {
        Self::Tables(
            ids.into_iter()
                .map(|table_id| CdcTableSubscription {
                    table_id,
                    predicate: None,
                })
                .collect(),
        )
    }

    pub(crate) fn prepare(mut self, db: &Database, name: &str) -> Result<(CdcSlot, Predicates)> {
        if matches!(self, Self::View { .. }) {
            return Err(Error::CdcInvalidSubscription(
                "use view slot enrollment".into(),
            ));
        }
        let mut schemas = Vec::new();
        if let Self::Tables(tables) = &mut self {
            tables.sort_by_key(|t| t.table_id);
            if tables.is_empty() || tables.windows(2).any(|w| w[0].table_id == w[1].table_id) {
                return Err(Error::CdcInvalidSubscription(
                    "expected nonempty unique table IDs".into(),
                ));
            }
            for t in tables {
                if t.table_id.is_temp() {
                    return Err(Error::CdcInvalidSubscription(
                        "temporary tables cannot be subscribed".into(),
                    ));
                }
                schemas.push(db.table_schema(t.table_id)?);
                db.check_complete_table(t.table_id)?;
            }
        }
        let slot = CdcSlot {
            name: name.into(),
            generation: 0,
            acked_commit_ts: 0,
            bootstrap_pending: false,
            subscription: self,
            view_epoch: None,
            expired_at: None,
            definition: Vec::new(),
            schemas,
        };
        let predicates =
            crate::stack::preparing(db.memory_manager(), || Predicates::compile(&slot))?;
        Ok((slot, predicates))
    }
}
// Every extra column consumes one version. Other version steps may be renames.
fn compatible_width(schema: &TableSchema, version: u32, width: usize) -> bool {
    let base = schema.columns.len();
    if version >= schema.version {
        width >= base && width - base <= (version - schema.version) as usize
    } else {
        width <= base && base - width <= (schema.version - version) as usize
    }
}

impl TableSchema {
    pub(crate) fn check_prefix(&self, current: &TableSchema) -> Result<()> {
        // A table rename increments the schema version without adding a column.
        // Slots bind immutable IDs and the column prefix, never the relation name.
        if self.table_id != current.table_id
            || current.columns.len() < self.columns.len()
            || !compatible_width(self, current.version, current.columns.len())
            || current.version < self.version
            || (current.name != self.name
                && (current.version - self.version) as usize
                    == current.columns.len() - self.columns.len())
            || self.columns.iter().zip(&current.columns).any(|(a, b)| {
                let mut left = Vec::new();
                let mut right = Vec::new();
                a.encode(&mut left);
                b.encode(&mut right);
                left != right
            })
        {
            return Err(Error::CdcInvalidSubscription(format!(
                "incompatible binding for {:?}",
                self.table_id
            )));
        }
        Ok(())
    }
}

impl CdcSlot {
    pub(crate) fn view_id(&self) -> Option<crate::ViewId> {
        match self.subscription {
            CdcSubscription::View { view_id, .. } => Some(view_id),
            _ => None,
        }
    }

    pub(crate) fn verify_schema(&self, db: &Database) -> Result<()> {
        for s in &self.schemas {
            if db.table_schema_version(s.table_id)? != s.version {
                return Err(Error::CdcInvalidSubscription(
                    "schema changed during enrollment, retry".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum CdcReadEvent {
    Batch(CdcBatch),
    Progress { through_commit_ts: u64 },
}

struct BoundPredicate {
    schema: TableSchema,
    expr: VecExpr,
    /// Leading columns of `schema` the expression reads.
    operands: usize,
}

pub(crate) struct Predicates(HashMap<TableId, BoundPredicate>);
impl Predicates {
    pub(crate) fn compile(slot: &CdcSlot) -> Result<Self> {
        let mut map = HashMap::new();
        let view;
        let tables = match &slot.subscription {
            CdcSubscription::AllTables => return Ok(Self(map)),
            CdcSubscription::View { view_id, predicate } => {
                view = [CdcTableSubscription {
                    table_id: TableId(view_id.0),
                    predicate: predicate.clone(),
                }];
                &view[..]
            }
            CdcSubscription::Tables(tables) => tables.as_slice(),
        };
        {
            for (table, schema) in tables.iter().zip(&slot.schemas) {
                if let Some(sql) = &table.predicate {
                    if sql.trim().is_empty() || sql.len() > super::manifest::MAX_PREDICATE_LEN {
                        return Err(Error::CdcInvalidSubscription(
                            "empty or oversized predicate".into(),
                        ));
                    }
                    let (expr, operands) = crate::sql::binder::bind_cdc_predicate(schema, sql)
                        .map_err(|e| {
                            e.explained(|e| {
                                Error::CdcInvalidSubscription(format!(
                                    "table {:?}: {e}",
                                    schema.table_id
                                ))
                            })
                        })?;
                    map.insert(
                        table.table_id,
                        BoundPredicate {
                            schema: schema.clone(),
                            expr,
                            operands,
                        },
                    );
                }
            }
        }
        Ok(Self(map))
    }

    /// Like [`Self::select`], for a batch that can share buffers with others. If the predicate is
    /// true for all of its rows, those can still belong to rows that the slot does not have.
    pub(crate) fn select_from_snapshot(
        &self,
        table: TableId,
        version: u32,
        input: &ExecBatch,
        memory: &Arc<MemoryManager>,
    ) -> Result<Option<ExecBatch>> {
        match self.select(table, version, input, memory)? {
            Some(all) if all.num_rows() == input.num_rows() && self.0.contains_key(&table) => {
                Ok(Some(all.detached()?))
            }
            selected => Ok(selected),
        }
    }

    /// The input already has a decode or scan reservation. A partial selection must
    /// detach even a contiguous range because consumers can inspect Arrow backings.
    pub(crate) fn select(
        &self,
        table: TableId,
        version: u32,
        input: &ExecBatch,
        memory: &Arc<MemoryManager>,
    ) -> Result<Option<ExecBatch>> {
        let Some(BoundPredicate {
            schema,
            expr,
            operands,
        }) = self.0.get(&table)
        else {
            return Ok(Some(input.clone()));
        };
        let n = input.num_rows();
        let mut scratch = memory.reserve_with_kind("cdc_predicate", ReservationKind::ViewCdc, None);
        scratch.try_grow(n.saturating_mul(16).saturating_add(512))?;
        let width = input.num_columns();
        if version == 0
            || !compatible_width(schema, version, width)
            || schema
                .columns
                .iter()
                .zip(input.batch.schema_ref().fields())
                .any(|(c, f)| &c.data_type.to_arrow_type() != f.data_type())
        {
            return Err(Error::CdcInvalidSubscription(format!(
                "incompatible schema for {table:?} at version {version}"
            )));
        }
        let normalized;
        // Frames that predate a column get its default, but only if the predicate reads it.
        let batch = if width < *operands {
            let mut recorded = schema.clone();
            recorded.columns.truncate(width);
            recorded.version = version;
            let mut target = schema.clone();
            target.columns.truncate(*operands);
            for c in &target.columns[width..] {
                let payload = match &c.default {
                    Some(crate::Value::VarChar(v)) => v.len(),
                    Some(crate::Value::VarBytes(v)) => v.len(),
                    Some(v @ crate::Value::List { .. }) => crate::types::value_heap_bytes(v),
                    _ => 0,
                };
                scratch.try_grow(n.saturating_mul(16 + payload).saturating_add(256))?;
            }
            normalized =
                super::codec::normalize_delta_to_schema(input.clone(), &recorded, &target)?;
            &normalized.batch
        } else {
            &input.batch
        };
        let mask = crate::stack::preparing(memory, || expr.eval_bool_mask(batch, &[]))?;
        if mask.true_count() == 0 {
            return Ok(None);
        }
        if mask.true_count() == n {
            return Ok(Some(input.clone()));
        }
        let mut output = memory.reserve_with_kind("cdc_selected", ReservationKind::ViewCdc, None);
        let overhead = batch_reservation_overhead(width, true);
        output.try_grow(
            input
                .exact_detached_peak_bytes(0, n)
                .saturating_add(overhead),
        )?;
        let indices = UInt32Array::from_iter_values(mask.values().set_indices().map(|i| i as u32));
        let out = input.take_detached(&indices)?;
        let retained = exec_batch_memory_bytes(&out).saturating_add(overhead);
        if retained > output.reserved() {
            output.try_grow(retained - output.reserved())?;
        } else {
            output.shrink(output.reserved() - retained);
        }
        Ok(Some(retain_shared_batch_reservation(
            out,
            Arc::new(output),
        )?))
    }
}

/// Frozen read-only bootstrap. Dropping this releases the read transaction but
/// leaves the durable generation pending until explicitly removed.
pub struct CdcSnapshot {
    pub(crate) txn: OwnedTransaction,
    pub(crate) tables: Vec<TableSchema>,
    pub(crate) primary_keys: Vec<Vec<usize>>,
    pub(crate) predicates: Predicates,
    pub(crate) log: Arc<CdcLog>,
    pub(crate) memory: Arc<MemoryManager>,
    pub(crate) slot: CdcSlot,
}
pub struct CdcBootstrap {
    pub(crate) log: Arc<CdcLog>,
    pub(crate) slot: CdcSlot,
}
impl CdcBootstrap {
    /// Call only after durably installing the complete snapshot at the destination.
    pub fn complete(self) -> Result<()> {
        self.log.complete_bootstrap(&self.slot)
    }
}
impl CdcSnapshot {
    pub fn read_ts(&self) -> u64 {
        self.slot.acked_commit_ts
    }
    pub fn schemas(&self) -> &[TableSchema] {
        &self.tables
    }
    /// The ordinals of each table's primary key columns in key order, in schemas() order. Empty
    /// for a table without a primary key.
    pub fn primary_keys(&self) -> &[Vec<usize>] {
        &self.primary_keys
    }
    /// Visit every table in schemas() order. Empty tables produce no row callbacks.
    pub fn scan(
        self,
        mut on_batch: impl FnMut(TableId, ExecBatch) -> Result<()>,
    ) -> Result<CdcBootstrap> {
        for table in &self.tables {
            self.log.check_slot(&self.slot)?;
            let projection: Vec<_> = (0..table.columns.len()).collect();
            self.txn.scan_arrow_streaming(
                table.table_id,
                RowId(0)..RowId(u64::MAX),
                Some(&projection),
                false,
                |visible| {
                    let mut res = self.memory.reserve_with_kind(
                        "cdc_snapshot",
                        ReservationKind::ViewCdc,
                        None,
                    );
                    let rb = visible.into_record_batch();
                    let n = rb.num_rows();
                    res.try_grow(
                        rb.get_array_memory_size()
                            .saturating_add(n * 8)
                            .saturating_add(batch_reservation_overhead(rb.num_columns(), true)),
                    )?;
                    let input = ExecBatch::with_weights(rb, Int64Array::from_value(1, n))?;
                    let input = retain_shared_batch_reservation(input, Arc::new(res))?;
                    if let Some(out) = self.predicates.select_from_snapshot(
                        table.table_id,
                        table.version,
                        &input,
                        &self.memory,
                    )? {
                        self.log.check_slot(&self.slot)?;
                        on_batch(table.table_id, out)?;
                    }
                    Ok(true)
                },
            )?;
        }
        self.txn.finish_readonly()?;
        self.log.check_slot(&self.slot)?;
        Ok(CdcBootstrap {
            log: self.log,
            slot: self.slot,
        })
    }
}
