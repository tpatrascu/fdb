use super::*;

/// A writer constraint is effective immediately after the catalog update.
/// Trace reclamation may lag while an async view reaches the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViewEventTime {
    pub floor_micros: i64,
    pub effective_commit_ts: u64,
    pub reclaimed_floor_micros: Option<i64>,
    pub sources: Vec<(TableId, u32)>,
    /// Physical row pieces by trace, in operator order (left then right).
    pub trace_rows: Vec<u64>,
    pub trace_mem_bytes: usize,
    pub trace_disk_bytes: u64,
}

impl Database {
    /// Require every future net addition and retraction on the certified base
    /// columns to have event time >= `micros` until this view is dropped.
    /// This also constrains transactions already in progress. The SQL result
    /// and CDC positions are unchanged. Reclamation can be retried at the same floor.
    pub fn advance_view_event_time(&self, name: &str, micros: i64) -> Result<()> {
        let (view, one) = self.use_view(name)?;
        one.finish(
            Self::require_durable(&view, "event-time floors")
                .and_then(|()| self.advance_event_time_of(&view, micros)),
        )
    }

    fn advance_event_time_of(&self, view: &Arc<MaterializedView>, micros: i64) -> Result<()> {
        {
            let _reserve = may_use_reserve();
            let _checkpoint = self.checkpoint_gate.read().unwrap();
            let _commit = self.commit_ddl_gate.write().unwrap();
            let _persist = self.catalog_persist_lock.lock().unwrap();
            if let Some(tid) = self.catalog.read().unwrap().incomplete_drop {
                return Err(Error::RecoveryRequired(RecoveryCause::Table(tid)));
            }
            let id = view.view_id();
            if !self.views.is_registered(view) {
                return Err(Error::SqlPlan(format!("unknown view '{}'", view.name())));
            }
            if view.is_cancelled() || view.has_failed() {
                return Err(Error::SqlPlan("view is not active".into()));
            }
            let sources = view.event_sources(micros)?;
            let cut = self.committed_ts();
            let floor = EventTimeFloor {
                micros,
                cut,
                sources,
            };
            let mut image = self.current_catalog_page()?;
            image.with_mut(|buf| -> Result<()> {
                let mut cat = CatalogData::read_from(buf)?;
                if !cat.views.iter().any(|v| v.view_id == id)
                    || cat
                        .event_time
                        .get(&id)
                        .is_some_and(|f| micros < f.micros || cut < f.cut)
                {
                    return Err(Error::SqlPlan("event-time floor cannot regress".into()));
                }
                for &(table, col) in &floor.sources {
                    if !cat
                        .tables
                        .iter()
                        .find(|t| t.schema.table_id == table)
                        .and_then(|t| t.schema.columns.get(col as usize))
                        .is_some_and(|c| !c.nullable && c.data_type == DataType::Timestamp)
                    {
                        return Err(Error::SqlPlan(
                            "event time must reference a NOT NULL TIMESTAMP".into(),
                        ));
                    }
                }
                cat.event_time.insert(id, floor.clone());
                cat.write_to(buf)?;
                CatalogData::read_from(buf)?;
                Ok(())
            })?;
            let lsn = self.log_catalog_image(&image)?;
            self.catalog.write().unwrap().event_time.insert(id, floor);
            self.install_logged_catalog_image(image, lsn)?;
            self.wal.sync_up_to(lsn)?;
            view.request_reclaim(micros, cut);
        }
        let reclaimed = view.try_reclaim();
        if view.has_reclaim_request() {
            // It failed, or the view has not applied enough commits yet.
            self.view_checkpoints.poke();
        }
        reclaimed
    }

    pub fn view_event_time(&self, name: &str) -> Result<Option<ViewEventTime>> {
        let view = self
            .get_view(name)
            .ok_or_else(|| Error::SqlPlan(format!("unknown view '{name}'")))?;
        let Some(f) = self
            .catalog
            .read()
            .unwrap()
            .event_time
            .get(&view.view_id())
            .cloned()
        else {
            return Ok(None);
        };
        let (reclaimed_floor_micros, trace_rows, trace_mem_bytes, trace_disk_bytes) =
            view.event_stats();
        Ok(Some(ViewEventTime {
            floor_micros: f.micros,
            effective_commit_ts: f.cut,
            reclaimed_floor_micros,
            sources: f.sources,
            trace_rows,
            trace_mem_bytes,
            trace_disk_bytes,
        }))
    }
}
