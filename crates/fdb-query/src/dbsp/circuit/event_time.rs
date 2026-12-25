//! Certification and reclamation are deliberately separate. A floor only
//! applies to auxiliary traces with a direct, immutable timestamp lineage.
use super::linear::ScanColSource;
use super::*;
use crate::dbsp::ops::StateSlots;
use crate::exec::pipeline::join::TemporalJoinMode;

fn ineligible() -> Error {
    Error::SqlPlan("event-time reclamation requires a safe temporal join or finite RANGE over direct NOT NULL timestamp sources".into())
}

impl DbspCircuit {
    fn source_time(&self, mut input: StreamId, time: &VecExpr) -> Result<(TableId, u32)> {
        let VecExpr::Column {
            index,
            data_type: DataType::Timestamp,
            ..
        } = time
        else {
            return Err(ineligible());
        };
        let mut i = *index;
        loop {
            match &self.ops[input.0] {
                CircuitOp::Scan { table_id, cols, .. } => {
                    let Some(ScanColSource::User {
                        col_idx,
                        data_type: DataType::Timestamp,
                        ..
                    }) = cols.get(i)
                    else {
                        return Err(ineligible());
                    };
                    return Ok((*table_id, *col_idx as u32));
                }
                CircuitOp::Project {
                    input: next, exprs, ..
                } => {
                    let Some(VecExpr::Column { index, .. }) = exprs.get(i) else {
                        return Err(ineligible());
                    };
                    i = *index;
                    input = *next;
                }
                CircuitOp::Filter { input: next, .. } => input = *next,
                _ => return Err(ineligible()),
            }
        }
    }

    #[doc(hidden)]
    pub fn event_sources(&self, floor: i64) -> Result<Vec<(TableId, u32)>> {
        let mut sources = Vec::new();
        for node in &self.ops {
            match node {
                CircuitOp::BilinearJoin { left, right, op } => {
                    let spec = op.temporal.as_ref().ok_or_else(ineligible)?;
                    if let TemporalJoinMode::Band(b) = spec.mode
                        && (b.has_ts_diff
                            || b.left_max_safe != i64::MAX
                            || b.left_min_safe > floor
                            || b.right_min_safe != i64::MIN
                            || b.right_max_safe != i64::MAX
                            || b.upper_offset > 0
                            || b.lower_offset > 0)
                    {
                        return Err(ineligible());
                    }
                    sources.push(self.source_time(*left, &spec.left)?);
                    sources.push(self.source_time(*right, &spec.right)?);
                }
                CircuitOp::Window { input, op } => {
                    op.influence().ok_or_else(ineligible)?;
                    sources.push(self.source_time(*input, &op.order_by[0].expr)?);
                }
                CircuitOp::FixedPoint { .. } | CircuitOp::ViewScan { .. } => {
                    return Err(ineligible());
                }
                _ => {}
            }
        }
        if sources.is_empty() {
            return Err(ineligible());
        }
        sources.sort_unstable();
        sources.dedup();
        Ok(sources)
    }

    #[doc(hidden)]
    pub fn temporal_stats(&self) -> (Vec<u64>, usize, u64) {
        let mut rows = Vec::new();
        let mut ram = 0;
        let mut disk = 0;
        for node in &self.ops {
            let slots = match node {
                CircuitOp::BilinearJoin { op, .. } if op.temporal.is_some() => op.slots(),
                CircuitOp::Window { op, .. } => op.slots(),
                _ => continue,
            };
            for (_, _, trace) in slots {
                let stats = trace.stats();
                ram += stats.total_mem_bytes;
                disk += stats.total_disk_bytes;
                rows.push(trace.snapshot().runs().iter().map(|r| r.row_count()).sum());
            }
        }
        (rows, ram, disk)
    }

    #[doc(hidden)]
    pub fn reclaim(&mut self, floor: i64) -> Result<Vec<RetiredSpineResources>> {
        let cut =
            |offset: i128| (i128::from(floor) + offset.min(0)).max(i128::from(i64::MIN)) as i64;
        let mut prepared = Vec::new();
        for node in &self.ops {
            match node {
                CircuitOp::BilinearJoin { op, .. } => {
                    let spec = op.temporal.as_ref().ok_or_else(ineligible)?;
                    let (l, r, exception, frozen) = match spec.mode {
                        TemporalJoinMode::Asof { .. } => (floor, floor, i64::MIN, true),
                        TemporalJoinMode::Band(b) => (
                            cut(-b.upper_offset),
                            cut(b.lower_offset),
                            b.left_min_safe,
                            false,
                        ),
                    };
                    let slots = op.slots();
                    let keys = op.keys.clone();
                    let prefix = move |k: &[u8]| keys.extract_prefix(k).map(<[u8]>::len);
                    prepared.push(slots[0].2.retain_since(
                        l,
                        true,
                        exception,
                        false,
                        prefix.clone(),
                    )?);
                    prepared.push(slots[1].2.retain_since(r, true, i64::MIN, frozen, prefix)?);
                }
                CircuitOp::Window { op, .. } => {
                    let (lo, hi) = op.influence().ok_or_else(ineligible)?;
                    let prefix = op.prefix.clone();
                    prepared.push(op.slots()[0].2.retain_since(
                        cut(lo - hi),
                        op.order_by[0].asc,
                        i64::MIN,
                        false,
                        move |k| prefix.extract(k).map(<[u8]>::len),
                    )?);
                }
                _ => {}
            }
        }
        let mut retired = Vec::with_capacity(prepared.len());
        let mut prepared = prepared.into_iter();
        for node in &mut self.ops {
            let slots = match node {
                CircuitOp::BilinearJoin { op, .. } => op.slots_mut(),
                CircuitOp::Window { op, .. } => op.slots_mut(),
                _ => continue,
            };
            for (_, _, trace) in slots {
                retired.push(trace.apply_prepared(prepared.next().unwrap()));
            }
        }
        Ok(retired)
    }
}
