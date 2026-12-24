use super::codec::Buffer;
use super::*;

/// Unmatched commits one call examines before it reports progress.
const EXAMINE: usize = 64;

/// Where one slot reader left off, so that reading in order needs no search.
#[derive(Default)]
pub(crate) struct Cursor {
    /// Segment, offset of the first commit not examined, and the position that belongs to.
    next: Option<(u64, u64, u64)>,
    buf: Buffer,
}

impl State {
    /// Wait through ordinary retries. If an async view has failed, report any writer
    /// failure blocking its last good output until the terminal error can be delivered.
    fn reader_failure(&self) -> Option<&str> {
        if self.stalled || self.ended || self.terminal.is_some() {
            return self.failure.as_ref().map(|(_, reason)| reason.as_str());
        }
        None
    }
}

impl Epoch {
    /// Block until `poll` has something to say about `next`. `false` on timeout, shutdown and
    /// retirement.
    pub(crate) fn wait(
        &self,
        slot: &CdcSlot,
        next: u64,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        let mut st = lock(&self.state);
        loop {
            self.log.check_slot(slot)?;
            if self.log.is_closed() || self.stopped() {
                return Ok(false);
            }
            if st.current.durable >= next || st.reader_failure().is_some() {
                return Ok(true);
            }
            let Some(timeout) = deadline.map_or(Some(Duration::from_secs(1)), |d| {
                d.checked_duration_since(Instant::now())
            }) else {
                return Ok(false);
            };
            st = self
                .changed
                .wait_timeout(st, timeout)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    /// The first matching commit at `next` or later, or how far there is none. Examines a
    /// bounded number of commits.
    pub(crate) fn poll(
        &self,
        slot: &CdcSlot,
        next: u64,
        predicates: &Predicates,
        cursor: &mut Cursor,
        stats: &mut CdcSlotReaderStats,
        deadline: Option<Instant>,
    ) -> Result<Option<CdcReadEvent>> {
        let mut through = None;
        for i in 0..EXAMINE {
            if i > 0 && deadline.is_some_and(|d| Instant::now() >= d) {
                break;
            }
            let next = through.map_or(next, |ts: u64| ts + 1);
            match self.examine(slot, next, predicates, cursor, stats) {
                Ok(Examined::Match(batch)) => return Ok(Some(CdcReadEvent::Batch(batch))),
                Ok(Examined::Nothing(ts)) => through = Some(ts),
                Ok(Examined::End) => break,
                // Closed in the middle of a commit. That is the end, as it is between two.
                Err(Error::Cancelled) if self.log.is_closed() => break,
                // The commits before it are done. The next call starts with the failure.
                Err(_) if through.is_some() => break,
                Err(e) => return Err(e),
            }
        }
        self.log.check_slot(slot)?;
        Ok(through.map(|through_commit_ts| {
            stats.progress_events += 1;
            CdcReadEvent::Progress { through_commit_ts }
        }))
    }

    fn examine(
        &self,
        slot: &CdcSlot,
        next: u64,
        predicates: &Predicates,
        cursor: &mut Cursor,
        stats: &mut CdcSlotReaderStats,
    ) -> Result<Examined> {
        let name = &slot.schemas[0].name;
        let seg = {
            let st = lock(&self.state);
            self.log.check_slot(slot)?;
            if self.log.is_closed() || self.stopped() {
                return Ok(Examined::End);
            }
            let m = &st.current;
            if next < m.floor {
                return Err(Error::CdcSlotExpired {
                    slot: slot.name.clone(),
                    requested_ts: next,
                    min_available_ts: m.floor,
                });
            }
            if next > m.durable {
                return match (st.reader_failure(), &st.terminal) {
                    (Some(_), Some(err)) if st.ended => Err(err.to_error(name)),
                    (Some(_), _) if let Some((used, limit)) = st.database_full => {
                        Err(Error::DatabaseFull { used, limit })
                    }
                    (Some(reason), _) => Err(Error::CdcRepairRequired {
                        at_commit_ts: next,
                        reason: reason.to_owned(),
                    }),
                    (None, _) => Ok(Examined::End),
                };
            }
            let i = m.segments.partition_point(|s| s.last < next);
            match m.segments.get(i) {
                Some(seg) => seg.clone(),
                None => return Ok(Examined::Nothing(m.durable)),
            }
        };
        let start = match cursor.next {
            Some((id, at, from)) if id == seg.first && from <= next && at < seg.bytes => at,
            other => {
                if other.is_none_or(|(id, ..)| id != seg.first) {
                    cursor.buf.clear();
                }
                seg.seek(next)
            }
        };
        let mut window = seg.window(&self.binding, &mut cursor.buf);
        let mut at = start;
        let (ts, len) = loop {
            let hdr = window.header(at)?;
            if hdr.ts >= next {
                break (hdr.ts, hdr.total);
            }
            at += hdr.total;
        };
        if ts > seg.last {
            return Err(corrupt(&seg.file.path, at, "unordered view commit"));
        }
        let mut seen = *stats;
        let mut builder = self
            .factory
            .create_temp_consolidator(self.binding.schema.clone());
        let table = slot.schemas[0].table_id;
        let mut select = |batch: ExecBatch| {
            self.log.check_slot(slot)?;
            if self.log.is_closed() {
                return Err(Error::Cancelled);
            }
            seen.blocks_decoded += 1;
            seen.rows_decoded += batch.num_rows() as u64;
            if let Some(out) = predicates.select(table, 1, &batch, &self.factory.memory)? {
                seen.rows_selected += out.num_rows() as u64;
                if out.num_rows() == batch.num_rows() {
                    seen.identity_batches += 1;
                } else {
                    seen.gathered_batches += 1;
                }
                builder.push_batch(&out)?;
            }
            Ok(())
        };
        let txn = window.commit(at, Some(&mut select))?;
        let delta = builder.finish()?;
        self.log.check_slot(slot)?;
        if self.log.is_closed() {
            return Ok(Examined::End);
        }
        seen.frames_examined += 1;
        seen.payload_bytes += len;
        cursor.next = Some((seg.first, at + len, ts + 1));
        if delta.is_physically_empty() {
            *stats = seen;
            return Ok(Examined::Nothing(ts));
        }
        seen.output_bytes += delta.total_bytes_estimate() as u64;
        *stats = seen;
        Ok(Examined::Match(CdcBatch {
            commit_ts: ts,
            txn_id: txn,
            entries: vec![CdcEntry::ViewZSetDelta {
                view_id: self.binding.id,
                view_name: name.clone(),
                delta,
            }],
        }))
    }
}

enum Examined {
    Match(CdcBatch),
    /// Nothing for the slot through this commit.
    Nothing(u64),
    /// Caught up.
    End,
}
