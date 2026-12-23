//! Sources for subscriptions: one that sends everything through frames, and one that a test can
//! interrupt or change at every point.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fdb::ingest::{CommitPart, FrameEntry, encode_snapshot_rows};
use fdb::{
    Database, DatabaseSource, Frame, FrameDecoder, ReplicationScope, ReplicationSource, Result,
    SnapshotEvent, SourceEvent, SourceIdentity, SourceSlotState, StepOutcome, Subscription,
    SubscriptionOptions, SubscriptionStatus,
};

use super::{TestDb, query};

pub fn framed(db: &Arc<Database>) -> Box<dyn ReplicationSource> {
    Box::new(FramedSource::new(db, 1 << 16))
}

/// The same with the rights of a user.
pub fn framed_as(db: &Arc<Database>, user: &str) -> Box<dyn ReplicationSource> {
    let inner = DatabaseSource::with_user(Arc::clone(db), user).unwrap();
    Box::new(FramedSource::over(inner, db, 1 << 16))
}

pub fn all() -> SubscriptionOptions {
    SubscriptionOptions::new(ReplicationScope::AllTables)
}

pub fn only(tables: &[&str]) -> SubscriptionOptions {
    let tables = tables.iter().map(|&name| (name.into(), None)).collect();
    SubscriptionOptions::new(ReplicationScope::Tables(tables))
}

pub fn view(name: &str, predicate: Option<&str>, key: &[&str]) -> SubscriptionOptions {
    SubscriptionOptions::new(ReplicationScope::View {
        name: name.into(),
        predicate: predicate.map(Into::into),
        key: key.iter().map(|&name| name.into()).collect(),
    })
}

pub fn assert_same(source: &TestDb, replica: &TestDb, tables: &[&str], when: &str) {
    for table in tables {
        let (left, right) = (source.rows(table), replica.rows(table));
        assert_eq!(left, right, "{table} {when}");
    }
}

/// Passes every event of a [`DatabaseSource`] through the encoder and decoder for frames.
pub struct FramedSource {
    inner: DatabaseSource,
    decoder: FrameDecoder,
    memory: Arc<fdb::MemoryManager>,
    max_bytes: usize,
    /// Encoded parts of a commit that were not delivered yet, and how many there were before.
    parts: VecDeque<Vec<u8>>,
    sent: u32,
}

impl FramedSource {
    pub fn new(db: &Arc<Database>, max_bytes: usize) -> Self {
        Self::over(DatabaseSource::new(Arc::clone(db)), db, max_bytes)
    }

    pub fn over(inner: DatabaseSource, db: &Arc<Database>, max_bytes: usize) -> Self {
        Self {
            inner,
            decoder: FrameDecoder::new(db.memory_manager()),
            memory: Arc::clone(db.memory_manager()),
            max_bytes,
            parts: VecDeque::new(),
            sent: 0,
        }
    }

    /// Encode a part as several, each with at most one entry and few rows.
    fn split(&mut self, part: CommitPart) -> Result<()> {
        let max_rows = (self.max_bytes / 16).max(1);
        let mut entries = Vec::new();
        for entry in part.entries {
            let (FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. }) = &entry else {
                entries.push(entry);
                continue;
            };
            for start in (0..delta.num_rows()).step_by(max_rows) {
                let mut piece = entry.clone();
                if let FrameEntry::Table { delta, .. } | FrameEntry::View { delta, .. } = &mut piece
                {
                    *delta = delta.slice(start, max_rows.min(delta.num_rows() - start));
                }
                entries.push(piece);
            }
        }
        let count = entries.len();
        let mut pieces: Vec<_> = entries.into_iter().map(|entry| vec![entry]).collect();
        if count == 0 {
            pieces.push(Vec::new());
        }
        for (i, entries) in pieces.into_iter().enumerate() {
            let last = part.last && i + 1 >= count;
            let frame = Frame::CommitPart(CommitPart {
                commit_ts: part.commit_ts,
                txn_id: part.txn_id,
                part: self.sent,
                last,
                entries,
            });
            self.parts.push_back(frame.encode()?);
            self.sent = if last { 0 } else { self.sent + 1 };
        }
        Ok(())
    }
}

fn decoded(frame: Frame) -> SnapshotEvent {
    match frame {
        Frame::SnapshotBegin {
            source_id,
            slot_generation,
            cut,
            relations,
        } => SnapshotEvent::Begin {
            source_id,
            slot_generation,
            cut,
            relations,
        },
        Frame::SnapshotRows { relation, rows } => SnapshotEvent::Rows { relation, rows },
        Frame::SnapshotEnd { rows } => SnapshotEvent::End { rows },
        other => panic!("not part of a snapshot: {other:?}"),
    }
}

impl ReplicationSource for FramedSource {
    fn identity(&mut self) -> Result<SourceIdentity> {
        self.inner.identity()
    }

    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        self.inner.slot_state(slot)
    }

    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        let (decoder, max_bytes) = (&mut self.decoder, self.max_bytes);
        let mut send = |bytes: Vec<u8>| sink(decoded(decoder.decode(&bytes)?));
        self.inner.snapshot(slot, scope, &mut |event| match event {
            SnapshotEvent::Begin {
                source_id,
                slot_generation,
                cut,
                relations,
            } => send(
                Frame::SnapshotBegin {
                    source_id,
                    slot_generation,
                    cut,
                    relations,
                }
                .encode()?,
            ),
            SnapshotEvent::Rows { relation, rows } => {
                encode_snapshot_rows(relation, &rows, max_bytes, &mut send)
            }
            SnapshotEvent::End { rows } => send(Frame::SnapshotEnd { rows }.encode()?),
        })
    }

    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.complete_snapshot(slot, generation)
    }

    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        // A new connection.
        self.parts.clear();
        self.sent = 0;
        self.decoder = FrameDecoder::new(&self.memory);
        self.inner.resume(slot, generation)
    }

    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        if self.parts.is_empty() {
            match self.inner.next(timeout)? {
                None => return Ok(None),
                Some(SourceEvent::CommitPart(part)) => self.split(part)?,
                Some(SourceEvent::Progress { through_commit_ts }) => {
                    let frame = Frame::Progress { through_commit_ts };
                    self.parts.push_back(frame.encode()?);
                }
            }
        }
        let frame = self.parts.pop_front().expect("filled above");
        match self.decoder.decode(&frame)? {
            Frame::CommitPart(part) => Ok(Some(SourceEvent::CommitPart(part))),
            Frame::Progress { through_commit_ts } => {
                Ok(Some(SourceEvent::Progress { through_commit_ts }))
            }
            other => panic!("not a change: {other:?}"),
        }
    }

    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.inner.ack(through_commit_ts)
    }

    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.drop_slot(slot, generation)
    }
}

/// Called before and after every call to a source and every event of a snapshot. An error takes
/// the place of the result.
pub type Hook = Arc<Mutex<dyn FnMut(&str) -> Result<()> + Send>>;

pub struct HookedSource<S> {
    inner: S,
    hook: Hook,
}

impl<S> HookedSource<S> {
    pub fn new(inner: S, hook: impl FnMut(&str) -> Result<()> + Send + 'static) -> Self {
        let hook = Arc::new(Mutex::new(hook));
        Self { inner, hook }
    }

    fn at(&self, point: &str) -> Result<()> {
        (self.hook.lock().unwrap())(point)
    }

    fn around<T>(&mut self, name: &str, call: impl FnOnce(&mut S) -> Result<T>) -> Result<T> {
        self.at(&format!("before {name}"))?;
        let result = call(&mut self.inner)?;
        self.at(&format!("after {name}"))?;
        Ok(result)
    }
}

impl<S: ReplicationSource> ReplicationSource for HookedSource<S> {
    fn identity(&mut self) -> Result<SourceIdentity> {
        self.around("identity", S::identity)
    }

    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        self.around("slot_state", |s| s.slot_state(slot))
    }

    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        let hook = Arc::clone(&self.hook);
        self.around("snapshot", |s| {
            s.snapshot(slot, scope, &mut |event| {
                let name = match &event {
                    SnapshotEvent::Begin { .. } => "begin",
                    SnapshotEvent::Rows { .. } => "rows",
                    SnapshotEvent::End { .. } => "end",
                };
                (hook.lock().unwrap())(&format!("before {name}"))?;
                sink(event)?;
                (hook.lock().unwrap())(&format!("after {name}"))
            })
        })
    }

    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around("complete", |s| s.complete_snapshot(slot, generation))
    }

    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around("resume", |s| s.resume(slot, generation))
    }

    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        self.around("next", |s| s.next(timeout))
    }

    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.around("ack", |s| s.ack(through_commit_ts))
    }

    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.around("drop_slot", |s| s.drop_slot(slot, generation))
    }
}

/// Changes the events after the snapshot. An event can also be left out or repeated.
pub struct ChangedSource<F> {
    inner: DatabaseSource,
    change: F,
    queue: VecDeque<SourceEvent>,
}

impl<F: FnMut(SourceEvent) -> Vec<SourceEvent> + Send> ChangedSource<F> {
    pub fn new(db: &Arc<Database>, change: F) -> Self {
        Self {
            inner: DatabaseSource::new(Arc::clone(db)),
            change,
            queue: VecDeque::new(),
        }
    }
}

impl<F: FnMut(SourceEvent) -> Vec<SourceEvent> + Send> ReplicationSource for ChangedSource<F> {
    fn identity(&mut self) -> Result<SourceIdentity> {
        self.inner.identity()
    }
    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>> {
        self.inner.slot_state(slot)
    }
    fn snapshot(
        &mut self,
        slot: &str,
        scope: &ReplicationScope,
        sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>,
    ) -> Result<()> {
        self.inner.snapshot(slot, scope, sink)
    }
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.complete_snapshot(slot, generation)
    }
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.queue.clear();
        self.inner.resume(slot, generation)
    }
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        if self.queue.is_empty()
            && let Some(event) = self.inner.next(timeout)?
        {
            self.queue.extend((self.change)(event));
        }
        Ok(self.queue.pop_front())
    }
    fn ack(&mut self, through_commit_ts: u64) -> Result<()> {
        self.inner.ack(through_commit_ts)
    }
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()> {
        self.inner.drop_slot(slot, generation)
    }
}

/// Apply everything the source has. Returns the outcomes except the last one, `Idle`. Ends early
/// after `Retrying`, which is the last outcome then.
pub fn drain(subscription: &mut Subscription) -> Result<Vec<StepOutcome>> {
    let mut outcomes = Vec::new();
    loop {
        match subscription.step(Duration::ZERO)? {
            StepOutcome::Idle => return Ok(outcomes),
            StepOutcome::Retrying => {
                outcomes.push(StepOutcome::Retrying);
                return Ok(outcomes);
            }
            outcome => outcomes.push(outcome),
        }
    }
}

pub fn status(db: &Database) -> SubscriptionStatus {
    let mut all = db.list_subscriptions().unwrap();
    assert_eq!(all.len(), 1);
    all.remove(0)
}

pub fn acked(source: &Database) -> u64 {
    source.list_cdc_slots()[0].acked_commit_ts
}

/// The rows of a query, sorted.
pub fn sorted(db: &Arc<Database>, sql: &str) -> Vec<String> {
    let mut rows: Vec<_> = query(db, sql).iter().map(|r| format!("{r:?}")).collect();
    rows.sort();
    rows
}
