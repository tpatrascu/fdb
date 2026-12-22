//! Sources for subscriptions: one that sends everything through frames, and one that a test can
//! interrupt or change at every point.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fdb::ingest::encode_snapshot_rows;
use fdb::{
    Database, DatabaseSource, Frame, FrameDecoder, ReplicationScope, ReplicationSource, Result,
    SnapshotEvent, SourceEvent, SourceIdentity, SourceSlotState,
};

/// Passes every event of a [`DatabaseSource`] through the encoder and decoder for frames.
pub struct FramedSource {
    inner: DatabaseSource,
    decoder: FrameDecoder,
    max_bytes: usize,
}

impl FramedSource {
    pub fn new(db: &Arc<Database>, max_bytes: usize) -> Self {
        Self {
            inner: DatabaseSource::new(Arc::clone(db)),
            decoder: FrameDecoder::new(db.memory_manager()),
            max_bytes,
        }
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
        self.inner.resume(slot, generation)
    }

    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>> {
        let frame = match self.inner.next(timeout)? {
            None => return Ok(None),
            Some(SourceEvent::CommitPart(part)) => Frame::CommitPart(part),
            Some(SourceEvent::Progress { through_commit_ts }) => {
                Frame::Progress { through_commit_ts }
            }
        };
        match self.decoder.decode(&frame.encode()?)? {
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
