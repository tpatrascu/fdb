//! Reference implementation of an application that keeps a local copy of a view and edits it.
//!
//! This is the contract of §4.3 of `specs/zset_ingestion.md`, described in `docs/RUST_API.md`.
//! The client keeps two things: `confirmed`, the view as its feed delivered it up to the commit
//! `through`, and `pending`, its own edits. It displays the sum of both. An edit leaves
//! `pending` in the same step in which its rows arrive in `confirmed`, so it is never displayed
//! twice. fdb itself does not contain this client.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use fdb::dbsp::AbelianGroup;
use fdb::{
    ArrowZSetBatch, CdcBatch, CdcEntry, CdcReadEvent, CdcReader, CdcSlotReader, Database, Error,
    ExecBatch, IngestStream, IngestTarget, PushOutcome, RowTuple, SpineSnapshot, Value, ZSet,
};

use super::delta_for;

pub type Rows = ZSet<RowTuple>;
/// Computes the delta of an edit from the rows the user sees. After a conflict it runs again.
pub type Change = Box<dyn Fn(&Rows) -> Rows + Send>;

struct Edit {
    seq: u64,
    change: Change,
    delta: Rows,
    /// The commit that applied the edit.
    commit_ts: Option<u64>,
}

enum Feed {
    /// Ends with the connection. The next one starts from a new snapshot.
    Live(CdcReader),
    /// A durable slot, which continues where the client acknowledged.
    Slot(CdcSlotReader),
}

pub struct ViewClient {
    db: Arc<Database>,
    /// The name of the stream, and of the slot if the client has one.
    name: String,
    view: String,
    target: IngestTarget,
    stream: IngestStream,
    feed: Feed,
    confirmed: Rows,
    /// `confirmed` contains every commit up to this one.
    through: u64,
    pending: VecDeque<Edit>,
    next_seq: u64,
    pub conflicts: usize,
    /// Edits that could not be redone after a conflict.
    pub given_up: usize,
}

impl ViewClient {
    /// Step 1. Load the view and subscribe at the same commit.
    pub fn new(db: &Arc<Database>, name: &str, view: &str, durable: bool) -> Self {
        let mut confirmed = Rows::new();
        let (feed, through) = if durable {
            let (slot, snapshot) = db.create_view_cdc_slot_with_snapshot(name, view).unwrap();
            let bootstrap = snapshot.scan(|rows| {
                add_batch(&mut confirmed, rows);
                Ok(())
            });
            bootstrap.unwrap().complete().unwrap();
            let reader = db.open_cdc_slot(name).unwrap();
            (Feed::Slot(reader), slot.acked_commit_ts)
        } else {
            let (reader, snapshot) = db.open_view_cdc_reader_with_snapshot(view).unwrap();
            let through = reader.position();
            add_snapshot(&mut confirmed, &snapshot);
            (Feed::Live(reader), through)
        };
        Self {
            db: Arc::clone(db),
            name: name.into(),
            view: view.into(),
            target: db.ingest_target(view).unwrap(),
            stream: db.open_ingest_stream(name).unwrap(),
            feed,
            confirmed,
            through,
            pending: VecDeque::new(),
            next_seq: 1,
            conflicts: 0,
            given_up: 0,
        }
    }

    /// The rows the user sees.
    pub fn displayed(&self) -> Rows {
        self.with_pending(|_| true)
    }

    pub fn confirmed(&self) -> &Rows {
        &self.confirmed
    }

    fn with_pending(&self, include: impl Fn(&Edit) -> bool) -> Rows {
        let mut rows = self.confirmed.clone();
        for edit in self.pending.iter().filter(|edit| include(edit)) {
            rows.add_assign(&edit.delta);
        }
        rows
    }

    /// Step 2. Display an edit at once and send it later.
    pub fn edit(&mut self, change: Change) {
        let delta = change(&self.displayed());
        self.pending.push_back(Edit {
            seq: self.next_seq,
            change,
            delta,
            commit_ts: None,
        });
        self.next_seq += 1;
    }

    /// Step 3. Send the oldest edit that was not applied yet. Returns `false` if there is none.
    ///
    /// No event is processed between the commit and the assignment of `commit_ts`. Otherwise the
    /// client could not recognize its own commit.
    pub fn push(&mut self) -> bool {
        let Some(edit) = self.pending.iter_mut().find(|e| e.commit_ts.is_none()) else {
            return false;
        };
        let batch = [delta_for(&self.target, &weighted(&edit.delta))];
        match self.stream.push(edit.seq, &batch) {
            Ok(PushOutcome::Applied { commit_ts }) => edit.commit_ts = Some(commit_ts),
            Ok(PushOutcome::AlreadyApplied { .. }) => {
                unreachable!("reconnecting removes applied edits")
            }
            Err(Error::IngestConflict { read_ts, .. }) => self.resolve(read_ts),
            Err(Error::IngestTargetInvalid(_)) => {
                self.target = self.db.ingest_target(&self.view).unwrap();
            }
            // Other transactions were faster eight times. The next call tries again.
            Err(Error::WriteConflict { .. } | Error::CdcConsumerRaced { .. }) => {}
            Err(err) => panic!("push {}: {err}", edit.seq),
        }
        true
    }

    /// Send the oldest edit, but lose the connection before the answer arrives.
    pub fn push_without_answer(&mut self) {
        if let Some(edit) = self.pending.iter().find(|e| e.commit_ts.is_none()) {
            let batch = [delta_for(&self.target, &weighted(&edit.delta))];
            let _ = self.stream.push(edit.seq, &batch);
        }
        self.reconnect();
    }

    /// Step 4. Process one event of the feed, if there is one.
    pub fn receive(&mut self) {
        let through = match &mut self.feed {
            Feed::Live(reader) => reader.next_batch().unwrap().map(|batch| {
                add_event(&mut self.confirmed, &batch);
                batch.commit_ts
            }),
            Feed::Slot(reader) => reader.next_event().unwrap().map(|event| {
                let through = add_slot_event(&mut self.confirmed, &event);
                reader.ack(through).unwrap();
                through
            }),
        };
        if let Some(through) = through {
            self.through = self.through.max(through);
            self.forget_received();
        }
    }

    /// Remove the edits whose rows are in `confirmed`. A feed can combine several commits in one
    /// event, so the commits need not be equal.
    fn forget_received(&mut self) {
        let through = self.through;
        self.pending
            .retain(|edit| edit.commit_ts.is_none_or(|commit_ts| commit_ts > through));
    }

    /// Read the feed until `confirmed` contains the commit `ts`. The caller has to remove the
    /// edits that arrived before it displays anything.
    fn read_until(&mut self, ts: u64) {
        const PATIENCE: Option<Duration> = Some(Duration::from_secs(30));
        match &mut self.feed {
            Feed::Live(reader) => {
                // This feed reports no commits without changes. Events are queued before the
                // view reports their commit as applied.
                let applied = self.db.wait_for_view_commit_ts(&self.view, ts, PATIENCE);
                assert!(applied.unwrap(), "the view does not reach commit {ts}");
                while let Some(batch) = reader.next_batch().unwrap() {
                    add_event(&mut self.confirmed, &batch);
                    self.through = self.through.max(batch.commit_ts);
                }
                self.through = self.through.max(ts);
            }
            Feed::Slot(reader) => {
                while self.through < ts {
                    let event = reader.next_event_blocking(PATIENCE).unwrap();
                    let event = event.expect("the feed does not reach the commit");
                    self.through = add_slot_event(&mut self.confirmed, &event);
                    reader.ack(self.through).unwrap();
                }
            }
        }
    }

    pub fn catch_up(&mut self, ts: u64) {
        self.read_until(ts);
        self.forget_received();
    }

    /// Step 5. See what changed, then redo the edit and all later ones, which may depend on it.
    /// They keep their numbers.
    fn resolve(&mut self, read_ts: u64) {
        self.conflicts += 1;
        self.catch_up(read_ts);
        let mut rows = self.with_pending(|edit| edit.commit_ts.is_some());
        let mut first = true;
        for edit in self.pending.iter_mut().filter(|e| e.commit_ts.is_none()) {
            let mut delta = (edit.change)(&rows);
            if std::mem::take(&mut first) && delta == edit.delta {
                // The cause is not visible in the view, for example a key of a row that its
                // filter hides. Ask the user. This client sends an empty batch instead.
                delta = Rows::new();
                self.given_up += 1;
            }
            rows.add_assign(&delta);
            edit.delta = delta;
        }
    }

    /// Step 6. Find out which edits were applied and continue with the others.
    pub fn reconnect(&mut self) {
        self.stream = self.db.open_ingest_stream(&self.name).unwrap();
        let position = self.stream.position().unwrap();
        match &mut self.feed {
            Feed::Live(reader) => {
                let subscribed = self.db.open_view_cdc_reader_with_snapshot(&self.view);
                let (new, snapshot) = subscribed.unwrap();
                self.through = new.position();
                *reader = new;
                self.confirmed = Rows::new();
                add_snapshot(&mut self.confirmed, &snapshot);
            }
            Feed::Slot(reader) => *reader = self.db.open_cdc_slot(&self.name).unwrap(),
        }
        self.read_until(position.as_of_commit_ts);
        self.pending.retain(|edit| edit.seq > position.last_seq);
    }

    /// Send all edits and wait until they come back.
    pub fn settle(&mut self) {
        while self.push() {}
        self.catch_up(self.db.latest_commit_ts());
        assert!(self.pending.is_empty());
    }

    /// Fail if an edit is displayed twice. Requires that the view has no equal rows, and that no
    /// row returns after it was changed.
    pub fn check(&self) {
        for (row, weight) in self.displayed().iter() {
            assert!(weight <= 1, "{}: {row:?} is shown twice", self.name);
        }
        // An edit that was applied fits the rows it was based on, also before its event arrives.
        let applied = self.with_pending(|edit| edit.commit_ts.is_some());
        for (row, weight) in applied.iter() {
            assert_eq!(weight, 1, "{}: {row:?}", self.name);
        }
    }
}

fn weighted(rows: &Rows) -> Vec<(Vec<Value>, i64)> {
    rows.iter()
        .map(|(row, weight)| (row.iter().map(|value| value.0.clone()).collect(), weight))
        .collect()
}

pub fn add_batch(rows: &mut Rows, batch: ExecBatch) {
    let batch = match batch.weights {
        Some(weights) => ArrowZSetBatch::new(batch.batch, weights).unwrap(),
        None => ArrowZSetBatch::from_unweighted(batch.batch),
    };
    rows.add_assign(&batch.to_zset().unwrap());
}

pub fn add_snapshot(rows: &mut Rows, snapshot: &SpineSnapshot) {
    let cancelled = AtomicBool::new(false);
    let mut scan = snapshot.scan_all(&cancelled).unwrap();
    while let Some((batch, _)) = scan.next_batch().unwrap() {
        add_batch(rows, batch);
    }
}

pub fn add_event(rows: &mut Rows, batch: &CdcBatch) {
    for entry in &batch.entries {
        let CdcEntry::ViewZSetDelta { delta, .. } = entry else {
            panic!("unexpected {entry:?}");
        };
        add_snapshot(rows, delta);
    }
}

fn add_slot_event(rows: &mut Rows, event: &CdcReadEvent) -> u64 {
    match event {
        CdcReadEvent::Batch(batch) => {
            add_event(rows, batch);
            batch.commit_ts
        }
        CdcReadEvent::Progress { through_commit_ts } => *through_commit_ts,
    }
}
