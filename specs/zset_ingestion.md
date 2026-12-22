# Specification for Z-set ingestion

**Status** — Proposed V1 extension, based on `3f28237`. All milestones,
M1 to M7, are implemented, see the
[results](../plans/zset_ingestion_results.md). §11 was added
after M7 and is implemented too.

**Scope** — Apply signed Z-set deltas to the database as ordinary transactions.
Two callers need this:

1. **An application** that keeps a local copy of a view, edits the copy and
   sends the edits back.
2. **Another fdb instance** that follows a CDC slot of this one, or the reverse.

fdb already publishes Z-sets through [CDC slots and view
subscriptions](../docs/CDC.md). This specification adds the opposite direction.

## 1. Decisions

| # | Question | Decision | Origin |
| --- | --- | --- | --- |
| D1 | Transport | A Rust API, a serialized frame format and a source interface. No server, client library, authentication or reconnection protocol. | User |
| D2 | Targets of an application | Base tables, and views that are a plain projection and filter of one table: ordinary views and materialized views. Joins and aggregates stay read-only. | User |
| D3 | A retracted row no longer exists | Reject the whole transaction and report the rows. The application catches up and retries. | User |
| D4 | Writes to replicated tables | Only the replication applier may write them. Replication is one-way. | User |
| D5 | Views with `INSTEAD OF` triggers | Not a target in V1. A trigger may do anything, so the effect on the view cannot be checked against the delta (ZI-9). | User |
| D6 | DDL on the source | Applied automatically on the copy, in commit order (§6.4). | User |
| D7 | Transaction mapping | One source commit becomes exactly one local commit. | Proposed |
| D8 | An application changes the key of a view row | Delete and insert. Hidden columns get their defaults (ZI-10). | User |
| D9 | Synchronization logic for applications | A documented example with a tested reference implementation, not a public type (§4.3). | User |
| D10 | Durability of replicated commits | They do not wait for a WAL sync, whatever `sync_on_commit` says (§11). | User |

## 2. Overview

```mermaid
flowchart LR
    APP["Application<br/>local copy of a view"] -- "push(seq, Δ)" --> STREAM["IngestStream<br/>exactly once"]
    SRC["Source instance<br/>CDC slot"] -- "commits, DDL" --> SUB["Subscription<br/>bootstrap and tail"]
    STREAM --> APPLY["apply_zset<br/>find rows, check, write"]
    SUB --> APPLY
    APPLY --> COMMIT["Normal commit<br/>WAL, indexes, CDC, DBSP views"]
    COMMIT -- "view feed" --> APP
```

There is one new write primitive, `apply_zset`. Streams and subscriptions both
use it and add a durable position, so that a redelivered batch is applied once.
Everything after the write is the existing commit path. A local materialized
view or CDC slot cannot tell an ingested commit from any other.

### 2.1 Example: an application edits a view

```sql
CREATE TABLE products (
    id     BIGINT PRIMARY KEY,
    name   VARCHAR NOT NULL,
    price  BIGINT NOT NULL,
    cost   BIGINT NOT NULL DEFAULT 0,
    listed BOOLEAN NOT NULL DEFAULT TRUE
);
INSERT INTO products VALUES (1, 'Pen', 20, 12, TRUE);

CREATE MATERIALIZED VIEW catalog AS
    SELECT id, name, price FROM products WHERE listed;
```

The application subscribes to `catalog`, holds `{(1, 'Pen', 20): +1}` and
changes the price to 25. It pushes this delta to `catalog`:

| Weight | id | name | price |
| --- | --- | --- | --- |
| -1 | 1 | Pen | 20 |
| +1 | 1 | Pen | 25 |

| What happened in the meantime | Result |
| --- | --- |
| Nothing | The base row becomes `(1, 'Pen', 25, 12, TRUE)`. `cost` is kept although the application never saw it. The feed of `catalog` delivers the same two rows. |
| Someone set `price` to 22 | `IngestConflict`. Expected `(1, 'Pen', 20)`, current `(1, 'Pen', 22)`. Nothing is written. |
| Someone set `cost` to 15 | Applied. The view row did not change, so there is no conflict. `cost` stays 15. |
| Someone set `listed` to `FALSE` | `IngestConflict`. The row is no longer in the view. |

## 3. Applying a delta

### 3.1 Interface

```rust
impl Database {
    /// Resolve a table, ordinary view or materialized view by name.
    pub fn ingest_target(&self, relation: &str) -> Result<IngestTarget>;
}

impl OwnedTransaction {
    /// Change `target` by exactly `delta`, or change nothing.
    pub fn apply_zset(&mut self, delta: &[IngestDelta]) -> Result<IngestCounts>;
}

pub struct IngestDelta { pub target: IngestTarget, pub rows: ExecBatch }
pub struct IngestCounts { pub inserted: u64, pub updated: u64, pub deleted: u64 }
```

`apply_zset` can be combined with other reads and writes in the same
transaction. It gives no protection against applying a delta twice. §4 does.

### 3.2 Rules for every target

**ZI-1. Exact effect.** Let `R` be the target relation as the transaction sees
it. A successful call satisfies `R_after - R_before = delta`. If this cannot be
achieved, the call fails and writes nothing. All later rules follow from this.

**ZI-2. Input.** `rows` has the target's columns in order, with matching names
and types, plus weights. A batch without weights means +1 per row, as elsewhere
in `ExecBatch`. Fold equal rows first with checked arithmetic and drop those
that sum to zero. Row equality is that of `OrdValue`, the same as in
[commit consolidation](../src/cdc/mod.rs): `NULL` equals `NULL`, and `-0.0`
differs from `+0.0`.

**ZI-3. One delta per table.** Each base table may be written by at most one
delta per call, also when two different views lead to it. Reject the call
otherwise. Different tables may appear in any order, and the result does not
depend on it.

**ZI-4. Limits.** Before the first write, add up the absolute weights with
checked arithmetic. A weight of +1,000,000,000 is one small input row but a
billion inserts. Reject a call above `DbConfig::ingest.max_rows_per_txn`
(default 8 Mi, like `max_txn_delta_rows`). Charge folded input, located rows
and hash tables to the shared `MemoryManager`. V1 does not spill them.

**ZI-5. Resolve first, then write.** Locate all rows and detect all conflicts
before changing anything. A conflict therefore leaves the transaction usable.
An error during the writes makes it abort-only, as for any
[failed statement](../src/db/txn.rs).

### 3.3 Finding the rows to retract

A Z-set names a row by its contents, while storage names it by `RowId`. For each
tuple with weight `-k`, find `k` visible rows with exactly these contents.

**ZI-6. Access path.** Try in this order and compare the full row each time.

1. The primary key.
2. A unique index whose columns are all non-null in the tuple.
3. Any other index on the table.
4. One scan of the table that looks up every remaining tuple in a hash table.

The scan runs at most once per table and call. It still reads the whole table,
so **retractions from a large table without any index are slow**. Any index on a
selective column fixes this. It need not be unique.

**ZI-7. Duplicates.** Rows with equal contents are interchangeable, so any `k`
of them may be deleted. If fewer than `k` exist, report a conflict. On a table
with a primary key, every folded weight must be -1 or +1. Two inserted rows with
the same unique key in one call can never succeed. Report them as
`IngestRejected`, not as a conflict.

### 3.4 Writing

**ZI-8. Order of writes.** Compute complete old and new base rows first, then
write each table in three steps:

1. Delete the retracted rows.
2. Update rows in place where a retraction and an insertion have the same
   primary key and no other uniquely indexed column changes.
3. Insert the rest.

If another unique column changes, delete and insert the complete row instead.
This way two rows can swap a unique value in one batch. Deleting first is safe
because the [uniqueness check](../src/btree/mod.rs) ignores rows that the same
transaction has deleted.

### 3.5 Views as targets

**ZI-9. Eligible views.** An ordinary or materialized view is a target if all of
these hold. Otherwise `ingest_target` fails and names the reason.

- Every level down to one permanent table is a plain projection and filter, as
  defined by [UV-7](update_views.md#31-eligibility). A materialized view may
  read another materialized view.
- At least one output is writable under UV-7.
- No view on the way has an `INSTEAD OF` trigger for any event.
- The base row can be identified from a view row. Either the view exposes, as
  bare columns, all columns of the primary key or of a unique index over
  `NOT NULL` columns, or it exposes every column of the table.

The last condition is what permits finding rows by contents here, which UV-7
forbids for SQL. Without it, two base rows that differ only in a hidden column
would look the same, and the engine would have to guess which one to change.

Extend the existing [`ViewMapping`](../src/sql/binder/view_dml.rs) to
materialized views instead of writing a second classifier. SQL `INSERT`,
`UPDATE` and `DELETE` on a materialized view stay rejected.

**ZI-10. From view rows to base rows.** Pair a retraction and an insertion that
have the same key. For a view, this pairing is required for correctness.

| Input | Base row written |
| --- | --- |
| Retraction and insertion with the same key | The old base row with the writable columns replaced. Hidden columns keep their values. |
| Insertion only | Writable columns from the view row, defaults for the rest. |
| Retraction only | Deleted. |
| The key itself changed | Delete and insert. **Hidden columns get their defaults**, because the delta does not say that both rows are the same object. |

A view without an exposed key exposes every column, so nothing is hidden and
no pairing is needed.

**ZI-11. Check the effect.** Evaluate the filters and projections of the view
over every old and new base row. The outcome must be exactly the pushed rows.
These views are linear, so this proves ZI-1 without reading the view. It
catches three mistakes:

- A new row fails the filter and would be missing from the view. This is
  checked for every view, with or without `WITH CHECK OPTION`.
- A computed column does not match its expression. For `price * 2 AS double_price`,
  a row with price 25 must carry 50.
- The located old row differs from the retracted one. This is a conflict.

**ZI-12. Async views.** Compare with the base table in the transaction's
snapshot, never with the stored view. A lagging `REFRESH ASYNC` view can cause
more conflicts, but not a wrong write.

**ZI-13. Stale targets.** An `IngestTarget` records the schema version, the
chosen key index and the view identities. If one of them changed, fail with
`IngestTargetInvalid`. The caller resolves the target again. `ADD COLUMN`
invalidates table targets. A view keeps its columns, so the same definition
usually stays eligible. A view that qualified only by exposing every column
no longer does.

### 3.6 Conflicts

**ZI-14.** Report all conflicts of a call at once: the total, and details for
the first 100.

```rust
Error::IngestConflict { read_ts: u64, total: usize, rows: Vec<RowConflict> }

pub struct RowConflict {
    pub relation: String,
    pub kind: ConflictKind,
    pub expected: Option<RowTuple>, // the retracted row
    pub current: Option<RowTuple>,  // what is there now, in the target's columns
}
```

| Kind | Meaning |
| --- | --- |
| `RowChanged` | The key exists with other visible values. |
| `RowMissing` | No such row in the target. It was deleted, or a view filter now excludes it. |
| `TooFewCopies` | Fewer equal rows than the weight asks for. |
| `KeyExists` | An inserted key is taken. `current` is `None` if the view hides that row. |
| `UniqueTaken(index)` | Another unique index rejects the new row. |

Never include hidden columns in `current`.

**ZI-15. Concurrent writers.** The existing first-writer-wins check covers the
time between the snapshot and the commit. `Error::WriteConflict` and
`Error::CdcConsumerRaced` do not mean that the delta is out of date. Streams
and subscriptions retry them with a new snapshot, up to 8 times. The retry
finds out whether there is a real conflict. A direct `apply_zset` caller
retries its own transaction.

## 4. Ingest streams for applications

### 4.1 Interface

```rust
impl Database {
    pub fn open_ingest_stream(self: &Arc<Self>, name: &str) -> Result<IngestStream>;
    pub fn drop_ingest_stream(&self, name: &str) -> Result<bool>;
    pub fn list_ingest_streams(&self) -> Result<Vec<IngestStreamInfo>>;
}

impl IngestStream {
    /// The last applied sequence number, and a commit by which it was applied.
    pub fn position(&self) -> Result<IngestPosition>; // { last_seq, as_of_commit_ts }
    pub fn push(&mut self, seq: u64, delta: &[IngestDelta]) -> Result<PushOutcome>;
}

pub enum PushOutcome {
    Applied { commit_ts: u64 },
    AlreadyApplied { as_of_commit_ts: u64 },
}
```

**ZI-16. Exactly once.** One `push` is one transaction. It writes the rows and
the stream's new position together.

| `seq` | Behavior |
| --- | --- |
| `last_seq + 1` | Apply. |
| `<= last_seq` | Return `AlreadyApplied` without looking at the rows. |
| Larger | Fail with `IngestSequence`, because a batch is missing. |

A rejected batch does not use up its number. The application sends the
corrected batch under the same number. A batch that folds to nothing does use
its number. Numbers start at 1.

**ZI-17. One writer per stream.** Opening a stream increments a durable epoch.
An older handle then fails with `IngestStreamFenced`. Without this, a second
process with the same stream name would be told `AlreadyApplied` for a batch
that was never its own. Each application instance needs its own name.

**ZI-18. Uncertain outcomes.** After `CommittedWithDegradedCdc` the batch is
applied and its number is used. After `CommitOutcomeUnknown` the handle is
unusable. Reopen the database and read `position`. With `sync_on_commit = false`
a power loss can undo a batch that was reported as applied. Its number is then
free again, so an application that must survive this has to keep its batches.

### 4.2 Where positions are stored

**ZI-19.** Keep positions in a hidden system table with the columns `name`,
`epoch` and `position`. The rows and the position then commit atomically through
the existing WAL and its recovery. The one-page catalog could not hold thousands
of streams.

The table has **no index**. Only an explicit `VACUUM` removes dead index entries,
and a uniqueness check visits every entry with the same key, so each push would
be slower than the one before. Read the table once, when the first stream or
subscription is opened, and keep the current `RowId` of each name in memory. A
lock on this map keeps names unique. That is sufficient because a database has
only one process.

Advance a position by **deleting the row and inserting a new one**. An in-place
update keeps all versions of a row on one leaf. During a long-running query, a
busy stream would fill that leaf and fail with
[`PageVersionChainFull`](../docs/TRANSACTIONS.md). Two handles that race for the
same row get a `WriteConflict`, which also enforces ZI-17.

Create the table on first use. Hide it from `SHOW TABLES`, name resolution,
`AllTables` capture and user DML. Inserts reclaim dead rows when a leaf is full.
A long-running query can leave additional leaves behind, so also vacuum the
table when it is loaded and after every 100,000 changes. `VACUUM` alone empties
leaves but never frees them, and `RowId`s only grow, so empty leaves would pile
up. If the remaining rows fit in one page, replace the tree by a single leaf and
free the other pages. One `LeafCompaction` record holds the new leaf and the list
of freed pages.

### 4.3 Keeping a local view in sync

This is the contract for an application that both follows and edits a view.
fdb does not provide this client. A reference implementation belongs in the
tests and in `docs/RUST_API.md`.

The application stores `confirmed`, the view as delivered by its feed up to
commit `P`, and `pending`, its own edits in order. It displays
`confirmed + pending`.

1. **Start.** Load a snapshot and subscribe at the same cut, with
   `open_view_cdc_reader_with_snapshot` or a durable view slot.
2. **Edit.** Append the delta to `pending` with the next number.
3. **Push** the oldest pending edit. Send the next one only after the result.
   On `Applied { commit_ts }`, remember `commit_ts` with the edit.
4. **Receive** a feed event through commit `C`. In one step, add its rows to
   `confirmed`, set `P = C` and remove all pending edits with `commit_ts <= C`.
   Do not process events while a push is in flight. Otherwise the application
   cannot recognize its own commit and shows the edit twice for a moment.
5. **Conflict.** Read the feed until `P >= read_ts` of the error. Then redo the
   edit against `confirmed`, or ask the user, and push it under the same
   number. Later pending edits may depend on it and need the same review.
6. **Reconnect.** Open the stream and read `position`. Read the feed until
   `P >= as_of_commit_ts`. Only then remove all edits with `seq <= last_seq`
   and continue with step 3.

By ZI-1 the feed delivers exactly the pushed rows for that commit, so removing
the pending edit and adding the event cancel out. The comparison in step 4 uses
`<=` because an async view without a durable slot can combine several commits
into one event. No origin tag in the CDC format is needed.

## 5. Serialized frames

**ZI-20.** Define one self-contained frame for everything that crosses a process
boundary. A later network layer, a file or a message queue carries these bytes.
All integers are little-endian.

| Offset | Field |
| --- | --- |
| 0 | Magic `FDBZ` |
| 4 | Format version, `u32`, 1 |
| 8 | Kind, `u8`, then 3 zero bytes |
| 12 | Payload length, `u32`, at most `MAX_FRAME_PAYLOAD_LEN` |
| 16 | CRC32C of bytes 4 to 15 and the payload, `u32` |
| 20 | Payload |

| Kind | Payload |
| --- | --- |
| 1 `Push` | Stream name, epoch, sequence number. Per target: relation name, column names and a weighted `ColumnarBlock`. |
| 2 `SnapshotBegin` | Source database ID, slot generation, cut, relation shapes (ZI-26) |
| 3 `SnapshotRows` | Source relation ID and a weighted `ColumnarBlock` |
| 4 `SnapshotEnd` | Row count per relation |
| 5 `CommitPart` | `commit_ts`, `txn_id`, part number, last-part flag and entries |
| 6 `Progress` | `through_commit_ts` |

Reuse `ColumnarBlock` and the entry encoding of the [CDC codec](../src/cdc/codec.rs).
A large commit spans several `CommitPart` frames. View deltas need this, since
they can exceed memory. Add an entry form for view rows, which the `.clog`
encoder rejects today.

**ZI-21. Untrusted input.** Treat frames as untrusted even if the checksum is
correct. Check every count and length against the remaining bytes before
allocating. Reject unknown kinds, nonzero reserved bytes, zero weights, trailing
bytes and gaps in part numbers. Resolve targets by name and compare all column
names and types. CRC32C detects damage, not tampering. Authentication and
encryption belong to the transport.

## 6. Replicating from another instance

### 6.1 Interface

```rust
impl Database {
    pub fn create_subscription(
        self: &Arc<Self>, name: &str, source: Box<dyn ReplicationSource>, options: SubscriptionOptions,
    ) -> Result<Subscription>;
    /// Continue an existing subscription, for example after a restart.
    pub fn attach_subscription(
        self: &Arc<Self>, name: &str, source: Box<dyn ReplicationSource>,
    ) -> Result<Subscription>;
    /// Keep or drop the tables. Returns the slot if it is left on the source.
    pub fn drop_subscription(&self, name: &str, tables: OnDrop) -> Result<Option<AbandonedSlot>>;
    pub fn list_subscriptions(&self) -> Result<Vec<SubscriptionStatus>>;
    pub fn wait_for_source_commit(&self, name: &str, ts: u64, timeout: Option<Duration>) -> Result<bool>;
}

pub struct SubscriptionOptions {
    pub scope: ReplicationScope,
    /// Put before every local table name. Empty by default.
    pub name_prefix: String,
}

pub enum ReplicationScope {
    /// All current and future tables.
    AllTables,
    /// Tables by name, each with an optional row predicate.
    Tables(Vec<(String, Option<String>)>),
    /// The output of one materialized view, copied into a table. `key` names output columns
    /// that identify a row and become the primary key of the copy. It may be empty.
    View { name: String, predicate: Option<String>, key: Vec<String> },
}

impl Subscription {
    /// Apply at most one source event on the calling thread.
    pub fn step(&mut self, timeout: Duration) -> Result<StepOutcome>;
    /// Run `step` on a background thread until stopped or the database closes.
    pub fn spawn(self) -> Result<SubscriptionWorker>;
}
```

The source is a Rust object and cannot be stored. After a restart, the
subscription is `Detached` until the application attaches a source. For the same
reason, SQL gets `SHOW SUBSCRIPTIONS` but no `CREATE SUBSCRIPTION`.

```rust
pub trait ReplicationSource: Send {
    fn identity(&mut self) -> Result<SourceIdentity>; // database ID, latest commit, its upstream IDs
    fn slot_state(&mut self, slot: &str) -> Result<Option<SourceSlotState>>;
    fn snapshot(&mut self, slot: &str, scope: &ReplicationScope,
                sink: &mut dyn FnMut(SnapshotEvent) -> Result<()>) -> Result<()>;
    fn complete_snapshot(&mut self, slot: &str, generation: u64) -> Result<()>;
    fn resume(&mut self, slot: &str, generation: u64) -> Result<()>;
    fn next(&mut self, timeout: Duration) -> Result<Option<SourceEvent>>;
    fn ack(&mut self, through_commit_ts: u64) -> Result<()>;
    fn drop_slot(&mut self, slot: &str, generation: u64) -> Result<()>;
}
```

V1 ships `DatabaseSource`, which wraps an `Arc<Database>` in the same process.
A directory lock allows only one process per database, so replication between
processes or machines needs a network implementation of this trait.

### 6.2 Local state

**ZI-22. Catalog.** Extend the V1 catalog in place. Store per subscription its
ID, name, scope, prefix, source database ID and upstream IDs, slot name and
generation, state (`Bootstrapping`, `Active` or `Dropping`), `ddl_applied_ts`, and per
relation the source ID, source schema version and local `TableId`.

**ZI-23. Position.** The position is the highest source `commit_ts` that is
fully applied locally. Row commits store it in the table of ZI-19. DDL is not
transactional and cannot write there in the same commit, so it stores
`ddl_applied_ts` in the same catalog image that contains the DDL itself. The
position is the larger of the two. This is safe because a source batch contains
either rows or one DDL event, never both.

**ZI-24. Ownership.** Give each table an owner: `User`, `System` or
`Subscription(id)`. For a subscribed table, reject the following with
`ReplicatedTableReadOnly` unless the applier performs it: row writes, `TRUNCATE`,
`DROP`, `RENAME`, `ADD COLUMN` and `CREATE UNIQUE INDEX`. Check in `TxnState` and
in the DDL functions, which covers SQL, triggers, views and the Rust API. Also
check in the binder to fail early.

Reads, ordinary indexes, local views, CDC slots, vacuum and checkpoints stay
available. A local unique index is excluded because a valid source commit could
violate it.

**ZI-25. Database identity.** fdb has no identifier that tells two databases
apart. Add a random 128-bit `database_id` to the meta page when a database is
created. Reject a subscription to the own database.

If database A follows all tables of B while B follows all tables of A, every
copied table would be copied again without end. Reject an `AllTables`
subscription if the source, directly or indirectly, follows this database.
Check on creation, on every attach and before every replicated `CREATE TABLE`,
since the source may have begun to follow others meanwhile. Lists of tables cannot grow like this
and may form a cycle.

### 6.3 Bootstrap

**ZI-26. Table shapes.** Retractions need an index to be fast, but the
`CreateTable` event and the snapshot schemas do not mention keys. Add the
primary key columns to both. Other indexes and constraints are not replicated.
Create useful ones locally.

**ZI-27. Steps.** Persist the intent first, so that no crash leaves an unknown
slot behind on the source.

1. Check local names, database identity and cycles.
2. Store the subscription as `Bootstrapping` with a slot name built from the
   local database ID and the subscription ID.
3. Create the source slot with its snapshot at cut `S`.
4. Create the local tables, with primary keys, and load rows in transactions of
   bounded size.
5. In one catalog image, set the state to `Active`, the generation and
   `ddl_applied_ts = S`. Sync the WAL.
6. Call `complete_snapshot`, then follow the slot from `S + 1`.

Until step 5, reads of these tables fail with `SubscriptionNotReady`, so nobody
sees half a snapshot. The names must not exist yet. V1 does not merge into
existing tables.

| Crash | On the next attach |
| --- | --- |
| Before step 5 is durable | Drop the partial tables and the slot, then start again at step 3. |
| Between steps 5 and 6 | The local copy is complete. Call `complete_snapshot` again. |

The second case needs a new `Database::complete_cdc_bootstrap(slot, generation)`
that can be repeated. Today only the `CdcBootstrap` handle can complete a
bootstrap, and it does not survive a restart.

### 6.4 Following the source

**ZI-28. One commit at a time.** Apply each source batch as one local
transaction, in order. A local snapshot therefore always shows the state of one
source commit, across all tables of the subscription. Tables of different
subscriptions have no common cut. Local `commit_ts` values differ from those of
the source.

**ZI-29. Redelivery and acknowledgement.** Skip events up to the position.
Acknowledge only after the position is durable locally, so sync the WAL first.
The commits themselves do not wait for a sync (§11). A slot accepts only the latest delivered boundary,
so acknowledge before requesting the next event, at most once per second and
when idle. If only `Progress` arrived, acknowledge every 5 seconds at most:
storing it is a local commit, and two databases that follow each other would
otherwise answer each other's commits without end. Store `Progress` as a position too before acknowledging it.
Otherwise the check in ZI-31 would report a gap.

**ZI-30. DDL.** Apply schema events through the existing DDL functions.

| Source event | Local action |
| --- | --- |
| `CreateTable` (only with `AllTables`) | Create the table with the prefix and primary key. If the usual name of the key's index is taken, use another one. |
| `AddColumn` | Add the column. Store the new source schema version. |
| `RenameTable` | Rename to prefix + new name. |
| `DropTable` | Drop the table and its mapping. The subscription continues, even with no tables left. |

`TRUNCATE` arrives as row retractions, because a slot makes the source record
them. Each delta must match the stored source schema version and column count.

Two local conditions can block DDL. `DROP TABLE` is refused while any local
transaction is active. The applier retries, so **a long query on the copy delays
replication**. `DROP` and `RENAME` also fail while a local view reads the table.
This halts the subscription until the view is dropped.

**ZI-31. Checks on attach.** Halt if one of these holds:

| Observation | Meaning |
| --- | --- |
| Other database ID | Not the same source. |
| Slot missing, expired or other generation | The history is gone. |
| Source acknowledgement above the local position | The copy lost commits, for example after restoring an old backup. |
| Local position above the latest source commit | The source lost commits. |

**ZI-32. Failures.** Retry temporary failures with a delay of 10 ms up to 5 s:
source I/O, memory pressure, a full buffer pool, write conflicts, local
transactions that block a drop, and long queries whose old row versions fill a
page. A request above a memory limit is not temporary, and neither is local I/O,
which can leave the log in doubt. Halt on everything else, keep the position and
show the source commit and the error in `SubscriptionStatus`. Examples are:

- a retracted row that does not exist, which means that the copies differ
- a name that is already taken, or a schema mismatch
- a commit above a local limit
- a local synchronous view that rejects the commit, for example on `SUM`
  overflow or an event-time floor

After the cause is removed, the next attach tries the same commit again. There
is no command to skip a commit, since that would silently make the copies
differ. If the slot is gone, drop the subscription and create it again.

`CommittedWithDegradedCdc` means that the commit was applied. Advance, and show
the degradation in the status.

**ZI-33. Dropping.** `OnDrop::Keep` turns the copies into ordinary writable
tables. This is also how to promote a copy after losing the source.
`OnDrop::Drop` removes them. Try to drop the source slot if a source is
attached. If that fails, report the slot name, because **an abandoned slot makes
the source keep its CDC history** up to the retention limits.

**ZI-34. Chains.** Applied commits enter the local CDC log like all others. A
third instance can follow the copy. While a new subscription of the middle
instance loads, its rows arrive at the third one in several commits. The third
one does not know that they belong together, so **it can show a part of a table
until the middle one has finished loading**.

## 7. Errors and monitoring

| Error | Meaning | Caller |
| --- | --- | --- |
| `IngestConflict` | Rows changed since the application read them | Catch up, redo the edit, push again |
| `IngestRejected { relation, reason }` | The batch can never apply: outside the view filter, wrong computed column, weight above 1 with a key | Fix the batch |
| `IngestTargetInvalid(reason)` | Not an eligible target, or it changed | Resolve it again |
| `IngestSequence { expected, got }` | A batch is missing | Send the expected one |
| `IngestStreamFenced(name)` | A newer handle owns the stream | Stop this one |
| `ReplicatedTableReadOnly { table, subscription }` | Local write to a copy | Write at the source |
| `SubscriptionNotReady(name)` | The copy is still loading | Wait |

Constraint, memory and storage errors keep their existing types.
`IngestFrameCorrupt` reports a malformed frame.

`SubscriptionStatus` contains the state (`Bootstrapping`, `Detached`, `Running`,
`Retrying`, `Halted` or `Dropping`), position, latest known source commit, applied commits
and rows, the time of the last apply and the last error. `SHOW SUBSCRIPTIONS`
and `SHOW INGEST STREAMS` expose the same data in SQL.

## 8. Implementation notes

| Change | Place |
| --- | --- |
| Row location, checks and writes | New `src/ingest/`, on top of `TxnState` |
| View classification for materialized views | `src/sql/binder/view_dml.rs` |
| Table owner, subscription entries, `database_id` | `src/page/meta.rs`, `src/db/catalog.rs` |
| Primary key in `CdcDdlEvent::CreateTable` and `CdcSnapshot` | `src/cdc/mod.rs`, `src/cdc/codec.rs`, `src/cdc/subscription.rs` |
| Repeatable bootstrap completion | `src/db/cdc.rs`, `src/cdc/log.rs` |

The meta page, catalog, `CreateTable` encoding and `FDBZ` frames all count as
format V1, following the [compatibility policy](../AGENTS.md). Existing databases
must be recreated. Update `docs/STORAGE_FORMAT.md` with the implementation.

The applier must hold no transaction while it runs DDL, and no lock of one
database while it calls the other. Two instances in one process that follow each
other would deadlock otherwise.

## 9. Delivery and acceptance tests

Run the tests on a local file system.

| Milestone | Required observations |
| --- | --- |
| **M1. Tables** (§3.1–3.4, 3.6) | For random tables and deltas, the table changes by exactly the delta or not at all. Compare with a `ZSet` model. The table's CDC feed delivers the same delta. Cover keyless duplicates, `NULL`, `NaN`, `-0.0`, lists, overflow values, swapped unique values, each conflict kind, weight overflow and limits. |
| **M2. Streams** (§4.1, 4.2) | Crash before and after the commit, reopen and push again: applied once. Test gaps, repeated numbers, rejected batches, fencing and two racing handles. Push 100,000 batches while an old snapshot stays open. |
| **M3. Views** (§3.5, 4.3) | Run §2.1 on ordinary, sync, async and in-memory materialized views. Reject each ineligible shape with its reason. Hidden columns survive updates and get their defaults when the key changes. A key hidden by the filter gives `KeyExists`. The reference client converges under random concurrent edits, conflicts and reconnects, and never shows an edit twice. |
| **M4. Frames** (§5) | Every kind survives a round trip. Truncated, extended and bit-flipped frames fail without a panic or a large allocation, also with a corrected checksum. |
| **M5. Replication** (§6.1–6.3, 6.4 without DDL) | Random workloads on the source give equal tables at each position. Crash both sides at every step of ZI-27 and between commit and acknowledgement. Test predicates, a view with and without `key`, redelivery, a three-instance chain, a passed `DatabaseSource` through encoded frames, and local writes on every path of ZI-24. |
| **M6. DDL and failures** (ZI-30 to 33) | Each DDL event with a crash before and after. A blocked drop waits, a dependent view halts, and both continue afterwards. Each row of ZI-31 halts. Promotion makes tables writable. Mutual `AllTables` subscriptions are rejected. |
| **M7. Cost** | Measure single-row and 10,000-row batches with a primary key, a non-unique index and no index, and the replication rate while catching up. Report results before setting targets. |

Each milestone includes its documentation and passes
`cargo test --locked --all-targets`, Clippy and the formatting check. M2, M3 and
M5 also run the release concurrency suite.

## 10. Limits and known risks

**Not in V1:** a network protocol, authentication, writes on both sides,
last-writer-wins, triggers as ingestion targets, merging into existing tables,
replicating secondary indexes, views or CDC settings, and skipping commits.

**Known risks**

- **Changed keys.** An application that changes a key through a view silently resets
  the columns the view hides (D8). In §2.1, changing `id` from 1 to 2 sets `cost`
  from 12 to 0. Say so in the documentation. To keep hidden values, change the
  key on the base table.
- **Copied databases.** A file copy keeps its `database_id`. If a source is
  restored from an old copy and then moves past the replica's position, ZI-31
  does not notice. Recreate subscriptions after restoring a source.
- **Power loss on a copy.** It undoes up to about one second of replicated commits
  (§11). The source sends them again, unless it is lost at the same time.

## 11. Replicated commits do not wait for a sync

Added after M7. It keeps D7 and ZI-28: one source commit stays one local commit.

**Problem.** The source shares one WAL sync among commits of several threads. The
applier commits one at a time, so it needed one sync for each. With 8 threads on
the source, the copy applied 473 commits per second while the source made 1,911,
and the lag grew without limit.

**ZI-35. Commit without waiting.** The commits of the applier are written to the
WAL, but do not wait for a sync, whatever `sync_on_commit` says. This includes
the rows of the initial copy. All other commits of the database are as durable
as before.

This is safe because ZI-29 syncs the WAL before every acknowledgement. Rows and
position are in one transaction. If a power loss undoes the last replicated
commits, the position goes back with them, and the source sends them again,
since they were never acknowledged. The WAL is written in order, so a local
commit that is durable never depends on a replicated one that is not.

**ZI-36. Sync before anybody relies on it.** Sync the WAL up to the last
replicated commit

- before a durable CDC slot delivers an event, and when one is created. Otherwise
  the next database of a chain could be ahead of the copy after a power loss
- before the output of a durable view slot is stored
- before `OnDrop::Keep` drops the slot on the source, which could not send
  anything again after that
- when a step fails and when the source is detached, since the next
  acknowledgement can be far away

This must cost nothing in a database without replicated commits.

**What changes for users.** After a power loss, a copy can show a state that is up
to about one second older than what a query saw before. `wait_for_source_commit`
does not mean that the commit is durable on the copy. If the source is lost in
the same second, these commits are lost too. Ad-hoc CDC readers do not sync.

**Not chosen**

- **`sync_on_commit: false` for the copy.** This also makes local commits of that
  database less durable.
- **Several source commits in one local commit.** This also saves syncs, but gives
  up ZI-28.
