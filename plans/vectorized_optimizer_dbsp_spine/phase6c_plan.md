# Phase 6C implementation plan for durable materialized view Z-set replication slots

**Status** — Implemented, see the [results](phase6c_results.md). Originally proposed against `3f48105`. Implements [the specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) §§9.4, 10.5, 11 and 12. Requires [Phase 6A](phase6a_plan.md) for generation-bound slots and verified history and [Phase 6B](phase6b_plan.md) for durable definitions, replayable circuits and checkpoint pins. Read [CDC](../../docs/CDC.md), [DBSP views](../../docs/DBSP_ZSETS.md) and [storage layouts](../../docs/STORAGE_FORMAT.md) before changing persistence.

**Acceptance scenario** — Replicate `tenant_sales` to two destinations. One receives all changes. The other selects `tenant_id = 42 AND total >= 125`. After bootstrap at total 100, disconnect both, commit a sale taking the total to 150, then reverse it in a second commit. Crash before another checkpoint. On resume the first slot receives both replacements, the second receives an insertion followed by a retraction. Neither sees orders, other views or source DDL. Verify both histories for sync and async maintenance, including when no live reader was attached.

## Design and invariants

[View subscriptions](../../src/db/views.rs) already support a consistent snapshot and live deltas. [ViewCdcHub](../../src/dbsp/view.rs) bounds each queue and permits async coalescing without subscribers. The [base codec](../../src/cdc/codec.rs) rejects `ViewZSetDelta`. Keep those live and base interfaces. Add one unfiltered output log per durably subscribed view. All its slots share the same ordered producer, files and circuit. No per-slot DBSP state, base WAL payload changes, network transport or new SQL grammar.

| Cut | Meaning and owner |
| --- | --- |
| `H` | Verified committed database head from 6A, including verified intervals without frames. |
| `A` | Fully published view state. Use the sync publication boundary or the async worker's actual applied cut. |
| `C` | Durable 6B checkpoint. Its recovery pin protects base input after `C`. |
| `D` | Highest continuous cut durably represented by the output manifest, including proven empty intervals. |
| `L` | Inclusive retained output floor. An existing baseline at `L - 1` is sufficient. |
| `K` | One slot's durable acknowledgement or pending snapshot cut. It protects output after `K`. |

In steady state require `C <= D <= A <= H` and `L <= K + 1 <= D + 1` for every usable generation. During recovery `A` starts at `C` and may temporarily trail `D`. Preserve `D`. A subscriber can be on either side of `C`. Waiting for subscribers before checkpointing would couple base retention to disconnected destinations.

**Example** — Recover `C = 100`, `D = 108`, `K = 103`, `H = 110`. Apply 101–108 to restore the circuit, retain the original output through 108 and generate output for 109–110. The slot resumes at 104. A second crash after publishing 109 repeats the procedure with `D = 109`. Compare the ordered changes at each cut as well as the final multiset.

## P6C.1 — Extend the slot directory and API

**Files** — `src/cdc/{mod,manifest,subscription,reader,log}.rs`, `src/db/{cdc,views}.rs`, new `src/db/view_replication.rs`, `src/error.rs` and `src/lib.rs`.

| Proposed Rust operation | Result |
| --- | --- |
| `db.create_view_cdc_slot_with_snapshot(name, view_name)` | Pending `CdcSlot` and `CdcViewSnapshot` at a single applied cut `S`. |
| `db.create_filtered_view_cdc_slot_with_snapshot(name, view_name, predicate)` | Same contract with one deterministic Boolean expression over the view output. |
| `db.create_view_cdc_slot(name, view_name, from_commit_ts, predicate)` | Ready slot for a compatible destination already initialized through `from_commit_ts - 1`. The predicate is optional. |
| `db.open_cdc_slot(name)` | The 6A `CdcSlotReader` with a view source, `next_event()`, `next_event_blocking(timeout)` and `ack(through_commit_ts)`. |
| `db.list_cdc_slots()`, `db.drop_cdc_slot(name, generation)` | Inspect source, progress, pending and expiry state or remove the exact generation. |

1. Extend Format v1 in place. Add `CdcSubscription::View { view_id, predicate }`. Resolve names against a durable registration. Persist its ID, output epoch, canonical definition and output schema identity, plus the 6A predicate bindings. Reject mixed scopes, missing views and incompatible bindings. Reject view tags on base-only creation paths.
2. Keep `cdc/manifest.current` authoritative for all slot names, generations, states and bookmarks. Use the first slot's checked generation as the epoch ID. Further slots reference that epoch even after its first slot drops. Never reuse published IDs. Prevent abandoned staging directories from being adopted on allocation retry.
3. Dispatch by persisted source, including coverage, waits, expiry, bootstrap completion and GC. Close name-only and raw log bypasses. Revalidate generation and epoch after blocking operations. Recompile predicates against the recorded output schema on reopen. A predicate change requires a fresh bootstrap.
4. Serialize enrollment and last-slot removal against 6B view DROP. Reject view DROP before WAL append or `begin_drop` while an enrollment reservation or any named generation references the view, including expired and pending slots. Reusing a name cannot revive an old handle.

**Gate** — Reopen a base slot and two differently scoped view slots with colliding name attempts. Reject malformed descriptors, stale completion and acknowledgement handles and DROP during enrollment. Verify that raw and live readers retain their existing behavior.

## P6C.2 — Store a verified output prefix

**Files** — New `src/cdc/view_log/{mod,codec,manifest,writer,reader}.rs`, shared block codec and `src/bin/` inspection support.

- Use `views/v_<view_id>/cdc/e_<epoch>/manifest.current` and `seg_<id>.vclog`. Keep the 6B checkpoint manifest and its run cleanup separate. Record Format v1, view and epoch identity, binding fingerprint, initial cut, `L`, `D`, ordered segment ranges and exact committed byte extents. Keep bookmarks solely in the slot directory.
- Write a commit header with original `commit_ts` and `txn_id`, bounded weighted `FDBB` blocks and a trailer verifying block count, total length and checksum. Use checked little-endian lengths, bounded metadata, CRC32C and sparse timestamp seeks. Validate order, identities, weight alignment, schema, Arrow buffers and complete framing before delivery. Rotate between commits. A commit can exceed the segment target and base frame size.
- Stream the consolidated `SpineSnapshot` with `scan_all` and `next_payload_batch`. Preserve signed weight pieces and checked wide consolidation semantics. Omit net-zero rows. Do not expand multiplicities or materialize an entire transaction in RAM. Charge buffers, retained snapshots, temporary runs and descriptors to the shared execution resources.
- Group complete commits. Confirm WAL durability through the sampled cut even with `sync_on_commit = false`. Coordinate the captured WAL fence with reset. Sync data and new directory entries, sync a temporary manifest, rename atomically and sync its directory before publishing `D` or waking readers. Apply the same protocol to empty progress. A sync failure after rename retains both possible file sets and the old visible cut until resync or reopen resolves it.

**Gate** — Round-trip a multi-block spilled delta and a progress-only interval. Inject failure after each write, sync, rename and rotation. Verify that only complete published commits are readable. Exercise malformed lengths, missing, null or zero weights, wrong IDs, bad checksums and a torn final block.

## P6C.3 — Enroll and bootstrap without a gap

**Files** — `src/db/{view_replication,view_checkpoint,views}.rs`, `src/dbsp/view.rs` and the slot and epoch manifests.

1. Reserve the name and registration, serialize first enrollment with the 6B checkpoint coordinator and prepare the bounded producer resources. Enter `ViewCdcHub::begin_enrollment` before taking publication locks. Wait out any existing async coalesced step. Keep `try_begin_coalesce` disabled continuously from capture through the last usable generation, including pending bootstraps and disconnected consumers.
2. At one publication boundary capture immutable output at `S` and arm capture for commits strictly after `S`. On first enrollment also capture all 6B operator state and the required sync dependent closure. Use `published_view_frontier` with the verified committed cut for sync views. Never substitute the newest reserved or MVCC timestamp. A lagging async snapshot starts at its own applied cut. Release gates before disk work or scanning.
3. For the first slot publish the 6B checkpoint at `S` in child-first order. Honor existing output fences on subscribed descendants. Initialize and sync the private epoch with `D = S`, `L = S + 1` and no synthetic delta. Protect the checkpoint against replacement until activation. Recheck registration, continuity and epoch before persisting the pending slot at `K = S`. Only then return the snapshot and allow newer checkpoints under P6C.5.
4. For another snapshot in the same epoch install a provisional output pin at `S` during capture, wait off-gate until `D >= S`, then atomically replace that pin with the pending slot. For a historical start require an existing active epoch, a positive timestamp and `L <= from_commit_ts <= D + 1`. Check coverage and install the pin under the retention interlock. Reject attempts to recover history predating the epoch.
5. Stream consolidated output with its actual weights using P6C.6. A complete scan yields a generation-bound completion handle. After durable destination installation and receipt, recheck coverage, mark ready and start at `S + 1`. Release immutable owners on completion or cancellation. No MVCC transaction is needed for this scan.
6. On prepublication failure release reservations, provisional pins and private resources. A successfully installed 6B checkpoint remains valid. On uncertain publication preserve assets and resolve the authoritative manifests before retry. A crash with a pending generation requires DROP and a new snapshot. Never infer successful destination installation from a bookmark.

**Gate** — Pause at capture, checkpoint sync, pending publication and completion. Race commits, async catch-up, a second slot, GC, checkpoint and DROP. Verify a complete snapshot plus exclusive tail, including an empty view, and that commits continue during the scan.

## P6C.4 — Capture each published commit and repair missed handoffs

**Files** — [View publication and async worker](../../src/dbsp/view.rs), `src/db/{mod,view_replication,view_recovery}.rs` and the output writer.

1. Audit optimistic, exact, cascaded and async publication through `MaterializedView::publish_locked`. Hand off the final output delta and original transaction identity once per commit. Use a preallocated, byte- and entry-bounded queue per active view. Transfer an immutable handle before exposing the new applied cut. Keep allocation, predicate evaluation, file I/O, waiting for capacity and final destruction of retired runs outside Stage 3. Unsubscribed views allocate no output queue or files.
2. Run one ordered writer per epoch on bounded background resources. Sample a fully published frontier and queue boundary together, then drain the proven prefix. Include empty results, unrelated inputs and DDL-only or frameless intervals proven by 6A and the view's applied frontier. Account for sync commits that skip circuit evaluation and async progress without `publish_locked`. Never infer absence from an empty queue, a timeout or a worker error. Keep live barriers tied to application, independent of output sync.
3. If an entry cannot fit, latch the first missing boundary before advancing application. Stop accepting later entries for this prefix. Drain the safe prefix, retain `D` and schedule repair. Handle writer failure similarly. A live subscription queue can expire and `last_delta` can be overwritten, so neither provides recovery history.
4. For repair, lease the current 6B checkpoint and required upstream generations with their base replay pins. Rebuild private circuits under the shared memory and FD budgets. Apply one committed step at a time through a sampled published cut. Suppress output through `D` and serialize later results using P6C.2. Keep normal maintenance running. To switch back, arm a fresh queue for commits beyond a fenced applied cut under the publication interlock, replay through that cut, then drain the queue. If it overflows again, repeat from the newest durable boundary. Release all private state and pins.
5. Retry transient I/O or admission failures with bounded backoff. Report stalled production to readers caught up at `D` and to checkpoint callers. Propagate terminal async errors and wake waiters on failure, shutdown or DROP. Stop and join outside gates. If a hard cap removed required repair input, follow P6C.5. Never certify a gap as progress or roll back an already committed transaction.

**Gate** — Stall the writer until the queue fills, overflow with one large delta, then repair while commits continue. Compare per-commit output with a reference run. Repeat with no reader, a stalled live reader, an aborted transaction, a failed async step and an async burst whose effects cancel across commits.

## P6C.5 — Coordinate checkpoints, restart and history loss

**Files** — `src/db/{mod,checkpoint,view_checkpoint,view_recovery,view_replication}.rs` and output manifests.

**Checkpoint rule** — Before publishing a captured cut `T` for an active epoch, require `D >= T`. Request writer flush or repair outside commit, publication and WAL reset locks. Revalidate registration, epoch and the fence before rename. Preserve `C_parent <= C_child` independently for sync dependencies. A blocked child prevents its parent passing it. On failure retain the older checkpoint and pin. The writer must never need the checkpoint pass mutex held by its waiter. Keep the 6B physical checkpoint and WAL reset rules, with no additional mandatory commit sync.

**Open sequence**

1. Recover WAL, catalog, 6A slot directory, base coverage and provisional pins in 6B order. Resolve every referenced active epoch before sweeping files or starting workers. Validate definitions, committed extents, checksums, ordering, `C <= D <= H` and each usable slot's bounds. Truncate only bytes beyond the authoritative extents. Never promote a temporary manifest or infer `D` from file length.
2. Restore per-commit capture before async consumption. Use 6B's topological replay from each circuit's own `C`. Feed children at the original timestamp even when a parent's output was already logged. Suppress re-append through each view's `D`. Route only the missing suffix to its ordered writer, without live notifications, base CDC writes or new transaction IDs. Recheck `D` after interrupted repair.
3. Bring sync state to `H` before exposure. Async state can catch up behind existing barriers. Readers see only the validated output prefix. A recovered async circuit trailing `D` must catch up through `D` before offering a new snapshot. Reopen pending generations as pending. Do not advance consumer acknowledgements during replay.

| Failure | Required result |
| --- | --- |
| Missing temporary tail or crash before output manifest publication | Resume from the last durable `D` using checkpoint and base history. |
| Retryable projection, storage or resource failure | Preserve WAL, checkpoint and pins. Report the failure and retry without skipping work. |
| Missing checkpoint or permanently lost required input | Before 6B reseeding, prove output continuity through the new seed cut. If that is impossible, durably expire affected generations and end their epoch first. Protect unrelated slots. |
| Invalid referenced manifest, missing committed bytes, wrong identity, `D > H` or `C > D` | Fail recovery with contextual corruption. Preserve files for diagnosis. Never substitute empty progress or silently reseed. |
| Interrupted expiry or cleanup | Honor durable slot state first. Repeating cleanup can leave extra files temporarily, never a usable slot pointing to deleted history. |

**Gate** — Test `C < D`, `C = D`, `K < C` and `K > C`, different parent and child cuts, crash during repair and another crash before checkpoint. Force a missing suffix with an unchanged final snapshot. Require expiry even if comparing the two endpoint snapshots would show no difference.

## P6C.6 — Deliver weighted events and acknowledge durable work

**Files** — `src/cdc/{reader,subscription}.rs`, output reader, `src/db/view_replication.rs` and [DBSP consolidation](../../src/dbsp/ops/mod.rs).

- Start at `K + 1`. Sample `D`, pin the required files and validate complete commits. For a match return one `CdcReadEvent::Batch(CdcBatch)` with original `commit_ts`, `txn_id` and exactly one `CdcEntry::ViewZSetDelta { view_id, view_name, delta }`. Keep base rows, DDL, operator state, upstream deltas and other views out of the result.
- Reuse 6A's deterministic `VecExpr` on the output schema for snapshot and tail. Select only SQL TRUE. Process positive and negative images independently, preserving full rows and weights together. Repack selected byte-view payloads to exclude unselected backing bytes. Filtering leaves circuit input and the shared output log unchanged.
- Construct a replayable spillable `SpineSnapshot` using `SpineFactory::create_temp_consolidator` and `DeltaConsolidator`. Finish validation and consolidation before returning the event. Keep memory charges and file owners alive through the last alias. A failure on the last block releases temporary work and leaves the commit retryable.
- Return `Progress { through_commit_ts }` for verified empty intervals and fully filtered commits. Bound examination under continuous unmatched traffic. Never pass an undelivered batch. Honor timeout, cancellation and generation changes. Recheck expiry during reads, completion and acknowledgement.
- Apply the signed changes and a receipt keyed by `(slot_name, generation, commit_ts)` in one destination transaction. Acknowledge only after durable application. Reuse 6A monotonic delivered-boundary checks, idempotent repeats and persist-before-GC ordering. A crash after destination commit can redeliver the batch. Deduplicate with the receipt before applying weights again.

**Gate** — For a bound predicate `P` and every delivered cut `t`, check `P(V[S]) + sum(P(delta V[u]), S < u <= t) = P(V[t])` as multisets. Include duplicate rows, NULLs, membership crossings, no-op updates, late evaluation failures, low-memory spill and a progress-only acknowledgement followed by reopen.

## P6C.7 — Retain and retire output independently

**Files** — `src/cdc/{manifest,log}.rs`, output GC and `src/db/{view_replication,views}.rs`.

1. Compute the per-epoch minimum over nonexpired `K` and provisional pins. Reclaim sealed segments ending at or below it. Advance `L` only across proven coverage. Keep the active segment bounded by rotation. View acknowledgements never enter base GC. Checkpoint lag can still increase base retention until production catches up.
2. Add `CdcConfig::view_max_retention_bytes` with a proposed 4 GiB default per subscribed view. Account separately for shared output, staged writes and leased retired bytes. If retention must cross a pin, persist expiry for only the overtaken generations in the global directory before advancing the epoch floor and unlinking. Abort overtaken provisional enrollments. If a transaction exceeds the cap, stop staging at the limit, expire all slots needing it and retire the epoch. Never split delivery or continue through a partial commit.
3. Serialize slot changes with GC decisions. Recheck identities and pins before publication. Persist the epoch manifest before deletion. Honor the 6B directory and reader leases across FD eviction. Surface `CdcSlotExpired` with the requested and available positions. Keep expired names inspectable and droppable. Require a fresh snapshot after expiry.
4. After durable removal or expiry of the last usable slot, retire the epoch, stop capture, release the coalescing restriction and reclaim only unreferenced files. Retain expired descriptors as tombstones until explicit DROP. A future subscription starts a fresh epoch. On startup sweep only recognized abandoned epochs after validating the slot directory. Never remove a checkpoint, base segment or leased file.

**Gate** — Run fast, slow and pending consumers beside a base slot and a second replicated view. Verify equality at the retained floor, forced loss one commit beyond it, failed expiry persistence, reader leases across GC, last-slot DROP and fresh enrollment after restart.

## P6C.8 — Verification and sign-off

| Suite | Evidence |
| --- | --- |
| [CDC](../../tests/cdc_tests.rs) | API lifecycle, weighted snapshot and tail, filters, progress, historical starts, receipts and isolation from base and live consumers. |
| [DBSP](../../tests/dbsp_circuit_tests.rs) and [differential matrix](../../tests/differential_matrix_tests.rs) | Compare every original commit with SQL multiset differences for projections, joins, aggregates, windows and cascades in both modes. Include cancelling commits while disconnected. |
| [Recovery](../../tests/recovery_tests.rs) and codec unit tests | Reopen at every publication, checkpoint, acknowledgement, expiry and cleanup boundary. Check repeated crashes, corruption, WAL reset, reseed and zero base scans on the covered path. |
| [Concurrency](../../tests/concurrency_tests.rs) and [database hooks](../../src/db/tests.rs) | Race enrollment, writer repair, blocked reads, DROP, shutdown and checkpoint. Exercise tiny budgets, FD eviction and stalled I/O without unbounded queues or commit-path syncs. |

**Measurements** — Compare no subscription, one slot and several overlapping slots on the same view. Record commit latency, WAL syncs, producer CPU, output bytes, queue high water, `A - D`, `D - K`, checkpoint waits, repair work, spills, retained bytes and expiry counts. Demonstrate one copy of output history per view, no new output work for unsubscribed views and bounded memory for a delta larger than the configured memory budget. Measure the async throughput cost of disabling coalescing.

**Landing order** — Land the descriptor and codec internally, then enrollment, writer, replay and checkpoint fences. Enable public creation only once delivery, expiry and cleanup work across restart. Update [CDC](../../docs/CDC.md), [DBSP](../../docs/DBSP_ZSETS.md), [Rust API](../../docs/RUST_API.md), [storage format](../../docs/STORAGE_FORMAT.md), [architecture](../../docs/ARCHITECTURE.md), [configuration](../../docs/CONFIGURATION.md), [operations](../../docs/OPERATIONS.md), [errors](../../docs/ERRORS.md) and [README](../../README.md). Document destination receipts, lag, recovery limits and the live subscription alternative. Update the identifier gate if public names change.

Run from the repository root after verifying local disk type and free space. Substitute another local disk if `/var/tmp` is NFS or tmpfs.

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
work_dir="$(mktemp -d /var/tmp/fdb-phase6c.XXXXXX)"
export TMPDIR="$work_dir" CARGO_TARGET_DIR="$work_dir/target"
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=2

cargo test --locked --lib
cargo test --locked --test recovery_tests --test cdc_tests --test dbsp_circuit_tests
cargo test --locked --test differential_matrix_tests --test docs_tests
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests --test zz_recursion
cargo test --locked --release --lib db::tests::adversarial
git diff --check
```
