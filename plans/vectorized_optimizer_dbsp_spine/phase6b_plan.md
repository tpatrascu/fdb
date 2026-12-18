# Phase 6B implementation plan for durable view checkpoints and log-based recovery

**Status** — Implemented on top of `3a5f176`, see the [Phase 6B results](phase6a_results.md#phase-6b-implementation-results). Originally proposed against `3f48105`, after [A4](architecture_review_plan_A4_results.md) and [A6](architecture_review_plan_A6_results.md). The [specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) defines the deliverables in §§10.4 and 12 and the supporting contracts in §§4, 8, 9.3–9.5, 10.1–10.3 and 11. Read [Storage format](../../docs/STORAGE_FORMAT.md), [CDC](../../docs/CDC.md) and [DBSP views](../../docs/DBSP_ZSETS.md) before changing persistence.

**Prerequisite** — [Phase 6A](phase6a_plan.md) implements scoped external slots, verified CDC history and the admitted decoder. Phase 6B adds durable view state and recovery pins. A slot can exclude every row of a source table while its sync and async views still receive every required change. The two features share retention and decoding infrastructure. View progress never acknowledges an external slot.

**Acceptance scenario** — Checkpoint a view at commit `C`, commit more changes through `H`, vacuum the sources, then crash without another checkpoint. On open, a sync view must equal the defining query at `H` before the first read. An async view must reach the same result behind its existing barrier. With a valid checkpoint and retained history, both paths must read **zero base rows for view recovery**. A subsequent retraction must also produce the correct result. Matching the saved output alone cannot establish that the internal state was restored.

## Starting point and decisions

| Existing implementation | Phase 6B change |
| --- | --- |
| [Page metadata](../../src/page/meta.rs) already encodes `ViewCatalogEntry` and `next_view_id`. [Catalog writes](../../src/db/catalog.rs) copy `views_catalog` unchanged. | Make the WAL-recovered catalog authoritative for membership, identity and binding. Persist CREATE and DROP even without a database checkpoint. |
| [View creation](../../src/db/views.rs) pins a snapshot and CDC, bootstraps off the DDL gate, then closes the sync tail or starts a worker. | Keep this protocol and route every success path, including gated fallbacks, through one durable registration function. |
| [Circuits](../../src/dbsp/circuit/mod.rs) and [spines](../../src/exec/spill/spine/mod.rs) can flush in place. The factory's directory mode assigns per-spine subdirectories and restarts counters at one. | Add a read-only capture and an inverse restore operation. Export immutable state into one run namespace per view. Keep normal spill, operator scratch and intermediate merges ephemeral. |
| [CDC](../../src/cdc/log.rs) uses one in-memory watermark per view. Sync seeding releases it and async consumption advances it. [Open](../../src/db/mod.rs) projects WAL with an empty registry. | Retain replay history from each durable checkpoint. Restore protection before projection can rotate or collect segments. |
| [Database checkpoint](../../src/db/checkpoint.rs) holds the exclusive checkpoint gate through physical checkpointing. | Complete a view checkpoint pass before the physical phase. Keep long view writes outside the gate and preserve the existing CDC-before-WAL-reset ordering. |

Keep Format v1 and update it in place. No migration, old-layout reader, new runtime or Phase 7 operators. [Phase 6C](phase6c_plan.md) adds durable output replication under §10.5. Keep the following integration points available in 6B. Keep §11.1's `CdcConfig::enabled = false` default for databases without consumers. A durable view of **either** mode forces logical recording even with that setting. Keep the existing single group sync on the transaction path.

### Recovery invariants

- `H` is the latest **committed** timestamp recovered from the database, including checkpointed commits. A reserved slot, an aborted tail, the last nonempty CDC frame and an async worker's read position can all differ from `H`.
- `S` is a consistent seed snapshot. `A` is the cut reflected by the captured circuit. `C` is the cut in a durably published manifest. At restart validate `S <= C <= H`, restore at `A = C`, then advance `A` through the covered tail. The catalog's `created_at_commit_ts` stays fixed at the original seed cut. Never advance it on refresh.
- The catalog alone decides which views exist. A manifest can accelerate restoration of exactly one catalog definition. A stale directory cannot recreate a dropped view. WAL remains the sole authority for base commits.
- Replay the **exclusive** lower bound `(C, H]`. A retained floor of `C + 1` is sufficient. Validate the first required timestamp, so normal GC of the segment ending at `C` cannot force a rebuild.
- For each sync dependency `parent → child` with usable manifests, preserve **`C_parent <= C_child`**. Recovery relies on base deltas even when 6C retains selected view outputs. A parent already restored past a child's next required commit cannot regenerate that commit's output from the live subscription hub.

## P6B.1 — Persist a reproducible view definition

**Files** — `src/page/meta.rs`, `src/wal/recovery.rs`, `src/db/{mod,catalog,views}.rs`, `src/sql/{views,binder/scope,binder/preprocess}.rs`, `src/sql/opt/stats.rs`.

1. Retain the six specified entry fields. Store the query text, preserving the Rust and SQL paths' existing `sql_definition()` contract. Extend the v1 entry with the resolved output names, **direct** upstream view IDs and direct table binding stamps (ID, schema version and visible column count). Keep sorted, deduplicated source table IDs for dependencies and CDC filtering. Distinguish the raw references recorded by `BoundViewPlan` before simplification from the effective scans after async inlining. Preserve dependencies even for `LIMIT 0`.
2. Rebind in dependency order through a catalog adapter shared by query binding, `BoundViewPlan::bind`, metadata computation, validation and lowering. Supply upstream schemas and fresh registration IDs from already planned definitions. Retain the sync-over-async rejection, cycle checks and inlining depth bound. Reject duplicate IDs or names, table/view name collisions, missing sources, substituted identities, invalid modes and impossible creation cuts. Use the same stack budget and parser limits as CREATE. Only accept one query and never execute persisted DDL.
3. Reapply the saved names before downstream binding. The preprocessor extracts only the query after `AS`, which loses aliases in `CREATE MATERIALIZED VIEW v(x) AS ...`. Bind each base relation against its creation-time column prefix, including defaults and the correct virtual column position. This preserves `SELECT *` and unqualified references after `ADD COLUMN`. Validate that each prefix still agrees with the catalog. Keep current-schema validation for new DDL and allow compatible historical and wider deltas during replay.
4. Make DBSP planning reproducible. The current `Database` stats provider calls `split_table_morsels`, and changing cardinalities or unique indexes can change the state layout. Use a catalog-only `TableStatsProvider` for durable CREATE, reopen and `EXPLAIN DBSP`, with stable estimates from bound schemas and no mutable index facts. Run the shared optimizer with `enable_access_paths = false` for DBSP. Verify stable tie-breaking, operator order and expression encoding across processes. Leave ordinary SQL costing intact.
5. Persist a checked view-ID high-water mark with prospective catalog images, including DROP. Combine it with meta and recovered IDs on open, including after a WAL-only create/drop cycle. Replace unchecked `id + 1` and reject exhaustion. Keep `registration_id` process-local. Resolve orphan directories before assigning their IDs to new views.
6. Update v1 encoders, minimum lengths, fixtures and bounds together. Reject unknown tags, trailing bytes, overflows and counts that exceed remaining input before allocating. Keep the single catalog page. Serialize the prospective image before expensive work when possible and again against the current catalog at publication. `PageFull` must leave no registration or durable definition. Audit existing large SQL fixtures against this limit.

**Gate** — Round-trip both modes, quoted names, aliases, raw and inlined dependencies and empty sources. Change row counts, indexes and table width between two lowerings. Require identical state descriptors and zero optimizer reads of base trees during rebind. Exercise page-full, corrupt counts and ID exhaustion.

## P6B.2 — Capture and restore every stateful operator

**Files** — Add `src/dbsp/checkpoint.rs`, a circuit-local checkpoint module and a spine-local checkpoint module. Keep access to private state in `src/dbsp/{circuit,ops}/`, `src/dbsp/view.rs` and `src/exec/spill/spine/`.

Define a single exhaustive inventory used by capture, validation and restore. Address a slot by stable topological operator ordinal, operator kind, role and optional aggregate ordinal. Record the ordered inputs, operator parameters, resolved columns, expressions, types, key encoding and output schema in a deterministic layout description. Encode stable tags and values explicitly, including float bits. Exclude runtime IDs, estimates, pointers, hash-map order and debug strings. Compare the layout and definition on reopen before attaching runs.

| Owner | Required slots |
| --- | --- |
| Every circuit, including linear, constant and empty queries | Canonical full-row output spine |
| Distinct | Integrated input weights |
| Inner and cross joins | Left and right traces |
| Left, semi and anti joins | Left and right traces and the optional right-count trace when present |
| Group by | Group state including exact accumulators, plus each present extremum and distinct trace keyed by aggregate index |
| Window and TopK | Ordered input including encoded partition, order and tie-break keys |
| Scan, ViewScan, Values, Empty, filter, project, union and negate | No private spine. Include their semantics and edges in the layout. |

- Capture immutable `SpineSnapshot` owners, schema, key policy and Bloom settings. Represent an empty slot explicitly. Visit shared operators once. Never persist prepared updates, seed staging, last deltas, queues, subscriptions, reservations or worker state.
- For sync capture, briefly drain commits with `checkpoint_gate.read()` then `commit_ddl_gate.write()`. Sample the fully published committed cut and capture the requested sync closure there, including unchanged views. For async capture, take the circuit and progress locks in publication order and use the worker's actual applied cut, including proven empty advances. Do this outside the sync gate. Preserve the existing lock order in `MaterializedView`. Pre-size and admit capture metadata before the critical section, retry on registry changes, and release locks before disk work or memory waits.
- Do not use `MaterializedView::flush_all_spines_to_disk` as a checkpoint. It rewrites live state, can partially succeed and is also used for memory relief. Export a detached snapshot through the existing bounded `MergeCursor` and `compact_runs_to_disk_inner` machinery, with ephemeral intermediate passes and a durable **final** writer. Start with one consolidated L2 run per nonempty slot. Retain split weight pieces, wide arithmetic, original encoded keys, sort directions and prefix Bloom policies. Reuse an unchanged already-durable run when its immutable identity and slot match. Measure the cost of rewriting changed slots.
- Reopen via `RunFileReader::open_managed` using the database's `MemoryManager` and `RunFdPool`. Validate file size, descriptor, sorted and weighted flags, schema, key policy, index, Bloom metadata and run statistics. Keep data block CRC checks lazy on read. Restore L2 and a charged published run list with empty L0/L1, `LEVEL_FANOUT` headroom for optimistic appends and zero resident run payload bytes. Future spill remains ephemeral.
- Install into a private, freshly lowered circuit only after all slots validate. Share the post-bootstrap transition with `bootstrap_from_snapshot` to set `bootstrapped` and consume `Values.init_rows` once. Derive the output snapshot and optimistic weight bound from restored runs through `MaterializedView::new`. Initialize progress at the actual recovered cut without emitting historical view CDC.

**Gate** — For each row of the inventory, capture, drop all original owners, restore, then apply identical signed changes to a reference circuit and the restored one. Compare exact output deltas and snapshots. Cover empty global aggregates, split weights, the last duplicate, deletion of an extremum, NULL padding transitions, residual joins, shifted ranks and TopK offsets. Refuse missing, duplicated or exchanged roles. Test small budgets, paged indexes, FD eviction and resource release on a failed last slot.

## P6B.3 — Publish an atomic v1 checkpoint

**Files** — `src/dbsp/checkpoint.rs` and submodules, `src/exec/spill/{run_file,spine}/`, `src/db/view_checkpoint.rs` (new). Reuse [run encoding](../../docs/STORAGE_FORMAT.md) and [directory sync helpers](../../src/cdc/manifest.rs).

```text
<db_dir>/views/v_<view_id>/
    run_<run_id>.spine
    run_<run_id>.spine.tmp
    manifest.<applied_ts>.tmp
    manifest.current
```

Use a checked, view-wide run allocator seeded above all recognized existing names. The factory's `spine_<idx>` allocation order is unsuitable for persisted identity. Create staging files exclusively. Never replace a referenced run. Use owner-only permissions consistent with spill files and sync newly created parent directory entries.

**Proposed manifest** — Little-endian magic `FDBV`, version 1, encoded length, view ID, creation cut, checkpoint cut, definition and layout descriptors, slot count, ordered slot records and trailing CRC32C over all preceding bytes. Each slot contains its identity and a counted list of numeric run IDs with expected lengths and row counts. Support zero or one run per slot in this implementation. Derive paths from checked IDs only. Bound file length and counts against the expected layout and managed workspace before decoding. Reject duplicate run IDs, wrong ownership, unknown tags, mismatched lengths and trailing bytes. Document byte offsets and add golden fixtures alongside the codec.

### Publication order

1. Serialize checkpoint passes with one database-scoped coordinator. Keep the pass mutex separate from the short registration and manifest publication lock. DDL never waits for a pass while holding a gate. Bind requests to view ID and registration. Capture as in P6B.2. Ensure WAL through the captured state is durable before making the manifest authoritative, including when `sync_on_commit = false`. Use a captured WAL fence with `sync_up_to` or `flush_sync` outside publication locks. Serialize with WAL reset.
2. Write each new run with `create_directory_spine_in_pool` and `finish_with_sync` enabled. Sync final names in the view directory before referencing them. Clean empty outputs and intermediate files. A write failure leaves the live circuit and previous manifest untouched.
3. For a 6C subscription, first verify durable output through `A` as described in P6B.6. Write and sync `manifest.<A>.tmp`. Recheck registration, dependency ordering and monotonicity under the publication lock shared with DROP. Mark the generation pending and rename to `manifest.current`. Release the lock for directory sync, then finalize only against the same registration. Keep pending files protected if DROP races the sync. Use only `manifest.current` for recovery. Never promote a temporary manifest, even one with a valid checksum.
4. Once the directory sync succeeds, publish `C = A`, notify CDC and schedule reclamation. If rename succeeds but directory sync fails, retain **both** possible run sets and the earlier pin. Resolve the uncertain publication by a successful resync or reopen before superseding it. A later GC failure cannot undo the durable checkpoint.
5. Reclaim runs absent from the current manifest only after pending exports and all live readers release them. The FD pool reopens by path. Unlinking on manifest replacement alone breaks an evicted reader. Track retired paths with weak reader references and defer unlink outside publication locks. Extend the database directory lease to surviving durable readers so a later opener cannot sweep their paths. Release retired files on the next cleanup pass or open after the last reader drops.
6. On startup under the directory lock, inventory current manifests before sweeping. Remove only recognized orphan runs, staging files, abandoned index scratch and dropped-view artifacts. Leave unrelated files and symlinks alone. Preserve evidence on invalid current manifests or failed validation. Never sweep a configured external spill root as a view directory. Reserve the nested `cdc/` directory for 6C. Its epoch cleanup uses the durable slot directory and reader leases.

**Gate** — Inject failures after run creation, run sync, manifest write, file sync, rename, directory sync, pin change and unlink. Reopen at each boundary and verify one complete old or new generation, safe repeat cleanup and no prematurely advanced pin. Hold a snapshot through replacement and DROP, evict its FD and rescan successfully.

## P6B.4 — Integrate durable view pins with Phase 6A retention

**Files** — `src/cdc/{log,manifest,reader}.rs`, `src/db/{mod,cdc,txn}.rs`, `src/dbsp/view.rs`, `src/wal/{record,recovery}.rs`, `src/mvcc/txn.rs`.

1. Split the current `view_watermarks` into independently owned seed pins, async consumption positions and durable recovery pins. A typed key or separate maps work. Compute the minimum across these and durable base-slot acknowledgements in every GC path, including rotation, acknowledgement, drop and flush. Include all recording consumers in `should_record`, the idle transition, wakeups and stats. Never treat a pin as evidence of a published commit.
2. Install a recovery pin at the seed cut before releasing the temporary pin. Keep it even when a sync view is current or an async worker advances, stalls or fails. Advance it only after P6B.3 succeeds. Notify the log to run its existing persist-before-unlink GC protocol. If GC persistence fails, keep history conservatively and retry. Release pins on durable DROP after the worker stops. Maintain `delta_recording_armed` and the existing `CdcConsumerRaced` check for transactions begun before a consumer appeared.
3. Split database startup into CDC sanitization and consumer initialization. Today `CdcLog::open` clears `recording_complete_from` when configuration and slots are off. Defer that decision until WAL recovery reveals the catalog. Install provisional pins (zero is conservative) **before** any `append_recovered`, rotation or `flush_and_sync`. Replace pins with verified cuts after manifest validation. Preserve standalone CDC open behavior and the first-frame floor across an empty reopen.
4. Keep the hard retention cap. Use `history_available_from`, `min_available_commit_ts`, the recorded coverage interval and `CdcSlotExpired` to decide if the complete required suffix exists. Check again at consumption. Forced eviction may cross any pin. Existing live async terminal-error and external slot-expiry semantics still apply. A pin never retains MVCC versions after snapshot seeding.
5. Use the committed head verified in P6A.5 for view cuts and barriers. Keep allocation and publication cursors separate. Verify that workers see DDL-only and frameless tails after projection. An aborted final slot cannot raise the committed head.
6. Apply P6A.5's persistent gap markers to view recovery. Resolve pending gap flags before selecting a replay path. A checkpoint earlier than `reseed_through` must rebuild even on a later clean open. A verified WAL refill can clear a pending recoverable tail loss. Retain the retryable projection error and WAL-preservation rules.

**Separation from external slots** — Use 6A's coverage checks and source table pruning, bypassing slot predicate binding, progress events and acknowledgement logic. Keep `CdcSlotReader` out of `DbspCircuit`, seed replay and async workers. Retain 6A subscriptions, generation allocation and pending bootstrap state on every CDC manifest rewrite. An expired external slot must not force a view rebuild when the view’s own required interval is covered.

**Gate** — With CDC disabled and no slot, a sync-only view forces WAL chunks and frames before and after reopen. Pin two views at different cuts plus a slot, advance one worker without checkpointing, rotate during WAL projection, then advance or remove each pin. Verify exact GC boundaries, the hard cap, failure to persist GC, the first frameless commit, DDL-only tails and a second crash during gap repair.

## P6B.5 — Make view DDL durable

**Files** — `src/db/{catalog,views,cdc}.rs`, `src/dbsp/view.rs`, `src/sql/{views,executor}.rs`. Reuse `log_catalog_image` and `install_logged_catalog_image` with `PageImage(CATALOG)`. View DDL does not introduce a base-table CDC event or an extra transaction timestamp.

### CREATE

1. Preserve `begin_seed`, plan stamps, name checks, temporary CDC protection, upstream snapshot-plus-tail enrollment and the pinned read transaction. Under the gates reserve the ID and check catalog capacity. In Phase B use `bootstrap_view_circuit` once for the complete projected PAX snapshot, with implicit unit weights. Release the MVCC pin as soon as the scan finishes.
2. Write the initial checkpoint from completed canonical state at `S` outside the gates before mutating that private circuit with tail replay. Follow P6B.3 through directory sync using the exclusive ID reservation in place of a live registration. This private manifest becomes reachable only when the catalog names it. Keep the seed pin through registration. Discard abandoned generations on a fresh snapshot retry. Never serialize partially bootstrapped state. Retain the existing bounded sync catch-up, pressure handling and final revalidation. Async starts at `S + 1`.
3. At Phase C recheck table versions, upstream registrations, dependency cuts, name and prospective catalog capacity under `checkpoint_gate.read() → commit_ddl_gate.write() → catalog_persist_lock`. Serialize the final dependency check and registration with checkpoint publication and DROP. If an upstream checkpoint passed `S` during seeding, invalidate the older child candidate before catalog append and capture the caught-up sync state at registration. Ensure the old name is durably absent before referencing that directory, returning off-gate to do so and repeating Phase C when needed. Use the same deferred first checkpoint for the gated seed fallback. Reserve a bounded first-checkpoint request before append, publish it off-gate after registration and retain its pin until completion. This request runs even when periodic checkpoints are disabled. A crash before that manifest requires a fresh bootstrap.
4. Preflight registry insertion and prepare an async thread parked behind a start signal. Complete fallible preparation before queuing the prospective catalog image. On successful buffered append, install the matching catalog entries, recovery pin and registry changes without a new fallible registration step. Finish catalog installation and WAL sync before reporting durable success. Release the worker only against the published registration. Never join a worker under database or registry locks.
5. Route Rust creation, SQL creation, enrollment-pressure fallback and history-gap fallback through this same path. A pre-append failure or `IF NOT EXISTS` loser releases its private runs, parked worker, pins and reservations. A failure after append has an uncertain durable outcome. Preserve matching live membership and recovery assets, report the error and let WAL recovery decide. Never undo only the registry or reuse the ID.

### DROP

The current `begin_drop` irreversibly cancels the registration before waiting for `commit_ddl_gate.write()`. Introducing a fallible catalog write after cancellation could leave a durable view silently missing transactions.

- Under a shared checkpoint guard and `catalog_persist_lock`, bind the exact registration, exclude competing registration/publication briefly and check dependents. In 6C also reject DROP during enrollment or while any named slot references the view, including pending and expired generations. Check under the same reservation that serializes slot creation, before cancellation or WAL append. Prebuild the prospective image without this entry. Queue its buffered WAL image **before** setting the irreversible dropping flag. Keep the identity check, buffered append, catalog state change and cancellation serialized. A rejected append leaves maintenance running.
- Let the existing cancellation signal interrupt long sync or async preparation. Release the catalog and publication interlocks **before** acquiring the exclusive commit/DDL gate to finish registry removal. Never wait for that gate holding a lock that CREATE takes inside it. Ensure intervening catalog rewrites include the removal, and reject new dependents and same-name reuse while removal is pending.
- Install the catalog image in LSN order under catalog serialization. Use `wal.sync_up_to(lsn)` for view DDL durability even if ordinary commit sync is disabled. Require durable WAL confirmation before releasing recovery protection or unlinking manifests. On an uncertain failure retain files and pins until durability is resolved. Wake barriers, close subscriptions and join outside locks. A delayed checkpoint must recheck the registration before rename. Protect the reverse namespace collision in both Rust table-creation paths.

**Gate** — Reopen after CREATE and DROP before any database checkpoint, including DROP/recreate under the same name. Race stale plans, competing names, dependents, a paused writer and a paused checkpoint. Inject admission, worker-start, catalog capacity, append and sync failures. Re-run the existing per-operator DROP cancellation and off-gate seed tests. Check that the retained durable pin replaces the released temporary seed pin.

## P6B.6 — Coordinate the three checkpoint triggers

**Files** — `src/db/{mod,checkpoint,view_checkpoint}.rs`, `src/dbsp/view.rs`, `src/exec/mod.rs` and database stats.

| Trigger | Proposed contract |
| --- | --- |
| `Database::checkpoint_view(&self, name: &str) -> Result<u64>` | Return the durable cut for the requested registration. Return a typed error for a missing, dropped or failed view. An async checkpoint uses its applied state without waiting for the database head. |
| `Database::checkpoint()` | Capture all registered views and complete their pass before taking the existing physical checkpoint's exclusive gate. Keep its `Result<Lsn>` API. A view error aborts this attempt before WAL reset. Previously published manifests remain valid. |
| Periodic delta threshold | Add `ExecutionConfig::view_checkpoint_delta_bytes`. Propose 64 MiB of newly appended logical frames per pass, with zero disabling this trigger. Count unfiltered log bytes even if view output cancels or external slots deliver only progress. Coalesce pending work into one bounded background pass. |

**Sync dependencies.** Capture a requested sync view and all its transitive sync dependents at the same cut. Publish in reverse topological order, children first. A child-only request need not rewrite its parents. Before publishing a parent, verify that every current sync child has a durable cut at least as new. If DDL changed the closure during export, retry the affected work. Never publish a parent past a failed, missing or uncertain child. Independent async circuits already inline upstream scans and checkpoint independently.

For example, start with both cuts at 10 and checkpoint the parent at 15. A crash after publishing the child leaves `parent = 10, child = 15`. On recovery the parent processes commits 11–15 alone. At 16 both process the same logical commit, including the parent's emitted delta. Publishing the parent first would lose the child's input for 11–15.

**Output coordination in 6C.** Expose capture at a specific published cut for first enrollment. For each already subscribed view in a pass, require its own durable output boundary `D >= A` before publishing the captured checkpoint. Revalidate the registration and output epoch at rename. Wait outside the commit, DDL, publication and WAL reset locks. A failed producer leaves the previous checkpoint and recovery pin in force. The writer must be able to replay privately without obtaining the checkpoint pass mutex. No trigger waits for a destination acknowledgement. Without an active epoch the check is vacuous.

**Scheduling and locking.** Run one synchronous maintenance thread using shared coordinator handles, a condition variable and a stop flag. `Database::open` returns `Self`, so avoid a self-reference or a strong database ownership cycle. Sample `CdcLog::bytes_appended()` off the commit path. Carry forward bytes arriving during a pass. Track lagging async views until their cut advances, including when traffic stops. Coalesce repeated requests by registration and retry transient failures with bounded backoff. Stop, wake and join before releasing database resources. Never enqueue unbounded snapshots, wait for the worker while holding a gate or write checkpoint files in Stage 3.

**Physical checkpoint.** Serialize the whole database checkpoint against other passes without recursively acquiring the coordinator. Commits between capture and the physical checkpoint are covered by CDC pins. A view created in this interval has its own seed protection. Keep `flush_and_sync`, catalog/WAL/page flushes, checkpoint/meta durability, active-transaction handling and retryable-degradation suppression of WAL reset. A view manifest grants no authority to truncate WAL. The view-only API never resets WAL. Database shutdown must not implicitly checkpoint.

**Gate** — Pause a run write, commit and read concurrently, then verify the saved cut plus its replay tail. Run all three triggers together, including a lagging async worker, DROP and a new dependent. Interrupt a reverse-topological pass after each rename. Assert monotone cuts, bounded pending work, correct failure reporting and clean shutdown.

## P6B.7 — Recover before exposing the database

**Files** — Add `src/db/view_recovery.rs`. Integrate with `Database::open`, `src/db/views.rs`, `src/dbsp/view.rs`, `src/dbsp/circuit/` and `src/cdc/reader.rs`.

1. Acquire the database lock, sanitize CDC without dropping the recording floor, recover physical WAL and read the authoritative catalog. Install provisional pins as in P6B.4. Project the missing **committed** logical tail and establish `H` and coverage. Finish constructing the database privately, including table handles, execution resources and recording latch, before returning it.
2. Validate the catalog DAG and reparse, rebind, optimize and lower upstream first. Build the recovery catalog adapter from planned metadata so binding never depends on a public, partially restored registry. Use saved IDs, allocate fresh registration IDs once and use them consistently for inlining, stamps and final registration.
3. Classify each manifest using the table below. Open usable runs with managed readers. Propagate a required rebuild to sync children whose needed upstream history cannot be reproduced. Keep independent and inlined async views eligible for fast restore. Never replay a partially attached circuit.
4. For usable sync views start an internal admitted `CdcReader` at the smallest required `C + 1`, capped at `H`. Filter to the union of effective source tables. Skip opening a reader for an empty interval. Use `next_batch_through` and the existing charged delta construction helpers. Preserve complete transaction boundaries and schema changes. The seed helper's live subscription queues and exact current-schema check cannot be used unchanged.
5. For each commit `t`, visit affected sync circuits in topological order. Skip a view if `t <= C_view`. Combine its direct table deltas with all upstream output deltas **at that same timestamp** in one `prepare_step` and `apply_prepared`. Share immutable outputs through the last consumer, then retire them. Keep replay private until the entire pass succeeds. On pressure retry only before applying any circuit for that commit, or discard the affected private circuits and restart from durable cuts. Rewinding a reader alone after applying a parent would double-count that input. Do not append WAL, republish base CDC, notify live subscribers or re-enter the transaction commit path. Preserve the original transaction ID and expose each committed output and verified empty interval to the 6C repair path.
6. At verified end of input, advance through unrelated, DDL-only and frameless commits to `H`. Empty reads alone cannot prove coverage. Bootstrap rebuilds in topological order against one recovered MVCC snapshot at `H` using projected scans and upstream outputs at `H`. Reuse the canonical bootstrap and checkpoint paths. Publish repaired checkpoints downstream first, including any healthy sync dependents needed to maintain the cut ordering. Do not allocate a new ID, rerun CREATE or change the creation cut.
7. Initialize sync snapshots and barriers at `H`. Restore async state at its own `C` and start the existing worker with an admitted reader from `C + 1`, or from `H + 1` after reseeding. Make the verified frameless head observable to the worker. Keep the older durable pin while it advances. Reconstruct only live subscriptions opened by callers after startup. If startup fails, cancel and join any workers already started and release all resources.
8. Complete cleanup, arm the threshold worker and expose the database. Repeat the same sequence on a second crash before any new checkpoint. In-memory replay progress never replaces a durable cut.

**Recovery with 6C subscriptions.** Validate referenced output epochs before step 3. Restore the per-commit requirement before any async worker starts, even for disconnected slots. Apply all required circuit steps after `C`, passing same-commit results to children even through an already durable output prefix. Only the missing suffix after each view’s `D` is eligible for output append. Before any rebuild below, ensure 6C can prove continuity through the rebuild cut or durably expire the affected generations first. On retryable failure with unproven output, preserve the old checkpoint and WAL and report the failure for retry. A fresh seed cannot fill an output gap.

| Condition | Required behavior |
| --- | --- |
| Valid manifest and covered suffix | Restore metadata and replay only the suffix. No view seed scan. |
| No `manifest.current`, including a lone valid or torn temporary file | Ignore the temporary file, reseed from recovered state and establish a new checkpoint. |
| Required interval evicted, expired or permanently lost | Discard partial state, count the reason and reseed affected views. Preserve external slot expiry. |
| Retryable CDC projection failure | Preserve WAL and degraded status. Rebuild affected views at `H` from recovered data. Never claim replay through the gap. Surface subsequent worker failures through existing barriers. |
| Invalid catalog, cycle or unbindable definition | Return a contextual error from `Database::open`. Never omit a durable definition silently. |
| Invalid current checksum, wrong identity, impossible cut, incompatible layout or missing referenced run | Report corruption with the view, path and slot where known. Preserve files for diagnosis. Treat an absent first manifest separately. |
| Ordinary I/O, memory admission, arithmetic or cancellation error | Propagate the original error with context. Avoid a hidden full scan or unbounded retry. |

**Complexity target** — Measure view restoration separately from normal physical recovery, including `find_max_row_id_in_tree`. Charge manifest, run index and Bloom reads to metadata startup. The incremental path processes only post-checkpoint frames and the operator work they induce. Joins can expand one delta and a window can revisit an affected partition. Do not claim constant restart time or strict linear CPU in the number of input rows. Verify that clean restore decodes no run payload blocks until a delta or query actually needs them.

## P6B.8 — Evidence, tests and documentation

### Observable recovery

Extend `DatabaseStats` alongside `view_seeds` with per-open counts of manifests restored, CDC frames and bytes consumed, circuits stepped, views reseeded by reason and projected base scan calls and rows **during recovery**. Increment the scan count before invoking the PAX scanner, including for empty tables, and count rows in its callback. Expose each view's durable cut separately from `view_applied_commit_ts`. Track checkpoint attempts, bytes written, failures, last background error and deferred cleanup. Separate metadata reads from data block decoding. Keep diagnostics off the per-row path.

### Regression matrix

| Suite | Test and required evidence |
| --- | --- |
| [Recovery](../../tests/recovery_tests.rs) | `view_checkpoint_replays_vacuumed_tail_without_base_scans`. Disable the periodic trigger, create a sync join and aggregate, checkpoint and record `C`. Commit updates, deletes, duplicates and a multi-table transaction. Roll back another. Vacuum and prove old versions were reclaimed. Exit without checkpointing. Assert the saved definition, ID, exact signed bag, head, strictly post-`C` replay and zero recovery scans. Retract a pre-checkpoint row, reopen a second time and check again. |
| [Recovery](../../tests/recovery_tests.rs) | `torn_view_manifest_tmp_keeps_current`, `missing_first_manifest_reseeds_once`, `forced_eviction_reseeds_only_affected_views`. Use small segments and verify the actual floor. Check the equality boundary `C + 1 == floor` separately. After repair reopen again with no scans. |
| [Recovery](../../tests/recovery_tests.rs) | Full database checkpoint, WAL reset, then crash after durable `TxnCommit` before CDC append. Verify projection precedes view replay and each delta is applied once. Repeat with a retained WAL, active transaction, no frames, paired DDL and a torn uncommitted tail. |
| [Circuit tests](../../tests/dbsp_circuit_tests.rs) | Checkpoint chains and diamonds at unequal cuts, including a child joining a base source and two parents updated by one transaction. Cover aliases, `VALUES`, `LIMIT 0`, `ADD COLUMN` across a checkpoint, sync over sync, async over either mode and a shared CTE. After reopen verify subscriptions contain only new events. |
| [CDC](../../tests/cdc_tests.rs) | Exercise disabled recording, seed-to-durable handoff, slow slots, lagging workers, rotation during projection, sparse timestamps, permanent and retryable gaps, and release after DROP. Assert pins and reclaimed segments independently of MVCC vacuum. |
| [Cross-phase recovery](../../tests/recovery_tests.rs) | Checkpoint a full-table view and an async aggregate alongside two overlapping tenant slots. Update a row across scopes and change a row neither slot matches. Advance only one slot and crash. Check independent slot resume positions, complete sync and async results, and the minimum pin. Repeat with one expired slot and a covered view, then an evicted view suffix and a current slot. |
| [Differential matrix](../../tests/differential_matrix_tests.rs) | Add checkpoint/reopen points to the existing SQL, spill, sync, async and signed CDC oracles. Compare exact multiplicities, NULLs, signed zero, NaN, long byte views, checked overflow and retractions at each barrier. |
| [Database unit tests](../../src/db/tests/adversarial.rs) and [concurrency](../../tests/concurrency_tests.rs) | Use barriers and one-shot faults at every publication boundary. Cover CREATE/DROP and checkpoint races, worker cancellation, group commit, async lag, partial multi-view publication, cloned snapshots, slow files and memory pressure. Verify a post-restore optimistic and exact commit still allocate nothing and perform no run I/O in view publication. |
| Codec, spine and circuit unit tests | Reject bad lengths, CRCs, cut/identity mismatches and invalid slot inventories. Force paged indexes, spill on a different filesystem, tight FD limits, a denied reservation, failed sync and cleanup retries. Check memory/FD baselines after owners drop. |

Use subprocess termination at selected durable boundaries to avoid relying on Rust destructors for crash safety. Keep deterministic fault hooks in unit tests. Verify on-disk files after closing the instance and compare results after reopening through the public API.

**Performance evidence** — With data files on local disk, hold the tail fixed and increase the base size, then hold the base fixed and increase the tail. Compare clean restore, replay and forced reseed. Record metadata bytes, decoded blocks, replayed frames, seed reads, peak admitted memory, FD high water, bytes rewritten and gate hold times. Prove an unrelated commit finishes while the checkpoint writer is paused. Use existing profiling counters and buffer identity checks for Arrow input reuse, signed weight alignment, kernel dispatch and any required gathering. Exercise tiny spine budgets and multi-pass merges with bounded fixtures. Stop before exhausting disk or memory.

### Landing order and sign-off

- [x] P6B.1–P6B.3 establish deterministic definitions, complete state round trips and atomic file publication behind internal APIs.
- [x] P6B.4 integrates durable pins with the verified 6A history. Land the DDL, coordinator and open paths in P6B.5–P6B.7 together before enabling durable creation. No intermediate release may accept a durable definition it cannot reload.
- [x] P6B.8 records the crash matrix, resource measurements, commands and remaining limits. Update [Storage format](../../docs/STORAGE_FORMAT.md), [DBSP](../../docs/DBSP_ZSETS.md), [CDC](../../docs/CDC.md), [Architecture](../../docs/ARCHITECTURE.md), [SQL](../../docs/SQL.md), [Rust API](../../docs/RUST_API.md), [Configuration](../../docs/CONFIGURATION.md), [Operations](../../docs/OPERATIONS.md), [Errors](../../docs/ERRORS.md) and [README](../../README.md). Cover v1 layout changes, catalog capacity, automatic logging, checkpoint triggers, dependent views, corruption handling and recovery costs. Update the phase status and verify the shared recording default. Update [the identifier gate](../../tests/docs_tests.rs) if public names are removed.

Run from the repository root. Check the filesystem type and free space first. Use a local disk for both test databases and builds. Set the temporary directory to another verified local path if `/var/tmp` is NFS or tmpfs.

```sh
findmnt -T /var/tmp -o TARGET,FSTYPE,AVAIL
work_dir="$(mktemp -d /var/tmp/fdb-phase6b.XXXXXX)"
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

Phase 6B is complete when the recovery matrix passes on both sides of the retention boundary, sync and async views continue to accept correct updates after restart, and a valid checkpoint plus a covered tail never invokes a base scan for view restoration.
