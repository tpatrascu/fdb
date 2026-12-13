# Phase 5 implementation audit

## Executive Summary & Verdict

**Needs Remediation.** The change implements the spine-backed view architecture, but valid workloads can produce incorrect CDC state, return a successful causal barrier over stale data, or fail before executing an otherwise valid materialized-view definition. Both synchronous commit tiers allocate during Stage 3. Several preparation and scan paths also bypass the shared memory cap or reject data that fits when processed in bounded chunks.

Reviewed `e2f07bf^..e2f07bf` (`955d640..e2f07bf`) against [the Phase 5 plan](../../plans/vectorized_optimizer_dbsp_spine/phase5_plan.md). The scope is 74 changed files, 17,489 additions and 3,276 deletions. The plan cites `6db9252` as its baseline. The intervening parent updates the plan. Findings refer to target lines. The ten submitted reviews are available in [SLICE_NOTES.md](SLICE_NOTES.md). Evidence comes from source traces and inspection of test assertions.

**Independent recheck of F-001–F-016.** All 16 remain high severity after tracing reachable entry points, ordering and ownership at the target revision. The recheck narrowed the conditions for the CDC, memory and join findings and verified the committed-read failure described in F-016 from the weight checks and scan path.

**Independent recheck of F-017–F-034.** All 15 medium and 3 low findings remain. The recheck located the descriptor-cap bypass in public reopen, distinguished the public reducer from production compaction, and confirmed that the FD test forces fallback. The verdict and total of 34 canonical findings stand.

## Subsystem Slice Map

Each changed file appears once. Git reports nine added files and 65 modified files, with zero file deletions or renames. A marks added files and M marks modified files. Line counts are insertions and deletions. Circuit lowering is one indivisible source file. S08 includes formatting-only storage changes, and S09 includes the CLI and documentation migration. Requirement ownership crosses slice boundaries where the behavior does.

| Slice | Subsystem | Changed lines | Requirements | Files and changed lines |
| --- | --- | ---: | --- | --- |
| S01 | Run files, spill namespace and merge | +1857 / −125 | R01, R02, R03, R04, R05, R06, R26, R28 | `src/exec/spill/manager.rs` (M, +63/−5), `src/exec/spill/merge.rs` (M, +733/−38), `src/exec/spill/mod.rs` (M, +10/−3), `src/exec/spill/run_file.rs` (M, +1037/−67), `src/exec/mod.rs` (M, +14/−12) |
| S02 | Columnar spine | +2449 / −0 | R02, R03, R04, R05, R06, R26, R28 | `src/exec/spill/spine.rs` (A, +2449/−0) |
| S03 | Circuit validation, lowering and execution | +2978 / −0 | R06, R09, R10, R11, R13, R19, R20, R25, R26, R29 | `src/dbsp/circuit.rs` (A, +2978/−0) |
| S04 | Aggregate and shared arithmetic | +1910 / −141 | R06, R07, R14, R26, R29 | `src/dbsp/ops/agg.rs` (A, +1506/−0), `src/exec/pipeline/agg.rs` (M, +15/−14), `src/exec/pipeline/agg/exact_float_sum.rs` (M, +389/−127) |
| S05 | Join, distinct and TopK | +1960 / −66 | R06, R07, R12, R13, R16, R26, R29 | `src/dbsp/ops/distinct.rs` (A, +126/−0), `src/dbsp/ops/join.rs` (A, +1539/−0), `src/dbsp/ops/topk.rs` (A, +194/−0), `src/exec/pipeline/join.rs` (M, +101/−66) |
| S06 | Window, delta transport and view scan | +1256 / −185 | R03, R05, R06, R07, R08, R11, R13, R15, R21, R26, R29, R31 | `src/dbsp/ops/mod.rs` (A, +540/−0), `src/dbsp/ops/window.rs` (A, +403/−0), `src/exec/batch.rs` (M, +1/−1), `src/exec/pipeline/mod.rs` (M, +30/−33), `src/exec/pipeline/plan.rs` (M, +3/−6), `src/exec/pipeline/scan.rs` (M, +57/−30), `src/exec/pipeline/sort.rs` (M, +3/−1), `src/exec/pipeline/window.rs` (M, +215/−112), `src/exec/vec_expr.rs` (M, +4/−2) |
| S07 | View registry, refresh and CDC | +1601 / −1006 | R06, R15, R17, R18, R19, R20, R21, R22, R23, R26, R30, R32 | `src/cdc/codec.rs` (M, +18/−1), `src/cdc/log.rs` (M, +79/−4), `src/cdc/mod.rs` (M, +13/−1), `src/cdc/reader.rs` (M, +99/−43), `src/dbsp/view.rs` (M, +1392/−957) |
| S08 | Database, exports and storage glue | +867 / −578 | R06, R09, R10, R11, R17, R18, R19, R20, R21, R22, R23, R26, R30 | `src/btree/mod.rs` (M, +38/−8), `src/db.rs` (M, +688/−296), `src/dbsp/mod.rs` (M, +2/−0), `src/dbsp/operator.rs` (M, +0/−164), `src/dbsp/zset.rs` (M, +2/−8), `src/error.rs` (M, +73/−21), `src/lib.rs` (M, +5/−4), `src/mvcc/txn.rs` (M, +8/−13), `src/page/mod.rs` (M, +1/−3), `src/page/pax_leaf.rs` (M, +36/−46), `src/storage/buffer_pool.rs` (M, +5/−6), `src/types.rs` (M, +3/−1), `src/wal/record.rs` (M, +2/−1), `src/wal/recovery.rs` (M, +4/−7) |
| S09 | SQL, CLI, documentation and documentation gate | +581 / −908 | R09, R10, R17, R24, R25, R26, R27, R32 | `README.md` (M, +2/−2), `docs/ARCHITECTURE.md` (M, +5/−5), `docs/CDC.md` (M, +1/−1), `docs/CONTRIBUTING.md` (M, +3/−3), `docs/DBSP_ZSETS.md` (M, +55/−102), `docs/EXECUTION.md` (M, +3/−3), `docs/GETTING_STARTED.md` (M, +6/−5), `docs/GLOSSARY.md` (M, +7/−21), `docs/RUST_API.md` (M, +40/−63), `docs/SQL.md` (M, +20/−37), `docs/SQL_INTERNALS.md` (M, +1/−1), `docs/STORAGE_FORMAT.md` (M, +28/−30), `docs/TRANSACTIONS.md` (M, +2/−2), `src/bin/fdb-sql.rs` (M, +4/−3), `src/bin/pax-bench.rs` (M, +14/−10), `src/sql/binder.rs` (M, +232/−37), `src/sql/executor.rs` (M, +15/−7), `src/sql/ir/mod.rs` (M, +6/−14), `src/sql/opt/stats.rs` (M, +3/−1), `src/sql/planner.rs` (M, +38/−4), `src/sql/views.rs` (M, +64/−557), `tests/docs_tests.rs` (M, +32/−0) |
| S10 | Integration and migration tests | +2030 / −267 | R27, R29, R30, R31, R32 | `tests/cdc_tests.rs` (M, +16/−19), `tests/concurrency_tests.rs` (M, +25/−20), `tests/dbsp_circuit_tests.rs` (A, +1555/−0), `tests/dbsp_tests.rs` (M, +270/−146), `tests/group_commit_tests.rs` (M, +89/−50), `tests/hint_sweeper_tests.rs` (M, +26/−15), `tests/sql_query_tests.rs` (M, +21/−10), `tests/sql_tests.rs` (M, +3/−3), `tests/sql_transaction_tests.rs` (M, +24/−3), `tests/vectorized_exec_tests.rs` (M, +1/−1) |

## Requirement Compliance Matrix

This numbered checklist combines the plan's architecture, proposed changes and verification requirements. Conforms means the inspected source contains the specified wiring and no counterexample was established. Partial means relevant implementation or coverage exists with the cited deviations. Confidence describes the code trace. Runtime results are outside this review.

| Req ID | Requirement | Slice | Status | Finding IDs |
| --- | --- | --- | --- | --- |
| R01 | Update FDBR v1 across standalone, managed, private aggregate and spine runs. Require the descriptor CRC flag, validate bounds and CRC before decode and reject old layouts. | S01 | Conforms | F-031 covers fixture strength |
| R02 | Persist FullKey, SortPrefix and JoinPrefix policies. Apply fences, descriptor limits, identity-checked reopen, optional data sync and secure ephemeral namespace/sweep. | S01, S02 | Partial | F-009, F-017, F-025 |
| R03 | Preserve generic checked/replay merge semantics. Add a bounded prefix merge and wide full-row consolidation with final-only narrowing. | S01, S02, S06 | Partial | F-014, F-018–F-020 |
| R04 | Publish size-tiered L0/L1 memory and L2+ disk runs. Preserve injective keys, signed cancellation and chunked preparation. | S01, S02 | Partial | F-008, F-009, F-020, F-021 |
| R05 | Clone immutable snapshots in constant time. Provide full, exact, bounded-prefix, first-positive and multiplicity-range reads with retained ownership. | S01, S02, S06 | Partial | F-007, F-018–F-022 |
| R06 | Share the hard cap. Admit all live and temporary work before WAL, publish without further allocation or view spill I/O and retire owners safely. | S01–S08 | Partial | F-005–F-009, F-014, F-016, F-018, F-030 |
| R07 | Share OLAP join key rules and the admitted, bounded window evaluator and replay. | S04–S06 | Partial | F-012, F-013, F-015 |
| R08 | Validate registration and stream a view snapshot without holding view locks. Align schema, filter, expand positive multiplicities in admitted chunks and record scan stats. | S06 | Partial | F-006, F-007 |
| R09 | Classify unsupported nodes and raise ViewNotIncremental for consumed row IDs, unsupported query parameters, unbounded sort/offset, unsupported join/frame types and Sync over Async. | S03, S08–S09 | Partial | F-011, F-027 |
| R10 | Lower the optimized DAG by ColId, honor table schema evolution, compile shared VecExpr and align the root and upstream schema. Inline Async upstream views. | S03, S08–S09 | Partial | F-010–F-012, F-027 |
| R11 | Maintain stateless weighted semantics, one-time constants, snapshot-consistent seeding and replayable shared DAG streams. | S03, S06, S08 | Partial | F-006, F-010, F-014 |
| R12 | Maintain signed Distinct state and emit only positivity transitions. | S05 | Partial | F-021 |
| R13 | Maintain Inner/Cross bilinear output and Left/Semi/Anti transitions with shared key coercion, NULL handling, residual semantics and the key-level fast path. | S03, S05–S06 | Partial | F-006, F-012–F-014, F-021, F-022 |
| R14 | Maintain grouped and ungrouped counts, exact/retractable SUM and AVG, DISTINCT and ASC/DESC extrema. | S04 | Partial | F-006, F-010, F-021, F-022 |
| R15 | Replay touched partitions in old/new sorted order with bounded spill, peer/offset semantics and signed output. | S06–S07 | Partial | F-006, F-015, F-024 |
| R16 | Maintain old/new bounded TopK ranges with offsets and positive multiplicity counting. | S05 | Partial | F-029 |
| R17 | Remove legacy view APIs and matchers, retain algebraic primitives and expose the unified replacement. | S07–S09 | Conforms | — |
| R18 | Keep view metadata, dependency-safe registration/drop, topological cascading, published snapshots and public accessors. | S07–S08 | Partial | F-001, F-011, F-025, F-027, F-034 |
| R19 | Optimistically stage independently appendable linear output with publication capacity and valid committed/pending weight bounds. | S03, S07–S08 | Partial | F-005, F-006, F-016, F-023, F-030 |
| R20 | Drain ordered reservations and prepare exact state and cascades before WAL. Publish in order without holding per-view locks across fdatasync. | S03, S07–S08 | Partial | F-001, F-004, F-005, F-023, F-030 |
| R21 | Arm and pin CDC atomically, maintain Async views off the OLTP path, coalesce within bounds, advance causal barriers and wake/stop on errors and teardown. | S06–S08 | Partial | F-001–F-003, F-006, F-024 |
| R22 | Keep the base .clog wire format and provide atomic, bounded, live view CDC with replayable deltas, expiry and shutdown. | S07–S08 | Partial | F-001, F-002, F-005, F-006, F-024 |
| R23 | Wire Database create/drop/list, consistent seeding, barriers and sync dispatch, with async exclusion and shutdown. | S07–S08 | Partial | F-002–F-004, F-010, F-011, F-027 |
| R24 | Parse CREATE MATERIALIZED VIEW with optional IF NOT EXISTS and REFRESH mode, preserve the definition, and propagate DROP errors. | S09 | Partial | F-027, F-028, F-032 |
| R25 | Explain DBSP SELECT and CREATE DAGs without registration, with refresh mode, state kind, keys and ref counts. | S03, S09 | Partial | F-010, F-011, F-027 |
| R26 | Wire public backing/checkpoint hooks, exports and both compaction stats surfaces. Durable manifests and catalog restoration are Phase 6. | S01–S09 | Partial | F-017, F-025, F-026, F-028 |
| R27 | Migrate CLI, benchmark, docs, forbidden identifiers and legacy API tests. | S09–S10 | Partial | F-030, F-033 |
| R28 | Test real legacy-header rejection, CRC and bounds, prefix pruning, consolidation, multilevel spills, isolation and cleanup. | S01–S02 | Partial | F-007, F-008, F-017–F-022, F-031 |
| R29 | Test every maintained operator, exact arithmetic and rollback, and SQL equivalence after each transaction across the supported operator matrix. | S03–S06, S10 | Partial | F-010, F-012, F-013, F-015, F-029, F-031 |
| R30 | Exercise both commit tiers, ordered cascades, pre-WAL failure/retry/reopen and post-admission OLAP pressure without later allocation or I/O. | S07–S08, S10 | Partial | F-004, F-005, F-013, F-016, F-023, F-030 |
| R31 | Stress 20,000+ rows, high-cardinality grouping, multi-way joins and an oversized window through SQL, downstream replay and CDC with cap/ownership assertions. | S06, S10 | Partial | F-006–F-009, F-015, F-026, F-031 |
| R32 | Verify lagged vacuum, causal barriers, pin cleanup, typed async errors, atomic snapshot CDC and the EXPLAIN/rejection matrix. | S07, S09–S10 | Partial | F-001–F-003, F-024, F-027, F-031 |

## Canonical Findings

### F-001 · A view CDC snapshot can include its first tail delta

**High · Confirmed · concurrency · R18, R20–R22, R32**  
**Location** [src/db.rs:1583](/home/gigid/dev/fdb/src/db.rs:1583), [src/dbsp/view.rs:694](/home/gigid/dev/fdb/src/dbsp/view.rs:694), [:811](/home/gigid/dev/fdb/src/dbsp/view.rs:811), [:1015](/home/gigid/dev/fdb/src/dbsp/view.rs:1015), [:1079](/home/gigid/dev/fdb/src/dbsp/view.rs:1079), [:195](/home/gigid/dev/fdb/src/dbsp/view.rs:195), [:1169](/home/gigid/dev/fdb/src/dbsp/view.rs:1169).

- **Issue and scenario.** A snapshot subscriber can receive a delta already represented in its starting rows. An existing async subscriber can pass the applied-commit barrier before that commit reaches its queue.
- **Evidence.** All three publishers release the output write guard at the swap, then update progress and enqueue in separate steps. An enrollment after the swap and before enqueue clones the new rows. Both the hub and reader accept the event even when its timestamp equals the subscriber's start position. Separately, a subscriber enrolling before a coalesced step starts applying can receive one event labeled with the last input commit because the worker samples subscriber count only before collecting the burst.
- **Fix and test.** Serialize enrollment, swap, enqueue and progress. Define when enrollment takes effect for an in-flight coalesced step. Gate tests between swap and enqueue for both sync tiers and async, and between input frames of an async burst. Assert event timestamps and compare snapshot plus tail with independently computed rows.

### F-002 · An async barrier can cross a lost CDC frame

**High · Confirmed · integration · R21–R23, R32**  
**Location** [src/db.rs:2748](/home/gigid/dev/fdb/src/db.rs:2748), [:2804](/home/gigid/dev/fdb/src/db.rs:2804), [src/cdc/log.rs:589](/home/gigid/dev/fdb/src/cdc/log.rs:589), [:611](/home/gigid/dev/fdb/src/cdc/log.rs:611), [:929](/home/gigid/dev/fdb/src/cdc/log.rs:929), [:947](/home/gigid/dev/fdb/src/cdc/log.rs:947), [src/cdc/reader.rs:269](/home/gigid/dev/fdb/src/cdc/reader.rs:269), [:286](/home/gigid/dev/fdb/src/cdc/reader.rs:286), [src/dbsp/view.rs:1137](/home/gigid/dev/fdb/src/dbsp/view.rs:1137), [:1141](/home/gigid/dev/fdb/src/dbsp/view.rs:1141).

- **Issue and scenario.** An async barrier can return success with a committed source write still missing from the view.
- **Evidence.** Starting from a readable prior frame, a CDC write failure before the segment's published end advances leaves the reader at the old end. The transaction has already become visible in MVCC. A later empty transaction raises the observed head despite degradation. The worker's nonblocking read can return an ordinary end-of-log result, then the worker sets both its applied timestamp and its reader position past the failed frame. Registering another view can also raise the same head through its seed watermark.
- **Fix and test.** Separate observed activity from a gap-free frontier and surface degradation to existing workers. Inject an append failure before the visible segment end advances, then publish an empty commit and verify the barrier reports the gap and leaves view progress at the last applied commit.

### F-003 · The first CDC frame can expire a healthy async view

**High · Confirmed · concurrency · R21, R23, R32**  
**Location** [src/db.rs:1781](/home/gigid/dev/fdb/src/db.rs:1781), [:2748](/home/gigid/dev/fdb/src/db.rs:2748), [src/cdc/log.rs:735](/home/gigid/dev/fdb/src/cdc/log.rs:735), [src/cdc/reader.rs:105](/home/gigid/dev/fdb/src/cdc/reader.rs:105), [:257](/home/gigid/dev/fdb/src/cdc/reader.rs:257), [src/dbsp/view.rs:1137](/home/gigid/dev/fdb/src/dbsp/view.rs:1137).

- **Issue and scenario.** A healthy new async view can stop as expired on a fresh CDC-disabled database when an empty transaction precedes the first recorded frame.
- **Evidence.** Enrollment succeeds at seed timestamp plus one while the retention floor is zero. If the worker has yet to advance its reader, a frameless commit at the reader position followed by the first real frame sets the floor to the real frame's timestamp. The reader rejects its current position before scanning the retained frame. The worker only advances over frameless timestamps after a successful empty read, so this ordering prevents catch-up.
- **Fix and test.** Distinguish the first recorded frame from history lost to retention and preserve the trusted snapshot boundary. Gate the worker before its first advancement, commit an empty transaction and then a source write, and check that it reaches the latter commit.

### F-004 · The synchronous causal API reports progress before view publication

**High · Confirmed · concurrency · R20, R23, R30**  
**Location** [src/db.rs:1522](/home/gigid/dev/fdb/src/db.rs:1522), [:1541](/home/gigid/dev/fdb/src/db.rs:1541), [:1560](/home/gigid/dev/fdb/src/db.rs:1560), [:2804](/home/gigid/dev/fdb/src/db.rs:2804), [:2851](/home/gigid/dev/fdb/src/db.rs:2851), [src/mvcc/txn.rs:305](/home/gigid/dev/fdb/src/mvcc/txn.rs:305), [src/dbsp/view.rs:653](/home/gigid/dev/fdb/src/dbsp/view.rs:653).

- **Issue and scenario.** Both database-level sync progress APIs can report a source commit while a read still sees the previous view rows. A separate wait-path defect can keep a no-timeout future-target waiter spinning after DROP.
- **Evidence.** Stage 3 calls TxnManager::publish_commit, advancing the watermark read by latest_commit_ts before CDC or view publication. The APIs use that MVCC watermark without acquiring the publication mutex. A caller can therefore complete at an existing pause before apply_views. On DROP, the inner view wait returns false immediately, and the outer sync loop retries that result while the MVCC watermark remains below target.
- **Fix and test.** Use a frontier advanced after sync view swaps, including commits that leave a view unchanged. Propagate the dropped outcome to the caller. Pause before apply_views to verify the API stays pending, then separately drop a view with an enrolled waiter and no further commits.

### F-005 · Stage 3 still allocates after WAL durability

**High · Confirmed · missing-req · R06, R19–R20, R22, R30**  
**Location** [src/db.rs:2377](/home/gigid/dev/fdb/src/db.rs:2377), [:2406](/home/gigid/dev/fdb/src/db.rs:2406), [:2851](/home/gigid/dev/fdb/src/db.rs:2851), [src/dbsp/view.rs:190](/home/gigid/dev/fdb/src/dbsp/view.rs:190), [:881](/home/gigid/dev/fdb/src/dbsp/view.rs:881), [:991](/home/gigid/dev/fdb/src/dbsp/view.rs:991), [:1006](/home/gigid/dev/fdb/src/dbsp/view.rs:1006), [:1068](/home/gigid/dev/fdb/src/dbsp/view.rs:1068), [src/dbsp/circuit.rs:1090](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1090), [:1137](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1137), [src/exec/spill/spine.rs:1045](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1045), [:1096](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1096), [:1098](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1098).

- **Issue and scenario.** Both sync tiers perform unadmitted heap allocations in the view-publication portion of Stage 3, after the WAL flush completes.
- **Evidence.** Tier 1 constructs a one-run Arc and a new Arc slice from its prepared Vec. From an empty L0, reservation A has capacity for two handles. Two other writers can reserve and publish before A acquires the commit assignment lock, leaving three handles for A to copy. Tier 2 pushes retired spine state into a fresh vector, and view CDC eviction similarly allocates for drained handles. These allocations use the process allocator, so a MemoryManager reservation alone does not establish that publication is allocation-free.
- **Fix and test.** Pre-admit shared snapshot and retirement storage that covers every assignment order. Observe allocator activity during both tiers after a competing OLAP reservation. Include reordered group commits and eviction with a nonempty subscriber queue.

### F-006 · Large circuit and scan buffers bypass memory admission

**High · Confirmed · missing-req · R06, R08, R11, R13–R15, R19, R21–R22, R31**  
**Location** [src/dbsp/view.rs:133](/home/gigid/dev/fdb/src/dbsp/view.rs:133), [:843](/home/gigid/dev/fdb/src/dbsp/view.rs:843), [:1179](/home/gigid/dev/fdb/src/dbsp/view.rs:1179), [:1191](/home/gigid/dev/fdb/src/dbsp/view.rs:1191), [:1286](/home/gigid/dev/fdb/src/dbsp/view.rs:1286), [src/dbsp/circuit.rs:378](/home/gigid/dev/fdb/src/dbsp/circuit.rs:378), [:441](/home/gigid/dev/fdb/src/dbsp/circuit.rs:441), [:840](/home/gigid/dev/fdb/src/dbsp/circuit.rs:840), [:1707](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1707), [src/dbsp/ops/agg.rs:1185](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:1185), [:1304](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:1304), [src/dbsp/ops/join.rs:452](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:452), [:567](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:567), [src/dbsp/ops/mod.rs:401](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:401), [:510](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:510), [src/dbsp/ops/window.rs:223](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:223), [:241](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:241), [src/exec/pipeline/window.rs:606](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:606), [:632](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:632).

- **Issue and scenario.** A large batch or repeated wide row can allocate more than the remaining execution budget even when a smaller processing chunk fits.
- **Evidence.** The optimistic evaluator retains every stream output and can concatenate UNION batches before any run admission. Exact Scan applies its pushed filter to the transaction's whole batch before consolidation. Initial Values remain stored. Join tiles, group staging and multiplicity expansion also allocate by row count before byte admission. Expansion forces byte-view compaction, which copies repeated payloads. The window callback retains output beyond the evaluator's reservation. Async accumulation checks the previous row count before accepting a new frame and materializes per-table concatenations without a reservation. The subscription ring's allocation also sits outside MemoryManager, alongside a separate per-subscriber backlog limit.
- **Fix and test.** Admit byte-sized chunks before allocating and retain charges through the last consumer. Verify cap accounting for wide scans, UNION fan-out, a repeated view row, window callback handoff and async frame accumulation.

### F-007 · Retirement can release charges for still-live scan buffers

**High · Confirmed · concurrency · R05–R06, R08, R28, R31**  
**Location** [src/exec/spill/spine.rs:211](/home/gigid/dev/fdb/src/exec/spill/spine.rs:211), [:367](/home/gigid/dev/fdb/src/exec/spill/spine.rs:367), [:519](/home/gigid/dev/fdb/src/exec/spill/spine.rs:519), [:762](/home/gigid/dev/fdb/src/exec/spill/spine.rs:762), [:799](/home/gigid/dev/fdb/src/exec/spill/spine.rs:799), [:1426](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1426), [:1698](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1698), [src/exec/spill/merge.rs:116](/home/gigid/dev/fdb/src/exec/spill/merge.rs:116), [:524](/home/gigid/dev/fdb/src/exec/spill/merge.rs:524), [src/exec/pipeline/scan.rs:704](/home/gigid/dev/fdb/src/exec/pipeline/scan.rs:704), [:712](/home/gigid/dev/fdb/src/exec/pipeline/scan.rs:712).

- **Issue and scenario.** After compaction or DROP, an old cursor can keep run data alive while its bytes become available to competing queries.
- **Evidence.** The multi-run scan copies Arc-backed arrays and keys into InMemoryShared without copying the MemSpineRun that owns their reservation. Cursor setup charges bookkeeping rather than the shared input storage. SpineScanSource drops its temporary snapshot after construction, so when retirement drops the last run owner the cursor keeps data without the charge. The single-memory cursor keeps the owner itself, but a returned batch alias can outlive it. Run-list charges are stored separately and can likewise disappear before an older snapshot's Arc slice.
- **Fix and test.** Attach input-buffer and run-list charges to the shared owners, including returned aliases. Hold a multi-run cursor and separately hold a single-memory batch across retirement. Verify the associated capacity only returns after the final alias is released.

### F-008 · Oversized fixed-width inserts cannot shrink their workspace

**High · Confirmed · missing-req · R04, R06, R28, R31**  
**Location** [src/exec/spill/spine.rs:1113](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1113), [:1555](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1555), [:1605](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1605), [:1614](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1614), [:1764](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1764), [src/exec/spill/memory.rs:369](/home/gigid/dev/fdb/src/exec/spill/memory.rs:369), [:380](/home/gigid/dev/fdb/src/exec/spill/memory.rs:380), [src/exec/batch.rs:144](/home/gigid/dev/fdb/src/exec/batch.rs:144), [:325](/home/gigid/dev/fdb/src/exec/batch.rs:325), [:631](/home/gigid/dev/fdb/src/exec/batch.rs:631).

- **Issue and scenario.** A batch with an ordinary owned fixed-width Arrow buffer larger than the cap can fail even after the oversized-batch fallback reaches one row.
- **Evidence.** The fallback uses zero-copy slices and only compacts byte-view payloads. In the pinned Arrow 60.2.0 implementation, a sliced primitive array reports the underlying allocation's capacity in its array-memory estimate. The next try_grow thus still includes the full primitive or weight buffer. Halving the logical length cannot lower that component. Whole-batch key encoding also precedes the initial admission.
- **Fix and test.** Admit bounded chunks before encoding keys and detach oversized primitive and weight slices. Test an owned weighted Int64 batch larger than the cap and verify the single-row workspace fits and the intended bounded insert succeeds.

### F-009 · Required Bloom allocation can stop growth of disk-backed state

**High · Confirmed · missing-req · R02, R04, R06, R31**  
**Location** [src/exec/spill/spine.rs:967](/home/gigid/dev/fdb/src/exec/spill/spine.rs:967), [:1374](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1374), [:1988](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1988), [:2004](/home/gigid/dev/fdb/src/exec/spill/spine.rs:2004), [:2008](/home/gigid/dev/fdb/src/exec/spill/spine.rs:2008), [src/exec/spill/run_file.rs:383](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:383), [:1067](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1067), [:1735](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1735).

- **Issue and scenario.** A Bloom-enabled spine can reach a point where an otherwise bounded compaction cannot proceed under the configured cap.
- **Evidence.** A join's default spine retains the input filters while the replacement writer requests roughly ten bits per estimated input row, subject to the filter-size cap and block rounding. That estimate follows the sum of input row counts even for one distinct prefix. Admission occurs before the first merge batch or any cancellation, and the compaction propagates the error with no smaller-filter or fence-only retry. This is separate from failure to admit an indivisible row or merge head.
- **Fix and test.** Size the filter by useful distinct prefixes and available headroom, with a bounded policy if the full estimate cannot be admitted. Exercise a hot prefix under a cap that admits the current readers and bounded row workspace but cannot also admit the estimated replacement filter.

### F-010 · Creating or explaining a valid view evaluates artificial data states

**High · Confirmed · integration · R10–R11, R14, R23, R25, R29**  
**Location** [src/dbsp/circuit.rs:1240](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1240), [:1327](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1327), [:2176](/home/gigid/dev/fdb/src/dbsp/circuit.rs:2176), [src/db.rs:1704](/home/gigid/dev/fdb/src/db.rs:1704), [:1746](/home/gigid/dev/fdb/src/db.rs:1746), [src/dbsp/view.rs:720](/home/gigid/dev/fdb/src/dbsp/view.rs:720), [src/dbsp/ops/agg.rs:461](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:461), [:1281](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:1281), [src/exec/pipeline/agg.rs:689](/home/gigid/dev/fdb/src/exec/pipeline/agg.rs:689), [:916](/home/gigid/dev/fdb/src/exec/pipeline/agg.rs:916), [src/sql/views.rs:81](/home/gigid/dev/fdb/src/sql/views.rs:81).

- **Issue and scenario.** CREATE and EXPLAIN can reject a definition that ordinary SQL evaluates successfully on the creation snapshot. Examples are division by a nonzero actual count and a final integer sum whose storage-order prefix would overflow.
- **Evidence.** Lowering initializes ungrouped COUNT over empty inputs, then evaluates the downstream projection on that synthesized zero. EXPLAIN and CREATE share this path. For seeding, the PAX callback prepares and applies each visible batch separately. An overflowing prefix is converted to i64 before a later batch supplies the compensating values. Batch SQL accumulates and merges these integer sums in i128 and narrows the aggregate result.
- **Fix and test.** Compile EXPLAIN structurally. Bootstrap against the full captured snapshot, with spill-backed staging and finalization at the logical seed boundary. Compare against populated-table SQL for a nonzero count and a SUM with an overflowing prefix and representable final total.

### F-011 · Cascade binding can silently follow a dropped and recreated view

**High · Confirmed · integration · R09–R10, R18, R23, R25**  
**Location** [src/db.rs:1489](/home/gigid/dev/fdb/src/db.rs:1489), [:1507](/home/gigid/dev/fdb/src/db.rs:1507), [:1623](/home/gigid/dev/fdb/src/db.rs:1623), [:1637](/home/gigid/dev/fdb/src/db.rs:1637), [:1658](/home/gigid/dev/fdb/src/db.rs:1658), [:1682](/home/gigid/dev/fdb/src/db.rs:1682), [src/dbsp/circuit.rs:187](/home/gigid/dev/fdb/src/dbsp/circuit.rs:187), [:1682](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1682), [src/sql/mod.rs:190](/home/gigid/dev/fdb/src/sql/mod.rs:190), [src/sql/executor.rs:931](/home/gigid/dev/fdb/src/sql/executor.rs:931).

- **Issue and scenario.** A same-schema source replacement after the last stamp check can silently change the view a cascade binds to.
- **Evidence.** The Rust creation API binds and optimizes before acquiring the DDL write guard. The SQL prepared path checks registration stamps earlier, before execution acquires that guard. Both retain a registration ID in the bound scan. Under the DDL lock, sync registration and lowering resolve by name. Async inlining resolves by name and removes the ViewScan before circuit validation. A replacement completed within the gap therefore supplies its current contents and dependency ID.
- **Fix and test.** Revalidate the captured registration under the DDL guard before resolving or inlining dependencies. Gate the race after the original bind or SQL stamp check, swap in an identically typed upstream with different rows and expect a stale-registration error for both refresh modes.

### F-012 · DBSP join keys reject valid mixed-family candidates

**High · Confirmed · bug · R07, R13, R29**  
**Location** [src/dbsp/ops/join.rs:218](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:218), [:223](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:223), [:229](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:229), [:266](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:266), [:850](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:850), [src/dbsp/circuit.rs:1873](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1873), [src/sql/ir/mod.rs:296](/home/gigid/dev/fdb/src/sql/ir/mod.rs:296), [src/exec/pipeline/join.rs:6932](/home/gigid/dev/fdb/src/exec/pipeline/join.rs:6932), [:7027](/home/gigid/dev/fdb/src/exec/pipeline/join.rs:7027).

- **Issue and scenario.** DBSP can reject valid rows that the batch join compares successfully or never needs to compare. The two cases are an invalid timestamp string excluded by a later NULL equi-key, and matching text values from CASE expressions with numeric first branches.
- **Evidence.** Before probing, the DBSP key encoder parses a varchar-to-timestamp component as it visits that key, before reaching a later non-null-safe NULL component. Timestamp conversion also occurs without an opposite row. For CASE keys, MIR infers a type from the first known branch, while VecExpr can produce a different runtime family. DBSP checks against the inferred family. The ordinary join has a composite NULL gate and a dynamic comparison path.
- **Fix and test.** Share candidate gating and runtime key comparison semantics. Differential-test a NULL in a later key component, an empty opposite input, an actually compared invalid timestamp, and both selected branches of a mixed CASE key.

### F-013 · Join residuals run on rejected or transient pairs

**High · Confirmed · bug · R07, R13, R29–R30**  
**Location** [src/dbsp/ops/join.rs:327](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:327), [:334](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:334), [:567](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:567), [:884](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:884), [:895](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:895), [src/sql/ir/lower.rs:514](/home/gigid/dev/fdb/src/sql/ir/lower.rs:514), [src/sql/planner.rs:1497](/home/gigid/dev/fdb/src/sql/planner.rs:1497), [src/exec/vec_expr.rs:1489](/home/gigid/dev/fdb/src/exec/vec_expr.rs:1489).

- **Issue and scenario.** DBSP can raise an expression error on a join pair that ordinary evaluation would skip. A guarded condition can fail on an already-rejected candidate, and an atomic left insertion with a matching right deletion can fail even if the pair exists in neither complete state.
- **Evidence.** Separate residual conjuncts are evaluated against the original tile even after an array predicate clears a row's keep flag. Batch execution compiles an AndChain that skips false rows before fallible predicates. In the second case the contribution from changed left rows against the old right state is evaluated before the opposite contribution can cancel it. A failure from the first term aborts preparation immediately.
- **Fix and test.** Use shared conjunct evaluation and cancel contributions for transient pairs before running fallible residuals. Compare both cases against ordinary SQL and assert that view and CDC state respect the transaction boundary.

### F-014 · Wide join products expand into physical rows before cancellation

**High · Confirmed · bug · R03, R06, R11, R13**  
**Location** [src/dbsp/ops/join.rs:495](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:495), [:505](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:505), [:567](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:567), [:906](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:906), [src/dbsp/ops/mod.rs:177](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:177), [:197](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:197), [:210](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:210), [:231](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:231), [src/exec/spill/spine.rs:1118](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1118).

- **Issue and scenario.** A single pair of rows with large compressed multiplicities can consume work proportional to their product's magnitude before final overflow validation or cancellation.
- **Evidence.** Join scans provide valid i64 row weights and the product is formed in i128. The tile passes the product to push_wide_weighted_batch, which iterates once per i64-sized piece, gathers repeated copies of the row in chunks and pushes each chunk into a temporary spine. Those pushes allow wide intermediate sums. The final logical limit is applied only later. This affects the join path independently of misuse of the public helper's weights argument.
- **Fix and test.** Keep wide intermediate weights until consolidation and logical validation. Exercise large weighted inputs using a bounded counter for pieces or writes and check that final overflow or cancellation is resolved without magnitude-proportional work.

### F-015 · A valid ROWS window can succeed in RAM and fail on spill

**High · Confirmed · missing-req · R07, R15, R29, R31**  
**Location** [src/dbsp/circuit.rs:270](/home/gigid/dev/fdb/src/dbsp/circuit.rs:270), [src/dbsp/ops/window.rs:159](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:159), [:185](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:185), [:233](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:233), [src/exec/pipeline/window.rs:323](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:323), [:869](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:869), [:1573](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:1573), [:2274](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:2274).

- **Issue and scenario.** A DBSP SUM over ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING can pass in RAM, then fail when an update makes the partition spill.
- **Evidence.** The DBSP validation excludes numeric RANGE bounds and accepts this ROWS frame. The RAM bound resolver handles it. Once WindowPartition has spilled, emit_with calls the streaming evaluator. Its state selector supports unbounded-to-current, full partitions and frames with both endpoints bounded. The selected frame matches none of those branches, so the evaluator returns a synthetic MemoryLimitExceeded without a memory-reservation failure for this frame.
- **Fix and test.** Implement delayed prefix advancement for this frame. Run a forced-RAM versus forced-spill differential over the same ROWS aggregates and committed insertions and retractions.

### F-016 · Optimistic initialization counts physical rows as logical weight

**High · Confirmed · bug · R06, R19, R30**  
**Location** [src/dbsp/view.rs:470](/home/gigid/dev/fdb/src/dbsp/view.rs:470), [:872](/home/gigid/dev/fdb/src/dbsp/view.rs:872), [:938](/home/gigid/dev/fdb/src/dbsp/view.rs:938), [:1001](/home/gigid/dev/fdb/src/dbsp/view.rs:1001), [:1073](/home/gigid/dev/fdb/src/dbsp/view.rs:1073), [src/dbsp/circuit.rs:1246](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1246), [:1365](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1365), [:2150](/home/gigid/dev/fdb/src/dbsp/circuit.rs:2150), [src/sql/ir/lower.rs:588](/home/gigid/dev/fdb/src/sql/ir/lower.rs:588), [src/exec/spill/merge.rs:990](/home/gigid/dev/fdb/src/exec/spill/merge.rs:990).

- **Issue and scenario.** A view can admit a commit that makes an initialized output weight unrepresentable, then return an overflow error when reading the committed view.
- **Evidence.** Initialization uses the number of physical rows as its optimistic weight bound. Shared constant UNION ALL subgraphs consolidate each stream by key and can carry a near-limit multiplicity in one row. The same root can include a separate initially empty base-table branch, preserving optimistic eligibility and making a unit DML delta possible without expanding the constant rows. The reservation tests the underestimated bound, then appends without checking the combined key weight. The final scan rejects the oversized sum. Separately, the monotonic bound can permanently send a view to exact fallback after a two-row spilled exact delta.
- **Fix and test.** Initialize the proof from actual run weight bounds and use trustworthy bounds after exact publication. Exercise duplicate constants and a compact near-limit circuit with a unit write to a base branch, then verify the write is rejected before WAL. Separately check eligibility following a small spilled exact delta.

### F-017 · Public reopen bypasses the spine descriptor cap

**Medium · Confirmed · integration · R02, R26, R28**  
**Location** [src/exec/spill/run_file.rs:88](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:88), [:1684](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1684), [:1913](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1913), [:2168](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:2168).

- **Issue and scenario.** Keeping many readers opened through `RunFileReader::open_path` or `open_file` can exhaust process descriptors.
- **Evidence.** Readers returned by spine writer seal take a bounded retention guard or use identity-checked reopen. The public open functions retain an unguarded `File` and omit the reopen identity. Phase 5 circuit spills use the seal path.
- **Fix and test.** Apply bounded retention to reopened spine readers. Under a small shared limit, hold public reopened and freshly sealed readers together and verify descriptor use and fallback reads.

### F-018 · Prefix cursor reservations accumulate across seeks

**Medium · Confirmed · bug · R03, R05–R06, R28**  
**Location** [src/exec/spill/merge.rs:523](/home/gigid/dev/fdb/src/exec/spill/merge.rs:523), [:558](/home/gigid/dev/fdb/src/exec/spill/merge.rs:558), [:566](/home/gigid/dev/fdb/src/exec/spill/merge.rs:566), [:577](/home/gigid/dev/fdb/src/exec/spill/merge.rs:577).

- **Issue and scenario.** A cursor can exhaust its reservation by repeating an identical prefix seek even when its live upper-bound allocation stays the same size.
- **Evidence.** Construction charges the initial bound. `seek_prefix` grows the reservation before replacing the bound, and `seek` clears the bound without returning its charge. Cursor drop releases the accumulated charge.
- **Fix and test.** Charge only the live bound and preserve the previous charge if replacement fails. Alternate repeated prefix seeks and unbounded seeks on an in-memory cursor under a fixed cap.

### F-019 · Compact delta runs omit prefix block pruning

**Medium · Confirmed · missing-req · R03, R05, R28**  
**Location** [src/dbsp/ops/mod.rs:130](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:130), [:331](/home/gigid/dev/fdb/src/dbsp/ops/mod.rs:331), [src/exec/spill/spine.rs:2013](/home/gigid/dev/fdb/src/exec/spill/spine.rs:2013), [src/exec/spill/run_file.rs:1696](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1696), [:2558](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:2558), [src/exec/spill/merge.rs:222](/home/gigid/dev/fdb/src/exec/spill/merge.rs:222), [:306](/home/gigid/dev/fdb/src/exec/spill/merge.rs:306).

- **Issue and scenario.** Prefix reads on a directly sealed compact delta run can decode earlier blocks from the beginning of the run and a block wholly above the prefix bound. The returned rows still satisfy the prefix.
- **Evidence.** Spilled `DeltaConsolidator` output disables Bloom and uses compact in-memory fences. The compact reader seeks from block zero for an in-range probe. The cursor needs a per-block minimum to avoid decoding the first wholly out-of-range block it encounters. Regular readers and readers reconstructed by public open have the serialized block fences.
- **Fix and test.** Keep seekable fence metadata for compact readers. Compare decoded-block counts for the same narrow prefix on regular, compact and reopened readers.

### F-020 · Intermediate merges apply the wrong weight boundary

**Medium · Confirmed · bug · R03–R05, R28**  
**Location** [src/exec/spill/merge.rs:1486](/home/gigid/dev/fdb/src/exec/spill/merge.rs:1486), [:1525](/home/gigid/dev/fdb/src/exec/spill/merge.rs:1525), [:1547](/home/gigid/dev/fdb/src/exec/spill/merge.rs:1547), [src/exec/spill/spine.rs:508](/home/gigid/dev/fdb/src/exec/spill/spine.rs:508), [:1506](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1506), [:1794](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1794), [:1842](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1842), [:1962](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1962), [src/exec/pipeline/sort.rs:1319](/home/gigid/dev/fdb/src/exec/pipeline/sort.rs:1319), [src/exec/pipeline/window.rs:712](/home/gigid/dev/fdb/src/exec/pipeline/window.rs:712).

- **Issue and scenario.** Same-key weights can cause a false overflow in the public run reducer or checked spine preparation. L0-to-L1 RAM compaction can leave a one-key overflow exposed as two rows through a single-run scan.
- **Evidence.** `reduce_sorted_runs` forwards the requested final narrowing policy to intermediate batches. The in-tree sort/window callers use `RawSort`, and DBSP disk compaction explicitly enables split pieces on nonfinal chunks. Checked spine preparation narrows a staged delta before adding the old weight. RAM compaction only updates its comparison key at batch boundaries, so it can miss repeated split pieces inside one batch and enable the single-run shortcut.
- **Fix and test.** Keep wide totals until combining all runs or adding committed state. Detect adjacent pieces within each RAM batch. Test a fan-in subset that overflows before cancellation, old `-1` plus deltas `i64::MAX` and `1`, and split pieces in one L1 output batch.

### F-021 · Public operators accept incompatible key or schema configurations

**Medium · Confirmed · bug · R04–R05, R12–R14**  
**Location** [src/exec/spill/spine.rs:142](/home/gigid/dev/fdb/src/exec/spill/spine.rs:142), [:1633](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1633), [src/dbsp/ops/distinct.rs:76](/home/gigid/dev/fdb/src/dbsp/ops/distinct.rs:76), [:102](/home/gigid/dev/fdb/src/dbsp/ops/distinct.rs:102), [src/dbsp/ops/join.rs:308](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:308), [:410](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:410), [:1395](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:1395), [src/dbsp/ops/agg.rs:749](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:749), [:835](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:835), [src/sql/ir/lower.rs:393](/home/gigid/dev/fdb/src/sql/ir/lower.rs:393).

- **Issue and scenario.** Direct library callers can lose distinct payload rows, repeat a DISTINCT insertion, fail when padding an unmatched outer-join row, or panic while encoding a GROUP BY key.
- **Evidence.** A partial `SortPrefix` with its row tiebreaker disabled can collide across distinct payloads. DISTINCT probes incoming encoded keys and stores `FullRow` keys. The direct outer-join constructor copies right-field nullability, so Arrow rejects the padded nulls for non-nullable right fields. `GroupByOp::new` accepts key expressions and types independently and later indexes the type vector for a non-null key. SQL circuit lowering supplies full-row DISTINCT input, nullable right output fields, and matching group key types.
- **Fix and test.** Validate the public key and arity contracts, normalize DISTINCT input keys, and make padded fields nullable. Cover collisions between two payloads, repeated DISTINCT input with a different key layout, a non-nullable right schema, and mismatched GROUP BY arity.

### F-022 · Hot prefixes can require full scans for extrema and match existence

**Medium · Confirmed · missing-req · R05, R13–R14, R28**  
**Location** [src/exec/spill/spine.rs:681](/home/gigid/dev/fdb/src/exec/spill/spine.rs:681), [src/dbsp/ops/agg.rs:960](/home/gigid/dev/fdb/src/dbsp/ops/agg.rs:960), [src/dbsp/ops/join.rs:629](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:629), [:1069](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:1069), [:1107](/home/gigid/dev/fdb/src/dbsp/ops/join.rs:1107).

- **Issue and scenario.** The first-positive lookup can replay a group after many leading cancellations. For a left-only semi/anti change, match existence can require scanning every row in the unchanged right prefix.
- **Evidence.** `first_positive_under_prefix` stops at the first positive consolidated row, which can follow arbitrarily many cancelled keys. The residual-free join shares a count across left rows with the same key, but obtains that count by summing the full right prefix. Its key-level shortcut still has a cost proportional to the matched prefix.
- **Fix and test.** Maintain live extrema or range summaries for the planned lookup bound. Reuse per-key match counts or terminate existence checks when the weight semantics permit it. Measure the decoded blocks for both cases on spilled hot prefixes.

### F-023 · Exact fallback holds per-view reservation locks through WAL sync

**Medium · Confirmed · missing-req · R19–R20, R30**  
**Location** [src/dbsp/view.rs:862](/home/gigid/dev/fdb/src/dbsp/view.rs:862), [:919](/home/gigid/dev/fdb/src/dbsp/view.rs:919), [:1057](/home/gigid/dev/fdb/src/dbsp/view.rs:1057), [:1615](/home/gigid/dev/fdb/src/dbsp/view.rs:1615), [src/db.rs:2406](/home/gigid/dev/fdb/src/db.rs:2406), [:3786](/home/gigid/dev/fdb/src/db.rs:3786).

- **Issue and scenario.** An optimistic writer touching the same eligible view can wait for an exact fallback's WAL durability before it can acquire the reservation mutex.
- **Evidence.** `prepare_exact` drains in-flight reservations and transfers the `MutexGuard` into `PreparedExactViewDelta`. The publish closure owns that prepared value while the database calls `flush_up_to`. The plan permits the separate database fallback guard to span sync and requires releasing the per-view lock before sync.
- **Fix and test.** Keep an admitted exact-in-progress marker and release per-view mutexes before WAL sync. Pause sync and check reservation-lock availability, ordered publication, and reader progress.

### F-024 · Async failure and cancellation do not reach all waiters

**Medium · Confirmed · concurrency · R15, R21–R22, R32**  
**Location** [src/dbsp/view.rs:290](/home/gigid/dev/fdb/src/dbsp/view.rs:290), [:647](/home/gigid/dev/fdb/src/dbsp/view.rs:647), [:756](/home/gigid/dev/fdb/src/dbsp/view.rs:756), [:782](/home/gigid/dev/fdb/src/dbsp/view.rs:782), [:1161](/home/gigid/dev/fdb/src/dbsp/view.rs:1161), [:1196](/home/gigid/dev/fdb/src/dbsp/view.rs:1196), [:1218](/home/gigid/dev/fdb/src/dbsp/view.rs:1218), [src/dbsp/ops/window.rs:148](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:148), [:300](/home/gigid/dev/fdb/src/dbsp/ops/window.rs:300).

- **Issue and scenario.** Base CDC expiration is exposed as `SqlExec` at the barrier. A no-timeout view tail can stay blocked after its worker exits until the hub closes. DROP can wait for an in-flight spill replay to finish.
- **Evidence.** The worker stringifies the CDC error and wakes the progress condition variable without closing the view CDC hub. DROP sets the stop flag, wakes the base CDC wait and joins the worker. Preparation receives no worker stop flag and window replay uses fresh cancellation flags.
- **Fix and test.** Preserve typed terminal state for barriers and tails and propagate stop into preparation. Cover typed expiration, wakeup of a tail without a timeout, and DROP while replay is blocked at a controlled boundary.

### F-025 · Checkpoint hooks leave orphan files or stale published owners

**Medium · Confirmed · integration · R02, R18, R26**  
**Location** [src/exec/spill/run_file.rs:956](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:956), [:965](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:965), [:1030](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:1030), [src/exec/spill/spine.rs:1457](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1457), [src/dbsp/circuit.rs:1416](/home/gigid/dev/fdb/src/dbsp/circuit.rs:1416), [src/dbsp/view.rs:629](/home/gigid/dev/fdb/src/dbsp/view.rs:629), [:919](/home/gigid/dev/fdb/src/dbsp/view.rs:919).

- **Issue and scenario.** A failed directory-backed write can leave a partial run at its final path. After a public view flush, even new snapshot callers can pin the pre-flush runs until later publication.
- **Evidence.** `SpineBacking::Directory` creates the final path before fallible setup and supplies no unlink-on-drop owner. The view hook updates circuit spines without swapping the published snapshot. It also bypasses the reservation protocol, allowing a prepared exact step to install a layout staged before the flush. These are exposed checkpoint hooks for Phase 6.
- **Fix and test.** Stage directory writes with failure cleanup and adopt sealed files atomically. Coordinate the flush with prepared state and republish the snapshot. Exercise an admission failure after creating the file and a flush concurrent with a paused prepared commit.

### F-026 · ExecutionStats spine compactions are unwired

**Medium · Confirmed · missing-req · R26, R31**  
**Location** [src/db.rs:741](/home/gigid/dev/fdb/src/db.rs:741), [:1702](/home/gigid/dev/fdb/src/db.rs:1702), [src/exec/spill/spine.rs:1431](/home/gigid/dev/fdb/src/exec/spill/spine.rs:1431), [src/exec/mod.rs:250](/home/gigid/dev/fdb/src/exec/mod.rs:250), [:1605](/home/gigid/dev/fdb/src/exec/mod.rs:1605).

- **Issue and scenario.** DBSP compactions increment `DatabaseStats` while production `ExecutionStats.spine_compactions` stays zero.
- **Evidence.** The spine increments the shared database counter on apply. Production has no caller of `AtomicExecutionStats::inc_spine_compactions` and no other source for a nonzero execution count. The only increment call is in a unit test.
- **Fix and test.** Wire production compactions into the execution telemetry contract. Force a compaction and verify the corresponding database and execution stats.

### F-027 · DBSP validation misclassifies RANGE and loses pruned dependencies

**Medium · Confirmed · missing-req · R09–R10, R18, R23–R25, R32**  
**Location** [src/sql/binder.rs:4766](/home/gigid/dev/fdb/src/sql/binder.rs:4766), [:4785](/home/gigid/dev/fdb/src/sql/binder.rs:4785), [src/sql/opt/rewrite.rs:1471](/home/gigid/dev/fdb/src/sql/opt/rewrite.rs:1471), [src/db.rs:1498](/home/gigid/dev/fdb/src/db.rs:1498), [:1619](/home/gigid/dev/fdb/src/db.rs:1619), [:1631](/home/gigid/dev/fdb/src/db.rs:1631), [:1681](/home/gigid/dev/fdb/src/db.rs:1681), [:1694](/home/gigid/dev/fdb/src/db.rs:1694), [src/sql/views.rs:32](/home/gigid/dev/fdb/src/sql/views.rs:32).

- **Issue and scenario.** Numeric RANGE reports `SqlPlan`. A zero-limit rewrite can remove a named DDL dependency and let a Sync definition refer to an Async view. The async inliner can also reject a shallow graph with more than 128 reachable view-scan occurrences.
- **Evidence.** Numeric frame bounds fail in the binder before DBSP validation. A zero-limit sort without OFFSET can become `Empty`, and registration derives the dependency list and Sync-over-Async check from the remaining scans. The inliner increments one expansion counter for the entire graph and reports the cap as a nesting-depth error.
- **Fix and test.** Classify unsupported DBSP frames at the public boundary and preserve bound dependency identities through optimization. Track nesting independently if an expansion cap is needed. Cover the two frame-bound positions, source DROP and Sync-over-Async after pruning, and a wide shallow inline graph.

### F-028 · SQL CREATE can save an invalid or empty definition

**Medium · Confirmed · integration · R24, R26**  
**Location** [src/sql/mod.rs:84](/home/gigid/dev/fdb/src/sql/mod.rs:84), [:142](/home/gigid/dev/fdb/src/sql/mod.rs:142), [src/sql/binder.rs:929](/home/gigid/dev/fdb/src/sql/binder.rs:929), [:1080](/home/gigid/dev/fdb/src/sql/binder.rs:1080), [:1165](/home/gigid/dev/fdb/src/sql/binder.rs:1165), [:1218](/home/gigid/dev/fdb/src/sql/binder.rs:1218), [:1312](/home/gigid/dev/fdb/src/sql/binder.rs:1312).

- **Issue and scenario.** A successful `SqlSession::execute` can record a view definition that starts inside the CREATE header. An accepted column-list header can record an empty definition.
- **Evidence.** Tokens are located against trimmed SQL and the `AS` span is applied to the original input. The metadata preprocessor also expects `AS` immediately after the name or refresh mode, while the pinned SQL parser consumes an optional column list before binding the query.
- **Fix and test.** Use one input for token positions and slicing and extract the query from all accepted header forms. Reparse saved definitions for leading spaces, newlines, Unicode and column lists.

### F-029 · LIMIT 0 can allocate TopK state and evaluate unused keys

**Medium · Confirmed · bug · R16, R29**  
**Location** [src/dbsp/ops/topk.rs:89](/home/gigid/dev/fdb/src/dbsp/ops/topk.rs:89), [:125](/home/gigid/dev/fdb/src/dbsp/ops/topk.rs:125), [:178](/home/gigid/dev/fdb/src/dbsp/ops/topk.rs:178), [src/sql/planner.rs:1198](/home/gigid/dev/fdb/src/sql/planner.rs:1198), [src/exec/pipeline/sort.rs:1629](/home/gigid/dev/fdb/src/exec/pipeline/sort.rs:1629), [src/sql/opt/rewrite.rs:1471](/home/gigid/dev/fdb/src/sql/opt/rewrite.rs:1471).

- **Issue and scenario.** A materialized view with `LIMIT 0 OFFSET 1` can fail on an unused ORDER BY expression or retain rows in its TopK state even though its output is always empty.
- **Evidence.** OFFSET prevents the zero-limit rewrite. The normal SQL TopK sink returns before evaluating sort keys. DBSP encodes the keys and stages a spine update before checking the limit, then can install that update with an empty output delta.
- **Fix and test.** Short-circuit zero-limit TopK preparation before encoding or staging. Check a fallible sort key and verify that the empty view does not retain TopK input rows.

### F-030 · HTAP and failure tests miss optimistic publication and spine-fault paths

**Medium · Confirmed · test-gap · R06, R19–R20, R27, R30**  
**Location** [tests/dbsp_circuit_tests.rs:1019](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1019), [:1065](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1065), [:1116](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1116), [:1124](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1124), [src/dbsp/view.rs:1537](/home/gigid/dev/fdb/src/dbsp/view.rs:1537), [src/db.rs:4598](/home/gigid/dev/fdb/src/db.rs:4598), [:4626](/home/gigid/dev/fdb/src/db.rs:4626).

- **Issue and scenario.** The HTAP test does not require successful optimistic publication or OLAP spill. The nearby failure coverage does not exercise `.spine` write failure or pressure introduced after view admission.
- **Evidence.** The stateful view shares the writer table, so writes affecting it force exact fallback. Writer attempts may all report `MemoryLimitExceeded`, and OLAP asserts successful results without requiring spill telemetry. The cap holder takes memory before preparation. The separate linear-view failure test covers reservation cleanup on WAL-buffer write failure (the `fail_spill` branch) and on WAL sync failure.
- **Fix and test.** Use linear-only and exact writers and require successful commits, observed spill and snapshot-owner release. Gate memory pressure after admission and inject a separate `.spine` preparation failure. Verify unchanged base and view state after rejection, successful retry and base durability after reopen.

### F-031 · The stress and differential tests miss planned workload and assertions

**Medium · Confirmed · test-gap · R28–R29, R31–R32**  
**Location** [tests/dbsp_circuit_tests.rs:177](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:177), [:256](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:256), [:814](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:814), [:855](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:855), [:919](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:919), [:935](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:935), [:1256](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1256), [:1349](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1349), [:1438](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1438), [:1519](/home/gigid/dev/fdb/tests/dbsp_circuit_tests.rs:1519), [src/exec/spill/run_file.rs:3482](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:3482), [:3723](/home/gigid/dev/fdb/src/exec/spill/run_file.rs:3723).

- **Issue and scenario.** The test suite can miss intermediate transaction regressions, correlated window/CDC errors and shutdown ordering failures.
- **Evidence.** The stress test inserts 5,100 item rows in 11 groups and uses a two-table join. It asserts disk compaction and verifies the downstream top-three window result against SQL, then compares full CDC reconstruction to the materialized window itself. Vacuum follows catch-up. Subscription precedes DML, and the blocking reader can satisfy the test by timing out before DROP. Several DML scripts assert only the final state, and the rejection matrix omits numeric RANGE. The legacy fixture rewrites a current-format header to check missing-flag rejection. The FD assertion requires some fallback opens and allows every reader to fall back.
- **Fix and test.** Compare full ordinary SQL and signed deltas after each transaction with at least 20,000 rows, high-cardinality groups and a three-table join. Measure old/new spill replay and bounded output, gate lagged vacuum and enrollment/shutdown, and use an actual legacy file and an FD test that asserts both retention and fallback.

### F-032 · REFRESH preprocessing can erase a statement delimiter

**Low · Confirmed · bug · R24**  
**Location** [src/sql/mod.rs:84](/home/gigid/dev/fdb/src/sql/mod.rs:84), [:135](/home/gigid/dev/fdb/src/sql/mod.rs:135), [src/sql/binder.rs:1106](/home/gigid/dev/fdb/src/sql/binder.rs:1106), [:1114](/home/gigid/dev/fdb/src/sql/binder.rs:1114), [:1161](/home/gigid/dev/fdb/src/sql/binder.rs:1161), [:1177](/home/gigid/dev/fdb/src/sql/binder.rs:1177), [:1197](/home/gigid/dev/fdb/src/sql/binder.rs:1197).

- **Issue and scenario.** A single `SqlSession::execute` call can accept a semicolon between `REFRESH` and its mode.
- **Evidence.** Keyword discovery skips semicolons and deletes the whole token interval before statement parsing. `execute_batch` splits the script before invoking single-statement execution.
- **Fix and test.** Stop prefix recognition at a statement delimiter. Check that the single-statement API rejects the malformed header without registering the view.

### F-033 · CLI help and reference docs describe incompatible behavior

**Low · Confirmed · missing-req · R27**  
**Location** [src/bin/fdb-sql.rs:222](/home/gigid/dev/fdb/src/bin/fdb-sql.rs:222), [:225](/home/gigid/dev/fdb/src/bin/fdb-sql.rs:225), [src/sql/binder.rs:974](/home/gigid/dev/fdb/src/sql/binder.rs:974), [:997](/home/gigid/dev/fdb/src/sql/binder.rs:997), [docs/GLOSSARY.md:345](/home/gigid/dev/fdb/docs/GLOSSARY.md:345), [docs/CONTRIBUTING.md:427](/home/gigid/dev/fdb/docs/CONTRIBUTING.md:427), [docs/STORAGE_FORMAT.md:188](/home/gigid/dev/fdb/docs/STORAGE_FORMAT.md:188), [:678](/home/gigid/dev/fdb/docs/STORAGE_FORMAT.md:678).

- **Issue and scenario.** Users can follow invalid CLI syntax or incorrectly assume descriptor checks and async runtime are absent.
- **Evidence.** The REPL help adds unsupported `EXPLAIN OPTIMIZED` and `EXPLAIN PHYSICAL` forms and attaches the REFRESH clause to combined CREATE/DROP help. The glossary still calls `ColumnarSpine` unimplemented, and the contributor guide still says v1 has no descriptor CRC. The catalog section correctly describes Phase 6 catalog persistence as reserved and incorrectly describes Phase 5 view state as memory-only with no async behavior.
- **Fix and test.** Align help with the accepted grammar and update the stale paragraphs to describe the implemented run format, runtime and catalog boundary.

### F-034 · The standalone public registry silently accepts duplicate IDs

**Low · Confirmed · bug · R18**  
**Location** [src/dbsp/view.rs:1390](/home/gigid/dev/fdb/src/dbsp/view.rs:1390), [:1443](/home/gigid/dev/fdb/src/dbsp/view.rs:1443), [src/page/meta.rs:67](/home/gigid/dev/fdb/src/page/meta.rs:67), [src/db.rs:1707](/home/gigid/dev/fdb/src/db.rs:1707).

- **Issue and scenario.** Two differently named first-created views from different databases can overwrite each other's lookup in a standalone `ViewRegistry`.
- **Evidence.** Each database assigns its own IDs. Public `register` rejects duplicate names, then inserts both indexes independently. An existing ID is overwritten and dropping either registration can remove that shared ID entry. Database-owned registries receive locally allocated IDs.
- **Fix and test.** Reject duplicate IDs before changing either index or restrict registration to the owning database. Verify both lookups and drop behavior with two unrelated views that share an ID.

## Prioritized Remediation Plan

### Tier 1 · Must fix

1. **Commit boundaries and CDC lifecycle.** Implement synchronized view enrollment/publication and separate contiguous base CDC and completed sync-view frontiers. Preserve typed worker failure and forward stop tokens. Cover F-001–F-004 and F-024 first.
2. **Admission and ownership.** Preallocate the shared and retirement owners used in Stage 3, release exact reservation locks before WAL and compute valid optimistic bounds. Carry byte charges through cursors, batches and snapshot lifetimes. Make chunking, optional Bloom metadata and prefix-index reads bounded. F-005–F-009, F-016, F-019, F-022, F-023.
3. **SQL and circuit equivalence.** Separate explanation from evaluation. Seed against one logical snapshot, preserve captured identities and eligibility through rewrites, and share join coercion and residual evaluation. Keep weights wide until final validation and extend spill-window frame coverage. F-010–F-015, F-020, F-027.
4. **Required migration and verification.** Connect execution telemetry, correct the affected reference material, and add independent post-admission, spill-I/O and full-window checks. F-026, F-030, F-031, F-033.

### Tier 2 · Additional hardening

1. Route reopened spine readers through the shared descriptor budget and correct reusable prefix-cursor accounting. F-017, F-018.
2. Validate public operator and registry inputs. Keep checkpoint staging failure-clean and synchronize flush publication. Preserve replayable definitions for accepted SQL headers and handle zero TopK limits before evaluation. F-021, F-025, F-028, F-029, F-032, F-034.

## High-Leverage Adversarial and Differential Tests to Add

1. **Deterministic publication schedule.** Pause both sync tiers and the async worker at snapshot swap, progress update and enqueue. Subscribe on each side of the pause and compare snapshot plus signed deltas to an independent SQL oracle at each commit.
2. **Async startup and degradation.** Gate the first reader iteration, commit an empty transaction followed by a row, and separately inject CDC append failure followed by another empty commit. Force retention expiry with a paused worker and verify a typed barrier error and tail wakeup.
3. **Post-admission boundary.** Pause after successful view preparation, fill the remaining budget with an OLAP reservation, then permit WAL and instrument view publication for allocations and file I/O. Independently fault a spine write during preparation and check exact saved base/view contents, retry and base-table durability after reopen.
4. **Real spill differential.** Compare full SQL and all view rows at each transaction with 20,000+ rows, a three-table join, high-cardinality extrema and a window partition beyond the memory cap. Verify full-window deltas independently, including per-event weight totals, chunk limits, dependent replay and old-owner discharge.
5. **Small arithmetic and schema oracles.** Compare a RAM and disk spine after signed weight cancellation across fan-in and L1. Add guarded and transient join pairs, composite NULL/timestamp keys, mixed CASE keys, unsupported numeric RANGE, and source replacement while a graph is bound.

## Unverified Areas and Remaining Uncertainties

- This was source review. No build, test, lint, static-analysis, benchmark, fault-injection or live workload commands were run. The report establishes reachability from code and existing test assertions. Actual allocation counts, pressure thresholds, block counts and scheduling frequency need controlled runtime checks.
- Exhaustive binary64 bit equivalence, the full window frame and peer matrix, and every format corruption permutation were beyond the evidence available from the source and existing assertions. The report identifies concrete counterexamples separately.
- Phase 6 catalog persistence, manifests and recovery are outside this change. Findings cover the hooks already exposed by Phase 5.
- The configured agent role list had no `research` role. Ten read-only slice reviewers used the inherited model, in waves under the three-slot team limit. Each submission is recorded in [SLICE_NOTES.md](SLICE_NOTES.md). The canonical findings above consolidate the original submissions. F-001–F-034 were subsequently retraced independently against the source.
