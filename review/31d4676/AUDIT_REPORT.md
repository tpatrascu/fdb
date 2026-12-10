# Phase 4B implementation audit

## 1. Executive summary and verdict

**Needs Remediation.** Forced spill can change join rows, scalar cardinality errors, sort results, window results, and floating aggregate values. Several paths retain allocations after a hard-limit reservation fails. Reported query peaks cannot establish that the working set stayed within budget.

Scope is `31d4676^..31d4676c6bf9017e1ca675e4e0e98b22e6f288ce` against the [Phase 4B plan](../../plans/vectorized_optimizer_dbsp_spine/phase4b_plan.md). Evidence is from code inspection. No application edits or build, test, lint, or static-analysis commands were made.

## 2. Subsystem slice map

Counts are additions/deletions from the parent diff. The target has 21 changed files, including eight additions and zero file deletions or renames.

| Slice | Files and changed lines | Total | Requirements |
| --- | --- | ---: | --- |
| S1 · Run format | `src/cdc/codec.rs` +202/−28, `src/exec/spill/run_file.rs` +1,207/−0, `docs/STORAGE_FORMAT.md` +15/−2 | 1,454 | R01, R03, R04, R22, R23 |
| S2 · Spill primitives | `src/exec/spill/hash_part.rs` +407/−0, `src/exec/spill/manager.rs` +240/−0, `src/exec/spill/memory.rs` +463/−0, `src/exec/spill/merge.rs` +911/−0, `src/exec/spill/mod.rs` +43/−0 | 2,064 | R01, R02, R05, R06, R07, R23 |
| S3 · Runtime, spool, sort | `src/db.rs` +23/−2, `src/error.rs` +17/−0, `src/exec/mod.rs` +37/−5, `src/exec/pipeline/mod.rs` +106/−0, `src/exec/pipeline/scheduler.rs` +254/−3, `src/exec/pipeline/sort.rs` +638/−60, `src/exec/pipeline/spool.rs` +449/−37, `src/lib.rs` +3/−2 | 1,636 | R01, R02, R07–R11, R21, R23 |
| S4 · Aggregate and DISTINCT | `src/exec/pipeline/agg.rs` +1,634/−182 | 1,816 | R01, R12–R14, R23 |
| S5 · Join operators | `src/exec/pipeline/join.rs` +2,118/−162 | 2,280 | R01, R17–R20, R23 |
| S6 · Window and SQL coverage | `src/exec/pipeline/window.rs` +1,400/−34, `tests/spill_tests.rs` +775/−0 | 2,209 | R01, R15–R16, R23–R28 |
| G · Specification | `plans/vectorized_optimizer_dbsp_spine/phase4b_plan.md` +515/−0 | 515 | Source for R01–R28 |

S3 includes the public export and error glue. G is the plan baseline. The unchanged `plan.rs` and SQL stream entry points were inspected for runtime ownership and wiring.

## 3. Requirement compliance matrix

“Met” means verified by inspection. “Partial” means the main path exists with a confirmed failure or missing case.

| Req ID | Requirement | Slice | Status | Finding IDs |
| --- | --- | --- | --- | --- |
| R01 | Database-wide atomic hard cap, per-query RAII/telemetry, compact views and structural accounting, trigger/retry protocol, and terminal cleanup. | S1–S6 | Partial | F-006, F-010, F-013–F-016, F-020–F-023 |
| R02 | Lazy ephemeral file creation under the default or configured root, unique names, sweeps under the appropriate lock, no fsync, telemetry, and last-owner unlink. | S2, S3 | Partial | F-011, F-012, F-022 |
| R03 | Flat encoded keys, offset validation, lossless keyed FDBB round-trip, and rejection by both keyless CDC decoders. | S1 | Partial | F-018 |
| R04 | Format v1 layout, schema/sort descriptor, positional block reads, defensive section bounds, CRCs, fence/seek and optional Bloom, plus standalone run reopen. | S1 | Partial | F-013, F-018, F-024, F-027 |
| R05 | Mixed RAM/disk raw and Z-set merge, exact payload subgrouping, cancellation, bounded batches, seek, and multi-pass fan-in reduction. | S2 | Partial | F-013, F-016, F-017 |
| R06 | Per-execution seeded deterministic radix routing, lazy file creation, budget-scaled fanout, and largest-buffer-first pressure relief. | S2 | Partial | F-013 |
| R07 | Error variants, telemetry and public exports, database-owned managers, stable context/test wiring and query identity, and spill-error mapping. | S2, S3 | Partial | F-027, F-028 |
| R08 | Default EOF flush hook, ordered push and pull propagation, early stop and cancellation, and bounded output buffering across chained operators. | S3 | Partial | F-009, F-010, F-022 |
| R09 | Spillable CTE spool, account transfer to sealed RAM, sequential and concurrent positional reads, and sorted merge with OFFSET/LIMIT. | S3 | Partial | F-013, F-019 |
| R10 | External sort with bounded runs and reduction, RAM fast path, exact NULL/IEEE ordering and dynamic expression semantics. | S3 | Partial | F-004, F-013, F-014, F-021 |
| R11 | Budgeted TopK heap and external fallback preserving ordering, selected rows, OFFSET, and LIMIT. | S3 | Partial | F-004, F-014, F-021 |
| R12 | Standard aggregate partials, exact i128 state, floating parity, and bounded recursive replay. | S4 | Partial | F-005, F-015, F-021, F-023 |
| R13 | Bounded grouped and ungrouped DISTINCT aggregate spill, exact deduplication and reduction, including multiple or mixed specs. | S4 | Partial | F-005, F-006, F-015, F-023 |
| R14 | Weighted DISTINCT partitioned consolidation and recursion, exact wide tally splitting, positive-only output, and cleanup. | S4 | Partial | F-015, F-021, F-023 |
| R15 | Window external sort, partition-at-a-time evaluation, dynamic fallback, and preserved output and weights. | S6 | Partial | F-004, F-013, F-014, F-019, F-021 |
| R16 | Oversized Window prefix/rank/offset and whole-partition evaluators, bounded active peers/frames, and RAM-equivalent behavior. | S6 | Partial | F-007, F-008, F-014 |
| R17 | Reservation-aware Grace build/probe modes, serial spilled probe, seeded routing, NULL/empty partition shortcuts, and fallback lifecycle. | S5 | Partial | F-002, F-014, F-021 |
| R18 | Incremental Grace EOF, recursive repartition with progress check, bounded skew fallback and state release. | S5 | Partial | F-003, F-009, F-010, F-014, F-022 |
| R19 | All seven join kinds retain NULL, residual, family comparison, and cardinality semantics. | S5 | Partial | F-001–F-003 |
| R20 | Bounded nested-loop build spill and tiling with match/cardinality state across blocks. | S5 | Partial | F-003, F-014 |
| R21 | Immutable reusable plan and per-execution state, materialized ResultSink, and direct final-stage streaming. | S3 | Met | — |
| R22 | Document keyed FDBB, run/spine v1, sparse index, Bloom, and temporary-file lifecycle. | S1 | Partial | F-027 |
| R23 | Unit verification of contention/accounting, lifecycle, keyed format and corruption, merge, radix, and scheduler behavior. | S1–S6 | Partial | F-025 |
| R24 | SQL sort/TopK differential under a small limit with a 50+ MiB exact comparison, multi-pass reduction, and large LIMIT/OFFSET. | S6 | Partial | F-026 |
| R25 | SQL join differential across kinds, NULLs, residuals, cross-numeric keys, skew, nested-loop, and chained push/pull. | S6 | Partial | F-026 |
| R26 | SQL high-cardinality aggregate differential, arithmetic boundaries, grouped/ungrouped DISTINCT variants, and weighted EXCEPT. | S6 | Partial | F-026 |
| R27 | SQL window differential for ordered partitions and a 50+ MiB oversized single partition with the required functions and frames. | S6 | Partial | F-026 |
| R28 | SQL spilled multi-consumer CTE and hygiene after completion, early LIMIT, live cancellation, error, drop, orphan sweep, and tiny-limit failure. | S6 | Partial | F-026 |

## 4. Canonical findings

### High

#### F-001 · Cross-family Grace join bypasses match semantics

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug, integration / R19
- **Location** — `src/exec/pipeline/join.rs:2121`
- **Issue & concrete failure** — A key-equal Timestamp/VarChar pair rejected by ON loses its NULL-extended Left row, incorrectly includes the Semi row, and incorrectly excludes the Anti row. Mark ignores residual NULL and Single can emit duplicate matches.
- **Evidence** — The fallback constructs an Inner evaluator, sets `matched_bits` before applying ON at 2139, and only evaluates ON for kinds that emit candidate pairs. `saw_null_bits` reaches finalization without an update. RAM passes the true kind to the evaluator at 1151.
- **Recommended fix and regression** — Share candidate handling with match state surviving build blocks. Compare spill and RAM for false and NULL residuals and scalar duplicates spanning blocks.

#### F-002 · Grace fallback loses build rows or changes NULL/error behavior

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R17, R19
- **Location** — `src/exec/pipeline/join.rs:611`
- **Issue & concrete failure** — Early Timestamp build batches can disappear from fallback after a later dynamic key reveals a second family. Composite cross-family keys can also gain or lose comparison errors under spill.
- **Evidence** — The all-rows writer begins at the first mixed batch, and 1918 chooses that suffix exclusively. Without that writer, build rows rejected by the NULL gate at 588 are absent from fallback, even when RAM comparison fails on an earlier key. In the other direction, 1726–1740 write an entire probe batch and 2133 bypasses the per-row probe NULL gate used at 1161.
- **Recommended fix and regression** — Preserve the complete required build history and route probe rows individually. Test dynamic keys that change family after spill and two-key comparisons with a NULL in the second component.

#### F-003 · LIMIT suppresses a scalar subquery cardinality error

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R18–R20
- **Location** — `src/exec/pipeline/join.rs:1349`, `src/exec/pipeline/join.rs:2708`
- **Issue & concrete failure** — One left row has qualifying Single matches in separate build chunks. LIMIT 1 can return the first match and stop before the second is validated.
- **Evidence** — Skew and spilled nested-loop paths emit on the first hit and stop on `emit == false`. RAM retains `first_match` until evaluation finishes at 3000 and 3176.
- **Recommended fix and regression** — Complete the scalar cardinality check before emitting. Assert the same error with and without LIMIT 1 in RAM, Grace skew, and spilled nested-loop execution.

#### F-004 · Sort, TopK, and Window discard trailing dynamic rows

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R10, R11, R15
- **Location** — `src/exec/pipeline/sort.rs:567`, `src/exec/pipeline/sort.rs:1130`, `src/exec/pipeline/window.rs:598`
- **Issue & concrete failure** — A CASE key yields a concrete numeric type in early batches and a dynamic numeric mix later. Once a run exists, trailing dynamic rows can disappear, leaving incomplete output or the wrong TopK slice.
- **Evidence** — Key encoding returns `None` on dynamic results at sort line 226. All three finalizers consume or clear trailing batches when key encoding produces no run. CASE can produce a concrete array on a homogeneous batch and a dynamic result on a mixed batch at `src/exec/vec_expr.rs:2707`.
- **Recommended fix and regression** — Establish a comparison domain before writing runs or preserve typed keys and a compatible comparator. Compare row IDs and window values over homogeneous-prefix and mixed-tail batches with forced spill.

#### F-005 · Spill changes floating aggregate values

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R12, R13
- **Location** — `src/exec/pipeline/agg.rs:1541`, `src/exec/pipeline/agg.rs:2140`
- **Issue & concrete failure** — With one worker and a spill between 1e20 and [-1e20, 1] for the same group, SUM changes from 1 to 0 and AVG changes from 1/3 to 0. Ungrouped floating DISTINCT reductions can also vary with hash iteration and partition order.
- **Evidence** — Standard spill adds rounded partials at 1541 and 1578. DISTINCT spill iterates each partition’s set at 2140–2158. The RAM DISTINCT implementations sort by `f64::total_cmp` at 985–987 and 1049–1050.
- **Recommended fix and regression** — Preserve reduction order or adopt a reproducible accumulator in both paths under a documented numerical contract. Compare exact bits across spill boundaries and seeds.

#### F-006 · DISTINCT aggregates lack bounded spill for supported query shapes

- **Severity / Confidence / Category / Req ID** — High / Confirmed / missing-req, bug / R01, R13
- **Location** — `src/exec/pipeline/agg.rs:1890`, `src/exec/pipeline/agg.rs:2476`
- **Issue & concrete failure** — Multiple or mixed ungrouped DISTINCT aggregates can fail or retain untracked state when workers combine. Grouped DISTINCT replay loads an entire hot group's distinct values into memory.
- **Evidence** — Ungrouped spill is limited to one aggregate. Consume falls through to the hard-limit error at 2337, and combine at 2389 has no spill branch for other ungrouped shapes. Grouped partials serialize full sets at 1332–1389 and split only when `num_groups > 1`.
- **Recommended fix and regression** — Spill distinct arguments by group, aggregate, and normalized argument. Combine ordinary aggregates independently. Test one hot group, mixed ungrouped aggregates, and workers whose combined state exceeds the cap.

#### F-007 · Oversized windows reject required bounded frames

- **Severity / Confidence / Category / Req ID** — High / Confirmed / missing-req / R16
- **Location** — `src/exec/pipeline/window.rs:1137`
- **Issue & concrete failure** — A large partition with `LEAD(x, 1)` or `ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING` fails even when the frame fits. LAG’s literal offset cap also rejects some offsets that fit.
- **Evidence** — `try_new` returns `None` for every LEAD, LAG offsets above 4,096, and frames outside whole-partition and prefix cases. Line 366 reports the entire file length as the failed allocation.
- **Recommended fix and regression** — Implement budgeted lookahead and a sliding-frame buffer. Test tiny frames over a partition much larger than the cap and a frame that genuinely exceeds the cap.

#### F-008 · Streaming windows change rank, FIRST_VALUE, and error semantics

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R16
- **Location** — `src/exec/pipeline/window.rs:400`, `src/exec/pipeline/window.rs:527`, `src/exec/pipeline/window.rs:1188`
- **Issue & concrete failure** — Standalone ordered prefix RANGE FIRST_VALUE can emit all NULLs. An oversized partition without ORDER BY gets multiple ranks. A fallible FIRST_VALUE, LAST_VALUE, or LAG argument can fail on a row the result never uses.
- **Evidence** — The peer-buffer predicate excludes FIRST_VALUE, leaving its `PrefixRange` accumulator untouched. Unordered ranking treats each row of the first block as a new peer. Streaming evaluates full argument blocks at 1188 and 1275, while RAM selects active rows at 2220 and 2314.
- **Recommended fix and regression** — Derive peer state from all requesting functions, use one peer for an unordered partition, and evaluate only selected operands. Compare ranks, endpoint values, and errors over several spill blocks.

#### F-009 · LIMIT stops downstream operators before their buffered rows flush

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug, integration / R08, R18
- **Location** — `src/exec/pipeline/scheduler.rs:201`, `src/exec/pipeline/scheduler.rs:592`, `src/exec/pipeline/scheduler.rs:695`
- **Issue & concrete failure** — A LIMIT before a spilled probe can deliver the accepted prefix to its partitioner and then end execution with those rows still buffered. A LIMIT between two flushers can likewise drop the downstream stage’s result.
- **Evidence** — `push_through_ops` combines all stop signals into one Boolean at 121. Push sets pipeline-wide stop and skips its EOF loop. Pull sets `done` and never drains operators downstream of the limit.
- **Recommended fix and regression** — Track the stop position, stop producers upstream of it, and drain eligible downstream locals. Verify LIMIT-before-buffer, buffer-LIMIT-buffer, and terminal LIMIT in push and pull. A limited left subquery plus a spilled join exercises the SQL seam.

#### F-010 · One Grace flush can buffer a full join fan-out

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug, integration / R01, R08, R18
- **Location** — `src/exec/pipeline/scheduler.rs:573`, `src/exec/pipeline/join.rs:1949`
- **Issue & concrete failure** — On a lazy pull with duplicate keys, one probe block can enqueue its entire Cartesian match output before the caller gets one batch. A recursive split can enqueue unmatched rows from an entire probe partition.
- **Evidence** — The scheduler appends every synchronous emission before yielding at 607. Normal and skew tasks drain a full probe block at join lines 1949 and 2040. Repartition loops over all probe blocks and emits unmatched rows inside the same call at 1567–1611.
- **Recommended fix and regression** — Make candidate enumeration and repartition output resumable with an output budget. Assert queue high-water on the first pull of duplicate-heavy and empty-child-partition cases.

#### F-011 · Shared configured spill roots are swept across live databases

- **Severity / Confidence / Category / Req ID** — High / Confirmed / security, concurrency / R02
- **Location** — `src/db.rs:266`, `src/exec/spill/manager.rs:60`
- **Issue & concrete failure** — Opening a second database with the same configured spill root can unlink the first database’s live runs. The first database’s handle can later unlink a new file reusing that name.
- **Evidence** — Each open holds only its own database directory lock. The sweep matches names across the whole spill root at manager line 190. Both counters restart at 1, and Drop unlinks by pathname at line 36.
- **Recommended fix and regression** — Give each database a private spill namespace with ownership and sweep locking. In a temporary root shared by two test databases, assert that open, spill, and drop preserve the other database’s live entries.

#### F-012 · Spill file modes can expose query data

- **Severity / Confidence / Category / Req ID** — High / Confirmed / security / R02
- **Location** — `src/exec/spill/manager.rs:123`, `src/exec/spill/manager.rs:140`
- **Issue & concrete failure** — With a Unix umask of 022 and a traversable spill root, newly spilled row data can be readable by other local users.
- **Evidence** — Directory and file creation use default modes. The run codec writes row payloads and encoded keys to these files.
- **Recommended fix and regression** — Create files owner-only and use a private owned directory. Verify permissions at creation under permissive Unix settings. Actual exposure depends on the deployment’s umask and parent directory permissions.

#### F-013 · Shared spill I/O bypasses memory and descriptor budgets

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug, integration / R01, R04–R06, R09, R10, R15
- **Location** — `src/exec/spill/merge.rs:143`, `src/exec/spill/hash_part.rs:153`, `src/exec/spill/run_file.rs:535`, `src/exec/pipeline/spool.rs:438`
- **Issue & concrete failure** — A low-budget query can retain several decoded blocks despite failed reservations. Long runs retain ever-growing indexes, and external sort or window can hit the file descriptor limit before fan-in reduction.
- **Evidence** — Merge installs a block even when `try_grow` fails and releases retired blocks still referenced by output assembly at 391. Radix gathers before reserving, direct-writes rejected batches, and keeps one 64 KiB writer buffer and scratch per open partition. Writers accumulate index entries and duplicate them on seal. Each sealed sort or window run holds a reader and file until finalization. Spool reads blocks per worker without reservation. Fan-in uses encoded sizes and enforces a floor of two even when two decoded blocks cannot fit.
- **Recommended fix and regression** — Reserve decoded, staged, and scratch bytes before admitting blocks. Bound indexes, open writers, and run descriptors during ingestion. Measure actual live allocations and handles for many modest blocks/runs and competing reservations.

#### F-014 · Operator working sets outlive or bypass their reservations

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R01, R10–R11, R15–R18, R20
- **Location** — `src/exec/pipeline/join.rs:1996`, `src/exec/pipeline/sort.rs:425`, `src/exec/pipeline/window.rs:498`
- **Issue & concrete failure** — Spilled joins can build a table that exceeds available memory. SQL sort/window with dynamic keys can retain unreserved batches. One wide RANGE peer group or a LAG ring with wide values can use memory beyond the cap.
- **Evidence** — Skew accepts the first build block and reserves only `min(est, available)` before building the full table. Cross-family and nested-loop paths decode unreserved blocks at join lines 2110 and 2543. Sort and Window release staged memory before encoding/concat and accept failed reservations on dynamic paths. TopK charges a fixed 48 bytes per entry plus batches and drops reservations before combining survivors. Window’s peer buffers and LAG ring at 1133/1287 have no reservation.
- **Recommended fix and regression** — Reserve full working sets, including keys, retained views, evaluator state, and temporary overlap. Split by decoded bytes or fail at an indivisible allocation. Check long keys, a wide peer group, and concurrent right-block reads with actual allocation telemetry.

#### F-015 · Aggregate and DISTINCT replay ignore hard-limit rejection

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R01, R12–R14
- **Location** — `src/exec/pipeline/agg.rs:2470`, `src/exec/pipeline/agg.rs:3003`
- **Issue & concrete failure** — If the final replay block exceeds the cap or a hash partition reaches the depth limit, the operator can still emit results from a larger, unaccounted hash table.
- **Evidence** — Replay mutates tables before sizing them. A failed resize requests repartition only under additional conditions including remaining blocks and recursion depth. Ungrouped DISTINCT has a depth-cap escape at 2053. Aggregate and DISTINCT estimators each omit one owned key copy at 1617 and 2595. Weighted DISTINCT drain can expand one i128 tally into all i64 pieces in one staging allocation at 2675.
- **Recommended fix and regression** — Bound admission before mutation, repartition a final block when splittable, and use an explicit bounded fallback at the depth cap. Stream weight pieces in bounded blocks. Test a final-block overflow, long keys, and exact cancellation across weight drains.

#### F-016 · Z-set merge grows with an entire key group or canceled input

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R01, R05
- **Location** — `src/exec/spill/merge.rs:445`
- **Issue & concrete failure** — A hot prefix key can pin all its input blocks and produce more rows than the requested batch size. A sequence of entirely canceled groups can also pin retired blocks until EOF.
- **Evidence** — The cursor gathers every equal-key row before reduction. It searches previously seen payloads linearly and emits the entire surviving group. The buffer cap at 541 is conditional on having output. Cancellation is checked between groups and is skipped during both whole-group loops.
- **Recommended fix and regression** — Stream full-key reduction, budget/spill distinct payloads for a prefix, and resume bounded output. Test one hot prefix, consecutive canceled groups, and cancellation mid-group.

#### F-017 · Mixed merge seek loses in-memory rows after EOF

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug / R05
- **Location** — `src/exec/spill/merge.rs:168`, `src/exec/spill/merge.rs:337`
- **Issue & concrete failure** — A backward seek after EOF or a seek past the last key returns disk rows and silently omits matching rows from memory runs.
- **Evidence** — Seeking beyond memory keys clears the batch and keys. Advancing past the final memory row calls `load_next_block`, which also clears the only copy. Disk positions can be reconstructed from their readers.
- **Recommended fix and regression** — Keep the in-memory source separate from position, or define and enforce a forward-only contract across both source types. Test mixed-source rewind after EOF and after a seek past end.

#### F-018 · Run boundaries can silently hide or duplicate rows

- **Severity / Confidence / Category / Req ID** — High / Confirmed / bug, missing-req / R03, R04
- **Location** — `src/exec/spill/run_file.rs:495`, `src/exec/spill/run_file.rs:844`, `src/cdc/codec.rs:323`
- **Issue & concrete failure** — A public writer can seal a block with keys [b, a, c] and record b as its minimum. Fence lookup then reports a absent. Invalid packed interior offsets can also pass encoder checks or be accessed by the writer before validation.
- **Evidence** — Writer compares adjacent block fences only in debug and trusts endpoint keys. Reader validates individual ranges but does not check ordering or overlap across entries, and does not check key ordering or decoded fences. Block read enforces keys in sorted runs in one direction only. Encoder checks offset endpoints but does not enforce interior monotonicity.
- **Recommended fix and regression** — Share packed-key validation and validate schema, key order, fences, range relationships, and flag parity at their respective boundaries. Exercise validators with in-memory inputs and verify a valid multi-block positive reopen.

### Medium

#### F-019 · Spill changes spool weight and schema acceptance

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / bug, integration / R09, R15
- **Location** — `src/exec/pipeline/spool.rs:132`, `src/exec/pipeline/window.rs:805`
- **Issue & concrete failure** — A stream mixing explicit weights and implicit +1 succeeds in RAM but can fail after spilling. A spool with same-typed batches of different nullability can fail during read if an earlier/later batch has NULL under the transition batch’s non-nullable schema.
- **Evidence** — The transition batch fixes the run’s schema and weight mode. Later or drained blocks append directly, and the writer rejects weight presence mismatch at `src/exec/spill/run_file.rs:487`. The reader uses the run schema for Arrow batch construction. The unordered window partition path likewise fixes weight mode on its first slice.
- **Recommended fix and regression** — Normalize to the consumer schema and a consistent weight mode or roll runs at compatible boundaries. Compare weighted/unweighted and nullable/non-nullable batches in both transition orders.

#### F-020 · Reservation counters can diverge from their ownership

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / concurrency, bug / R01
- **Location** — `src/exec/spill/memory.rs:287`, `src/exec/spill/memory.rs:319`
- **Issue & concrete failure** — A worker releases the global charge, another worker on the same query reserves it, then the first releases the query charge. The query peak can record both charges while global usage stays bounded. Public `absorb` across two managers can leave one charged and decrement unrelated charges on the other in release builds.
- **Evidence** — Global free precedes query subtraction. `absorb` checks manager identity with `debug_assert!` and transfers guard ownership without transferring manager charges.
- **Recommended fix and regression** — Make counter updates consistent with a defined accounting order and enforce the transfer precondition in release builds. Use a synchronized handoff and two independent managers.

#### F-021 · Spill thresholds diverge from configured pressure semantics

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / missing-req / R01, R10–R12, R14, R15, R17
- **Location** — `src/exec/spill/memory.rs:97`, `src/exec/pipeline/sort.rs:323`, `src/exec/pipeline/agg.rs:1827`, `src/exec/pipeline/join.rs:794`
- **Issue & concrete failure** — A valid ratio of 0.001 is raised to 0.01. Exact trigger equality spills. A single worker can spill well below the configured trigger, while a join can build in RAM after concurrent usage triggers spill pressure.
- **Evidence** — The manager clamps ratios and compares with `>=`. Sort, window, and aggregate use smaller fixed thresholds or configured-worker divisors. Hash build accepts either successful pressure result via `is_ok()`.
- **Recommended fix and regression** — Apply the specified trigger and base early admission on accounted working-set headroom. Test the three threshold boundary values, a very small ratio, a serial plan with many configured workers, and a competing reservation at join finalization.

#### F-022 · Terminal pull iterators retain spill resources

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / bug, integration / R01, R02, R08, R18
- **Location** — `src/exec/pipeline/scheduler.rs:480`, `src/exec/pipeline/scheduler.rs:602`, `src/exec/pipeline/join.rs:1808`
- **Issue & concrete failure** — A caller keeping a finished, failed, or canceled public `PipelineBatchIter` alive can retain reservations and spill files. Grace root build files also stay live after individual tasks finish.
- **Evidence** — Terminal paths clear buffers and set `done` while keeping source and operator locals and handles. The join clones root readers from the immutable mode, so clearing pending/active tasks alone cannot release those roots. `SqlBatchStream::finish` drops its inner iterator when polled to terminal state.
- **Recommended fix and regression** — Drop terminal state and handles as soon as the legal output queue drains, and track reader ownership across consumers and tasks. Assert cleanup with a finished iterator still in scope, then exercise SQL early drop and final-poll cleanup.

#### F-023 · Aggregate spill replay can ignore cancellation across a partition tail

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / bug / R01, R12–R14
- **Location** — `src/exec/pipeline/agg.rs:2094`, `src/exec/pipeline/agg.rs:2512`, `src/exec/pipeline/agg.rs:3042`
- **Issue & concrete failure** — Cancellation during recursive copy can continue reading and writing the remaining partition before cleanup. Ungrouped DISTINCT also lacks per-block cancellation during its first replay.
- **Evidence** — Tail-copy loops read each remaining block and scatter it with no token check. Ungrouped DISTINCT polls at the partition boundary before its replay loop at 2031.
- **Recommended fix and regression** — Poll before block reads and writes and within large loops. Cancel after a deterministic write barrier and verify prompt exit and zero files/reservations.

#### F-024 · Public run writer can seal a file that cannot reopen

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / bug / R04
- **Location** — `src/exec/spill/run_file.rs:396`, `src/exec/spill/run_file.rs:487`
- **Issue & concrete failure** — A shorter rewrite of an existing file can leave the old EOF footer. A handle at a nonzero offset misplaces the schema and data. A wrong-type batch can successfully seal and then fail its first read.
- **Evidence** — The writer assumes a zero starting offset at 419–423 and patches the header at 626 without truncating. `append_block` checks mode but does not check the schema before serializing.
- **Recommended fix and regression** — Enforce the empty-file contract or initialize/truncate explicitly. Validate compatibility before append. Test shorter rewrites, a nonzero initial cursor, and a mismatched batch type through the public API.

#### F-025 · Planned spill unit verification is incomplete

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / test-gap, missing-req / R23
- **Location** — `src/exec/spill/run_file.rs:1185`, `src/exec/spill/memory.rs:420`, `src/exec/spill/hash_part.rs:357`, `src/exec/pipeline/scheduler.rs:2337`
- **Issue & concrete failure** — Current assertions can pass with broken block CRC validation, imprecise concurrent peaks, eager flush buffering, or a malformed merge/partition boundary.
- **Evidence** — The purported block flip at byte 84 lands in the fixture’s schema. Round-trip uses one weighted block and skips positive reopen. Memory account calls are sequential and omit binary views and zero-column batches. Radix asserts recovered rows and cleanup, without partition assignment, empty elision, largest-first, or peak checks. Merge uses disk-only seek and 15 runs for reduction, with no overflow case. Scheduler exercises terminal LIMIT and no mid-flush cancellation.
- **Recommended fix and regression** — Assert the exact checksummed region exercised, positive reopen, all types/weights, empty and zero-column runs, real contention, mixed seek, overflow, and stage-local stop/cancellation. Add targeted operator regressions for F-001–F-018.

#### F-026 · SQL spill counters leave target branches unproven

- **Severity / Confidence / Category / Req ID** — Medium / Confirmed / test-gap, missing-req / R24–R28
- **Location** — `tests/spill_tests.rs:197`, `tests/spill_tests.rs:301`, `tests/spill_tests.rs:499`, `tests/spill_tests.rs:565`, `tests/spill_tests.rs:728`
- **Issue & concrete failure** — The suite can pass with unexercised Mark, TopK, high-cardinality aggregation, oversized window, or cleanup branches. Query-level spill counters cannot prove which stage spilled in a CTE or chained join.
- **Evidence** — TopK uses LIMIT 2,500/OFFSET 300, and the 50+ MiB sort checks IDs and telemetry. WHERE IN at 301 and 412 is lowered to Semi at `src/sql/ir/lower.rs:727`. Tests omit projection Mark, cross-numeric keys, and an explicit cross join. Ungrouped DISTINCT tests only COUNT. The wide aggregation query projects away payload and asserts 500 result groups at 675. Window omits several function/frame cases and projects away the wide payload. Hygiene cancels before execution and calls a standalone allocator for the tiny-limit check.
- **Recommended fix and regression** — Assert plan shape and per-stage spill, compare exact rows/bits with RAM, and target cleanup during in-progress spill. Exercise a query-level indivisible allocation failure, plus role-specific tests in section 6.

### Low

#### F-027 · Spill descriptors and errors leave contract gaps

- **Severity / Confidence / Category / Req ID** — Low / Confirmed / missing-req / R07, R22
- **Location** — `src/exec/spill/mod.rs:11`, `src/exec/spill/run_file.rs:256`, `docs/STORAGE_FORMAT.md:345`
- **Issue & concrete failure** — Callers lack the planned shared spill-error mapper. The format documentation leaves the configured root override and schema descriptor integrity boundary implicit.
- **Evidence** — The private run mapper wraps codec failures, while raw positional I/O uses `?`. The documented CRC regions omit the schema/descriptor, and the reader only validates its structure at 787–794. A still-valid column name or sort-direction change survives open.
- **Recommended fix and regression** — Define shared corruption versus environmental I/O handling. Document the root override and checksum boundary. Resolve descriptor protection explicitly before adopting durable spines. Verify that truncated sections still report their file path.

#### F-028 · One SQL stream uses multiple spill query IDs

- **Severity / Confidence / Category / Req ID** — Low / Confirmed / integration / R07
- **Location** — `src/exec/pipeline/mod.rs:77`
- **Issue & concrete failure** — A streamed execution can create files under several query IDs, preventing attribution by filename.
- **Evidence** — Every `ExecContext::new` allocates an ID. The unchanged SQL entry points invoke it for breaker setup at `src/sql/executor.rs:699` and again for every poll at 211. The polls share one stats object.
- **Recommended fix and regression** — Keep the ID in execution state shared between setup and polls. Assert one ID for a stream spilling in both phases.

## 5. Prioritized remediation plan

### Tier 1 · Must fix

1. **Restore semantic parity.** Fix join fallback, scalar error timing, and dynamic-key run transitions. Establish the floating reduction contract and finish oversized window semantics. F-001–F-008.
2. **Make stop and backpressure explicit.** Implement stop positions and resumable Grace fan-out. Verify rejection and early stop at pipeline seams before changing cleanup ownership. F-009, F-010.
3. **Enforce directory ownership, hard budgets, and format invariants.** Isolate and restrict spill storage. Account for physical buffers, indexes, descriptors, and executor working sets before allocation. Build on that accounting for bounded replay, Z-set merge, and window evaluation. Validate packed keys and run boundaries before enabling reuse. F-011–F-018, F-021, F-027.
4. **Prove each spill branch.** Add targeted unit tests and stage-proven SQL differentials, then repeat against the corrected paths. F-025, F-026.

### Tier 2 · Optional / Polish

- Normalize mixed spool inputs. Tighten reservation transfer and counter semantics, terminal handle release, and cancellation checkpoints. F-019, F-020, F-022, F-023.
- Harden the public rewrite contract and stream query ID attribution. F-024, F-028.

## 6. High-leverage adversarial and differential tests to add

1. **Planner-to-scheduler differential.** Compare a limited left subquery feeding a verified spilled probe in push and pull. Add a LIMIT between two EOF-flushing operators, plus a duplicate-heavy join with a queue high-water assertion before the first pull returns. F-009, F-010.
2. **Join-kind and error parity.** Force the same build and probe data through RAM, normal Grace, skew, cross-family fallback, and nested-loop execution. Include NULLs, residual three-valued logic, true projection IN and NOT IN, cross-numeric keys, and scalar duplicates beyond the first block with LIMIT 1. F-001–F-003, F-026.
3. **Ordering and window parity.** Use homogeneous CASE prefixes and mixed numeric tails, large TopK with OFFSET, and tied peers across blocks. Test oversized LEAD, a tiny sliding frame, unordered rank, standalone RANGE FIRST_VALUE, and unused fallible operands. Compare exact ordered values and weight presence where applicable. F-004, F-007, F-008, F-019, F-026.
4. **Aggregation and weighted consolidation.** Use one hot DISTINCT group, mixed ungrouped DISTINCT, the floating reassociation boundary, wide group keys, signed weight cancellation, and a partition that first exceeds budget on its final block. F-005, F-006, F-015, F-016.
5. **Working set and lifetime assertions.** Observe actual allocation/handle high-water alongside reservation peaks with many modest runs, concurrent spill readers, and two queries sharing a manager. Synchronize cancellation during repartition, early LIMIT, and stream drop. Check filesystem and counters after terminal transitions. F-010–F-015, F-020, F-022, F-023.
6. **Run format and merge contract.** Positively reopen valid multi-block and empty files, compare every field and weight, check Bloom membership and a mixed-source rewind, and verify exact CRC-region coverage with ordinary storage damage fixtures. F-017, F-018, F-024, F-025.

## 7. Unverified areas and remaining uncertainties

- Execution outcomes and timing were inferred from reachable code paths. Runtime allocator peaks, file-descriptor high-water, checked fixture results, and scheduling under contention were not measured.
- SQL branch selection for the proposed cases depends on optimizer choices. Planner wiring and operator-level defects were verified by inspection. Exact spill-stage assertions remain to be added.
- The review confirms the on-disk fields and their stated CRC regions. Durable Phase 5 interoperability, crash recovery on write/flush failure, and compatibility with future consumers remain unverified. Descriptor integrity and spill directory isolation remain security concerns when the filesystem is shared.
- Six isolated read-only subsystem reviews used the inherited model and the available explorer role. Reviews ran in waves of two because the environment provides two child slots. The parent independently traced findings across seams and omitted speculative or out-of-diff defects.
