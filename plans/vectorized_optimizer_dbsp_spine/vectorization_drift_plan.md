# Maximize zero-copy Arrow execution before A3

**Status — planned.** Start from `cb99a76` after A1.3. This is workstream V in the [architecture review](architecture_review_plan.md). See §§3.4, 4, 6–8 and 10 of the [specification](../../specs/vectorized_optimizer_dbsp_spine_spec.md) for the target.

**Maximize zero-copy Arrow throughout the engine. Use Arrow compute kernels by default.** A scan, filter, projection or join should reuse every unchanged Arrow buffer it can safely borrow or transfer. New result values, selection masks and necessary state have a real cost. Measure them separately from copies of existing data.

## What must change before A3

Deliver one working path through each of the following boundaries. Keep the existing synchronous pipeline traits, ownership model, memory limits, SQL behavior and persisted layouts. The V steps below are implementation increments with tests. V5 signs off the combined change.

| Step | Production evidence required |
|---|---|
| V0 | Measure Arrow kernel calls, backing reuse, materialization and fallback on the baseline and candidate |
| V1 | A borrowed selection composes over Arrow input without copying its payload or losing its owners |
| V2 | SQL and signed DBSP use shared Arrow kernels. An eligible filter and project chain avoids intermediate payload gathers |
| V3 | A leaf predicate uses borrowed Arrow columns and excludes rejected rows before reading wide payload |
| V4 | A single Int64 equijoin builds and probes directly from Arrow arrays. Forced Grace execution still agrees |
| V5 | Independent correctness, copy, memory, concurrency and performance checks pass on the same revision |

A3 can then unify semantics without locking in byte keys or dense intermediate copies. Wider specialization belongs to A5. A new page format, dictionary storage and a cold tier are separate decisions.

For example, consider `SELECT payload FROM events WHERE id >= 100` on a PAX scan with an Int64 predicate and a wide string payload. The comparison should read the page’s Arrow values in place and produce a mask. A rejected leaf should never fetch the string overflow chains. Surviving strings leave the mutable page in detached Arrow storage. The projection then reuses that storage through to columnar output. A filtered `COUNT(*)` can go further and count the mask without building a payload array.

## Findings at the baseline

| Code inspected | Existing behavior and consequence |
|---|---|
| [batch.rs](../../src/exec/batch.rs), [spool.rs](../../src/exec/pipeline/spool.rs) | `ExecBatch` has dense columns, aligned weights and `BatchOwnership`. Identity filters and passthrough projections already reuse buffers. A partial `FilterOp` gathers a batch and compacts views even when another filter or a narrow project follows. The whole-batch oversize check uses **both** retained bytes above 4 KiB and above twice logical bytes. Byte-view compaction has separate tests. |
| [vec_expr.rs](../../src/exec/vec_expr.rs), [circuit.rs](../../src/dbsp/circuit.rs) | `ColumnarValue::Scalar`, Arrow comparisons, Kleene logic and active indices already exist. `take_sub_batch` can gather unrelated columns. DBSP’s `eval_stateless_batch` has its own mask, gather and weight code. Shared kernels can remove duplication while each caller retains its funding and publication rules. |
| [scan.rs](../../src/exec/pipeline/scan.rs), [cursor core](../../src/exec/mod.rs) | `PaxMorselSource` currently applies its pushed predicate after the cursor has extracted detached projected rows, often after coalescing. Visibility, fence trimming and byte splitting already happen inside the cursor. Move eligible predicates between trimming and payload sizing. |
| [pax_leaf.rs](../../src/page/pax_leaf.rs), [buffer pool](../../src/storage/buffer_pool.rs) | With any overflow on a page, each projected varlen column rebuilds descriptors. Inline and heap payload may still alias the page, and the selected-slot callback already limits overflow reads. Extending page lifetimes can force CoW on writes or prevent quiet hint stamping. |
| [join.rs](../../src/exec/pipeline/join.rs), [agg.rs](../../src/exec/pipeline/agg.rs), [sort.rs](../../src/exec/pipeline/sort.rs) | Hash join builds encoded key bytes and spans. Grouping stores byte keys in a map and an order vector. Sort and spine need ordered keys in some consumers. A3 must separate per-operation semantics from the choice of runtime representation. |

The historical [A1.3 results](architecture_review_plan_A1.3_results.md#closure) close that milestone. The final source-read fix has deterministic coverage. The final run stopped during paired round four, before stress or loaded rounds. Collect fresh evidence for V. Preserve the existing A3 async and post-A3 run-index assignments in the [deferred items](architecture_review_plan_A1.2_results.md#deferred-items).

## V0 — Establish a copy and kernel baseline

1. Extend the test copy counters in `src/exec/batch.rs` and the admission trace in `src/exec/spill/workspace.rs`. Add per-worker test or profiling counters at the actual Arrow calls and fallback branches. Aggregate once per batch or worker. Avoid per-row atomics and a new public tuning switch.
2. Count input and active rows, kernel family and calls, selection bytes, new result bytes, reused backing allocations, copied bytes by reason, gather passes, payload overflow reads and bytes, encoded key rows, spill bytes, reservations, peak charged bytes and protected workspace. Separate PAX detachment, coalescing, operand gather, output gather, staging, encoding and public row conversion. Include Arrow allocations missed by existing explicit detach counters.
3. Independently inspect array data, null bitmaps, byte-view descriptors and payload buffers, and weights. Compare allocation identity, offset and length while both owners live. Include sliced and shared allocations, inline views, empty arrays and bufferless owners. A different `ArrayRef` can refer to the same storage. A zero copy-counter reading alone cannot prove sharing.
4. Add test-only controls to exercise the dense reference, selection path, leaf predicate on/off and typed/generic key paths. Observe executed branches after optimization. Ensure a control that deliberately gathers a projected column changes both the backing and the counter. Keep production fallback only where needed for real inputs.
5. Freeze fixtures and collect the V5 release baseline before changing execution. Use the same instrumentation on both sides for structural comparisons and disable it for timing.

**Exit.** Demonstrate the current partial-filter gather, post-extraction predicate and encoded Int64 join on production paths. Identify which existing Arrow paths already meet the targets and protect them with regression tests.

## V1 — Borrow active rows and preserve ownership

Add a crate-private `src/exec/selection.rs` beside [batch.rs](../../src/exec/batch.rs). Keep `ExecBatch` dense so existing consumers cannot accidentally process inactive rows. A proposed interface is shown below. The view and its scratch never enter a queue.

```rust
enum Selection<'a> {
    All,
    Range { start: usize, len: usize },
    Mask(&'a BooleanArray),
    Indices(&'a UInt32Array),
}

struct BatchView<'a> {
    input: &'a ExecBatch,
    columns: &'a [usize],
    active: Selection<'a>,
}
```

- Validate once when constructing a view. Masks cover physical length and have no nulls after conversion from a completed predicate. Indices are non-null, strictly increasing and in bounds. Check arithmetic and split before narrowing to u32. Keep leaf-local u16 indices scoped to one page. Empty selections have zero logical rows even with no columns.
- Implement logical length, slice, projection, intersection and composition. Compose into one physical mapping in bounded worker scratch. Use Arrow bitmap operations where applicable. Keep identity and ranges allocation-free for row selection. Example: selecting positions `[1, 3, 5]` then keeping logical rows `[0, 2]` reads physical rows `[1, 5]` for every column and weight.
- Keep passthrough columns as references. Keep constants scalar. A computed Arrow array has logical length. If a later filter acts on that array, compose its positions consistently for computed and referenced inputs or end the chain explicitly at that projection. Never apply physical indices to a compact result.
- Provide one bounded dense handoff. Move an unchanged owner, project or slice by reference when safe, otherwise apply one shared Arrow filter or take plan to demanded columns and weights. Transfer computed arrays directly. Preserve explicit zero-column counts, repeated projections, non-null signed weights and implicit +1. An empty output releases its parent. Use checked negation and preserve zero-weight removal at existing semantic boundaries.

### Memory and materialization rules for V1–V4

| Situation | Required behavior |
|---|---|
| Synchronous borrowed input | Preserve source lifetime and every owner group. No detach solely because few lanes remain. A fresh uncharged scan stays bounded by its source contract. Do not retain it uncharged. |
| Mask, indices, kernel output or scratch | Use the caller’s `OpContext` and account. Admit capacity, padding and reallocation overlap before construction. Reuse scratch within its reservation. Chunk by rows, actual or conservative byte bounds and available workspace. A first-row sample cannot bound variable-width growth. |
| Dense handoff to a reader | Forward or slice the original Arrow buffers with their actual owners. Compose ownership for new and shared buffers, deduplicate aliases and keep pinned and zero-column anchors alive. Keep key reservations independent. |
| Independent retention in a queue, spool, breaker or writer | Use `StagedBatch::prepare` or the existing funded writer path. Transfer eligible exclusive dense input without copying or double charging. Preserve the sparse and byte-view rules. For shared, pinned or foreign input pre-admit the required independent copy. Aim for one gather directly into the final owned buffers. |
| Refusal, cancellation or error | Preserve the exact input, selection, progress position and charges until handoff succeeds. Release optional scratch, split or drain, then use the existing query relief protocol where applicable. A refused attempt cannot mutate state, allocate against the refusal, duplicate output or advance a watermark. Fail an impossible singleton with the existing typed error. |

End the borrow before suspension, worker transfer, state retention, shared snapshot publication, serialization or public return. Keep protected spill capacity available through the next independent release. Do not spend it on optional selection caches. Follow [A1.3 relief](architecture_review_plan_A1.3.md) for query workers and retain DBSP’s cancellation and retry protocol.

**Exit.** Unit tests compare every selection form and composition with an independent row-index oracle. Cover non-byte-aligned validity, repeated columns, zero columns, a batch larger than 65,535 rows, mixed ownership, sparse views, signed weights and refusal followed by retry. Confirm identity, projection and eligible range slicing copy zero payload bytes. Verify all reservations return to baseline after the final alias drops.

## V2 — Share Arrow kernels in SQL and DBSP

### Dispatch rules

Use the Arrow version in `Cargo.lock`. Prefer existing Arrow kernels on original buffers, then Arrow kernels on the smallest required selection. Use a typed Arrow-buffer loop when the library path cannot meet the contract or a measured loop eliminates a materialization. Record the reason and a differential test for each exception. Avoid constructing `Value` per row on homogeneous paths.

| Operation | First choice | Conditions and fallback |
|---|---|---|
| Identity, passthrough, contiguous selection, scalar | Move the batch, clone `ArrayRef`s, use Arrow slices and scalar `Datum` | Preserve offsets and validity. Expand a scalar only for a consumer requiring an array. |
| Comparison and null tests | `arrow_ord::cmp` and `arrow_arith::boolean` | Test array/array and scalar directions. Arrow 60.2.0 documents float total order. Verify signed zeros, infinities, positive and negative NaN payloads, equality and distinctness against the SQL oracle before replacing like-type loops. Keep exact `SqlNumber` for lossy mixed pairs. |
| Boolean chains and conditional branches | Kleene kernels and validity/bitmap operations | Carry UNKNOWN through AND/OR. Only FALSE stops AND and only TRUE stops OR. Restrict fallible or batch-dependent children to unresolved lanes. |
| Arithmetic and reduction | Checked `arrow_arith::numeric` operations and compatible aggregate kernels | Preserve SQL errors, including division by zero and signed MIN remainder by −1. Keep checked wide partials, exact floating SUM/AVG and retractable states. Never allow wrapping or a different rounding point. |
| Dense subset or multi-input gather | `arrow_select` filter, take or interleave | Pass through all-selected input. For sparse input reuse the mask or indices, project first, and share view payloads where safe. Account for any retained backing. |

### Integration order

1. Add selection-aware evaluation to [VecExpr](../../src/exec/vec_expr.rs). Start with column references, constants, comparisons, null tests, Boolean chains and checked arithmetic. Evaluate dense or ranged input directly. For sparse input a total, batch-independent predicate may run on its physical columns and intersect the result. For fallible work use active operands only. Replace full-width `take_sub_batch` where a narrow operand gather suffices. Preserve exact child typing, lossless root coercion and empty-input behavior. Keep the existing dense evaluator as a tested fallback for unsupported shapes.
2. In [plan.rs](../../src/exec/pipeline/plan.rs) compile eligible adjacent `OpDesc::Filter` and `Project` operations into one synchronous `VectorizedOp` through `RuntimeState::build_ops`. Share the kernel implementation with standalone operators in [spool.rs](../../src/exec/pipeline/spool.rs). Fuse filters and passthrough projections first. A computed projection can terminate a chain. Keep limit/offset, joins, flushable operators and fan-out as explicit boundaries until they support the same contract. Do not bypass zero-limit liveness or move a fallible expression across a filter.
3. Exercise both `push_through_ops` and the lazy stepper in [scheduler.rs](../../src/exec/pipeline/scheduler.rs), including concat branches, early stop, queue spill and cancellation. Keep dense emissions at the existing trait boundaries. A dense result can reuse owned Arrow buffers. A5 can extend the compiled chain to a consuming kernel without changing those traits. Reuse the same evaluator for source residuals in [scan.rs](../../src/exec/pipeline/scan.rs). Preserve index MVCC rechecks and post-filter limits.
4. In [circuit.rs](../../src/dbsp/circuit.rs) route `eval_stateless_batch` through the same filter/project kernels for optimistic, exact and initialization paths. Fuse an eligible single-consumer linear filter/project pair within one callback. Materialize before retained fan-out, consolidation, stateful input or publication. Preserve `eval_stateless_op_snapshot` consolidation points where dropping a cancelling pair changes errors or weights. Never fuse across a commit boundary. Keep `Align` and `Negate` semantics and one publication per logical step.

**Exit.** For a wide batch with two selective filters and a narrow projection, prove Arrow predicate calls ran, discarded payload had zero gathers, and each required output column and weight was gathered at most once per output chunk. Include a physical operator fixture if optimizer fusion removes the SQL chain. Check the same weighted case in a DBSP linear path. Compare dense and selected execution with the [scalar differential tests](../../src/exec/vec_expr/tests/differential.rs), including guarded errors, nulls, heterogeneous CASE, wide integers, cancellation, retractions and `LIMIT 0`.

## V3 — Evaluate predicates on borrowed PAX arrays

Start with exact comparisons and null tests on fixed-width columns. Use the existing [predicate lowering](../../src/sql/expr.rs) and [cursor](../../src/exec/mod.rs). Keep public low-level scan behavior intact.

1. In [planner.rs](../../src/sql/planner.rs), [plan.rs](../../src/exec/pipeline/plan.rs) and `PaxMorselSource::new`, derive mappings from logical scan columns to leaf predicate inputs, residual inputs and final output. Resolve parameters per execution. Preserve duplicate columns, RowId, defaults and projection order. Skip predicate-only columns at output when no consumer needs them.
2. Start with a complete, infallible, batch-independent predicate accepted by `try_to_column_predicate`. Split a conjunction only with proof that SQL UNKNOWN and evaluation order are preserved. For example, a nullable first term of AND may leave the second term active. Discarding unknown lanes early could hide a division error. Leave unsafe chains intact as ordered residuals. Recheck any approximate pruning test. Never apply a limit before all authoritative filters. If changing chunk boundaries could expose new errors around a limit, keep the existing scan path until equivalence is proven.
3. Thread the bound descriptor through [OwnedTransaction](../../src/db.rs) into `OwnedPaxCursor` and `PaxCursorCore::extract_next_leaf_batch`. After releasing `smo_lock`, build visibility and trim to the cursor floor and range. Count visible candidates once for `rows_scanned`, including fully rejected leaves. Preserve physical occupancy sampling separately.
4. Borrow just predicate arrays from `PaxLeafRef` and use Arrow comparison and Boolean kernels. A total fixed-width predicate can compute a bitmap over the leaf followed by intersection with visible in-range slots. Read only validated data. Rebuild the slot list and any mask from the same intersection. Never pass the original visibility mask to a filtered extraction.
5. Call `chunk_selection_by_bytes` on surviving slots and demanded payload only. Carry the remaining **filtered** selection in `PendingLeafExtraction`. Skip empty output, check cancellation during long runs of rejected leaves and retain cursor poisoning on error. Keep defaults and missing physical columns correct after ADD COLUMN.
6. Send borrowed arrays directly to eligible leaf-local kernels. When values must leave the page, reuse Arrow filter/take results that already own their buffers. Detach just remaining aliases, including nulls, out-of-line views and all-selected fast paths. Prefer direct append into owned Arrow buffers when it avoids an intermediate copy. Keep the existing safe detach until a replacement passes the alias tests. Coalesce detached output across pages within both targets. Preserve the small-limit leaf path.
7. Only the bounded snapshot queue and a pending leaf may extend a page lifetime across polls. Drop all local arrays and the final page reference before the quiet hint callback. Never put a page alias into a coalescer tail, spill workspace, sink, queue or public batch. No change to lock order, snapshot visibility or CoW policy.

**Exit.** Run pushdown on/off against the same snapshot with MVCC holes, out-of-order slots, range trimming, defaults, long UTF-8 and binary overflow, partial leaves, zero output columns, repeated polls and splitting writers. For a fixed-width predicate rejecting all rows, require **zero payload overflow reads and zero payload copies**. For partial selection, assert only qualifying slots fetch overflow payload. Compare returned rows, errors, limits and scan counts with the reference. Verify page backing addresses never escape, quiet stamping occurs after release, and retained downstream output causes zero extra CoW clones in a controlled single-reader/writer test. Test the public per-leaf path, fully coalesced batches and buffered tails separately.

## V4 — Prove typed keys on Arrow arrays before generalizing A3

1. Introduce the small strategy descriptor in `src/exec/keys.rs`. For V, allow a direct single-column Int64 inner equijoin with matching physical types and ordinary SQL NULL semantics. Select the strategy using **both** schemas at planning time. Validate it for every probe of the same build. Otherwise use the existing generic path. A3 extends this contract to other operations.
2. In [join.rs](../../src/exec/pipeline/join.rs) update the table estimate, `HashJoinTable::build_with_workspace` and `probe_batch_against_table` together. Borrow Arrow Int64 values and validity once per array. Reuse the existing randomized hash, bucket and duplicate-chain machinery where compatible. Check typed equality on collisions, skip NULLs and preserve match order and residual evaluation. No per-row `Value`, byte encoding, key arena or spans on this path. Keep the owning batch with every alias.
3. Avoid rebuilding a single dense build batch. For multiple chunks account for any existing build concatenation separately. Probe and gather only matched payload using Arrow selection kernels. Prefer a contiguous slice when possible. Keep output row and byte caps and stop behavior. Compare a chunked build retaining admitted Arrow arrays against concatenation in A5.
4. Protect the current Grace drain **before** accepting staged batches. If the build spills, select the existing generic Grace strategy before publishing a table. Route both sides and recursive passes with compatible canonical equality, hash seed and partition rules. Never mix incompatible hashes in one partition space. Retain the original payload through conversion, pre-admit its overlap, and avoid re-evaluating fallible keys. No change to `FDBR`, `OwnedEncodedKeys` or spine seek order.
5. Preserve A1.3 sibling relief for mandatory source reads. Review any changed join run reads against the [remaining A1.3 risk](architecture_review_plan_A1.3_results.md#closure). A worker cannot wait for capacity that only it can release.

**Exit.** Force the typed RAM, generic RAM and actual spilled paths. Assert typed build and probe execute with **zero encoded key rows and zero copied key buffers for lookup**. Compare to an independent nested-loop oracle on nulls, duplicates, collisions, signed extremes, skew, filtered payload, multiple probes and empty sides. Verify mixed numeric, null-safe, computed and composite keys select the generic path. Check real spill bytes, replay, cancellation, writer refusal and cleanup.

<a id="v5"></a>

## V5 — Verify and resume the roadmap

Run focused tests with each step. On the final revision run the [architecture sign-off commands](architecture_review_plan.md#part-vi--verification-commands--milestone-sign-off) and the matrix below. Use isolated temporary directories and bounded fixtures. Check disk and RAM headroom before building multiple revisions or running stress. Run heavy suites sequentially.

| Evidence | Required checks |
|---|---|
| Arrow reuse and dispatch | V0–V4 structural assertions, including selected and dense input, weighted and unweighted, full and partial views. Prove a negative control fails if an extra gather or byte encoder is introduced. Record copies by reason and kernel/fallback counts. |
| Correctness | Scalar oracle plus dense/selected, typed/generic and RAM/forced-spill comparisons. Compare order where specified, otherwise multisets. Check float bits and SQL error classes. For supported DBSP queries compare sync, async after a barrier, and independently reconstructed signed deltas after each transaction. |
| Memory and progress | Repeat the [A1.3 deterministic matrix](architecture_review_plan_A1.3.md#41-deterministic-progress-tests) on touched paths. Include 128/256 KiB, one/four workers, 0.75/1.0 triggers, fresh, charged, pinned, shared, partial, sparse and foreign input where supported. After funding, a competitor takes every remaining byte. Prove two drains, refusal one byte short, no allocation against refusal, sibling release and no-relief outcomes, unchanged unpublished state and cleanup to baseline. |
| Scan and concurrency | Verify V3 lifetime checks with concurrent splits and mutations, byte splitting, early stop, drop and cancellation. Compare CoW and hint metrics. Keep A1.3’s deterministic spilled-source relief regression. |
| Performance | Alternate release runs against `cb99a76` on the same host and fixtures. Use [the existing harness](a1_2_bench/run.sh) for SQL, top-k and DBSP controls. Add dense, 0%, 1%, 25% and 100% filter cases over narrow and wide payload, Int64 joins, signed deltas and forced spill. Record at least five paired rounds, medians and spread, throughput, copied bytes, peak memory and spill volume. Investigate any median slowdown over 5% and fix or document an evidence-backed tradeoff before sign-off. |

Focused commands for the relevant suites are below. Include unit tests beside each kernel and ownership transition. Add end-to-end cases to the matching existing suites.

```bash
cargo test --locked --lib
cargo test --locked --test vectorized_exec_tests --test sql_numeric_tests --test sql_query_tests
cargo test --locked --test vectorized_scan_tests --test pax_page_tests --test hint_sweeper_tests
cargo test --locked --test sql_optimizer_tests --test sql_index_tests
cargo test --locked --test dbsp_circuit_tests --test cdc_tests --test spill_tests
cargo test --locked --release --test concurrency_tests
cargo fmt --all -- --check
```

Compare formatting with the recorded baseline and keep touched code clean. Run five paired rounds of spill and circuit suites and the seeded DISTINCT/EXCEPT sweep from [A1.3 §4.3](architecture_review_plan_A1.3.md#43-commands-on-the-final-revision) for changes to shared admission, scheduling or spill paths. Preserve the original fixtures and limits. Distinguish new evidence from A1.3’s historical loaded runs.

Update [EXECUTION.md](../../docs/EXECUTION.md) with the actual implemented boundaries, copy reasons, kernel choices and diagnostic counters. In `vectorization_drift_results.md` record the revision, environment, commands, seeds, forced paths, measured results, failures, fixes and remaining risks. Mark V complete only when all five production checks and the V5 matrix pass. A faster benchmark cannot waive a correctness, lifetime, copy or admission failure.

## Handoff after V

| Owner | Required follow-through |
|---|---|
| A3 | Extend the typed strategy into shared comparison, grouping, ordering and hashing semantics. Test Arrow kernels first. Preserve wide and exact states, compatible encoded prefixes, guarded join residuals and cancellation of transient pairs. Project the union of each table’s seed dependencies, map each consumer explicitly and bootstrap once. Complete the deferred async progress gate. |
| A4 | Use projected scans off the DDL gate. Release page and selection state before waiting. Revalidate stamps and preserve one atomic publication. No Arrow conversion, allocation or I/O in the view publication critical section. |
| A5 | Extend Arrow-backed fixed-width paths to Int32/Int64/UInt64 groups, DISTINCT and joins. Extend borrowing to aggregate updates and probes. Measure direct coalescer append, Arrow reductions, fused scan partials, compatible sort/window key reuse, dictionary-aware kernels and chunked joins. Test contiguous merge slices, immutable block reuse and direct encoding from Arrow arrays. Cost PAX versus index access with selectivity and NDV. Prune DML inputs while preserving complete mutation and CDC images. |
| A6 | Keep buffer identity, Arrow dispatch, fallback counts, forced paths and per-commit parity in the permanent regression matrix. Split modules only after behavior is stable. |
| Phases 6–7 | Persist dense canonical checkpoint data. Reopen and replay without process-local selection or dictionary state. Borrow immutable run buffers with their owners. Use the same kernels for recursive deltas, range probes and temporal windows, with bounded materialization at state boundaries. |

<a id="format"></a>

## PAX metadata decision before format freeze

V keeps [Format v1](../../docs/STORAGE_FORMAT.md) unchanged. The 56-byte header and 8-byte column entries have defined uses. Reserve no hidden bits. A5 or an earlier format review must record the following decisions separately.

- **Per-column overflow presence.** Measure descriptor rebuilding on pages with overflow in an unrelated column. Compare a checked per-column descriptor scan with a maintained bitset or counts. Include update cost, capacity loss and the risk of a false negative exposing an overflow reference as an Arrow view. Retain checked bounds, descriptor and UTF-8 validation.
- **Optional zone maps.** Measure avoided leaf reads against write cost and footprint. Bounds and null summaries must cover all versions potentially visible to any reader, use SQL ordering and handle added-column defaults. An absent, uncertain or stale summary must fall back to scanning. Reject corrupt metadata under current validation rules.
- **Layout changes.** If justified, follow the [format policy](architecture_review_plan.md#backward-compatibility-policy). Specify offsets, capacity, identity and validation before writing pages. Update insert, update, delete, vacuum, split, compaction, WAL replay, inspection and format documentation together. Require recovery, reopen, corruption and concurrent-snapshot tests. Reject unsupported formats before mutation.
- **Cold storage.** Keep mutable slots unordered. Consider dictionary, RLE and bit-packed execution on immutable Arrow-backed runs independently of hot PAX. Require explicit lifetime ownership, visibility and measured compression benefits before adding a cold tier.
