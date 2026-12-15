# A1.2 — Spill progress and bounded memory admission

**Status** — Planned. [A1.1](architecture_review_plan.md#a11) was implemented in `ff190ce`. [A1.2](architecture_review_plan.md#a12) is next and owns the outstanding verification from the [A1.1 results](architecture_review_plan_A1.1_results.md). A3 starts after the [A1.2 gate](#verification) passes.

**Decision** — Before retaining spillable state, reserve enough memory to release an independently owned unit of that state, even if another user of the same memory manager immediately claims every remaining byte. Keep the reservation until the writer has finished using it. Bound metadata that survives the write separately.

The default 75% spill trigger remains a scheduling policy. A trigger ratio of `1.0` is valid. Neither the default margin nor a successful check of `available_bytes()` grants the writer any bytes. Keep the database-wide hard limit, existing configuration defaults, synchronous execution and current `FDBR` layout. Apply the [repository compatibility policy](architecture_review_plan.md#backward-compatibility-policy) to replaced APIs.

## 1. Baseline and scope

Read the [A1.1 implementation steps](architecture_review_plan_A1.1_leftovers.md), [open issues](architecture_review_plan_A1.1_results.md#open-issues) and [original verification requirements](architecture_review_plan.md#a11-gate) alongside this plan. The file references below describe `ff190ce`. Proposed names are internal design choices.

| Evidence | Implication for A1.2 |
|---|---|
| A1.1 fixes 4 and 5 | The CTE workspace request can fail silently. The hash-join ceiling limits new growth, while another producer may already hold charged input. Generalize the protected workspace and preserve zero-copy transfers. |
| A1.1 fixes 3 and 6 | Projection can wait after materialization. Direct sort releases its scratch estimate immediately before use and skips the estimate for charged input. Replace dependence on worker timing with funded drains and upstream pressure handling. |
| A1.1 fix 2 | Byte slicing limits the size of one update. Table growth, conversion and radix output still need admission before mutation. |
| Aggregate DISTINCT failed once, 90 bytes over the limit | The requested total exceeded the limit by 90 bytes. The allocation size, phase and cause remain unknown. Capture them before attributing the failure. |
| Wide full-row keys | A compact sorted writer retains full fences until seal. The growing index competes with the next merge read. Reopening also holds the raw index alongside decoded entries. |
| Incomplete probes and pre-fix timings | Recover missing evidence and measure the final implementation, including the cost of workspace, smaller batches, index I/O and additional merge passes. |

### Wide-row evidence

An isolated copy of [the materialized-view test](../../tests/spill_tests.rs) varied the string padding to `width - 8` bytes. The fixture uses 64 commits of 64 rows, two workers, a 2 MiB limit, default spine budget and a 256 MiB reference. The filtered view returns 2,048 rows. Instrumentation recorded the last writer charge before append and the terminal allocation refusal.

| Width | Baseline | Last observed writer charge | Terminal additional request | Experimental writer |
|---|---|---:|---|---|
| 1 KiB | Passed | — | — | Untested |
| 4 KiB | Commit failed | 757,486 B | `merge_disk_block` +249,202 B | Passed once |
| 16 KiB | Commit failed | 1,874,266 B | `merge_disk_block` +198,585 B | Passed once |

In these traces the compact writer had Bloom disabled. Each block added 8,234 or 32,810 fence bytes respectively. Even one pair exceeded the 8 KiB anchor budget at this limit. Smaller blocks can make the index grow faster.

The isolated experiment streamed wide index entries to temporary storage, retained the previous maximum key and block locations, then copied the entries into the checksummed index at seal. It did not cover mixed widths, reopen, descriptor limits, failure cleanup or seek performance. Use it as evidence for the design. Production acceptance requires Step A1.2.5 and the full verification matrix. Keep the default spine budget. The [results](architecture_review_plan_A1.1_results.md#wide-key-fence-index-during-spine-writes) report a substantial regression from lowering that budget.

## 2. Admission and progress contract

### 2.1 Calculate the next release

For each fallback, identify the earliest point at which a real allocation can be retired or its charge transferred to a smaller durable representation. List every allocation that must coexist until that point.

| Path | Release point | Include in the bound |
|---|---|---|
| Sequential spool or window | Last reference to a staged batch drops after all its blocks are written | Opening a run, schema, slice, weights, codec, mandatory entries and run-list growth |
| Sort or top-k | An independently owned input is fully written and can drop | Key evaluation, encoded keys, indices, gather, codec, fences and all new runs created by splitting |
| Join or radix | A partition batch or independent build chunk retires | Routing, gather or borrowed row, newly opened partitions, writer metadata and encoding |
| Aggregate or set | A group range or table allocation can actually be released | Key and bucket growth, old and new storage during reallocation, conversion, weights, scatter and retained entries |
| Merge or spine | Consumed input ownership can drop or a completed output can be handed off | Live run heads, raw and decoded refill bytes, aliases retained by output picks, gather, write scratch and index growth |

A one-row slice may pin an entire Arrow parent. Clearing a vector retains capacity. A group-range conversion can leave the entire table resident. In those cases include the cost of reaching the last alias, bound all intervening metadata or form smaller independently owned chunks upstream. Count a published snapshot pinned by a reader as live throughout. Never promise its bytes to another operation.

### 2.2 Account for distinct lifetimes

Use the existing [memory manager](../../src/exec/spill/memory.rs), query accounts and `ReservationKind`. Keep the following charges distinguishable in diagnostics.

| Charge | Rule |
|---|---|
| Retained state | Keep exact source ownership until the last alias drops. Transfer exclusive same-manager charges without a second global allocation. |
| Reusable workspace | Protect the maximum simultaneous scratch required by the fallback. Sum overlapping uses and reuse the same bytes across disjoint phases. |
| Persistent metadata | Fund mandatory run, index, directory and reader growth through the release point. Transfer the resulting charge to its owner. Optional Bloom storage and speculative capacity must be independently affordable. |

Compute a conservative incremental request over the entire proposed state. One safe starting formula, with all terms in bytes, is

```text
additional = new_retained + copy_scratch
           + max(0, required_drain_scratch - protected_drain_scratch)
           + max(0, required_metadata_growth - prefunded_metadata_growth)
```

`new_retained` is the part of the destination lacking transferable coverage. `copy_scratch` excludes that destination and includes temporary overlap. Existing sources and previously charged metadata remain in manager usage. A byte may satisfy only one simultaneous obligation. Use checked arithmetic and reject overflow before mutation. Reduce conservative sums to phase maxima only with a documented lifetime proof.

For example, 192 KiB already used under a 256 KiB cap leaves 64 KiB. A fresh 48 KiB batch plus 24 KiB of missing drain capacity must be refused before staging. If the 48 KiB is already part of those 192 KiB and fully transferable, only 24 KiB is needed. If the scratch is already protected, reuse it.

### 2.3 Admit, drain and retry

1. **Plan.** Size the next bounded input and its fallback without changing operator state. Include temporary sizing allocations in already admitted scratch. Choose the smallest legal fallback before requesting optional throughput improvements.
2. **Admit.** Claim the combined positive delta with one atomic manager admission. For a shared stage, serialize the decision about existing protected bytes with the commitment of the new obligation. An admission ceiling may decline ordinary growth early. Distinguish that outcome from exhausting the hard cap. A zero-growth transfer still needs the stage capacity and workspace checks.
3. **Commit.** Split exact charges into destination, scratch and metadata. Transfer eligible owners. Publish the stage mutation only once all required allocations are funded. Return unchanged input and existing state on refusal. A foreign manager must fund an independent copy. Preserve the A1.1 rules for shared, sparse, pinned, composite and bufferless inputs.
4. **Drain.** On pressure, stop accepting more state. Spend the protected bytes directly through the writer. Larger chunks may try optional growth and fall back on refusal. The minimum path must complete without any new global admission. Failure to size that path correctly is an invariant violation to catch in tests.
5. **Retire.** Return temporary loans to the workspace. Move persistent charges to the run or reader. Destroy retired payloads before reusing their credit. Restore the required workspace for the remaining state before releasing surplus globally. If one release cannot fund the next, plan the larger sequence up front, externalize metadata or reduce the admission unit.
6. **Retry or finish.** Retry only the uncommitted input. If an empty stage cannot fund the minimum, split upstream, reduce active workers or drain another eligible stage. Return `Error::MemoryLimitExceeded` for an impossible unit without partial results or publication. Propagate I/O, corruption and cancellation errors directly. Never replay a partially written batch into a published run.

### 2.4 Coordinate workers

Share one workspace across serial drains of the same stage. Size it for the largest eligible drain, including wider later batches. Concurrent writers require disjoint reserved capacity. A nested call such as aggregate → radix → run writer must carry its existing loan down the stack and account for simultaneous uses. No path may wait for a workspace that it already holds.

Under a short stage lock elect a drainer, detach the selected state with its charges and mark the workspace in use. Release the coordination lock before I/O. Other workers stop producing or use separately funded paths. On completion, failure or cancellation, restore ownership, advance a progress generation and wake all affected waiters. Recheck predicates after waking. Do not park holding a gate or mutex needed by the drainer. A single worker must be able to service pressure synchronously. An upstream projection needs a way to request a downstream drain before retrying. Wait only when an identified operation can release capacity independently.

## 3. Implementation sequence

Keep each step buildable and add the regression test with the behavior change. Instrument first. Use the existing ownership types throughout. Steps 2–4 must charge all metadata required before the next release until Step 5 provides the bounded external representation. Recheck all writers after Step 5.

### A1.2.1 — Admission primitives and diagnostics

**Files** — [memory.rs](../../src/exec/spill/memory.rs), [spill/mod.rs](../../src/exec/spill/mod.rs), [batch.rs](../../src/exec/batch.rs), [pipeline/mod.rs](../../src/exec/pipeline/mod.rs) and a focused internal `src/exec/spill/workspace.rs`.

1. Add a bounded, preallocated trace shared across the query's workers. Record operator, phase, reservation label and kind, worker, partition seed and depth, requested delta, observed usage, effective ceiling, hard cap, protected bytes and outcome. Separate a refused optional optimization, a successful fallback and a terminal error. Keep recording allocation-free during refusal. Allow a deterministic test seed without changing production hashing.
2. Introduce `SpillWorkspace` holding protected `MemoryReservation` capacity and a separate balance for future mandatory metadata. Expose a combined admission operation, scoped scratch loans, exact transfers to long-lived owners and retirement. Keep the plan and an acquired reservation distinct. Reject a short loan before use. The current `try_split_off` clamps, so it cannot prove an exact request succeeded. Preserve account and kind totals during transfers.
3. Extend `StagedBatch::prepare` or factor its sizing and commit phases so no branch can retain spillable input before funding its drain. Preserve the existing strict path for genuinely non-spillable results. Check same-manager transfer, partial owner groups and copy peak separately. Classify `NeedCapacity` by local policy, ceiling or hard refusal for diagnostics. Never present a soft ceiling as the database limit.
4. Add a stage coordinator reachable through the execution context. Separate ownership of workspace from the signal used to request a drain. Avoid hidden global reserves or a fixed allowance per worker. Release reservations on unwind, error, cancellation and early stream drop.

**Checkpoint** — Race sibling admissions and competing queries. Test exact, one-byte-short and overflow requests, zero-growth ownership transfers, manager mismatch and nested loans. Confirm rollback leaves the original batch and counters unchanged. Run the memory and batch unit suites.

### A1.2.2 — Sequential writers, queues and backpressure

**Files** — [spool.rs](../../src/exec/pipeline/spool.rs), [scheduler.rs](../../src/exec/pipeline/scheduler.rs), [window.rs](../../src/exec/pipeline/window.rs), [run_file.rs](../../src/exec/spill/run_file.rs) and [DBSP window](../../src/dbsp/ops/window.rs).

1. Make `SequentialSpillRuns` responsible for sizing each new run and its bounded append path. Include schema or weight-mode changes, run-list capacity, per-column slices, codec scratch, fixed reader/file charges and index growth. Recompute the requirement when the widest row or schema changes.
2. Replace best-effort `SpoolBuffer::reserve_write_workspace` with mandatory admission before spillable retention. Coordinate CTE worker-local batches and the shared spool. Route output spool, window partition and stage queue overflow through the same funded path, including direct writes of refused input. Preserve upstream owners while borrowing input.
3. Carry the loan through writer creation, `with_workspace`, bounded append, index update and seal. Recycle schema and encode scratch even on error. Keep the required next entry affordable when geometric growth fails. Ensure persistent charges cannot silently drain the reusable balance.
4. Cover pending input, first queue output, fan-out and operator flush output. Allow a lone large batch to bypass retention only when it can be handed to the consumer immediately. Otherwise protect overflow or suspend production. Verify FIFO order across RAM and disk.
5. Pre-admit `ProjectOp` output including passthrough backing, widening expressions and temporary overlap. Use conservative bounds or a separately funded probe. Replace reliance on `grow_after_releases` with the pressure protocol. For DBSP window callbacks include weights, prefix extraction and conversion.

**Checkpoint** — Force the initial workspace request to fail before the first batch. Then test a later wider row, a new weight mode, a paused consumer, early drop and a single-worker projection feeding a full sink. Verify no stranded input, spurious success with an empty workspace, leaked files or reordered rows.

### A1.2.3 — Sort, top-k, joins, radix and merge

**Files** — [sort.rs](../../src/exec/pipeline/sort.rs), [join.rs](../../src/exec/pipeline/join.rs), [hash_part.rs](../../src/exec/spill/hash_part.rs), [merge.rs](../../src/exec/spill/merge.rs) and [spine.rs](../../src/exec/spill/spine.rs).

1. **Sort.** Pass the protected loan through `flush_staged_runs_or_split`, `flush_run_or_split` and `flush_sorted_run`. Cover concat when selected, evaluated and packed keys, stable ordering indices, gather, writer startup, encoding and index growth. Size using actual or bounded key expansion. Apply the same rule to charged and fresh direct input. Remove the release-before-flush gap and dependence on timed retries. Preserve zero-copy borrowing and stable equal-key ordering.
2. **Top-k.** Fund candidate keys, heap reallocation and retained batches before changing the heap. On refusal, release temporary candidates and switch to external sort with the original input exactly once. Make compaction and survivor gather optional optimizations. Keep a funded path for combine and finalize before extending any staging ceiling to this template.
3. **Join builds.** Preserve shared hash-build staging and cover nested-loop build, combine, finalize and spilled probe outputs. Base the spill decision on incremental ownership, avoiding a second charge estimate for an already admitted input. Admit hash-table construction separately, retaining the ability to spill until it succeeds.
4. **Radix.** Extend the combined gather and write admission in `gather_partition` to `push_partition_batch`, scattering, borrowed singleton writes and recursive repartition. Fund routing, schema and the mandatory first entries for partitions reached before retirement. Avoid releasing a write allowance between routing and gathering. Include calls made under aggregate spill locks.
5. **Merge.** Select fan-in using the actual retained heads, maximum required refill, gathers, output and writer costs. Pass reservations through `MergeCursor`, `read_block_reserved` and spine compaction. Replace best-effort write headroom in `merge_chunk_to_disk`. Preserve the next required input refill even while emitting output. Reduce fan-in or initial block sizes before starting a pass that cannot finish. Test the minimum two-way merge explicitly.

**Checkpoint** — Pause after admission and before each first write/refill. Force direct flush, recursive splits, top-k fallback, multiple partition openings, skew and merge boundaries. Verify the input stays charged through its last use. Compare exact ordered output and errors with RAM execution.

### A1.2.4 — Aggregate, set and DBSP mutation

**Files** — [agg.rs](../../src/exec/pipeline/agg.rs), [distinct_keys.rs](../../src/exec/pipeline/agg/distinct_keys.rs), [DBSP operators](../../src/dbsp/ops/mod.rs), [DBSP aggregation](../../src/dbsp/ops/agg.rs), [DBSP window](../../src/dbsp/ops/window.rs) and [circuit.rs](../../src/dbsp/circuit.rs).

1. **Ordinary hash aggregation.** Size or conservatively pre-admit bounded group updates, keys, buckets, accumulators and replacement values before insertion. Include old and new capacities during growth and worker combine. Consume local prepaid capacity, then reconcile downward. Keep one bounded conversion and radix write affordable. Retain the table charge during group-range conversion. Preserve exact arithmetic.
2. **Set DISTINCT and EXCEPT.** Calculate candidate keys and changed weights under admitted scratch. Fund map/order growth, retained rows, subset gather and concat before `update_weights` or global combine. Remove ignored admission failures and post-refusal detaches. If admission fails, spill the previous state and retry the untouched input. Preserve signed weights and avoid duplicate application.
3. **Aggregate DISTINCT.** Trace `consume_distinct_batch`, `DistinctAggregateKeys`, partition handoff, replay, reduction and final output independently. Preserve the existing singleton drain credit through multiple chunks. Exercise hot groups, mixed ordinary aggregates and skew with recorded seeds. Distinguish a failed initial insertion from a retry after draining. Reproduce the reported query under 256 KiB with two workers.

```sql
SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag)
FROM events GROUP BY grp
```

4. **DBSP.** Fund output finalization, state encoding and transition builders before constructing rows or blobs. Bound simultaneous conversion and `DeltaConsolidator` handoff, including wide weights, window prefixes and pending callbacks. Preserve one logical delta across chunks and consolidate before narrowing. Retry or cancel without publishing a partial view, advancing its watermark or losing a source owner.

**Checkpoint** — Inject refusal before each mutation and at conversion, scatter and replay boundaries. Verify each contribution appears exactly once after retry. Test wide MIN/MAX, long prefixes, weighted duplicates and cancelling pairs. Refused singletons perform zero allocations against the refusal and leave the prior state unchanged.

### A1.2.5 — Bounded run indexes through seal and reopen

**Files** — [run_file.rs](../../src/exec/spill/run_file.rs), [manager.rs](../../src/exec/spill/manager.rs), [spine.rs](../../src/exec/spill/spine.rs), [merge.rs](../../src/exec/spill/merge.rs) and [storage format](../../docs/STORAGE_FORMAT.md).

1. **Separate disk entries from resident search data.** Introduce a writer-side index builder. Keep the small-run fast path under an admitted byte budget. Before crossing it, stream existing entries and all following entries to a managed temporary file in the existing serialized order. Budget the transition, including old and new storage. Handle mixed key widths, late growth and many tiny blocks. Apply the same bounds to sorted OLAP, temporary DBSP, Bloom-enabled spines and unsorted location indexes.
2. **Preserve exact comparisons.** Retain the previous exact maximum key independently of optional anchors. Check non-decreasing keys within and across blocks. Preserve distinct prefixes, Bloom extraction, absolute weight bounds and split-piece detection across equal-key boundaries. Fund the previous/current overlap. If the largest mandatory key cannot fit, refuse before mutation.
3. **Bound the directory too.** Charge vector capacities and anchor payloads. Reduce anchor density online as the budget fills. A single over-budget pair may contribute no anchor. Use a bounded cache of pages from a temporary fixed-width location directory once even 16-byte locations would exceed the resident budget. Store offsets into the serialized index for exact on-disk fence comparisons. Charge directory pages and lookups across all live readers. Bound run descriptors through funded consolidation or early backpressure. Keep maximum read bounds available without rescanning the index on every merge decision.
4. **Preserve seek behavior.** Use anchors to narrow a search, then consult exact fences in the paged path. Find the earliest block whose maximum is at least the target, including duplicates spanning blocks. Prune only when a bound proves exclusion. Preserve range and prefix semantics with zero anchors. Update callers of infallible in-memory lookups if disk access can fail. Propagate I/O and corruption distinctly from an empty result.
5. **Seal.** Write entry count, full per-block entries and incremental CRC32C at the normal index offset. Keep descriptor, Bloom, footer and publication ordering intact. Avoid rebuilding a second full index at seal. Transfer the bounded reader representation and its charges. A managed temporary directory may follow the reader until drop. The sealed file must reopen without it.
6. **Reopen.** Stream lengths, entries and CRC through bounded scratch in the managed and standalone open paths. Validate offsets, counts, lengths, ordering, row totals, descriptor, Bloom and footer before exposing the reader. Rebuild the same bounded search representation. Cap optional Bloom residency while validating persisted data. Preserve pooled descriptors, identity checks and corruption errors.
7. **Clean up.** Use `SpillManager`, `RunFdPool`, temporary-file guards and writer poisoning. Cover cancellation, short writes, failed transitions, seal and reopen errors. Include temporary index I/O in diagnostics. Remove obsolete full-index compaction paths when callers migrate. Update execution and storage documentation for the final behavior.

**Checkpoint** — Repeat the wide-view fixture and inspect actual writer, reader and refill peaks. Force the in-memory to paged transition on a later block, empty anchors and location paging with narrow rows. Reopen after dropping the writer, readers and temporary storage. Check exact seeks, bounded decoded data blocks, validation and descriptor occupancy against A2.

### A1.2.6 — Complete verification and document results

Add focused unit tests beside the implementation and end-to-end cases in [spill_tests.rs](../../tests/spill_tests.rs), [dbsp_circuit_tests.rs](../../tests/dbsp_circuit_tests.rs) and the existing [database tests](../../src/db.rs). Update [execution](../../docs/EXECUTION.md), [configuration](../../docs/CONFIGURATION.md) and [storage format](../../docs/STORAGE_FORMAT.md) guidance. Follow [AGENTS.md](../../AGENTS.md) for removed names and test coverage.

Record results in `architecture_review_plan_A1.2_results.md` at sign-off. Preserve the A1.1 historical record. Include revision, commands, environment, exact fixtures and seeds, measurements, failed attempts, fixes, remaining uncertainties and final status for each gate.

<a id="verification"></a>

## 4. Verification gates

### 4.1 Deterministic progress test

Use barriers or test hooks for ordering. A timeout may detect a hang. It cannot establish that the intended race occurred.

1. Make a production sink retain a known input under a shared manager. Capture its owners, outstanding reader metadata, workspace balance and per-query usage. Pause immediately after admission and before the fallback acquires scratch.
2. Have a separate reservation claim every remaining byte. Confirm one further byte is refused. Keep the competitor alive until the targeted drain retires real state. Instrument mandatory fallback allocations so new global claims fail even if another allocation retires during the test.
3. Force the drain using the production path. Include a multi-block input, a new run, index growth and a merge refill where applicable. Verify exact rows, order and signed weights, no duplicate consumption and a real release or funded handoff. Repeat through a second drain to detect a depleted workspace.
4. Vary fresh, already charged, pinned, shared, partial, sparse and foreign input. Include one worker, multiple workers, concurrent OLAP and DBSP, ratios `0.75` and `1.0`, and the tight 128 KiB and 256 KiB fixtures. Use a budget large enough for each positive case. Test impossible singletons and a one-byte-short admission separately.
5. Cancel or inject writer failure at each transfer boundary. Verify prompt wakeup, unchanged unpublished state and cleanup to the measured baseline after owners drop. Repeat with a deliberately withheld mandatory reservation as a negative control. The stage must refuse before mutation.

### 4.2 Required evidence

| Gate | Pass condition |
|---|---|
| Accounting | Independently measure distinct live backing capacity, allocation events, scratch and pre-admitted slack. Cover each live allocation once. Reconcile manager, subsystem and query counters. Stay within the hard cap. Return temporary usage, file and handle counts to baseline, including error paths. Measure RSS separately if collected. |
| Ownership and zero-copy | Complete the [A1.1 probe inventory](architecture_review_plan_A1.1_leftovers.md) against the [recorded gaps](architecture_review_plan_A1.1_results.md#6a-probe-results). Include mixed-owner chains, empty/bufferless inputs, foreign managers, spool reader drop orders, held spilled Single join output, direct sort, all seven spilled-spool consumers, five chained RAM compactions, retained keys and payload-only scans. Keep the original zero-detach and 1.25× checks. Report workspace slack separately and show total usage. |
| Rejection and backpressure | Pass Section 4.1 for sequential, sort/top-k, join, radix, aggregate, set, DBSP and merge paths. Cover weighted coalescing, skew, widening projection, UNION ALL fan-out and slow/dropped consumers. Verify zero allocations after hard refusal on all A1.1 singleton paths, especially DBSP MAX and window prefix. |
| DISTINCT | Run the exact failing query, seeded distributions and forced refusals at each phase. Record the terminal trace for any recurrence. A repeated unexplained failure blocks sign-off. If the historical incident remains unreproduced, document it as unattributed alongside deterministic coverage and clean stress evidence. |
| Wide rows | Preserve the 4,096 × 16 KiB OLAP scan, hash join, aggregate and window cases. Run DBSP at 1, 4 and 16 KiB under the same 2 MiB limit and default spine budget. Verify spill and compaction occurred on the wide path. Compare exact rows and signed changes with a 256 MiB oracle, including updates and retractions. Verify unchanged snapshot and watermark on refusal. |
| Index and merge | Assert measured peak metadata stays within the admitted budget as block count grows. Cover Bloom on/off, empty and oversized anchors, embedded zero bytes, duplicate fences, descending sort keys, repeated seeks, refill alongside output and reopen without side files. Preserve A2 pruning, FD, metadata and wide-weight checks. Reject corrupted lengths, CRCs, ordering and truncated storage. Leave no orphan files on injected I/O failure. |
| Async progress | Complete first-frame, lookahead and concat pressure cases with ordered deltas, watermark comparison, schema and subscriber changes during retry, eviction and prompt cancellation. Preserve allocation-free publication. |
| Performance | Compare release builds against `e9749bf` and `ff190ce` under identical settings. Repeat the [A1.1 workloads](architecture_review_plan_A1.1_results.md#performance-vs-e9749bf) after all fixes. Record throughput, latency, copied bytes, live and reserved peaks, admission operations, waits, spill and index I/O, merge passes and seek reads. Use worker-visible instrumentation and mark unavailable historical metrics explicitly. Investigate top-k, scan aggregate, high-cardinality grouping and DBSP regressions before sign-off. |

### 4.3 Commands on the final revision

The following commands include the [main plan's checks](architecture_review_plan.md#part-vi--verification-commands--milestone-sign-off). Check scratch disk capacity before the loaded suite. Use an isolated `TMPDIR` with adequate space if needed. Run the full suites without skipped wide cases.

```bash
set -e
cargo fmt --all -- --check
cargo build --locked
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
cargo test --locked --test docs_tests
cargo test --locked --test cdc_tests

for round in $(seq 1 5); do
    echo "Parallel gate $round/5"
    cargo test --locked --test spill_tests -- --test-threads=8
    cargo test --locked --test dbsp_circuit_tests -- --test-threads=8
done

for round in $(seq 1 60); do
    echo "Loaded spill gate $round/60"
    cargo test --locked --test spill_tests -- --test-threads=8
done
```

Record any pre-existing formatting or lint differences against `ff190ce`. Keep touched files clean and leave unrelated baseline cleanup to A6. If the formatting check stops the script on unchanged files, retain its output, verify the touched files independently and run the remaining commands. Require 60 consecutive successful loaded runs on the final revision.

Run the release benchmark separately on all three revisions with four workers, 400,000 input rows, a 1,000-row dimension, 1 GiB and 8 MiB limits and five measured runs per query. Compare medians and report variability. Repeat the DBSP workload of 40 commits of 2,500 rows across the three views. Capture the harness, exact invocation and any deviations from the historical workloads. Rerun after the last fix.

**Exit to A3** — Complete the matrix, the [A1.1 Tier 1 evidence](architecture_review_plan.md#a11-findings) and the final commands. Resolve failures, record an owner and follow-up milestone for any deferred Tier 2 item, and document remaining performance trade-offs. Do not waive a failed wide case by shrinking the fixture, lowering the spine budget or raising the hard limit.
