# A1.3 — Funded progress for the remaining operators

**Closed 2026-12-17.** See the [results and final-run limits](architecture_review_plan_A1.3_results.md#closure). The original plan follows. The [vectorization plan](vectorization_drift_plan.md) now precedes A3.

[A1.2](architecture_review_plan_A1.2.md) is closed with deferred items. Its [results](architecture_review_plan_A1.2_results.md) record the shared admission primitives and the paths they already protect. A1.3 takes over every [deferred item](architecture_review_plan_A1.2_results.md#deferred-items) whose milestone is A1.3.

**Decision:** Finish the A1.2 contract for every operator that retains spillable state.
- A stage funds the bytes needed to release an independently owned unit of its state before it retains that state.
- It drains inside that funding.
- It never depends on another worker's timing to make progress.

**Constraints:**
- Use the A1.2 primitives rather than adding parallel mechanisms: `SpillWorkspace`, `try_grow_optional`, the admission trace, `SequentialSpillRuns` and the relief hook.
- Keep the hard limit, the default configuration, the spine budget, synchronous execution and the `FDBR` layout.
- Apply the [repository compatibility policy](architecture_review_plan.md#backward-compatibility-policy): replace APIs directly and remove shims.

## 1. Baseline and scope

The baseline is the A1.2 tree. The file references below describe that tree.

| Evidence from A1.2 | Implication for A1.3 |
|---|---|
| `ProjectOp` relieves its own worker's sink, then falls back to `grow_after_releases` ([spool.rs](../../src/exec/pipeline/spool.rs)): 50 waits of 20 ms on `MemoryManager::wait_for_release`. | A query can still fail because another worker was slow to spill, rather than because memory is truly exhausted. Replace the timed fallback with a cross-worker relief protocol that ends either in a release or in a proof that nothing can be released. |
| The sort direct flush admits uncharged input with the same bounded wait (`DIRECT_FLUSH_RELEASE_WAITS`, [sort.rs](../../src/exec/pipeline/sort.rs)). | Use the same protocol. The `pending_charged` signal already covers the case where a gate holder is the releaser. |
| Top-k admits candidate keys and heap growth against the hard limit, then switches to external sort on refusal. Only `SortLocal::consume` funds the `SpillGate` workspace, so top-k reaches `switch_to_spilled_mode` with whatever workspace a sibling left. | Fund the gate before top-k retains a batch. Make the switch run inside that funding exactly once. |
| `HashJoinState` stages build batches shared across workers, under the A1.1 ceiling. The hash table, the nested-loop build and the probe-side partition writes are admitted at the hard limit. Radix scatter has trace scopes but no workspace. | Fund the build drain (radix write of the staged batches) before staging, and the probe partition writes before routing. Extend the funding to `push_partition_batch`, scatter, borrowed singleton writes and recursive repartition. |
| `reduce_sorted_runs` ([merge.rs](../../src/exec/spill/merge.rs)) chooses fan-in from `available_bytes() / 2`, a snapshot that grants nothing. | Choose fan-in from protected bytes. Guarantee the minimum two-way pass. |
| `DistinctSink::combine` ([agg.rs](../../src/exec/pipeline/agg.rs)) ignores a refused admission for its concatenation (`let _ = concat_res.try_grow(...)`). Set DISTINCT and EXCEPT have no per-worker progress credit. The A1.1 failure that was never replayed exactly, `partitioned_hash_aggregate_distinct_and_except_match_in_memory`, exercised both. | Pre-admit set state changes and give set workers the same progress credit as aggregate DISTINCT. |
| DBSP output finalization and `DeltaConsolidator` ([ops/mod.rs](../../src/dbsp/ops/mod.rs), [circuit.rs](../../src/dbsp/circuit.rs)) admit at the hard limit. A1.2 protected only the spine merge refill. | Fund finalize and conversion before building rows. Never publish a partial view or advance its watermark on refusal. |
| The §4.1 test matrix is partial (see the [A1.2 §4.1 table](architecture_review_plan_A1.2_results.md#41-deterministic-progress-tests)). | Complete it for every path, the A1.2 paths included. |
| Top-k is about 4% slower than `ff190ce` at the median. The cause is unexplained. | Find it before adding more per-batch admission work to top-k. |

**Out of scope:**
- The async progress gate. It belongs to A3, owned by the DBSP workstream.
- The paged location directory and descriptor bounding. They are Tier 2, after A3.
- Formatting cleanup of the seven unformatted files. It belongs to A6.

## 2. Cross-worker relief contract

A1.2's [§2.4](architecture_review_plan_A1.2.md#24-coordinate-workers) requires that a stage wait only when an identified operation can release capacity independently. A1.3 implements that rule for workers of the same query.

1. **Registry.** Each query has a relief registry reachable from `ExecContext`. A worker whose sink can release state registers while it holds relievable bytes. It publishes an estimate of those bytes, lock-free.
2. **Request.** A refused mandatory admission first relieves locally, through the existing hook. If that releases nothing, it posts a relief request. A request carries a generation number and the bytes still needed. Each request is counted per worker, so one request is answered once by each registered worker.
3. **Acknowledgement.** Registered workers check for requests where they can act safely: at their next `consume` boundary, after each flush, and while blocked on a gate or queue.
   - A worker that can release relieves its own staged state, records `FallbackSucceeded`, and acknowledges with the bytes it released.
   - A worker that cannot release, because it holds nothing relievable or is itself waiting, acknowledges with zero.
   - Acknowledging never takes a lock that the requester holds.
4. **Wait.** The requester waits on the request generation, never on a timeout.
   - It retries the admission after every acknowledgement that released bytes.
   - It fails with `MemoryLimitExceeded`, and the trace records `Terminal` with a new `NoRelief` cause, once every registered worker has acknowledged the current generation with zero.
   - Cancellation and worker exit wake every waiter.
5. **No circular wait.**
   - A worker never waits while it holds relievable state, because it relieves first.
   - A worker blocked in `wait` counts as acknowledged-zero for any other request.
   - So two waiting workers prove each other empty instead of deadlocking.
   - The sort gate's `pending_charged` count stays. A gate holder that waits on a pending batch is a releaser, not a requester.
6. **Scope.** The registry is per query. It does not take memory from other queries: a competing query still produces `MemoryLimitExceeded`, attributed in the trace as `HardLimit` with no relief. Relief across queries is not part of this milestone.

`MemoryManager::wait_for_release` loses its last caller and is removed, along with `grow_after_releases`. Add both to `FORBIDDEN_IDENTIFIERS` in [docs_tests.rs](../../tests/docs_tests.rs) if the docs name them.

## 3. Implementation sequence

Keep each step buildable, and add its regression test together with the behaviour change. Every step adds the §4.1 cases for its paths, including a negative control that withholds the new funding and fails exactly as before. Every new admission site opens an `admission_scope` or `phase_scope` and is visible in the trace.

### A1.3.1 — Cross-worker relief

**Owner:** pipeline scheduling.

**Files:** [pressure.rs](../../src/exec/pipeline/pressure.rs), [scheduler.rs](../../src/exec/pipeline/scheduler.rs), [pipeline/mod.rs](../../src/exec/pipeline/mod.rs), [spool.rs](../../src/exec/pipeline/spool.rs), [sort.rs](../../src/exec/pipeline/sort.rs), [memory.rs](../../src/exec/spill/memory.rs) and [workspace.rs](../../src/exec/spill/workspace.rs).

1. Add the registry from [§2](#2-cross-worker-relief-contract) to the per-query execution context:
   - registration through a guard held by `run_worker` for the sink's lifetime;
   - the relievable-byte estimate, maintained by the sinks that already implement `relieve_pressure`;
   - the request generation and the acknowledgement counts.

   Registration, request and acknowledgement must not allocate on the refusal path.
2. Call the acknowledgement point from `drive_worker` between batches. Also call it from blocking points:
   - the stage queue wait;
   - the sort write gate;
   - `SpoolBuffer` consumers.

   Relief runs through the worker's own sink, through the hook A1.2 installs. The registry never touches another thread's local state.
3. Replace `admit_under_pressure`'s fallback and the sort direct-flush retry loop with `request_relief(bytes)`. Delete `grow_after_releases`, `DIRECT_FLUSH_RELEASE_WAITS` and `MemoryManager::wait_for_release`.
4. Add `RefusalCause::NoRelief` to the trace, and record how many workers acknowledged.

**Checkpoint:** Run these deterministic tests with explicit sequencing, not timeouts:
- **Hoarder, then release:** a four-worker projection feeds a sink in which one worker hoards memory and another needs it. The hoarder releases on request, and output matches RAM execution.
- **Nobody can release:** every worker is waiting. The requester fails promptly with `NoRelief` after all acknowledgements, with no sleep anywhere on the path.
- **Cancellation:** cancelling during a wait wakes every worker.
- **Concurrent requests:** two simultaneous requesters, no deadlock.
- **Negative control:** remove the acknowledgement point from one worker. The test must then show the requester blocked until that worker exits, which proves the test can detect a missing acknowledgement.

### A1.3.2 — Top-k and the sort direct-flush input

**Owner:** sort and top-k operators.

**Files:** [sort.rs](../../src/exec/pipeline/sort.rs).

1. Call `SpillGate::fund_or_relieve` in `TopKSink::consume` before staging. Fund candidate-key encoding, heap growth and the staged batch in one admission sequence, using the A1.2 order: fund, then retain, then drain. Gather for compaction and survivors stays optional (`try_grow_optional`).
2. Make `switch_to_spilled_mode` run inside `SpillGate::drain` with the workspace already funded. Assert that the original input reaches the external sort exactly once.
3. The direct flush of uncharged input admits its bytes through `fund_or_relieve`. Under pressure it goes through A1.3.1's `request_relief`, not a retry loop.

**Checkpoint:**
- A competitor claims every byte after top-k funding. Then force the switch on the first batch, on a later batch, and during combine and finalize.
- Results match RAM top-k exactly, including ties and `OFFSET`.
- A run with the funding withheld fails before the heap changes.

### A1.3.3 — Hash join, nested-loop join and radix

**Owner:** join operators, with the spill layer for radix.

**Files:** [join.rs](../../src/exec/pipeline/join.rs) and [hash_part.rs](../../src/exec/spill/hash_part.rs).

1. **Build staging.** `HashJoinState` funds a shared build workspace before a batch enters `StagedBuild`. It is sized for one radix write of the widest staged row:
   - routing;
   - gather;
   - the first entry of a newly opened partition;
   - encoding.

   The worker that starts spilling drains every staged batch inside that workspace. Keep the shared staging and the A1.1 ceiling as the scheduling policy.
2. **Hash table and nested-loop build.** Admit table construction separately. Keep the ability to spill until construction succeeds. Fund the nested-loop build drain with a `SequentialSpillRuns` workspace.
3. **Probe side.** Fund the probe partition writes and the spilled-probe fallback blocks (`hash_join_fallback_*`) before routing a probe batch.
4. **Radix.**
   - Extend the combined gather and write admission in `gather_partition` to `push_partition_batch`, scatter, borrowed singleton writes and `repartition_probe_block`.
   - Do not release the write allowance between routing and gathering.
   - Include calls made under the aggregate spill locks.
   - Replace the per-row `spill_gather_row_bytes` scan in `push_partition_batch` with `spill_gather_max_row_bytes`.

**Checkpoint:**
- Skewed build and probe keys, with every byte claimed after funding.
- Multiple partitions opening during one batch.
- Recursive repartition.
- All join kinds against RAM execution, including the A1.1 `grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory` fixture under 128 KiB and 256 KiB.

### A1.3.4 — Merge fan-in under a workspace

**Owner:** spill layer, merge.

**Files:** [merge.rs](../../src/exec/spill/merge.rs), [sort.rs](../../src/exec/pipeline/sort.rs) and [spine.rs](../../src/exec/spill/spine.rs).

1. `reduce_sorted_runs` and the raw sort merges fund a `SpillWorkspace` for a pass before starting it. The workspace covers:
   - the retained heads;
   - the largest refill;
   - the gather;
   - the output batch;
   - writer and index costs.
2. Fan-in is the largest group whose requirement the workspace covers. When only two runs fit, perform the minimum two-way pass. If even that cannot be funded, fail before reading.
3. Lend only to the merge labels, as the spine merge already does with `MERGE_REFILL_LABELS`. Output growth beyond the first row stays optional.

**Checkpoint:**
- A two-way merge of maximum-size blocks with every byte claimed.
- Fan-in shrinking as a competitor grows between passes.
- Exact output order and signed weights.
- No orphan run after an injected writer failure in the middle of a pass.

### A1.3.5 — Set DISTINCT and EXCEPT

**Owner:** aggregate and set operators.

**Files:** [agg.rs](../../src/exec/pipeline/agg.rs).

1. Remove the ignored admission in `DistinctSink::combine`. Admit the concatenation before freeing the local batches, or spill the local state and retry the untouched input.
2. Compute candidate keys and changed weights under admitted scratch. Fund map growth, retained rows, subset gather and concatenation before `update_weights` or the global combine.
3. Give each set worker the per-worker progress credit used by aggregate DISTINCT (`init_local` funding, a single-row retry on the credit, `Terminal` otherwise). Factor the credit out of `HashAggregateSink` rather than copying it.
4. Extend the seeded stress harness to `EXCEPT` and `SELECT DISTINCT` with the same seed scheme (`FDB_DISTINCT_SEEDS`, `FDB_DISTINCT_SEED0`). Replay the A1.1 fixture `partitioned_hash_aggregate_distinct_and_except_match_in_memory` under 256 KiB with two workers.

**Checkpoint:**
- Refusal injected before each mutation, and at combine and replay.
- Each contribution is applied exactly once, with signed weights preserved.
- The negative control without the credit reproduces a single-row refusal after a local drain.

### A1.3.6 — DBSP finalize and mutation

**Owner:** DBSP incremental views.

**Files:** [circuit.rs](../../src/dbsp/circuit.rs), [ops/mod.rs](../../src/dbsp/ops/mod.rs), [ops/agg.rs](../../src/dbsp/ops/agg.rs), [ops/window.rs](../../src/dbsp/ops/window.rs) and [spine.rs](../../src/exec/spill/spine.rs).

1. Fund output finalization, state encoding and transition builders before constructing rows or blobs. The hard-limit admissions in `circuit.rs` become a funded sequence.
2. Bound the simultaneous conversion and the `DeltaConsolidator` handoff, including wide weights, window prefixes and pending callbacks. Preserve one logical delta across chunks.
3. On refusal, retry or cancel without publishing a partial view, advancing its watermark or losing a source owner. This adds the A1.2 wide-row assertion that was not done: the snapshot and the watermark stay unchanged after a refused commit.

**Checkpoint:**
- The 1, 4 and 16 KiB wide-view fixtures, with a competitor claiming memory at each finalize boundary.
- A refused commit leaves the view snapshot and watermark unchanged, and a later commit succeeds.
- `dbsp_circuit_tests` at 8 threads.

### A1.3.7 — Top-k performance

**Owner:** sort and top-k operators.

1. **Profile first.**
   - **Profiler:** `perf` needs `kernel.perf_event_paranoid` lowered, which is a system configuration change that requires the user's approval. Without it, use `valgrind --tool=callgrind` on a reduced fixture, or temporary scoped timers compiled only in the benchmark build.
   - **Run:** compare A1.2 against `ff190ce` on `mem_topk` and `spill_topk`.
2. **Test these hypotheses in order:**
   1. `StageOutputQueue` releases its workspace whenever the queue empties and funds it again when a second batch arrives. Keep it funded for the stage's lifetime, with a release on stage end or under pressure.
   2. The per-batch `admission_scope` and `phase_scope` thread-local writes.
   3. The per-batch `RefCell` borrow and relief-hook indirection in `drive_worker`.
3. Run A1.3.2 after this step, because it adds per-batch work to top-k.

**Checkpoint:**
- Top-k within the spread of `ff190ce`: 3 alternating rounds of 20 runs, median and interquartile range, as in the A1.2 focused measurement.
- A1.3.2 must not regress it again.

### A1.3.8 — Verification and results

Add unit tests beside each implementation, and end-to-end cases in [spill_tests.rs](../../tests/spill_tests.rs) and [dbsp_circuit_tests.rs](../../tests/dbsp_circuit_tests.rs). Update [EXECUTION.md](../../docs/EXECUTION.md) and [CONFIGURATION.md](../../docs/CONFIGURATION.md):
- the relief protocol;
- the removed bounded waits;
- the new workspaces and their sizes.

Record results in `architecture_review_plan_A1.3_results.md`. Keep the A1.1 and A1.2 records unchanged. For each gate, record the revision, commands, environment, fixtures and seeds, measurements, failed attempts, fixes, remaining uncertainties and final status.

<a id="verification"></a>

## 4. Verification gates

### 4.1 Deterministic progress tests

These apply the [A1.2 §4.1 rules](architecture_review_plan_A1.2.md#41-deterministic-progress-test) to every path in A1.3, and complete them for the A1.2 paths:
- **Ordering:** use barriers or explicit sequencing. A timeout may detect a hang, but cannot show that the intended interleaving happened.
- **Competitor:** a separate reservation claims every remaining byte after funding, and one further byte is refused.
- **Drain:** the drain runs through the production path. Check exact rows, order and signed weights, a second drain on the same workspace, and cleanup to zero memory and zero files after owners drop.
- **Matrix:** cover fresh, charged, pinned, shared, partial, sparse and foreign input where the path accepts it. Use one worker and four workers, trigger ratios 0.75 and 1.0, and the 128 KiB and 256 KiB fixtures. Test impossible singletons and a one-byte-short admission separately.
- **Failures:** inject cancellation and writer failure at each transfer boundary. Verify a prompt wakeup, unchanged unpublished state, and a refusal before mutation when the mandatory reservation is withheld.

### 4.2 Required evidence

| Gate | Pass condition |
|---|---|
| Relief | The bounded timed waits are gone from the source. Every test that previously relied on `grow_after_releases` or `DIRECT_FLUSH_RELEASE_WAITS` passes through `request_relief`. A failure caused by no relief is attributed as `NoRelief`, with the count of acknowledging workers. |
| Rejection and backpressure | §4.1 passes for top-k, hash and nested-loop join, radix, merge fan-in, set DISTINCT and EXCEPT, and DBSP finalize. A zero-allocation-after-refusal check covers every A1.1 singleton path, including DBSP MAX and the window prefix. |
| Set and DISTINCT stress | The seeded harness covers aggregate DISTINCT, `SELECT DISTINCT` and `EXCEPT`. Run at least 10 × 24 seeds per query family under 256 KiB with two workers, with no unexplained failure. Record the terminal trace for any failure. |
| Wide rows | The A1.2 wide cases still pass, plus the unchanged snapshot and watermark on refusal. |
| Performance | Release benchmarks against `ff190ce` and the A1.2 tree, using the [A1.2 harness](a1_2_bench/), its workloads and its alternating-round method. Top-k is within `ff190ce`'s spread. Explain any other median regression above 5% or fix it. |

### 4.3 Commands on the final revision

These are the commands from [A1.2 §4.3](architecture_review_plan_A1.2.md#43-commands-on-the-final-revision), plus the stress families above:

```bash
cargo fmt --all -- --check   # only the seven pre-existing files may differ
cargo build --locked
cargo clippy --locked --all-targets
cargo test --locked --all-targets
cargo test --locked --release --test concurrency_tests
cargo test --locked --test docs_tests
cargo test --locked --test cdc_tests

for round in $(seq 1 5); do
    cargo test --locked --test spill_tests -- --test-threads=8
    cargo test --locked --test dbsp_circuit_tests -- --test-threads=8
done

for round in $(seq 1 60); do
    cargo test --locked --test spill_tests -- --test-threads=8
done

for i in $(seq 1 10); do
    FDB_DISTINCT_SEED0=$((0xA12D15 + i*7919)) \
        cargo test --locked --test spill_tests seeded_stress -- --ignored
done
```

Require 60 consecutive loaded runs on the final revision.

**Exit:** Every A1.3 deferred item is complete, or is deferred again with an owner and a milestone, and every §4.3 command passes. Do not waive a failure by shrinking a fixture, lowering the spine budget or raising the hard limit.
