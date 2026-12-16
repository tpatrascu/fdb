# A1.2 — Spill progress and bounded memory admission: results

Plan: [architecture_review_plan_A1.2.md](architecture_review_plan_A1.2.md). The A1.1 record ([architecture_review_plan_A1.1_results.md](architecture_review_plan_A1.1_results.md)) is unchanged.

## Status

A1.2 is **closed with deferred items** (decision of 2026-12-16). The work below is complete and verified. Each item in [Deferred items](#deferred-items) carries an owning workstream and a follow-up milestone, as the plan's exit criteria require.

**Completed:**
- Steps A1.2.1 (admission primitives and trace), A1.2.2 (sequential writers, queue, window, projection relief) and A1.2.5 (paged run indexes) are implemented.
- Within A1.2.3, the sort and merge paths are done. Within A1.2.4, the aggregate DISTINCT path is done.
- The historical DISTINCT failure under 256 KiB was **reproduced, attributed and fixed**. Details are in [DISTINCT](#distinct).
- The wide-row DBSP cases pass under the 2 MiB cap with the default spine budget, at 1, 4 and 16 KiB rows.
- Every §4.3 command passes on the final tree, including 60 consecutive loaded `spill_tests` runs. The A1.1 60-run loop never passed in full. The only exception is `cargo fmt --check`, which fails on seven files that were already unformatted and that this work does not touch. Details are in [Sign-off commands](#sign-off-commands).

**Deferred to later milestones:**
- Several A1.2.3 and A1.2.4 operator paths, the async-progress gate and parts of the §4.2 matrix. Each is listed in [Deferred items](#deferred-items) with its owner and milestone.
- The two places that still end in a bounded timed wait rather than a funded drain move to A1.3:
  - `ProjectOp::grow_after_releases`, which is reached only after local relief fails;
  - the sort direct-flush input admission (`DIRECT_FLUSH_RELEASE_WAITS`).

## Revision and environment

- **Base revision:** `29622ab` plus the uncommitted A1.2 working tree. It touches 20 tracked files and adds `src/exec/spill/workspace.rs`, `src/exec/spill/run_index.rs` and `src/exec/pipeline/pressure.rs`.
- **Long gates:** run on a byte-identical copy of the working tree outside the repository (`rsync` excluding `target/` and `.git`), so later edits could not race a running loop.
- **Machine:** Linux 7.0.0-48, 8 cores, 15 GiB RAM, `/tmp` on a 7.9 GiB tmpfs, repository on NFS.
- **Toolchain:** `rustc 1.100.1 (2026-11-25)`, `cargo 1.100.1`.
- **Formats and defaults:** the `FDBR` format, the default `ExecutionConfig` and the spine budget are unchanged. No persisted byte changed. The paged index is written into the run file exactly as before, and its temporary `x_<seq>.idx` file is swept as an orphan on open.

## What changed

### A1.2.1 — Admission primitives and diagnostics

`SpillWorkspace` lives in `src/exec/spill/workspace.rs`. It is protected bytes held by a stage that may need to drain under pressure.

- **Funding.** `ensure(required)` funds the workspace in one atomic admission. A refusal changes nothing. `restore()` re-funds it after a drain.
- **Lending.** `drain(f)` lends the protected bytes to refused mandatory admissions on the current thread. `drain_for(labels, f)` lends only to the listed reservation labels.
- **Debt.** A borrowing reservation records its debt and repays the workspace, not the manager, when it shrinks or drops. Up to 4 drains can be nested.

`MemoryReservation::try_grow_optional` is for growth that has a fallback: Bloom filters, geometric index growth, anchors, larger merge output and speculative headroom. It never borrows, and it records `OptionalRefused`.

The admission trace is a preallocated 256-event ring per `MemoryManager`:
- Outcomes: `Refused`, `Loaned`, `OptionalRefused`, `FallbackSucceeded`, `Terminal`, `InvariantViolation`.
- Causes: `HardLimit`, `Ceiling`, `Overflow`, `ShortLoan`, `LocalPolicy`.
- Each event is tagged from thread-local scopes: operator, phase, worker, and radix partition (seed, depth).

The sort, aggregate, radix, merge, sequential-spill and projection paths open scopes.

**Deviation: no `AdmissionPlan`.** The plan's `AdmissionPlan`/`admit` split was built and then removed. Every user funds first, then retains, then drains inside the workspace. Callers never needed a separate plan object, and each one became dead code.

### A1.2.2 — Sequential writers, queues and backpressure

- **`SequentialSpillRuns`** owns a protected write workspace. Its size is:

  ```
  spill_write_row_headroom(cols, max(block target, widest row))
    + per-column slices + schema + fixed run charge + 1 KiB
  ```

  It is used by `SpoolBuffer` (the output and CTE spools), `WindowPartition` and `StageOutputQueue`.
- **Fund before retain.** Each of these funds the workspace for a batch before retaining it. A wider row grows the workspace first, flushing staged data under the workspace already held if needed. A refusal records `Terminal` and retains nothing.
- **Queue head.** The queue's head batch is the one exception: it is handed straight to the consumer. The workspace is released when the queue drains without overflowing.
- **Pressure relief.** `PipelineSink::relieve_pressure` is implemented by `SortSink` and `CteSpoolSink`. `run_worker` installs a per-thread relief hook (`src/exec/pipeline/pressure.rs`). When `ProjectOp`'s single-row output admission is refused, it relieves the sink on its own worker, retries, records `FallbackSucceeded`, and only then falls back to the A1.1 bounded wait.

### A1.2.3 — Sort, top-k, merge (partial)

**Sort and top-k flush workspace.** `SortSink` and `TopKSink` share one protected workspace through `SpillGate`, of size:

```
3 × widest row + 8 × widest sort key + (cols + 1) × 1 KiB + schema + 1 KiB
```

- The coefficients come from measurement. The peak of a one-row flush was about 2× the row with a narrow key and about 8× the row with a wide key. A 64-row batch peaked at 2–6× its size.
- A first version held 12× the row. That starved the 4-worker tight sort test (`MemoryLimitExceeded 266567/271815`).
- These flushes run in the drain: every staged flush, direct flush, combine-time flush, finalize flush and top-k `switch_to_spilled_mode`.
- When funding is refused, `fund_or_relieve` waits on the write gate for an in-progress flush, retries, and then relieves its own staged batches before refusing.

**Spine merge refill.** `compact_runs_to_disk_inner` protects one disk-block refill for the whole merge pass and lends it only to `merge_disk_block` and `merge_spine_output`. Optional output growth in `merge.rs` uses `try_grow_optional`.

**Radix trace scopes.** `phase_scope("radix_scatter")` and `phase_scope("radix_flush")` are added. Radix funding itself is deferred.

**Row sizing cost.** The first sizing scanned every row and downcast each column per row. It cost `mem_sort_full` +13% and `spill_window` +9% against `ff190ce`. It is now one pass over the byte-view lengths: `max_view_row_payload_bytes`, `spill_gather_max_row_bytes` and `spool_max_row_bytes`. After the change the two workloads measured +4% and −1% (see [Performance](#performance)). A unit test checks the one-pass results against the per-row scans.

### A1.2.4 — Aggregate DISTINCT (partial)

Each `HashAggregateSink` worker with a DISTINCT aggregate funds a **progress credit** in `init_local`, before it retains any state.

- **Size:** `limit / 64`, clamped to 2–16 KiB, and raised to `4 × widest row + 1 KiB` before a wider batch.
- **When it is spent:** when a single-row update, or the first key of an emptied DISTINCT set, is refused after the worker has drained its own table. The retry runs once on the credit, and the trace records `FallbackSucceeded`.
- **If it cannot be funded:** a refusal after a local drain is `Terminal`, before anything from the batch is retained.

[DISTINCT](#distinct) has the evidence.

### A1.2.5 — Bounded run indexes

- **Resident index.** A run writer keeps full block fences resident up to `limit / 64`, clamped to 16 KiB–1 MiB (1 MiB for an unmanaged writer).
- **Paging.** Past that, entries stream to `x_<seq>.idx`, or `<run>.fidx` for an unmanaged writer. The writer keeps:
  - a 24-byte location per block;
  - the exact previous maximum key, for the ordering check;
  - anchors for sorted runs only, within `limit / 256` (2–16 KiB), with a stride that doubles as the sample fills.
- **Seal.** Sealing copies the entries into the run under an incremental CRC32C.
- **Reopen.** A reopen whose estimated resident size exceeds the budget streams the index in 64 KiB chunks. It verifies the CRC over the whole index before parsing any entry, then keeps the paged form.
- **Seeks.** Paged seeks narrow by anchor and then binary-search the on-disk fences, so they stay exact.
- **API.** `seek_block` now returns `Result`. Fences are read through `block_index_entry(idx)` and `block_location(idx)`. `.index_entries()` was removed and added to `FORBIDDEN_IDENTIFIERS`.

## §4.1 deterministic progress tests

Each test below uses a separate reservation that claims every remaining byte before the drain. Each asserts that further admission is refused, checks exact output, and checks `used_bytes() == 0` (and no spill files) after the owners drop. Each also has a **negative control** that withholds the protected reservation and must fail with `MemoryLimitExceeded`.

| Path | Test | Items covered |
|---|---|---|
| Workspace primitives | `workspace::tests::{exact_and_one_byte_short_workspace_admissions, drain_lends_protected_bytes_after_competitor_claims_everything_and_gets_them_back, loans_preserve_kind_and_query_totals_across_transfers, nested_drains_reach_the_outer_loan_and_foreign_managers_never_borrow, label_filtered_loans_and_optional_growth_never_touch_protected_bytes, sibling_admissions_race_without_exceeding_the_cap, trace_ring_is_bounded_and_counts_every_outcome}` | 2 (competitor, one byte short, exact admission), 4 (foreign managers, nested), concurrency race under the cap |
| Sort flush | `sort_flush_completes_from_its_protected_workspace_when_memory_is_taken` (with control) | 1, 2, 3 (multi-block input, new runs, exact rows) |
| Sort flush, second drain and failures | `sort_flush_drains_twice_and_cleans_up_after_cancellation_or_writer_failure` | 3 (second drain under the same competitor, no loss or duplication across 128 rows), 5 (cancellation and an injected writer failure from a read-only spill directory: no run published, workspace whole, no `.run` left, memory at zero) |
| Spine merge refill | `merge::tests::two_way_disk_merge_progresses_from_its_protected_refill_workspace` (with control) | 2, 3 (refill alongside output) |
| Spool / CTE spool | `spool_refuses_first_batch_when_its_write_workspace_cannot_be_funded`, `spool_grows_its_workspace_for_wider_rows_and_keeps_fifo_across_ram_and_disk`, `spool_flushes_staged_batches_to_fund_a_wider_workspace` | 2, 3, 5 (refusal before mutation) |
| Stage output queue | `stage_output_queue_funds_overflow_before_retaining_beyond_the_head` | 2, 5 |
| Projection relief | `single_worker_projection_relieves_its_full_sink_instead_of_waiting` (with a no-relief control) | 1, 2 (one worker, a sink that hoards memory) |
| Aggregate DISTINCT | `distinct_worker_progresses_on_its_credit_when_a_sibling_holds_all_memory` (with control) | 2, 3 (spill, exact grouped counts), plus the DISTINCT gate |
| Paged index | `paged_index_tests::*` (5 tests) | Index growth within budget, reopen, damaged lengths, CRC, ordering and truncation, side-file cleanup on drop |

The tests use direct sequencing (claim, then drain), not timeouts. No barrier-based multi-thread interleaving test was added. Multi-worker coverage comes from the integration suites and the seeded stress test.

**Not covered:**
- item 4's matrix of input ownership kinds (fresh, charged, pinned, shared, partial, sparse, foreign) for every path;
- the 0.75 and 1.0 trigger ratio sweeps;
- injected failures at transfer boundaries other than the sort flush.

## §4.2 evidence

| Gate | Status | Evidence and gaps |
|---|---|---|
| Accounting | Partial | Every new test checks the hard cap (`peak_bytes() <= limit`), return to zero, and spill files back to zero, including the cancellation and writer-failure paths. The A1.1 exact-accounting sort and window tests now include the protected workspace bytes. **Not done:** independent allocation-event measurement, RSS, and per-subsystem reconciliation beyond the existing per-kind counters. |
| Ownership and zero-copy | Not extended | The A1.1 probe inventory and its zero-detach and 1.25× checks still pass (in `--all-targets`). The workspace is reported separately (`SpillGate::protected_bytes`, `SequentialSpillRuns::protected_bytes`). **Not done:** completing the A1.1 probe inventory. |
| Rejection and backpressure | Partial | §4.1 coverage for sequential, sort, merge, projection relief and aggregate DISTINCT. **Not done:** top-k candidate funding, join build, radix extension, set and EXCEPT, DBSP finalize, and a zero-allocation-after-refusal audit of every A1.1 singleton path. |
| DISTINCT | **Met** | [DISTINCT](#distinct) |
| Wide rows | Met for DBSP; OLAP preserved | DBSP 1, 4 and 16 KiB rows under the 2 MiB cap, default spine budget. Inserts, updates and deletes are compared exactly with the 256 MiB reference. Each case asserts spill bytes > 0, `spine_compactions` > 0 and peak ≤ cap. The A1.1 4,096 × 16 KiB OLAP scan, join, aggregate and window cases still pass. **Not done:** asserting the snapshot and watermark are unchanged after a refused commit. |
| Index and merge | Mostly met | Paged-index tests: metadata bound as blocks grow, Bloom on and off, exact repeated seeks, reopen without side files, unsorted location paging. Corrupted length, CRC, ordering and truncation are rejected. Two-way merge refill runs alongside output. The A2 pruning, FD, metadata and wide-weight tests pass. **Not done:** orphan checks under injected I/O failure in the index spool, and descending-key and embedded-zero-byte fence cases at paging scale. |
| Async progress | Not started | Deferred |
| Performance | Measured | [Performance](#performance). Top-k is about 4% slower than `ff190ce` at the median, which is within the spread and not explained. |

## DISTINCT

**Harness.** `spill_tests::aggregate_distinct_seeded_stress_under_256_kib_with_two_workers` is `#[ignore]`d.
- Each run covers 24 seeds, set by `FDB_DISTINCT_SEEDS` (default 24) and `FDB_DISTINCT_SEED0` (default `0xA12D15`). Seed `n` is `seed0 + n·0x9E3779B9`.
- Each seed draws the number of groups, a hot-key share, the tag count, the row width and the row count. It loads `events_n` under a 256 KiB, 2-worker database and runs the plain DISTINCT query and the mixed query (`COUNT(*), SUM(v), COUNT(DISTINCT tag), MAX(tag)`), comparing each with a 512 MiB reference.
- On failure it prints the seed parameters and the admission trace.

**Command:**

```bash
for i in $(seq 1 10); do
  FDB_DISTINCT_SEED0=$((0xA12D15 + i*7919)) \
    cargo test --locked --test spill_tests aggregate_distinct_seeded -- --ignored
done
```

**Before the fix** (A1.2.1–A1.2.3 in place), the mixed query failed **3 times** in 11 × 24 seeds:

| Run | Seed | Parameters | Error |
|---|---|---|---|
| First 24-seed run | `0xcfb2e2942` | groups=673, hot=46%, tags=18, width=61, rows=15,638 | requested 263,006 B against 262,144 B |
| Loop iteration 5 | `0x317b7285d` | groups=2,997, hot=15%, tags=14, width=46, rows=13,779 | requested 262,992 B |
| Loop iteration 8 | `0x9e419c01d` | groups=2,821, hot=0%, tags=20, width=29, rows=7,032 | requested 262,482 B |

The failures did not repeat on rerun: the first seed alone then passed 6 of 6 times. They depend on how two workers interleave.

**Root cause, from the full traces of iterations 5 and 8:**
1. Worker 1 holds about 180–260 KB in `hash_agg_local` and `radix_concat`, and is itself repeatedly refused.
2. Meanwhile worker 0 drains its own table, halves its chunk down to one row, and is refused for a ~1.3–1.7 KiB `hash_agg_local` admission with `used` at about 261.5 KB.
3. `consume_distinct_batch` returns the error at that point, because there is nothing left locally to drain.

Nothing in the code guaranteed a draining worker the few KiB it needs for one row while a sibling held the rest. This is the per-worker progress gap that A1.2 §2.4 describes. The last trace events before termination were:

```
#855 Refused/HardLimit label=hash_agg_local worker=0 req=1676 used=262120 limit=262144
#856 Refused/HardLimit label=hash_agg_local worker=0 req=1458 used=261802
#857 Refused/HardLimit label=hash_agg_local worker=0 req=1349 used=261643
```

**Fix:** the per-worker DISTINCT progress credit described in [A1.2.4](#a124--aggregate-distinct-partial).

**Regression test:** `distinct_worker_progresses_on_its_credit_when_a_sibling_holds_all_memory`.
- A sibling claims every free byte before the worker's first batch.
- With the credit, the worker spills and produces exact per-group counts. `FallbackSucceeded` > 0 and peak ≤ cap.
- Without it (the control), the worker fails with `MemoryLimitExceeded`, exactly as in the stress failures.

**After the fix,** the same 10-iteration loop over the same seed ranges passed **10/10** (240 seeds, 480 queries, 66–139 s per iteration). Iterations 5 and 8 include the seeds that failed before. The full `spill_tests` (17) and `dbsp_circuit_tests` (12) suites and the library tests also passed on that tree.

The historical A1.1 incident (`partitioned_hash_aggregate_distinct_and_except_match_in_memory`, run 13 of the A1.1 60-run loop) was not replayed byte for byte. It fits this mechanism: the same 256 KiB cap, two workers, and a single-row refusal after a local drain. **Remaining risk:** the EXCEPT and set paths do not have an equivalent credit (deferred).

## Wide rows

DBSP materialized views at 1, 4 and 16 KiB rows pass under the 2 MiB cap with the default spine budget:
- `materialized_view_under_two_mib_cap_with_default_spine_budget_matches_reference`
- `materialized_view_four_kib_rows_under_two_mib_cap_match_reference`
- `materialized_view_sixteen_kib_rows_under_two_mib_cap_match_reference`

That took two fixes:
1. **Paged run index.** At 16 KiB the fence index of a compaction output outgrew the cap on its own.
2. **Merge refill workspace.** A merge pass could not refill a disk block once its output had claimed the remaining memory.

**Regression found while fixing them.** `dbsp_circuit_tests::f006` (burst commits) failed with `790209/786432`. The mandatory part of `merge_spine_output` was not in the merge lend labels. The fix added it to the labels and moved optional output growth to `try_grow_optional`.

No fixture, spine budget or limit was changed to make a wide case pass.

## Performance

**Harness:** `plans/vectorized_optimizer_dbsp_spine/a1_2_bench/` (`Cargo.toml`, `src/main.rs`, `run.sh`). The A1.1 harness was not kept, so this is a reconstruction from the A1.1 description:

- **SQL fixture:** `fact(id, grp, v, s)` with 400,000 rows, where `s` is a 57-byte string, plus `dim(id, name)` with 1,000 rows. 4 workers, `sync_on_commit = false`.
- **SQL modes:** `mem` uses a 1 GiB cap and `spill` an 8 MiB cap. Each query gets one warm-up and then 5 measured runs.
- **DBSP:** three `REFRESH SYNC` views (group-by, join with `dim`, filter/project) over 40 commits of 2,500 rows. Times are totals for all commits. `dbsp_read` reads every view once afterwards. There are 5 runs, each on a fresh database.
- **Peak:** the `MemoryManager` charge (`last_exec_stats().peak_memory_bytes`, or `memory_manager().peak_bytes()` for DBSP), not RSS.

**Invocation** (per revision; `e9749bf` and `ff190ce` were built from temporary `git worktree`s that have since been removed):

```bash
WORK=/tmp/.../bench plans/vectorized_optimizer_dbsp_spine/a1_2_bench/run.sh <label> <tree> 5
# A subset, e.g. alternating rounds:
FDB_BENCH_ONLY=sql|dbsp|<query> cargo run --release -- <label> <runs>
```

**Deviations from the historical workload:**
- The queries and DBSP views are reconstructions. They are not the A1.1 text.
- The absolute DBSP times (about 23 s in memory, 79 s spilled) are about 2× and 3.5× the A1.1 figures, so this DBSP workload is heavier.
- On this workload, **`e9749bf` cannot complete `spill_dbsp`**. Its commit fails with `MemoryLimitExceeded { requested: 8388664, limit: 8388608 }`, twice in two attempts, and that row has no baseline.
- Admission-operation, copied-byte, wait, index-I/O, merge-pass and seek counters are test-only or absent from the baselines, so they are not compared. Peak and spill bytes are.

### Sequential pass

Each revision ran in turn, with 5 measured runs per workload, showing the median and the (min–max) range. `final` is the tree after the last code fix. Times are in ms; peak and spilled sizes are in MiB.

| Workload | `e9749bf` | `ff190ce` | final | Δ vs `e9749bf` | Δ vs `ff190ce` | Peak e / ff / final | Spilled e / ff / final |
|---|---:|---:|---:|---:|---:|---:|---:|
| `mem_dbsp` | 23534.8 (23280–23562) | 22455.6 (22336–23868) | 22687.4 (22623–22697) | −4% | +1% | 16.86 / 16.86 / 16.86 | |
| `mem_dbsp_read` | 43.5 (42–44) | 42.2 (41–45) | 43.0 (42–47) | −1% | +2% | 1.11 / 1.11 / 1.11 | 0 / 0 / 0 |
| `mem_group_many` | 96.3 (84–110) | 90.6 (84–93) | 95.6 (86–103) | −1% | +6% | 65.82 / 55.51 / 62.40 | 0 / 0 / 0 |
| `mem_join_agg` | 50.0 (49–50) | 50.7 (50–57) | 55.1 (53–65) | +10% | +9% | 0.94 / 1.56 / 1.56 | 0 / 0 / 0 |
| `mem_project_join` | 30.4 (30–36) | 30.1 (30–31) | 31.4 (31–32) | +3% | +4% | 0.09 / 0.12 / 0.12 | 0 / 0 / 0 |
| `mem_scan_agg` | 27.8 (28–33) | 28.6 (28–29) | 32.0 (31–33) | +15% | +12% | 0.00 / 0.00 / 0.07 | 0 / 0 / 0 |
| `mem_scan_filter` | 27.8 (28–29) | 28.7 (28–29) | 31.6 (31–33) | +14% | +10% | 0.00 / 0.00 / 0.06 | 0 / 0 / 0 |
| `mem_sort_full` | 667.0 (644–691) | 254.3 (250–328) | 277.3 (275–279) | −58% | +9% | 152.93 / 151.55 / 151.55 | 60.3 / 0 / 0 |
| `mem_topk` | 94.1 (91–103) | 97.1 (95–101) | 98.1 (96–102) | +4% | +1% | 3.10 / 3.53 / 3.40 | 0 / 0 / 0 |
| `mem_window` | 290.0 (288–339) | 302.7 (298–386) | 296.3 (292–341) | +2% | −2% | 82.43 / 82.43 / 82.43 | 0 / 0 / 0 |
| `spill_dbsp` | fails | 78939.4 (77369–80062) | 78880.7 (78817–79092) | — | −0% | — / 7.78 / 7.78 | |
| `spill_dbsp_read` | fails | 44.4 (44–48) | 44.0 (43–45) | — | −1% | — / 0.85 / 0.85 | — / 0 / 0 |
| `spill_group_many` | 239.9 (234–249) | 262.6 (258–281) | 279.1 (267–285) | +16% | +6% | 7.68 / 7.99 / 8.00 | 11.2 / 12.2 / 12.2 |
| `spill_join_agg` | 48.7 (48–50) | 47.8 (42–51) | 59.0 (52–59) | +21% | +23% | 0.94 / 1.56 / 1.56 | 0 / 0 / 0 |
| `spill_project_join` | 30.2 (30–30) | 30.2 (30–34) | 31.7 (30–36) | +5% | +5% | 0.09 / 0.12 / 0.12 | 0 / 0 / 0 |
| `spill_scan_agg` | 28.7 (28–34) | 28.8 (29–29) | 28.9 (29–30) | +1% | +0% | 0.00 / 0.00 / 0.07 | 0 / 0 / 0 |
| `spill_scan_filter` | 29.1 (28–29) | 29.9 (29–32) | 29.1 (29–30) | +0% | −3% | 0.00 / 0.00 / 0.06 | 0 / 0 / 0 |
| `spill_sort_full` | 1900.0 (1898–1925) | 1946.9 (1887–2300) | 1852.5 (1830–1865) | −3% | −5% | 7.35 / 7.76 / 7.47 | 295.4 / 295.4 / 295.9 |
| `spill_topk` | 90.6 (88–92) | 98.6 (91–102) | 88.1 (87–97) | −3% | −11% | 3.73 / 3.20 / 4.73 | 0 / 0 / 0 |
| `spill_window` | 531.7 (527–543) | 531.6 (520–566) | 528.7 (516–552) | −1% | −1% | 7.83 / 7.90 / 8.00 | 47.4 / 47.4 / 47.4 |

In a single pass, the short queries (30–60 ms) move by ±10–20% between separate process runs of the same revision. For example, `mem_scan_filter` here is +10% against `ff190ce`, but −1% and +3% in the alternating rounds below. A single pass is therefore not enough to call a regression on the short queries.

### Alternating rounds

The revisions alternated within one session: `final`, then `ff190ce`, twice, each time with 5 runs per query, giving 10 runs per revision. The table shows the median ± population standard deviation in ms. `final` is after the last fix. The `e9749bf` column comes from an earlier alternating session against the same `ff190ce` build.

| Workload | `e9749bf` | `ff190ce` | final | Δ vs `ff190ce` |
|---|---:|---:|---:|---:|
| `mem_group_many` | 89.6 ± 5.8 | 92.9 ± 8.2 | 89.4 ± 6.0 | −4% |
| `mem_join_agg` | 48.8 ± 2.3 | 48.7 ± 2.5 | 52.6 ± 5.5 | +8% |
| `mem_project_join` | 30.4 ± 1.9 | 30.4 ± 1.2 | 29.9 ± 2.0 | −2% |
| `mem_scan_agg` | 28.8 ± 0.5 | 29.0 ± 1.6 | 28.8 ± 0.5 | −1% |
| `mem_scan_filter` | 29.5 ± 2.2 | 29.1 ± 0.3 | 29.9 ± 2.0 | +3% |
| `mem_sort_full` | 667.8 ± 13.7 | 260.0 ± 11.7 | 270.8 ± 5.6 | +4% |
| `mem_topk` | 91.6 ± 8.0 | 93.5 ± 5.5 | 99.2 ± 6.3 | +6% |
| `mem_window` | 295.1 ± 16.5 | 313.9 ± 13.4 | 320.1 ± 12.8 | +2% |
| `spill_group_many` | 243.9 ± 17.7 | 277.0 ± 27.7 | 273.6 ± 16.2 | −1% |
| `spill_join_agg` | 49.1 ± 5.1 | 53.0 ± 2.1 | 50.5 ± 4.3 | −5% |
| `spill_project_join` | 30.0 ± 0.4 | 30.5 ± 0.6 | 29.8 ± 1.1 | −2% |
| `spill_scan_agg` | 28.8 ± 2.0 | 33.4 ± 2.7 | 29.0 ± 1.1 | −13% |
| `spill_scan_filter` | 29.1 ± 1.8 | 29.1 ± 0.3 | 29.1 ± 0.7 | +0% |
| `spill_sort_full` | 1904.0 ± 26.8 | 1945.8 ± 22.1 | 1945.1 ± 32.6 | −0% |
| `spill_topk` | 101.4 ± 5.2 | 93.8 ± 5.2 | 105.8 ± 5.9 | +13% |
| `spill_window` | 521.6 ± 31.6 | 540.7 ± 11.8 | 534.8 ± 21.9 | −1% |

The same alternation **before the row-sizing fix** measured `mem_sort_full` at +13% and `spill_window` at +9%. Those were the two consistent regressions, and the fix removed them.

**Top-k, focused.** Top-k was then measured on its own: 3 alternating rounds of 20 runs per revision, 60 runs each, in ms.

| Workload | `e9749bf` median (p25–p75) | `ff190ce` | final |
|---|---:|---:|---:|
| `mem_topk` | 93.7 (89.8–99.4) | 92.3 (90.1–96.3) | 95.5 (91.8–101.6) |
| `spill_topk` | 94.0 (90.6–99.8) | 93.5 (89.4–96.9) | 97.8 (93.1–102.8) |

Top-k is about 3.5–4.5% slower than `ff190ce` at the median, with overlapping quartiles. The A1.2 changes on the top-k path run once per query (at finalize and in the output spool's first funding), not per batch. The cost probably sits in the per-batch scan, projection and stage-queue path:
- admission scopes;
- the stage queue funding and releasing its workspace whenever it oscillates between one and two batches.

`perf` is unavailable without changing `perf_event_paranoid`, which is a system-configuration change and was not made. This is **open, not explained**.

**Notes:**
- `mem_sort_full` keeps the A1.1 gain over `e9749bf` (−58%). That build spills 60 MiB under a 1 GiB cap.
- Small peak increases in `final` (for example `scan_*` at 0.06–0.07 MiB, and `spill_topk`) are the protected workspaces of the output spool and the sort or top-k gate. They are now charged before the data they protect.
- `spill_dbsp` is unchanged against `ff190ce` (−0%), with identical peak.

## Sign-off commands

All of these ran on the final tree, from the snapshot copy described in [Revision and environment](#revision-and-environment). After the loop, a recursive diff confirmed the snapshot matched the working tree in every file except this results file.

| Command | Result |
|---|---|
| `cargo fmt --all -- --check` | Exit 1, only on the seven files already unformatted at `acb563c` and untouched here: `src/bin/pax-inspect.rs`, `tests/{mvcc,pax_page,recovery,vectorized_scan}_tests.rs`, `tests/zz_ir_probe.rs`, `tests/zz_recursion.rs`. Every file this work touches is clean (`rustfmt --edition 2024` per file). |
| `cargo build --locked` | Pass |
| `cargo clippy --locked --all-targets` | No errors. 36 warnings, the same count as before the A1.2 changes, none in code this work introduced. |
| `cargo test --locked --all-targets` | 26 suites, 790 passed, 0 failed, 1 ignored (the opt-in DISTINCT stress test, run separately; see [DISTINCT](#distinct)) |
| `cargo test --locked --release --test concurrency_tests` | 8 passed |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --test cdc_tests` | 28 passed |
| 5 × (`spill_tests` + `dbsp_circuit_tests`, `--test-threads=8`) | 5/5 rounds pass. `spill_tests` 162–187 s per round, `dbsp_circuit_tests` about 62 s. |
| 60 × loaded `spill_tests --test-threads=8` | **60/60 consecutive passes**, 17 tests each, 152–198 s per run, 2026-12-16 01:38–04:28. Scratch `/tmp` before the loop: 6.6 GiB free of 7.9 GiB. |

## Failed attempts and fixes during A1.2

| Symptom | Cause | Fix |
|---|---|---|
| Paged-index CRC-damage test accepted a damaged index | Entries were parsed before the CRC was verified | Verify the CRC over the whole index first (`IndexStream::checksum_rest`), then `restart` and parse |
| Unsorted paged runs built anchors | Anchors were offered for every run | Anchors only for sorted runs |
| Reopen paged small indexes or kept large ones resident | The decision used the on-disk byte count | Decide from the resident-size estimate |
| 4-worker tight sort test, `MemoryLimitExceeded 266567/271815` | A 12× row workspace per sort gate | Measured coefficients `3 × row + 8 × key`, and wait on the write gate before refusing |
| `dbsp_circuit_tests::f006`, `790209/786432` | The mandatory `merge_spine_output` growth was not lendable | Add it to the merge lend labels; optional output growth uses `try_grow_optional` |
| DISTINCT stress, 3 of 264 seed runs | No per-worker progress guarantee | Per-worker DISTINCT progress credit |
| `mem_sort_full` +13%, `spill_window` +9% against `ff190ce` | Per-row, per-column downcasts while sizing workspaces | One-pass sizing helpers |

## Deferred items

Owners are the workstreams responsible for the code each item changes, not individuals. [A1.3](architecture_review_plan_A1.3.md) is the follow-up milestone for the remaining A1.2 admission and progress work. A3 and Tier 2 follow the main plan.

| Item | Plan step | Current behaviour | Owner (workstream) | Milestone |
|---|---|---|---|---|
| Cross-worker relief instead of the bounded waits in `ProjectOp::grow_after_releases` and the sort direct-flush input (`DIRECT_FLUSH_RELEASE_WAITS`) | §2.4, A1.2.2, A1.2.3 | Local relief first, then up to 50 × 20 ms waiting for releases | Pipeline scheduling (`src/exec/pipeline/scheduler.rs`, `pressure.rs`, `sort.rs`) | A1.3 |
| Top-k candidate funding | A1.2.3 | Candidates are admitted against the hard limit. The spill switch and finalize are drained. | Pipeline operators: sort and top-k (`src/exec/pipeline/sort.rs`) | A1.3 |
| Hash-join build and probe funding, and radix extension (`push_partition_batch`, recursive repartition) | A1.2.3 | A1.1 ceilings and staged-build spill. Trace scopes only. | Pipeline operators: join, with the spill layer for radix (`src/exec/pipeline/join.rs`, `src/exec/spill/hash_part.rs`) | A1.3 |
| Fan-in selection under a workspace for `reduce_sorted_runs` and the raw sort merges | A1.2.3 | Fan-in from `available_bytes() / 2` | Spill layer: merge (`src/exec/spill/merge.rs`) | A1.3 |
| Set and EXCEPT pre-admission, and an equivalent credit for them | A1.2.4 | A1.1 behaviour | Pipeline operators: aggregate and set (`src/exec/pipeline/agg.rs`) | A1.3 |
| DBSP finalize and mutation funding beyond the merge refill | A1.2.4 | A1.1 behaviour, plus the merge refill workspace | DBSP incremental views (`src/dbsp/`, `src/exec/spill/spine.rs`) | A1.3 |
| Async progress gate (first frame, lookahead, concat, subscriber changes) | §4.2 | Not started | DBSP incremental views (`src/dbsp/`) | A3 |
| Paged location directory for very large block counts (the 24-byte location per block stays resident), and descriptor bounding | A1.2.5, Tier 2 | Linear in block count | Spill layer: run files (`src/exec/spill/run_file.rs`, `run_index.rs`) | Tier 2, after A3 |
| §4.1 item 4 matrix (ownership kinds, 0.75 and 1.0 ratios, 128 KiB) and item 5 failure injection beyond the sort flush | §4.1 | Partial (see the §4.1 table) | Each operator's workstream above, as part of its A1.3 item | A1.3 |
| Top-k ~4% slower than `ff190ce` | §4.2 Performance | Unexplained | Pipeline operators: sort and top-k, with a profiler | A1.3 |

## Remaining risks

- **Operators without a protected workspace** (join build, top-k candidates, set and EXCEPT, the radix extension, DBSP finalize) can still fail with `MemoryLimitExceeded` when concurrent workers hold memory near the cap. This is the class of failure the A1.1 60-run loop found. It did not recur in the 60 loaded runs here, but those paths have no structural guarantee yet.
- **The two remaining bounded waits** can time out and fail a query under sustained cross-worker pressure. They cannot hang.
- **`pressure.rs` uses one `unsafe` lifetime erasure** for the per-thread relief hook. Its invariants are documented at the block: the hook is installed for the scope of `with_relief`, a guard restores it on unwind, and a re-entrant call sees no hook. A unit test covers scope, re-entrancy and restoration after a panic.
- **Paged-index reopen** trusts a CRC-verified index to be internally consistent. Ordering and lengths are checked as well, and the corruption tests cover truncation, CRC, ordering and length damage.

## Cleanup

- The baseline worktrees (`fdb-wt-e9749bf`, `fdb-wt-ff190ce`) were removed after measurement.
- The snapshot copy used for the long gates was deleted afterwards.
- Benchmark databases lived under the session scratch directory.
