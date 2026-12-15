# A1.1 Leftovers (Steps 4E–6): Verification Results

Results for [`architecture_review_plan_A1.1_leftovers.md`](architecture_review_plan_A1.1_leftovers.md), recorded against working tree based on `acb563c`. Nothing here is committed yet.

## Status

| Step | State |
|---|---|
| 4E join (`ExecBatch` joins, `StagedBatch` build, output ownership, byte-bounded probes) | Done |
| 4F scheduler queue (charged, byte-capped, spill overflow) and shim deletion | Done |
| 5A–5C DBSP (`SpineFactory::op_context`, bounded expander/consolidator, `Values` rows, `eval_stateless_batch`, payload scans, F-006 in join/agg/window/distinct/topk) | Done |
| 6A probes | Partly done (see the table below) |
| 6B docs and API check | Done |
| 6C sign-off commands | All pass except the 60-run stress loop, which was stopped early with one failure still unexplained (see [Stress testing](#stress-testing)) |

## 6A probe results

✓ = implemented and passing. ✗ = not implemented in this pass.

| Probe | Item | Result | Test |
|---|---|---|---|
| 1 Allocation accounting | (a) aliased buffers counted once | ✓ Charge covers the independent backing total, plus at most per-array bookkeeping | `exec::batch::tests::live_allocation_report_deduplicates_aliased_buffers` |
| | (b) pre-admitted slack tracked apart from live allocations | ✗ | |
| | (c)(i) DBSP join singleton tile: zero allocations after refusal | ✓ | `dbsp::ops::join::tests::dbsp_join_tile_refused_singleton_allocates_nothing` |
| | (c)(ii) wide DBSP `MAX` transition | ✗ (code path fixed in 5C, no allocation probe) | |
| | (c)(iii) long DBSP window prefix | ✗ (code path fixed in 5C, no allocation probe) | |
| | (c)(iv) weight-2 `PositiveWeightExpander` row | ✓ | `dbsp::ops::tests::positive_weight_expander_refused_singleton_allocates_nothing` |
| | (c)(v) oversized spine singleton | ✓ after a fix: `BatchRowSizer` allocated a `Vec` before admission | `exec::spill::spine::tests::oversized_spine_singleton_refusal_allocates_nothing_and_leaves_spine_unchanged` |
| | (d) peak within cap, `used_bytes() == 0` after cleanup | ✓ (asserted in the tests above and the probes below) | |
| 2 Ownership and handoff | (a) slice/filter/take/project/negate chains across types | ✗ | |
| | (b) two foreign `MemoryManager`s | ✗ | |
| | (c) several `SpoolSource` readers, varied drop orders | ✗ | |
| | (d)(i) raw merge paused before gather | ✓ | `exec::spill::merge::tests::raw_merge_paused_before_gather_keeps_source_blocks_charged` |
| | (d)(ii) held spilled `Single` join output | ✗ | |
| | (d)(iii) hash agg spill paused before conversion | ✓ | `exec::pipeline::agg::tests::grouped_spill_converts_group_ranges_when_whole_table_is_refused` |
| | (d)(iv) spine retry with a wide `BinaryView` row | ✓ | oversized spine test above |
| 3 Zero-copy and keys | (a) no copies when staging | ✓ at unit level (sort staging); counters are per-thread, so not through `SqlSession` workers | `exec::pipeline::sort::tests::all_retaining_sinks_absorb_sole_owner_charged_batches_zero_copy_without_double_count` |
| | (b), (d), (e), (g), (i) | ✗ | |
| | (c) seven retaining sinks | Pointer identity only (existing test); no `SpilledRuns` feed | same sort test |
| | (f) payload-only scans build no keys | ✓ for the scan the stateless evaluators use, with a keyed positive control | `dbsp::circuit::tests::stateless_snapshot_eval_scans_payload_without_building_keys` |
| | (h) `F-015` `VALUES` rows after init | ✓ | `explain_dbsp_keeps_values_row_count_after_initialization` (dbsp_circuit_tests) |
| 4 Bounded execution | (a) 4,096 × 16 KiB rows under 2 MiB: scan, hash join, hash agg, window | ✓ (15/15 loop) after two fixes, below | `sixteen_kib_rows_under_two_mib_cap_match_reference_across_operators` (spill_tests) |
| | (a) DBSP materialized view | ✓ at 1 KiB rows; **fails at ≥ 4 KiB rows, open issue below** | `materialized_view_under_two_mib_cap_with_default_spine_budget_matches_reference` (spill_tests) |
| | (b) `target_batch_bytes` 16,383 rejected | ✓ (existing test in `src/exec/mod.rs`) | |
| | (c) skewed rows, weighted coalescer, widening projection, `UNION ALL` | ✗ | |
| | (d) stage queue bounded, released on early drop | ✓ (unit) | `exec::pipeline::scheduler::tests::stage_output_queue_spills_overflow_in_order_and_cleans_up` |
| | (e) refused singleton leaves no partial state | ✓ partly (expander, join tile, spine snapshot unchanged) | |
| 5 Async progress | extend the existing `db.rs` tests | ✗ not extended | |
| 6 Performance | see below | ✓ | |

Other regression tests added: `hash_join_probe_outputs_are_byte_bounded_and_charged`, `hash_join_build_workers_share_staging_below_trigger`, `linear_eval_falls_back_when_step_exceeds_optimistic_budget`.

## Defects found by the probes and fixed

1. **`BatchRowSizer` allocated before admission.** It collected byte-view columns into a `Vec`, so the oversized-spine refusal path allocated 96 bytes after the retry began (`F-008` says zero). Views are now held inline for up to 8 columns.
2. **Hash aggregate could not convert its own table (regression from strict `F-009` charging).** One input batch could grow a worker's table by ~1 MiB (MIN and MAX each copy a 16 KiB string) before the spill check, leaving no headroom to convert it. `e9749bf` passed only because conversion borrowed uncharged memory. Ordinary aggregation now runs in byte-bounded slices (`chunk_budget_bytes(32)`), which at default limits is the 4 MiB batch target, so normal batches are not split.
3. **`ProjectOp` failed after computing its output.** Admission counted only computed columns. For an uncharged input, the passthrough columns are charged as whole retained buffers, so `resize(actual)` failed after the projection was built. Admission now includes that fixed passthrough part. A refused single row waits briefly (up to 50 × 20 ms) for other workers' spills to release memory before failing. Without this, `GROUP BY id % 50000` with `MAX(s)` under an 8 MiB cap failed where `e9749bf` succeeded.
4. **A CTE spool could not flush once staging filled the limit.** Found by the stress loop: `external_window_and_spilled_multi_consumer_cte_match_in_memory` failed 4 of 20 runs. Workers stage charged batches up to the hard limit, and the spool needs fresh memory to flush them: a 768-byte slice charge per block, encode scratch, and the new run's fixed charge. With every byte held by staged batches, the first block write was refused. The handoff has the same structure at `acb563c`. `SpoolBuffer` now admits a write workspace when a worker sends its first batch, before anything is staged: one encoded block, capped at 64 KiB, plus slice and run overhead. Every flush borrows it, and sealing releases it. Afterwards the test passed 40/40. Regression test: `exec::pipeline::spool::tests::cte_spool_flushes_staged_batches_when_memory_is_full`, whose control run without the workspace must fail.
5. **Hash-join build staging raced into spill headroom (from my Step 4E change).** Found by the stress loop: `grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory` failed 2 of 24 runs under its 128 KiB cap. `StagedBatch::prepare` admits up to the hard limit and reports `ShouldSpill` only afterwards. One worker could therefore admit a batch just as another started spilling, leaving about 111 KB staged against the 96 KB trigger. The 8 radix partition writers' fixed charge (17.8 KB) then used up the rest. `MemoryReservation` now has an admission ceiling, `with_admission_ceiling`, checked in the same compare-and-swap as the hard limit and inherited by siblings. The build template's ceiling is the spill trigger, so a batch that doesn't fit takes the spill-before-admit path while still owned upstream. Finalize moves the staged charges into a `hash_join_table` reservation without a ceiling, so in-memory tables can still use the whole limit. Afterwards the test passed 40/40. Regression test: `exec::spill::memory::tests::admission_ceiling_is_inherited_atomic_and_leaves_headroom_to_others`, in which 8 threads race admissions and reach the ceiling exactly. Other staging sinks still admit up to the hard limit (see open issues).
6. **External sort's direct flush ran out of scratch (regression from strict `F-005` charging).** Found by the stress loop. With 8 concurrent copies, `external_sort_and_large_topk_match_in_memory_byte_for_byte` failed 7 of 96 runs here and 0 of 96 at `acb563c`, mostly on `ORDER BY … LIMIT 2500 OFFSET 300`. When a batch couldn't be held together with its flush headroom, `acb563c` flushed it without charging it. A1.1 charges it strictly, as the plan requires. Another worker's staged top-k candidates (165 KB) plus the charged 85 KB batch then filled the 256 KiB cap, and the flush's 84-byte index scratch was refused. The direct flush now reserves the batch plus `sort_single_row_flush_headroom` together, the same estimate `acb563c` used. That is enough because the flush halves its input on refusal, down to single rows. The headroom is returned just before the flush starts. When the reservation is refused, the worker yields the write gate and waits up to 50 × 20 ms for other workers to spill (unbounded while one holds a charged pending batch, as before), then fails. The batch stays fully charged throughout. Afterwards it failed 0 of 96 runs.

Fixes 3, 4 and 6 add bounded waits or pre-admitted workspaces where a stateless operator or flush could not otherwise make progress. Fixes 2, 3, 5 and 6 come from charging memory that `e9749bf` or `acb563c` left uncharged. Fix 4 handles a race whose structure also exists at `acb563c`, but whether it fails there was not measured.

## Open issues

### Unreproduced `DISTINCT` aggregate failure

Stress run 13 of the third round failed in `partitioned_hash_aggregate_distinct_and_except_match_in_memory`: `SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag) FROM events GROUP BY grp` exceeded its 256 KiB cap by 90 bytes. It did not reproduce in any of these:
- 60 solo runs
- 120 runs as 8 concurrent copies
- 18 full `spill_tests` runs in pairs (a 2 MiB-cap test and the 16 KiB-row test were skipped to stay within the `/tmp` quota)

Those pairs did find fix 6. The failure happened before fix 6 and has no backtrace, so its cause is unknown. By its size it is probably another flush or scratch admission meeting staging that filled the cap, the same class as fixes 4–6.

### Staging still admits up to the hard limit in most sinks

`StagedBatch::prepare` admits up to the hard limit and reports `ShouldSpill` only afterwards. Only the hash-join build template has an admission ceiling at the spill trigger. Sort, top-k, aggregation, window, distinct and the CTE spool can still race past the trigger, leaving their spill writers to rely on bounded waits or pre-admitted workspaces. Giving every staging template the ceiling would close this class of failure. The top-k template is resized with `?` on hot paths, so a ceiling there needs a spill fallback first.

### Narrow window in the sort direct flush

Fix 6 returns the flush headroom just before the flush starts, so another worker could take it in that instant. Closing it would mean lending a reserved workspace to every allocation in `flush_sorted_run` (keys, row indices, gather blocks, encoding, the run index).

### Wide-key fence index during spine writes

A DBSP view whose spine keys on wide rows (`SpineKeySpec::FullRow` with ≥ 4 KiB rows) fails under a 2 MiB cap. This fails at `acb563c` too. A sorted `RunFileWriter` keeps full min/max fence keys for every block until `finish` and only then samples them (`compact_sorted_index`). With FullRow keys over wide rows and 64–256 KiB blocks, that index approaches the data size. At a refusal it held 777 KB beside 1.38 MiB of in-memory runs, and 1.32 MiB at 16 KiB rows.

Capping each spine's budget at `memory_limit_bytes / 4` hid the symptom but slowed the 8 MiB DBSP benchmark by ~50%. Half and a third of the limit did not hide it, so the cap was dropped. The fix belongs with the unified `RunIndex` work: sample fences incrementally while writing.

## 6B docs and API

- No public identifier was removed. `SpineSnapshot::first_positive_under_prefix` now returns `(ExecBatch, usize)`.
- New public items: `MIN_TARGET_BATCH_BYTES`, `OpContext` (with `chunk_budget_bytes`, `reserve_spine`, `reserve_olap`, …), `LinearEvalOutcome`, `next_payload_batch` on the scan iterators, and `SpineFactory::with_target_batch_bytes`.
- The deleted crate-internal shims (`try_stage_into`, `StageOutcome`, `unstage_for_spill`, `attach_batch_charges`) were added to `FORBIDDEN_IDENTIFIERS`.
- `docs/CONFIGURATION.md` and `docs/EXECUTION.md` no longer describe `spine_mem_budget_bytes` as unused or reserved.

## Performance vs `e9749bf`

Release build, identical harness in both trees, 4 workers, 400,000 rows (`id`, `grp`, `v`, 57-byte string), 1,000-row dimension table. Each query ran 5 times; the table shows the median. "Spill" runs use an 8 MiB cap, "mem" runs 1 GiB. DBSP runs: 40 commits of 2,500 rows into three views (group-by, join, filter/project). DBSP times are totals for all commits.

| Workload | `e9749bf` ms | A1.1 ms | Δ | Peak MB before | Peak MB after | Spilled MB before | Spilled MB after |
|---|---:|---:|---:|---:|---:|---:|---:|
| `dbsp_mem` | 10959.1 | 10340.4 | -6% | 14.99 | 14.99 | | |
| `dbsp_mem_read` | 28.0 | 26.2 | -6% | 0.87 | 0.87 | 0.0 | 0.0 |
| `dbsp_spill` | 21379.9 | 22719.7 | +6% | 7.49 | 7.58 | | |
| `dbsp_spill_read` | 30.4 | 28.7 | -5% | 0.80 | 0.80 | 0.0 | 0.0 |
| `mem_scan_filter` | 35.9 | 37.4 | +4% | 0.00 | 0.00 | 0.0 | 0.0 |
| `mem_scan_agg` | 37.7 | 41.5 | +10% | 0.00 | 0.00 | 0.0 | 0.0 |
| `mem_sort_full` | 783.8 | 289.3 | -63% | 159.36 | 158.80 | 42.8 | 0.0 |
| `mem_topk` | 97.6 | 105.8 | +8% | 0.98 | 0.98 | 0.0 | 0.0 |
| `mem_join_agg` | 74.3 | 59.2 | -20% | 2.06 | 2.72 | 0.0 | 0.0 |
| `mem_project_join` | 44.4 | 44.8 | +1% | 0.10 | 0.33 | 0.0 | 0.0 |
| `mem_window` | 260.5 | 225.5 | -13% | 84.06 | 84.06 | 0.0 | 0.0 |
| `mem_group_many` | 95.4 | 95.3 | -0% | 37.22 | 49.87 | 0.0 | 0.0 |
| `spill_scan_filter` | 41.2 | 43.1 | +5% | 0.00 | 0.00 | 0.0 | 0.0 |
| `spill_scan_agg` | 50.6 | 47.5 | -6% | 0.00 | 0.00 | 0.0 | 0.0 |
| `spill_sort_full` | 1231.9 | 1223.4 | -1% | 6.84 | 7.14 | 171.3 | 171.3 |
| `spill_topk` | 92.9 | 103.8 | +12% | 1.10 | 0.98 | 0.0 | 0.0 |
| `spill_join_agg` | 59.6 | 62.9 | +5% | 2.06 | 2.56 | 0.0 | 0.0 |
| `spill_project_join` | 41.0 | 41.5 | +1% | 0.10 | 0.21 | 0.0 | 0.0 |
| `spill_window` | 545.6 | 571.2 | +5% | 8.08 | 8.34 | 49.7 | 49.7 |
| `spill_group_many` | 349.9 | 388.9 | +11% | 7.99 | 8.39 | 30.8 | 30.8 |

Two more alternating runs of the flagged rows (base / A1.1): `mem_topk` 88.3, 86.7 / 95.2, 94.7; `spill_topk` 87.8, 94.1 / 95.5, 111.7; `spill_group_many` 353.0, 362.3 / 395.6, 401.5; `mem_scan_agg` 39.1, 42.0 / 45.1, 43.2.

Notes:

- "Peak" is the `MemoryManager` charge, not RSS. A1.1 charges memory that `e9749bf` left uncharged (computed projection columns, passthrough buffers, aggregation workspace), so higher peaks there reflect accounting more than extra allocation.
- `mem_sort_full` no longer spills 42.8 MB under a 1 GiB cap, which makes it 63% faster.
- Top-k is consistently 8–12% slower and `scan_agg` up to ~10%. The top-k consume path changed only from the shim to `StagedBatch`, so the cost likely sits upstream in the scan, but `perf` is unavailable here (`perf_event_paranoid = 4`) and it is not yet explained.
- `spill_group_many` (+11%) now charges its projection and aggregation memory, and slices input near the cap. `e9749bf` reached the same peak by overshooting uncharged.
- The baseline worktree `/tmp/fdb_e9749bf_perf` was removed after recording.
- These numbers were recorded before fixes 4–6. Those add a pre-admitted write workspace to CTE spools, a ceiling to hash-join build staging, and headroom to the sort direct flush. They should affect only runs near the cap, but the benchmark was not rerun after them.

Reservation-operation and copied-byte counters are test-only (`#[cfg(test)]`) and absent from `e9749bf`, so they are not compared here.

## Deviations from the plan

- **Hash-join build staging is shared across workers** (`StagedBuild` in `HashJoinState`) instead of per-worker. A spill releases every worker's staged batches at once, and a batch that would cross the trigger is spilled before it is admitted.
- **Nested-loop join pre-admits its output** rather than admitting after the tile is built.
- **Hash aggregation slices ordinary input** by `chunk_budget_bytes(32)` (fix 2).
- **`BatchRowSizer` holds up to 8 view columns inline** (fix 1).
- **Test copy and key counters are thread-local** (`TEST_TOTAL_COPY_COUNT`, `TEST_COPIED_BYTES`, `TEST_SCAN_OUTPUT_KEYS_BUILT`). Global counters made the probes flaky under parallel tests. As a result, probes that go through `SqlSession` worker threads cannot read them.
- **The DBSP optimistic stateless-evaluation budget is the spine budget.** `DeltaConsolidator` has no cancellation flag of its own.
- **New memory primitives:**
  - `MemoryReservation::with_admission_ceiling` (fix 5).
  - `SpoolBuffer::reserve_write_workspace` (fix 4).
  - Bounded `wait_for_release` loops in `ProjectOp` and the sort direct flush (fixes 3 and 6).

## Stress testing

Each stress round runs the 5× parallel gate, then up to 60 runs of `spill_tests --test-threads=8`, stopping at the first failure.

| Round | Parallel gate (5× `spill_tests` + `dbsp_circuit_tests`) | 60-run loop | Failure | Outcome |
|---|---|---|---|---|
| 1 | 5/5 pass | Failed at run 1 | `external_window_and_spilled_multi_consumer_cte_match_in_memory` | Fix 4 |
| 2 | 5/5 pass | Failed at run 1 | `grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory` | Fix 5 |
| 3 | 5/5 pass | Failed at run 13 (12 passed) | `partitioned_hash_aggregate_distinct_and_except_match_in_memory` | Not reproduced; the hunt found fix 6 |
| — | — | Targeted loop after fix 6: 18 suite runs in pairs, all pass | — | Stopped at the user's request before the full 60-run loop was repeated |

The 60-run gate has not passed in full. Every failure it found came from memory near the cap under concurrent workers, and none from wrong results.

## Sign-off commands

| Command | Result |
|---|---|
| `cargo fmt --all -- --check` | Clean for every file this work touches. Seven files untouched by this work were already unformatted at `acb563c`: `src/bin/pax-inspect.rs`, `tests/{mvcc,pax_page,recovery,vectorized_scan}_tests.rs`, `tests/zz_ir_probe.rs`, `tests/zz_recursion.rs`. |
| `cargo build --locked` | Pass |
| `cargo clippy --locked --all-targets` | No errors. Same warnings as `acb563c` (compared with `--message-format=short`); two existing `large_enum_variant` warnings report larger sizes (a reservation is 8 bytes larger) |
| `cargo test --locked --all-targets` | 26/26 suites, 765 tests pass (final tree, after fix 6) |
| `cargo test --locked --release --test concurrency_tests` | 8 pass |
| `cargo test --locked --test docs_tests` | Pass |
| `cargo test --locked --test cdc_tests` | 28 pass |
| 5× `spill_tests` + `dbsp_circuit_tests` at `--test-threads=8` | Pass in all three rounds (before fix 6; not rerun after it) |
| 60× `spill_tests` at `--test-threads=8` | **Not completed.** Longest clean streak was 12 runs, then one unexplained failure. Stopped early (see [Stress testing](#stress-testing)) |
