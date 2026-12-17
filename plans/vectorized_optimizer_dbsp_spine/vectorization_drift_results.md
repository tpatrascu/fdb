# Vectorization workstream results

[Implementation plan](vectorization_drift_plan.md) · [Architecture review](architecture_review_plan.md)

## Status on 2026-12-17 (V5 continuation)

**Every V5 production check passes on the final revision, but V is not signed off.** The seeded DISTINCT/EXCEPT sweep is not reliably green. It fails intermittently at `cb99a76` as well, in an A1.3 path this work did not change. That failure is [section 1d](#1d-pre-existing-nondeterministic-distinct-progress-refusal-not-fixed-here), and it should be fixed before V is closed or A3 resumes.

- **Wide materialized views.** The three failures were root-caused, reproduced against the old estimate and fixed (sections [1](#1-wide-view-failures--root-cause-confirmed-and-fixed) and [1a](#1a-v5-matrix-additions-and-one-further-defect)).
- **Found during V5 and fixed.** A repeated view projection lost its alias in the range branch. SQL filters charged fresh source output a second time, which broke the seeded sweep (section [1b](#1b-seeded-distinctexcept-regression--found-by-the-v5-sweep-and-fixed)). Leaf extraction searched the selection for every slot; that fix is neutral in timing (section [1c](#1c-leaf-extraction-mask-benchmark-follow-up)).
- **Verification.** Build, Clippy, docs, CDC, all-targets, release concurrency, formatting and diff checks pass (section [2](#2-final-revision-verification)). Five rounds of the spill and circuit suites pass.
- **Timings.** After 21-sample confirmation, no median slowdown above 5% remains. The typed Int64 joins and the selective wide filters are faster (section [3](#3-paired-release-timings)).

The work is uncommitted on `719ca6a` in `/home/gigid/dev/fdb`. Preserve the working tree, including four untracked files: this report and `src/exec/{profile,selection,keys}.rs`. A plain `git diff` omits those files. No persistent format, public tuning option or dependency change was made.

### Where to continue

| Area | Changes in the working tree |
|---|---|
| Measurement | [profile.rs](../../src/exec/profile.rs) contains thread-local test controls, allocation span comparisons and production SQL fixtures. Hooks in batch, expression, scan, PAX, join, SQL conversion, memory and workspace code track copies, dispatch and charges. The counters observe the calling worker. They do not aggregate arbitrary parallel queries. |
| Selection | [selection.rs](../../src/exec/selection.rs) borrows a dense input, composes ranges, physical masks or checked u32 positions and emits a dense projection with aligned weights. Range slices restore repeated projection aliases. `FreshOutput` decides whether an uncharged input's output is charged: `Charged` for DBSP, `Uncharged` for SQL. The gather admission sizes only the selected lanes. [batch.rs](../../src/exec/batch.rs) handles ownership, sparse view compaction and duplicate view aliases. No selection escapes the synchronous call. |
| SQL and DBSP | [vec_expr.rs](../../src/exec/vec_expr.rs) uses Arrow like-type comparisons and narrower active operands, including guarded conditional branches. [plan.rs](../../src/exec/pipeline/plan.rs) fuses adjacent filters with an optional passthrough project. [spool.rs](../../src/exec/pipeline/spool.rs) and [scan.rs](../../src/exec/pipeline/scan.rs) call the shared evaluator with query relief. [circuit.rs](../../src/dbsp/circuit.rs) uses the same filter with spine reservations. Fusion there is limited to private adjacent linear filter/project pairs. Keep consolidation and publication boundaries intact. |
| PAX | [scan.rs](../../src/exec/pipeline/scan.rs) binds leaf predicates per execution using the existing planner slots. [db.rs](../../src/db.rs) passes the filter and execution context to the owned cursor in [exec/mod.rs](../../src/exec/mod.rs). The cursor counts visible in-range candidates, intersects before payload sizing, rebuilds the slot mask when the selection changed and uses filtered slots for pending chunks. Eligible adjacent projections prune unused columns. Low-level public scans keep their original path. |
| Join | [keys.rs](../../src/exec/keys.rs) validates both schemas and all probes, including concat branches. [join.rs](../../src/exec/pipeline/join.rs) specializes ordinary direct Int64 inner joins in RAM only. Grace uses the existing encoding and drain. Contiguous dense matches can slice. The existing oversize threshold limits backing retention. |
| Tests and docs | The new tests live beside the implementations, in [differential.rs](../../src/exec/vec_expr/tests/differential.rs) and [hint_sweeper_tests.rs](../../tests/hint_sweeper_tests.rs). V5 added the selection ownership matrix and the wide-chunk regression (`selection.rs`), relief and fresh-output tests ([pressure.rs](../../src/exec/pipeline/pressure.rs)), a per-commit sync/async model test ([dbsp_circuit_tests.rs](../../tests/dbsp_circuit_tests.rs)) and a leaf-predicate split test ([concurrency_tests.rs](../../tests/concurrency_tests.rs)). [EXECUTION.md](../../docs/EXECUTION.md) describes the boundaries, the charging policy and the measurement controls. |

## V0 — Baseline setup

The starting commit is `719ca6a`. Its Rust tree and lockfile match `cb99a76`. The timing reference is a clean `git archive cb99a76`. The host has eight logical CPUs, 15 GiB RAM, no swap, Rust 1.100.1 and Arrow 60.2.0. Builds and database fixtures use isolated local storage under `/var/tmp` with three Cargo jobs. Debug builds disable debug symbols. Release timings use the standalone harness profile, with test counters compiled out.

The opt-in `FDB_BENCH_VECTOR=1` extension to [the A1.2 harness](a1_2_bench/src/main.rs) keeps the original SQL, top-k and DBSP controls. It adds narrow/wide sums over 400,000 rows with no predicate and 0%, 1%, 25% or 100% qualifying, a dimension join, a large self-join and ten insertion/retraction pairs of 1,000 rows on a synchronous filtered view. Four workers, 1 GiB and 8 MiB limits. Workloads are deterministic. SQL and signed cases warm up once. DBSP controls build fresh views.

Baseline `cargo fmt --all -- --check` reports seven existing files — pax-inspect.rs, mvcc_tests.rs, pax_page_tests.rs, recovery_tests.rs, vectorized_scan_tests.rs, zz_ir_probe.rs and zz_recursion.rs.

### Structural reference

`cargo test --locked --lib vector_profile -- --nocapture` passed 3/3 on the instrumented baseline. The probes run on one worker. Buffer identity compares live Arrow allocation addresses, offsets and lengths independently of ownership accounting. The deliberate gather changed the backing and copied bytes. Each figure describes a separate observation point. Logical coalescer input/output, retained capacities and copies overlap and should not be added.

| Probe | Reference |
|---|---|
| Weighted 32-row filter to eight rows followed by one-column projection | One Arrow comparison. The partial filter gathered 192 B across two Int64 columns and weights. Projection reused two buffers and copied zero bytes. |
| PAX scan returning 2 of 12 rows, 9,000-byte strings | 12 overflow reads, 108,000 B fetched and detached, 108,288 B logical coalescer input, 48 B new filter buffers and 18,000 B payload compaction. One comparison after extraction. |
| Int64 self-join, 12 build and 12 probe rows | 24 encoded keys, 216 B encoded, 96 B staging copy, four nonzero admissions, 7,625 B peak and 6,505 B largest protected workspace. No spill. |

### Release reference before integration

One initial run of `FDB_BENCH_VECTOR=1 bash plans/vectorized_optimizer_dbsp_spine/a1_2_bench/run.sh base <archive> 1` completed all 46 cells. These milliseconds are a fixture check. Use the paired rounds for comparison. The large join spilled 6,415,872 bytes to 64 files at 8 MiB and zero bytes at 1 GiB.

| Workload | 1 GiB | 8 MiB |
|---|---:|---:|
| scan_filter | 29.9 | 44.1 |
| scan_agg | 28.8 | 33.2 |
| sort_full | 279.6 | 1484.4 |
| topk | 61.1 | 81.3 |
| join_agg | 57.8 | 117.7 |
| project_join | 36.7 | 41.8 |
| window | 303.8 | 814.6 |
| group_many | 88.5 | 397.4 |
| narrow_dense | 28.245 | 33.862 |
| narrow_0 | 34.299 | 38.442 |
| narrow_1 | 38.013 | 35.136 |
| narrow_25 | 30.401 | 36.715 |
| narrow_100 | 32.623 | 34.626 |
| wide_dense | 43.480 | 46.148 |
| wide_0 | 35.654 | 41.469 |
| wide_1 | 37.715 | 41.237 |
| wide_25 | 47.890 | 39.762 |
| wide_100 | 41.935 | 44.479 |
| i64_join | 45.573 | 48.846 |
| i64_large | 141.746 | 329.094 |
| signed | 86.035 | 105.150 |
| dbsp | 26336.0 | 82805.5 |
| dbsp_read | 55.8 | 61.0 |

## V1 — Borrowed selections

`cargo test --locked --lib selection::tests` passed 3/3 after fixing a test import and the order in which the test released a borrow and its owner. The implementation uses one range (including identity), a physical bitmap or checked u32 positions. A 70,001-row weighted input exercised mask composition, indices above 65,535, nulls, repeated projections and zero columns. The range case retained the original weight allocation and validity bit offset 3. A full-capacity competitor forced gather refusal and the same view succeeded after release. Tracked memory returned to zero.

## V2 — Shared filter and projection

The 39 VecExpr tests passed with Arrow comparisons for like-type floats. Mixed numeric comparison kept its exact fallback. The focused SQL and signed linear circuit fixtures passed with the following measurements from the test counters.

| Fixture | Reference | Selected |
|---|---|---|
| Two filters including guarded division, three output rows | Two output filters, 192 B plus 20,480 B of view compaction | Two comparisons, one 40 B operand gather, one 24 B output gather. No discarded view gathered. |
| Six signed rows to three | Unfused shared filter gathered 96 B | One comparison and one 48 B gather including weights. Peak charge 560 B versus 17,264 B unfused. |

The initial library run passed 574/575. A filter retained a 16 KiB view allocation in a sparse output. Restoring sparse compaction at dense emission fixed the failing weighted regression. The shared filter keeps intermediate selections local. DBSP's unfused control still calls the shared evaluator, so the historical reference is the V0 measurement.

## V3 — Leaf predicates

The first compile caught a missing scan count local and an incorrect cancellation receiver. After correction, the 17 focused profile, source and compaction tests passed. The inline SQL fixture fetched two overflow values (18,000 B), sent 18,032 B to coalescing, held a 128 B predicate reservation and issued no post-extraction filter. With no matches there were zero overflow reads and zero PAX output copies. The reference fetched 12 values (108,000 B). Scans with residuals or limit hints keep the previous extraction order.

The prepared VARBYTES case uses three parameter sets on a single snapshot, a RowId bound, a deleted slot, NULL, an added column with default 11, a repeated projection and 9,000-byte values. Both paths counted 11 visible candidates per execution. Output matched and overflow reads equaled returned rows. The hint-sweeper integration test held duplicate string projections across deletes with batch targets of 17 and 512. Both runs stamped quiet pages with zero extra CoW clones.

## V4 — Typed Int64 inner join

`cargo test --locked --lib vector_profile -- --nocapture --test-threads=1` passed 5/5. The 12-row self-join performed one typed build and one typed probe, zero encoded rows and zero lookup buffer copies. The staging copy was still 96 B. The table borrows each Int64 array directly. One side reused a contiguous slice and the oversized side gathered to avoid retaining a 32 KiB backing. Peak charge was 7,145 B.

The larger independent nested loop included two NULLs, repeated signed extremes, skew and a residual inequality. All three executions produced the same 5,078 pairs. All reservations and spill files were released. Hash seeds are randomized, so partition sizes and spill bytes can vary.

| 5,000 rows per side | Typed rows | Encoded rows | Peak B | Protected B | Spilled B |
|---|---:|---:|---:|---:|---:|
| Generic RAM | 0 | 9,996 | 589,905 | 496,864 | 0 |
| Typed RAM | 10,000 | 0 | 330,705 | 237,664 | 0 |
| Grace at 256 KiB | 0 | 19,992 | 124,121 | 8,273 | 165,504 |

The first integrated library run passed 575/577. The DBSP counter included 450 B of compaction in its 96 B gather, so instrumentation now measures the two operations separately. The 2,000-row shared build fit in RAM at 128 KiB with typed keys. The concat regression exercises the original encoded Grace path and typed RAM on identical data and budget, including a second probe that disqualifies specialization. After the changes the library passed 578/578. Separate focused runs covered the added binary scan case, like-type float comparisons in both scalar directions, active branches and the typed join oracle.

## V5 and next steps

### 1. Wide-view failures — root cause confirmed and fixed

The second all-targets run used `cargo test --locked --all-targets --no-fail-fast`. Its binaries predate the final selection reservation changes. The library passed 578 tests, CDC 28, debug concurrency 8, DBSP circuit 12 and hint sweeper 12. Three spill-suite tests failed at handoff. All three failed with `MemoryLimitExceeded` at the first UPDATE.

| Test | Row width | Reported request (current usage + new bytes) |
|---|---:|---:|
| `materialized_view_under_two_mib_cap_with_default_spine_budget_matches_reference` | 1 KiB | 2,199,700 B |
| `materialized_view_four_kib_rows_under_two_mib_cap_match_reference` | 4 KiB | 6,591,246 B |
| `materialized_view_sixteen_kib_rows_under_two_mib_cap_match_reference` | 16 KiB | 18,916,816 B |

**Root cause.** The DBSP exact and chunked paths slice a wide transaction delta into bounded chunks with `for_each_bounded_slice`. Each slice still shares the delta's whole byte-view data buffers. The gather branch of `BatchView::dense` sized its `selection_output` reservation by adding the input's entire uncovered bytes, which is the full shared payload of an uncharged delta. That number grows with the size of the delta, not with the selected rows, so it was larger than the 2 MiB cap for every UPDATE delta in these fixtures. The optimistic linear path converted the refusal into `NeedsExactFallback`. The exact path then made the same request and failed the commit. The current revision sizes only the selected lanes, using `spill_gather_row_bytes` per selected row. Arrow `filter` and `take` share the original data buffers, so the real peak is the selected descriptors plus the compacted payload, which this bound covers. `res.resize` then charges only the compacted output.

**Confirmation.** The 16 KiB fixture was rebuilt with the old term restored (`input.uncovered_output_bytes(&projected, …)` in place of the per-lane `extra`) and run from the binary directly. It failed at `UPDATE src SET grp = grp + 32 WHERE id % 8 = 0` with `requested 18925008`. The trace recorded two `Refused/HardLimit` events, `op=dbsp_circuit phase=stateless label=selection_output kind=Spine req=18899712 used=25296`, one for the linear attempt and one for the exact fallback. The current source passed the same test. The UPDATE loop in `materialized_view_wide_rows_match_reference` now prints the admission trace when a statement fails. All original limits, widths, DML, refusal and watermark assertions are unchanged.

**Regression.** `selection::tests::chunk_of_wide_delta_admits_only_selected_lanes` slices eight rows out of a 64 × 16 KiB uncharged weighted delta of more than 1 MiB. It filters the slice under a 256 KiB limit through both the gather (sparse) and range (contiguous) branches. It checks rows, weights, an output of less than four rows' worth of payload, and release back to zero. With the old term restored the test fails, and it passes on the current source.

**Current-tree results** (separate debug target `$w/target-c`, built while another session held the shared target):

| Command | Result |
|---|---|
| `cargo test --locked --test spill_tests materialized_view_four -- --test-threads=1` | 1 passed, 31.08 s |
| `cargo test --locked --test spill_tests materialized_view_ -- --nocapture --test-threads=1` | 3 passed, 200.60 s |
| `cargo test --locked --test spill_tests` (default threads, the configuration that failed) | 18 passed, 1 ignored, 211.52 s |
| `cargo test --locked --lib selection::tests` | 4 passed |

The range branch still reserves `exact_detached_peak_bytes` for the selected range before it knows whether compaction will copy anything. That is conservative but bounded by the selected rows. It is noted here, not changed.

### 1a. V5 matrix additions and one further defect

The handoff listed matrix cells that the focused tests did not establish. These tests were added. Each was checked against a deliberate mutation where noted.

| Test | Evidence |
|---|---|
| `selection::tests::ownership_matrix_refuses_one_byte_short_and_cleans_up` | Six input ownerships (fresh, charged, pinned, shared, partial slice, foreign with uncovered columns and weights) × four selections (sparse gather, contiguous range, identity, empty). The projection repeats a wide view and includes a nullable Int64 column. After the fix in section 1b, each cell also runs under both `FreshOutput` policies, for 48 cells. For each cell, the test measures the exact admission on a fresh manager. With one byte less available, the call is refused, usage is unchanged and the input is intact. With exactly that many bytes it succeeds with identical rows and weights. After release, usage returns to zero. |
| `pressure::tests::selection_admission_succeeds_after_local_and_sibling_relief` | With a charged input, `sql_filter_project` under a full limit succeeds after this thread's own sink drains (traced `FallbackSucceeded`). It also succeeds after a sibling worker drains on request (`FallbackSucceeded`, three acknowledgements). The output is charged. |
| `pressure::tests::selection_admission_reports_no_relief_without_partial_output` | With nothing releasable, the SQL selection is refused with `NoRelief` and three acknowledgements. Usage equals the competitor's hold and the input is unchanged. |
| `fused_filter_views_match_model_deltas_after_each_commit_sync_and_async` (DBSP circuit suite) | 40 seeded transactions with inserts, exact duplicate rows, updates into and out of both filters (including `d = 0`), deletes, an empty commit and a commit touching only filtered-out rows. Four views: sync and async copies of a fused filter with a repeated wide passthrough projection, and sync and async copies of a guarded `CASE WHEN d <> 0 THEN 100 / d > 10` filter. After every commit (async after `wait_for_view_commit_ts`), each view's observed change must equal the signed delta reconstructed from that transaction's own operations by a Rust model. Sync and async states must also match. Mutation control: swapping the fused projection columns in `circuit.rs` fails the test. |
| `leaf_predicate_sql_scans_see_one_snapshot_during_splits_and_payload_rewrites` (concurrency suite) | Two SQL sessions on four workers repeatedly run `SELECT id, v, payload FROM t WHERE grp = 1`, which binds a `LeafFilter`. Meanwhile a writer runs 60 transactions. Each moves value between matching rows (so the count and sum are conserved), rewrites payloads among inline, 300-byte and 9,000-byte overflow sizes, grows non-matching rows to split leaves mid-table, and appends and deletes rows. Every result must have the conserved count and sum, and every payload must encode the id and value of the same row version. Debug runs went from 7 to 17 leaves with about 145 scans per run, three times. Mutation control: turning the bound `Eq` into `Ne` inside `LeafFilter::bind` fails the test, so it exercises the V3 path rather than the low-level public cursor. |

**Defect found by the ownership matrix.** In the range branch of `BatchView::dense`, `slice_owned` gave each projected column its own array, so a repeated projection lost its alias. Compaction deduplicates by array identity, so it then copied the same view payload once per repetition. Before the fix, the `fresh/range` cell failed `lost the repeated projection alias`. The branch now restores aliases after slicing. EXECUTION.md records this and the per-lane admission bound.

### 1b. Seeded DISTINCT/EXCEPT regression — found by the V5 sweep and fixed

The first V5 repetition run on the revision of section 2 (before this fix) passed five alternating rounds of the spill suite (57, 27, 40, 38, 42 s) and the DBSP circuit suite (13, 14, 14, 17, 12 s), with eight test threads and `CARGO_PROFILE_TEST_OPT_LEVEL=2`. The ignored `distinct_and_except_seeded_stress_under_256_kib_with_two_workers` failed for seed sets 1–7 of 10 (`FDB_DISTINCT_SEED0=0xA12D15 + i*7919`, 24 seeds each). Sets 8–10 passed. Every failure was the same query shape, `SELECT grp, tag FROM events_N WHERE v % 2 = 0 EXCEPT SELECT grp, tag FROM events_N WHERE v % 3 = 0`. Examples:

| Seed | Fixture | Reported request (used + new) |
|---|---|---:|
| `0xa14c04` | groups=981 hot=22% tags=7 width=106 rows=14,559 | 285,410 B |
| `0x59094b274` | groups=1,937 hot=37% tags=25 width=72 rows=15,801 | 267,373 B |
| `0x8a7aa3200` | groups=2,717 hot=49% tags=34 width=165 rows=15,837 | 266,894 B |
| `0x2797fec82` | groups=1,306 hot=13% tags=16 width=162 rows=11,786 | 263,126 B |

Each trace ends the same way. `selection_output` requests of 50–57 KB are refused while the DISTINCT sink's `distinct_local` and `radix_concat` admissions are also being refused, and then `selection` ends `Terminal/NoRelief`.

**Root cause.** The `v % 2 = 0` residual reaches `sql_filter_project` from the scan. At `cb99a76`, `FilterOp` and scan residuals charged a filtered output only when the input was charged or pinned (`into_filtered_with_reservation`). A fresh source batch was filtered with `into_filtered` and stayed uncharged, because the sink charges those rows when it stages them. The shared gather branch always admitted and attached a `selection_output` reservation. In a 256 KiB budget with two workers, each in-flight filtered batch therefore counted its rows a second time, before the sink had staged them. Relief cannot release that charge, because the batch is the operator's own output in flight. The DBSP filter at `cb99a76` did charge every derived delta. So the earlier code needed one policy for SQL and another for DBSP.

**Fix.** `BatchView` now carries an explicit `FreshOutput` policy. Charged and pinned inputs always charge their output. For an uncharged input, `sql_filter_project` passes `FreshOutput::Uncharged`. It does no output or range-compaction admission and returns an uncharged derived batch, which is exactly the `cb99a76` `FilterOp` behavior. The DBSP circuit passes `FreshOutput::Charged`, which keeps the per-lane admission of section 1. The selection mask and active-operand scratch are still admitted and released within the call.

**Regression and controls.**

- `pressure::tests::fresh_sql_selection_output_stays_uncharged_like_filter_op` leaves only the 320-byte mask scratch available. Fresh input filters and returns an uncharged output, while charged input is refused. With the SQL wrapper switched back to `FreshOutput::Charged`, the test fails.
- The ownership matrix now runs both policies: 6 ownerships × 4 shapes × 2 policies. It asserts that a fresh input under the SQL policy never charges, and that a gather from any other combination does.
- The relief tests now use a charged input, so the gather itself still needs, and gets, relief.

### 1c. Leaf extraction mask (benchmark follow-up)

The first paired benchmark of section 3 showed `narrow_100` (every row qualifies) +13.4% at 1 GiB, with all five candidate samples above the reference maximum. A bound `LeafFilter` forced `needs_range_trim`, so extraction searched the selection list (`binary_search`) for every slot and used `take` even when the predicate rejected nothing. The cursor now rebuilds the slot mask from the filtered selection when the predicate or the range trim removed slots. Otherwise it keeps the visibility mask, so a single-chunk leaf is extracted through the mask, as at `cb99a76`. Overflow fetches still follow the filtered selection. The V3 tests, the profile probes (overflow reads still equal returned rows), the hint-sweeper, scan and concurrency suites, and the full pass of section 2 passed after the change.

**Measured effect: neutral within noise.** Three alternations with seven measured runs each (21 samples per binary) compared a build with only this line reverted against the final candidate. `narrow_100` was 29.28 ms before and 28.92 ms after at 1 GiB, and 28.68 ms before and 28.86 ms after at 8 MiB. No narrow or wide cell moved by more than 3.9%. The +13.4% did not reproduce under 21 samples: the final candidate measured 28.70 ms against the reference's 28.47 ms (+0.8%). It was an artifact of one measured run per invocation. The change is kept because it restores the reference extraction path and removes the per-slot search, but no speedup is claimed.

### 1d. Pre-existing nondeterministic DISTINCT progress refusal (not fixed here)

On the final revision, the seeded sweep failed for seed sets 3, 4 and 8 (`0xA12D15 + i*7919`). These failures differ from section 1b. No `selection` reservation appears in the traces. Two are `SELECT grp, COUNT(DISTINCT tag), SUM(DISTINCT tag), AVG(DISTINCT tag) FROM events_N GROUP BY grp`, which has no filter and does not use the leaf path. Each ends `Terminal/HardLimit` at `phase=distinct_progress_init` (`hash_agg_distinct_progress` or `set_distinct_progress`, a 4,096-byte request) on the second worker, with `used` within 4 KiB of the 256 KiB limit.

The same sets passed in the run of section 2, so the outcome is nondeterministic. Hash seeds and worker interleaving vary between runs. To separate it from this work, the identical test body was built at `cb99a76` with the same profile (`CARGO_PROFILE_TEST_OPT_LEVEL=2`). Then three alternating passes over all ten seed sets ran each tree's binary directly:

| Tree | Failed sets | Failure |
|---|---:|---|
| `cb99a76` reference | 1 / 30 | Set 2, seed `0xe379d5a92`, `SELECT grp, COUNT(*), SUM(v), COUNT(DISTINCT …)`, `Terminal/HardLimit phase=distinct_progress_init label=hash_agg_distinct_progress` |
| Final candidate | 1 / 30 | Set 1, seed `0xa8250614d`, `COUNT(DISTINCT tag) …`, same terminal event |

Including the earlier 3 / 10, the candidate stands at 4 / 40 and the reference at 1 / 30. The samples are too small to show whether the rates differ. They do show that the failure mode exists unchanged at `cb99a76`, in an A1.3 path this workstream did not modify. **It blocks a strict V5 sign-off, because the seeded sweep is not reliably green on either tree.** It should be fixed as an A1.3 follow-up, so that the DISTINCT progress state is funded before the sink's local buffers fill the limit, or is admitted with relief. It was not fixed here.

### 2. Final-revision verification

**Revision.** Uncommitted working tree on `719ca6a`, including the fixes in sections 1–1c. Tracked files: 21 changed, +1,880/−398. Untracked files by SHA-256: `selection.rs` `67e6fbef…54fc1e1`, `keys.rs` `ce16dc28…a41d919`, `profile.rs` `ba351568…e4eccee`. `src/exec/mod.rs` is `c4991ec1…8c1c223`. Debug builds used the shared target `$w/target` with `CARGO_BUILD_JOBS=3` and `CARGO_PROFILE_DEV_DEBUG=0`. Only this report changed after these runs. When this session began, another session's three `--no-run` builds held the shared target. They were left to finish, and the root-cause work in section 1 used `$w/target-c`.

| Command | Result |
|---|---|
| `cargo test --locked --lib -- typed_slot_checks_equality grace_hash_join_reuses selected_ vector_profile selection::tests vec_expr pressure::tests` | 62 passed. This includes the forced collision and fallback assertions added after the earlier focused runs. |
| `cargo build --locked` | Succeeded. Two existing `fetch_update` deprecation warnings. |
| `cargo clippy --locked --all-targets` | Succeeded. The set of warning messages is identical to a fresh Clippy run on the `cb99a76` reference tree with the same toolchain: `large_enum_variant` on `ActiveGraceTask` and `SpoolSourceLocal`, the `fetch_update` deprecations, and warnings in `cdc`, `page`, `wal`, `btree`, `binder.rs`, both binaries and three test files. |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --test cdc_tests` | 28 passed |
| `cargo test --locked --all-targets --no-fail-fast` | All targets passed in 316 s: lib 585, CDC 28, concurrency (debug) 9, DBSP circuit 13, DBSP 8, docs 1, group commit 9, hint sweeper 12, index 11, MVCC 5, PAX page 8, recovery 23, spill 18 (+1 ignored stress), SQL index 11, SQL numeric 9, SQL optimizer 21, SQL query 11, SQL 8, SQL transaction 7, vectorized exec 30, vectorized scan 5, `zz_ir_probe` 2, `zz_recursion` 7. |
| `cargo test --locked --release --test concurrency_tests` | 9 passed |
| `cargo test --locked --lib vector_profile -- --nocapture --test-threads=1` | 5 passed. The SQL scan probe reads two overflow values (18,000 B) and sends 18,032 B to coalescing. The 12-row self-join builds and probes with typed keys and encodes zero rows. These are the V3 and V4 figures. |
| `cargo fmt --all -- --check` | Same seven baseline files. Output is byte-identical to `fmt0` after removing terminal color codes. |
| `git diff --check` | Clean |

**Repetitions** (`CARGO_PROFILE_TEST_OPT_LEVEL=2`, so debug assertions remain on). These are new runs on this host, not A1.3's historical loaded runs.

| Run | Revision before 1c | Final revision |
|---|---|---|
| Five alternating rounds of `cargo test --locked --test spill_tests -- --test-threads=8` and `--test dbsp_circuit_tests` | All passed. Spill 18 (+1 ignored) in 25, 25, 44, 26 and 52 s. Circuit 13 in 12, 16, 11, 12 and 11 s. | All passed. Spill in 24, 34, 26, 37 and 29 s. Circuit in 13, 11, 11, 12 and 11 s. |
| `FDB_DISTINCT_SEED0=$((0xA12D15 + i*7919)) cargo test --locked --test spill_tests seeded_stress -- --ignored`, `i=1..10`, 24 seeds each | 10 / 10 passed (240 seeds), 15–20 s each | 7 / 10 passed. Sets 3, 4 and 8 failed with the pre-existing DISTINCT progress refusal of section 1d. In 30 further sets each, the reference failed 1 and the candidate 1. |

The A1.3 protected-drain, cancellation and spilled-source relief tests belong to the lib and spill suites above and passed unchanged.

### 3. Paired release timings

**Method.** The reference is the frozen `$w/ref`, built from a clean `git archive cb99a76` (source and lockfile verified identical). The candidate `$w/cand` was built from the final revision with the same harness source and lockfile in the standalone release profile, with test counters compiled out. `$w/pairs` alternates `ref` and `cand` five times with `FDB_BENCH_VECTOR=1`. Each invocation does one warm-up and one measured run, in a fresh `$w/bench/db`. That produces 460 rows, five samples per tree per cell. The machine had 8 logical CPUs and nothing else running. Input throughput is millions of input rows per second at the candidate median: 400,000 rows for scans and joins, 20,000 for `signed` and 100,000 for `dbsp`. Peak and spill columns show the median per tree. Raw data: `$w/paired.tsv`, report `$w/paired.md`. The first five-round run, on the revision before section 1c, is kept in `$w/paired_prefix.tsv`.

#### 1 GiB

| Workload | Reference ms (range) | Candidate ms (range) | Change | Candidate M/s | Peak B | Spill B |
|---|---:|---:|---:|---:|---:|---:|
| scan_filter | 28.80 (28.70–29.60) | 28.60 (28.20–32.80) | -0.7% | 13.986 | 67,562 → 67,562 | 0 → 0 |
| scan_agg | 29.10 (28.50–34.00) | 28.30 (27.00–33.70) | -2.7% | 14.134 | 68,690 → 68,690 | 0 → 0 |
| sort_full | 275.50 (273.90–281.40) | 275.00 (269.40–286.00) | -0.2% | 1.455 | 158,915,660 → 158,915,660 | 0 → 0 |
| topk | 48.50 (45.80–50.20) | 54.00 (45.40–57.30) | +11.3% | 7.407 | 3,179,501 → 3,943,873 | 0 → 0 |
| join_agg | 52.20 (48.20–64.80) | 44.70 (43.50–51.40) | -14.4% | 8.949 | 1,637,136 → 1,585,256 | 0 → 0 |
| project_join | 30.40 (28.80–31.10) | 30.10 (29.80–38.70) | -1.0% | 13.289 | 128,911 → 77,031 | 0 → 0 |
| window | 309.30 (293.40–324.20) | 296.00 (293.40–310.80) | -4.3% | 1.351 | 86,438,722 → 86,438,722 | 0 → 0 |
| group_many | 98.80 (88.60–103.60) | 97.10 (84.40–105.50) | -1.7% | 4.119 | 50,944,392 → 50,919,912 | 0 → 0 |
| narrow_dense | 28.04 (27.58–28.56) | 28.89 (26.68–33.30) | +3.0% | 13.848 | 67,538 → 67,538 | 0 → 0 |
| narrow_0 | 28.16 (27.86–31.07) | 27.12 (26.79–31.32) | -3.7% | 14.751 | 67,602 → 67,602 | 0 → 0 |
| narrow_1 | 28.32 (27.03–30.18) | 28.91 (27.04–32.28) | +2.1% | 13.834 | 67,538 → 67,538 | 0 → 0 |
| narrow_25 | 28.17 (27.94–29.34) | 29.25 (27.54–30.09) | +3.8% | 13.678 | 67,538 → 67,538 | 0 → 0 |
| narrow_100 | 28.34 (28.17–28.74) | 28.73 (28.27–35.31) | +1.4% | 13.922 | 67,538 → 67,538 | 0 → 0 |
| wide_dense | 35.01 (32.46–37.16) | 34.35 (33.69–35.29) | -1.9% | 11.643 | 67,538 → 67,538 | 0 → 0 |
| wide_0 | 32.96 (31.11–36.18) | 27.39 (27.32–28.52) | -16.9% | 14.606 | 67,602 → 67,602 | 0 → 0 |
| wide_1 | 32.92 (31.91–34.00) | 30.72 (29.96–39.09) | -6.7% | 13.021 | 67,538 → 67,538 | 0 → 0 |
| wide_25 | 34.46 (32.24–34.94) | 33.06 (31.46–36.95) | -4.0% | 12.097 | 67,538 → 67,538 | 0 → 0 |
| wide_100 | 36.02 (33.81–41.95) | 36.34 (33.95–40.26) | +0.9% | 11.007 | 67,538 → 67,538 | 0 → 0 |
| i64_join | 42.21 (39.70–46.28) | 34.35 (32.33–40.46) | -18.6% | 11.646 | 278,336 → 226,456 | 0 → 0 |
| i64_large | 129.99 (123.99–136.52) | 84.13 (81.64–99.28) | -35.3% | 4.754 | 37,216,618 → 16,421,098 | 0 → 0 |
| signed | 89.09 (86.65–1949.51) | 90.14 (83.47–97.98) | +1.2% | 0.222 | 158,915,660 → 158,915,660 | — |
| dbsp | 23667.30 (23293.10–24248.90) | 23685.50 (23349.20–24876.10) | +0.1% | 0.004 | 17,510,984 → 17,510,984 | — |
| dbsp_read | 44.00 (42.40–46.10) | 43.50 (42.30–51.10) | -1.1% | — | 1,159,328 → 1,159,328 | 0 → 0 |

#### 8 MiB

| Workload | Reference ms (range) | Candidate ms (range) | Change | Candidate M/s | Peak B | Spill B |
|---|---:|---:|---:|---:|---:|---:|
| scan_filter | 28.90 (27.40–33.80) | 28.70 (28.20–29.00) | -0.7% | 13.937 | 67,562 → 67,562 | 0 → 0 |
| scan_agg | 28.90 (28.50–29.20) | 29.00 (28.10–30.90) | +0.3% | 13.793 | 68,690 → 68,690 | 0 → 0 |
| sort_full | 1238.00 (1227.20–1255.00) | 1253.20 (1232.10–1324.00) | +1.2% | 0.319 | 8,380,136 → 8,351,380 | 189,156,322 → 189,117,678 |
| topk | 47.90 (42.10–51.10) | 50.20 (45.30–53.60) | +4.8% | 7.968 | 3,260,249 → 3,726,987 | 0 → 0 |
| join_agg | 52.90 (49.40–55.70) | 47.20 (40.70–48.60) | -10.8% | 8.475 | 1,637,136 → 1,585,256 | 0 → 0 |
| project_join | 33.80 (29.40–36.20) | 29.60 (28.50–31.60) | -12.4% | 13.514 | 126,863 → 74,983 | 0 → 0 |
| window | 403.20 (386.40–431.40) | 402.10 (381.60–423.90) | -0.3% | 0.995 | 8,170,427 → 8,335,380 | 31,270,492 → 31,270,864 |
| group_many | 268.30 (263.50–276.90) | 274.00 (269.80–283.00) | +2.1% | 1.460 | 8,352,898 → 8,341,496 | 12,819,230 → 12,817,664 |
| narrow_dense | 27.77 (27.71–30.28) | 28.11 (27.36–30.09) | +1.2% | 14.230 | 67,538 → 67,538 | 0 → 0 |
| narrow_0 | 28.10 (27.55–31.74) | 27.34 (26.43–29.59) | -2.7% | 14.632 | 67,602 → 67,602 | 0 → 0 |
| narrow_1 | 28.10 (27.20–28.60) | 28.31 (28.26–29.97) | +0.8% | 14.129 | 67,538 → 67,538 | 0 → 0 |
| narrow_25 | 28.36 (28.14–33.38) | 29.73 (28.44–34.02) | +4.8% | 13.455 | 67,538 → 67,538 | 0 → 0 |
| narrow_100 | 28.78 (27.52–29.82) | 29.14 (28.78–32.11) | +1.2% | 13.727 | 67,538 → 67,538 | 0 → 0 |
| wide_dense | 35.10 (33.97–37.61) | 35.98 (32.90–37.75) | +2.5% | 11.117 | 67,538 → 67,538 | 0 → 0 |
| wide_0 | 33.41 (32.94–35.44) | 27.43 (26.76–28.01) | -17.9% | 14.584 | 67,602 → 67,602 | 0 → 0 |
| wide_1 | 33.23 (32.74–56.94) | 30.47 (29.49–38.40) | -8.3% | 13.129 | 67,538 → 67,538 | 0 → 0 |
| wide_25 | 34.17 (33.41–38.59) | 33.21 (32.64–35.95) | -2.8% | 12.045 | 67,538 → 67,538 | 0 → 0 |
| wide_100 | 34.82 (33.79–42.33) | 38.43 (35.83–41.02) | +10.4% | 10.409 | 67,538 → 67,538 | 0 → 0 |
| i64_join | 40.30 (38.12–41.84) | 34.34 (31.53–37.70) | -14.8% | 11.649 | 278,336 → 226,456 | 0 → 0 |
| i64_large | 284.21 (274.69–321.33) | 289.19 (285.04–298.87) | +1.8% | 1.383 | 2,346,594 → 2,496,618 | 6,415,872 → 6,415,872 |
| signed | 108.20 (104.89–4665.02) | 89.43 (85.22–94.95) | -17.4% | 0.224 | 8,388,518 → 8,381,816 | — |
| dbsp | 71690.00 (70766.60–71755.60) | 71693.50 (71173.10–73522.80) | +0.0% | 0.001 | 8,388,259 → 8,388,259 | — |
| dbsp_read | 51.30 (49.60–54.10) | 53.50 (48.70–70.80) | +4.3% | — | 1,692,680 → 1,692,680 | 0 → 0 |

**Investigating median slowdowns over 5%.** With one measured run per invocation, cells near 30 ms move by ±10% between runs. The two five-round runs flagged different cells: `topk`, `project_join`, `group_many` and `narrow_100` at 1 GiB and `narrow_100` at 8 MiB the first time, then `topk` at 1 GiB and `wide_100` at 8 MiB on the final run. Every flagged cell was re-measured with the final candidate binary against the reference: three alternations with seven measured runs each, so 21 samples per tree, using `FDB_BENCH_ONLY=sql` or `FDB_BENCH_ONLY=vector` (`$w/sql.tsv`, `$w/focus.tsv`).

| Cell | Reference ms, median (range) | Candidate ms, median (range) | Change |
|---|---:|---:|---:|
| `topk` 1 GiB | 49.30 (41.1–58.8) | 46.00 (41.6–54.9) | −6.7% |
| `topk` 8 MiB | 47.70 (40.5–53.3) | 49.60 (43.9–54.6) | +4.0% |
| `project_join` 1 GiB | 31.50 (28.4–42.8) | 30.40 (29.1–37.8) | −3.5% |
| `group_many` 1 GiB | 92.90 (77.2–113.5) | 92.30 (75.0–121.7) | −0.6% |
| `narrow_100` 1 GiB | 28.47 (26.9–32.7) | 28.70 (27.5–32.1) | +0.8% |
| `narrow_100` 8 MiB | 28.20 (27.1–33.8) | 28.70 (27.6–34.9) | +1.8% |
| `wide_100` 1 GiB | 36.56 (33.1–48.4) | 35.95 (33.2–38.9) | −1.7% |
| `wide_100` 8 MiB | 36.61 (33.7–40.4) | 35.35 (33.1–43.8) | −3.5% |

None of the flagged cells shows a median slowdown above 5% at 21 samples. The largest is `topk` at 8 MiB, +4.0%, with overlapping ranges. Under the same protocol no other vector or SQL cell rose by more than 2.9% (`spill_window` and `spill_group_many`), and many improved.

**Consistent improvements**, in both five-round runs and the 21-sample runs:

| Workload | Change |
|---|---|
| Typed Int64 joins | `i64_large` −30% to −35% at 1 GiB, with peak 37.2 MB → 16.4 MB. `i64_join` −11% to −22%. |
| Selective wide filters | `wide_0` −17% to −20%. `wide_1` −7% to −12%. |
| Joins | `join_agg` −11% to −17%. |

`i64_large` at 8 MiB uses the unchanged Grace path and is flat. It spills the same 6,415,872 bytes and peaks 6% higher (2.35 MB → 2.50 MB). `sort_full`, `window`, `scan_*`, `dbsp` and `dbsp_read` are flat within noise.

**Tail outliers.** `signed` occasionally has one sample above 1.9 s against a median under 100 ms: 2.39 s once in the candidate (21-sample run), 1.95 s and 4.67 s in the reference (final five-round run). Sixty extra samples per tree showed none (maximum 101.5 ms for the candidate, 86.0 ms for the reference), with equal medians. Since both trees show it, it is attributed to the host rather than the code.

**Peak memory.** Most peaks are identical. Filtered joins and projections peak lower: `project_join` 129 KB → 77 KB, `join_agg` 1.64 MB → 1.59 MB. `topk` peaks vary from run to run in both trees (reference 2.8–3.5 MB, candidate 2.85–3.94 MB). At 8 MiB, the candidate measured 3,726,987 B in all three of its runs, against the reference's 2.8–3.26 MB. That 8 MiB `topk` difference was not investigated. It stays below the limit and does not change spill.

**Copy volumes** come from the structural probes in V1–V4 and section 2, which passed on the final revision. They are not mixed with timings.

## V5 matrix status and remaining risks

| Evidence | Status |
|---|---|
| Arrow reuse and dispatch | V0–V4 structural assertions pass on the final revision. New negative controls: the whole-input estimate (section 1), the always-charge policy (1b), a swapped fused projection and an inverted leaf `Eq` (1a) each fail their test. Repeated projections stay aliased through ranges and gathers. |
| Correctness | Differential, typed-versus-generic and RAM-versus-Grace oracles pass. DBSP sync, async after a barrier and model-reconstructed signed deltas match after every one of 40 transactions. |
| Memory and progress | 48-cell ownership × shape × policy matrix: refused one byte short, succeeds exactly at the measured need, returns to baseline. Local relief, sibling relief (three acknowledgements) and no relief are each traced. The 2 MiB wide-view and 256 KiB DISTINCT/EXCEPT fixtures pass, apart from section 1d. **Not separately re-established:** the full A1.3 parameter cross-product (128/256 KiB × one/four workers × 0.75/1.0 triggers) on the new selection path. It is covered only to the extent the existing lib and spill suites run those combinations. |
| Scan and concurrency | SQL leaf predicates under concurrent splits (7 → 17 leaves), overflow rewrites and deletes always return one snapshot. Hint-sweeper CoW and release concurrency suites pass. |
| Performance | No median slowdown above 5% after confirmation. Speedups are listed above. |

**Remaining risks and next steps**

1. **Blocking:** fix the nondeterministic `distinct_progress_init` refusal (section 1d), then rerun the seeded sweep several times on both trees. Do not sign off V or resume A3 until it is reliably green.
2. The SQL `FreshOutput::Uncharged` policy deliberately leaves fresh filtered output uncharged until a sink stages it, as `cb99a76` did. A sink that retained such batches without staging them would be under-counted. That is the same exposure as before this work, not a new one.
3. The range branch reserves `exact_detached_peak_bytes` before it knows whether compaction will copy anything, and counts a repeated column once per occurrence. This is conservative, bounded by the selected rows, and left unchanged.
4. The 8 MiB `topk` peak difference (3.73 MB in every candidate run) was not explained.
5. The profile counters observe the calling worker only. They are not an aggregate for parallel queries.

`$w` is `/var/tmp/fdb-vector.vaeJk7Cf`, a local scratch directory outside Git. It holds the logs (`v5.*`, `seed3.*`, `rep3.*`, `flaky.*`), the scripts (`v5run`, `seeds3`, `flaky`, `pairs`, `buildbench`, `report.py`), the frozen `ref` and `cand` executables, the reference tree `base` and the debug targets.
