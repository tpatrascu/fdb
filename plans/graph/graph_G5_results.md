# Phase G5 results

Tracking [phase G5](graph_plan.md#phase-g5-advanced-recursion-adaptive-indexes-stats--observability) against the [graph requirements](../../specs/graph_reqs.md).

## Progress

| Step | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| G5.1 | REC-5 (`CYCLE`) | Done | Preprocessor, binder, and `PlanGraph` array-based `CYCLE` lowering (`src/sql/binder/{preprocess,query,hir}.rs`, `src/sql/ir/lower{,/work}.rs`). |
| G5.2 | REC-6, REC-7, ENG-5 | Done | Tarjan SCC stratification, `RelNode::RecursiveGroup` + `RelNode::RecursiveOutput`, spillable `MultiRowKeyedStore`, `KeyedLookupBacking` (`Unique`/`MultiOld`/`MultiNew`), semi-naive product-rule group driver + cross-variant hoisted `HashJoinState` sharing. Existing `--lib`, `zz_recursion` (14/14), `graph_sql_tests` (13/13), `sql_optimizer_tests` (26/26), and `dbsp_circuit_tests` (22/22) pass. |
| G5.3 | ENG-4 | Done, rule refined in G5.5 | Indexed captured base-table scans become ENG-4 candidates: each eligible step variant gets a hash template (hoisted `HashJoinBuild` read straight from the table, built lazily by the hash runner) and an `AdaptiveStepDesc` index twin (`IndexNestedLoopJoin`, `AdaptiveIndexVariant` in `EXPLAIN`); unused outer capture spools are dropped. The driver switches once per variant when the cumulative delta exceeds `θ · Σ\|E\|` (`recursive_lazy_build_threshold`, default 0.05, session + `ExecutionConfig`), counted in `ExecutionStats::{recursive_inlj_rounds, recursive_hash_rounds}`. Tests: `graph_sql_tests::eng4_*` (binary tree: 7 index rounds then 5 hash rounds with exactly one build; θ = 0/1 bounds; small traversal never builds; mutual + Mode I agree across θ with shared builds; MVCC own/foreign writes; prepared θ change; `DROP INDEX` invalidation; temp tables), `recursive::tests::index_probe_round_follows_threshold_bounds`, settings/config validation. |
| G5.4 | ENG-6 | Done | Sampled per-column NDV, max frequency and null fraction (`src/sql/opt/stats.rs`, `btree::sample_table_rows`), index NDV override, cache keyed by schema version, SMO epoch and row estimate. `PlanMeta::col_stats` drives join (NDV plus same-origin heavy hitters, in costing and DPccp/greedy ordering), group, distinct and recursive estimates. Tests: `stats::tests::{column_stats_sample_is_exact_when_it_covers_the_table_and_scales_otherwise, heavy_hitters_raise_many_to_many_join_estimates}`, `sql_optimizer_tests::{eng6_column_ndv_and_heavy_hitter_statistics_drive_estimates, eng6_recursive_cardinality_uses_domain_bounds_and_fanout}`. |
| G5.5 | ENG-10, `graph-bench` | Done | `EXPLAIN ANALYZE` / `EXPLAIN (ANALYZE [TRUE\|FALSE])` with per-pipeline rows, time, spill and peak memory and per-recursion rounds, termination, invariant builds, frontier sizes, histogram and adaptive rounds (`src/exec/telemetry.rs`). `RecursionProgress` through `SqlBatchStream::progress` and `CancelToken::progress`. New `ExecutionStats` recursion counters. `src/bin/graph-bench.rs` with resource guard and ENG-1/3/4 gates. Tests: `graph_sql_tests::{eng10_explain_analyze_reports_per_round_recursion_statistics, eng10_stream_progress_reports_rounds_and_frontiers}`, `telemetry::tests`, `sql_optimizer_tests::explain_modifiers_and_nesting_rejected_regression`. |
| Workloads | X1, X2, X3 | Passed | `graph_sql_tests::{x1_transitive_closure_by_path_doubling, x2_bipartiteness_by_odd_even_mutual_recursion, x3_cycle_detection_with_cycle_clause}` on all 8 standard topologies × the 3 execution modes (1 and 4 workers, 2 workers under a 256 KiB limit), against Rust oracles. |
| Documentation | SQL, internals, execution, config, Rust API, operations | Updated | See [Documentation](#documentation). |
| Verification | Repository gates and benchmark baseline | Passed | See [Checks](#checks) and [Benchmark baseline](#benchmark-baseline). |

## G5.3 notes

- Eligibility: a captured step input that is a bare `RelNode::Scan` of a table with at least one secondary index, not already shared through an outer spool, with optimization enabled. The pair of templates is kept only if the index twin emits at least one `IndexNestedLoopJoin` and neither template reads a table in a per-round (non-hoisted) stage; otherwise the variant falls back to the materialized capture spool, and multi-row index specs registered by the rejected attempt are discarded.
- Orientation: inner equi-joins put the adaptive scan on the inner side in both templates unless the other side is a recursive `Old`/`New`/`State` index lookup.
- `θ` is an execution-time setting (`affects_planning() == false`): both templates are in the plan, so prepared statements follow `SET recursive_lazy_build_threshold` without replanning. `|E|` is estimated once per variant at its first round from the statement's session catalog (temporary tables included); an unavailable estimate hashes, as before ENG-4.
- Hoisted hash builds over the same captured input or the same self-contained table read share one `HashJoinState` across product-rule variants and both templates (generalized `shared_hoist_keys` signature).
- `EXPLAIN ANALYZE` rendering of the mode counters and switch round is left to G5.5 (ENG-10); the counters are already exposed through `ExecutionStats` and test profile counters (`recursive_inlj_rounds`, `recursive_hash_rounds`).
- The `graph-bench` ENG-4 baseline is recorded with G5.5.

- Checks run for G5.3: `cargo test --locked --all-targets` (all suites pass, 795 lib tests), `cargo clippy --locked --all-targets` (only the pre-existing `large_enum_variant` warning on `BoundCte` from G5.1), `rustfmt` on the files G5.3 touched.

## G5.4 notes (ENG-6)

- Sampling reads every live row (`xmax == 0`) of the first leaf of up to 8 evenly spread morsels under the checkpoint gate and the SMO read lock. Values compare through the canonical join-key encoding, so `3` and `3.0` count once. A sample that covers the table is exact; otherwise NDV uses GEE (`sqrt(N/n)·f1 + Σ_{j≥2} f_j`). A secondary index whose first column is the column overrides a partial-sample NDV. The cache holds at most 1,024 tables and is cleared when full.
- Many-to-many joins use `l·r / max(ndv_l, ndv_r)`, raised to `f_l·l·f_r·r` only when both keys come from the same base column (a self-join such as `a.src = b.src`). A heavy hitter on one side says nothing about its frequency on the other, so keys of different origin use the uniform term. A column pinned by an equality filter has NDV 1 and loses its origin.
- Recursive members: `anchor · Σ_{i ≤ 8} fanout^i` with `fanout = step rows / 100` (each self-reference assumed 100 rows), capped by the product of column domains (`UNION`) or key domains (`USING KEY`). Domains sum the NDVs feeding a column from anchors and steps; recursive feedback adds nothing; computed columns are unbounded.
- Real NDVs changed two plans in existing tests, both legitimately. `explain_logical_golden_tests` needed `big.sk` values that make `small` truly the more selective side, and the spill fixture's 3-way chain now joins `b ⋈ c` first (≈760 real rows instead of ≈2,300 for `a ⋈ b`), so `spill_tests` accepts either probe placement and checks live build runs only for builds the final pipeline probes.

## G5.5 notes (ENG-10, `graph-bench`)

- Measurement is per pipeline stage, not per operator: rows reaching the sink (a pass-through `RowCountOp`, or the recursion's total output), wall time, spill bytes, and peak memory from a window over the query's `QueryMemoryAccount`. Step pipelines inside a recursion are part of the recursive stage's figures. `EXPLAIN ANALYZE` accepts queries only and rejects DML/DDL instead of writing. A query lowered to a fast path (such as a `_row_id` point get) prints its plain `EXPLAIN` plan without running.
- `RecursionProgress` is published after the anchor and each round with relaxed atomics. A stream evaluates its recursion while opening, so the token, not the stream, is how another thread watches it; each stream opened with a token resets it.
- **ENG-4 rule refinement (benchmark finding).** The first baseline showed that the G5.3 rule (cumulative frontier ≤ θ·|E|) kept a full RMAT traversal from the hub on the index: 2,958 reachable vertices stayed under θ·|E| ≈ 3,277, yet each vertex fetches ~16 edges, and the run took 119 ms against 12.5 ms when hashing. The rule now bounds the rows the probes are expected to fetch, `F · Σ(|E| / NDV(key)) ≤ θ·Σ|E|`, with the ENG-6 NDV of the probed index prefix (fanout 1 without statistics, which is the G5.3 rule). This is the spec's "heavy-hitter statistics feed the lazy-build heuristic" (§8.6) using average fanout. Measured costs (≈2.5 µs per index-fetched row, ≈0.15 µs per built row) put the break-even near θ = 0.06, so the default 0.05 stays. W1 went from 153 to 38 ms, W3 from 108 to 36 ms and W12 from 257 to 44 ms; the local traversal still never builds. `eng4_*` tests pass unchanged (the binary tree now switches after 6 index rounds instead of 7, inside their bounds).
- `graph-bench` refuses runs whose estimate exceeds half of `MemAvailable` or half the free disk under `TMPDIR`, or whose `TMPDIR` is tmpfs/ramfs/NFS, and removes its directory on exit. ENG-4 is benchmarked as θ = 0 / configured θ / θ = 1 on a local 2-hop traversal, a full traversal from the highest-degree vertex, and a 64-source traversal (best of two runs each).

## Deviations

- `EXPLAIN ANALYZE` granularity is the pipeline stage (see above), not each operator.
- The ENG-4 rule uses the average fanout, not the max frequency: a frontier that happens to contain the hub switches no sooner than its size predicts. Using `max_freq` would make every frontier pay for the hub.
- `SEARCH DEPTH FIRST` / `BREADTH FIRST` (P2) and multi-column `CYCLE` (P2) remain rejected.

## Documentation

[SQL](../../docs/SQL.md) covers non-linear and mutual recursion, `CYCLE`, `EXPLAIN ANALYZE` with a real annotated example, and the updated "Not Supported" table. [SQL internals](../../docs/SQL_INTERNALS.md) covers SCC binding, `CYCLE` lowering, `RecursiveGroup`/`RecursiveOutput`, column statistics, recursive cardinality and the NDV-based join, group and distinct formulas. [Execution](../../docs/EXECUTION.md) covers recursive groups and the product rule, the refined ENG-4 rule, the new `ExecutionStats` counters, progress and `EXPLAIN ANALYZE` telemetry. [Configuration](../../docs/CONFIGURATION.md) updates `recursive_lazy_build_threshold` and per-group limits. [Rust API](../../docs/RUST_API.md) documents the telemetry types and `progress()` with an example. [Operations](../../docs/OPERATIONS.md) lists the new counters and progress API. `RecursiveCte` (removed in G5.2) was added to `FORBIDDEN_IDENTIFIERS`. No new error variants, settings or on-disk formats.

## Benchmark baseline

`cargo run --release --bin graph-bench -- --scale 12` (RMAT a = 0.57, b = c = 0.19, 4,096 vertices, 65,536 edges, 4 workers, 512 MiB statement memory, 256 MiB pool, θ = 0.05; load 0.34 s):

| query | wall ms | rows | rounds | frontier rows/round | max frontier | invariant builds | index/hash rounds | spill KiB | peak mem KiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| w1 | 38.2 | 2958 | 5 | 591.6 | 1919 | 1 | 1/4 | 0 | 4876 |
| w3 | 36.2 | 2958 | 6 | 729.8 | 2458 | 1 | 1/5 | 0 | 6520 |
| w4 | 73.2 | 4096 | 5 | 1868.0 | 4096 | 1 | 0/0 | 0 | 32175 |
| w5 | 148.2 | 4096 | 17 | 4096.0 | 4096 | 4 | 0/17 | 0 | 12336 |
| w7 | 34.7 | 2887 | 2 | 1802.5 | 3334 | 1 | 0/0 | 0 | 31993 |
| w9 | 194.3 | 1 | 0 | - | 0 | 0 | 0/0 | 0 | 14207 |
| w12 | 44.5 | 2957 | 10 | 591.6 | 1919 | 5 | 3/7 | 94 | 15974 |
| eng4 local 2 hops from 123 θ=0 | 1.7 | 1 | 3 | 8.3 | 23 | 1 | 0/3 | 0 | 4706 |
| eng4 local 2 hops from 123 θ=0.05 | 0.9 | 1 | 3 | 8.3 | 23 | 0 | 3/0 | 0 | 80 |
| eng4 local 2 hops from 123 θ=1 | 0.8 | 1 | 3 | 8.3 | 23 | 0 | 3/0 | 0 | 80 |
| eng4 reach from 0 θ=0 | 11.7 | 1 | 5 | 591.6 | 1919 | 1 | 0/5 | 0 | 5144 |
| eng4 reach from 0 θ=0.05 | 15.9 | 1 | 5 | 591.6 | 1919 | 1 | 1/4 | 0 | 5144 |
| eng4 reach from 0 θ=1 | 104.1 | 1 | 5 | 591.6 | 1919 | 0 | 5/0 | 0 | 1772 |
| eng4 reach from 64 sources θ=0 | 794.8 | 1 | 6 | 31059.2 | 111524 | 1 | 0/6 | 0 | 107492 |
| eng4 reach from 64 sources θ=0.05 | 860.4 | 1 | 6 | 31059.2 | 111524 | 1 | 1/5 | 0 | 102228 |
| eng4 reach from 64 sources θ=1 | 4703.3 | 1 | 6 | 31059.2 | 111524 | 0 | 6/0 | 0 | 97801 |
| eng1 path 1000 | 9.1 | 1 | 1000 | 1.0 | 1 | 1 | 0/1000 | 0 | 1617 |
| eng1 path 4000 | 34.6 | 1 | 4000 | 1.0 | 1 | 1 | 0/4000 | 0 | 3368 |
| eng3 path 100000 (1 worker) | 829.7 | 1 | 100000 | 1.0 | 1 | 1 | 0/100000 | 0 | 59050 |

| gate | result | detail |
| --- | --- | --- |
| ENG-4 local traversal avoids the hash build | pass | index rounds 3, hash rounds 0, invariant builds 0 |
| ENG-4 multi-source traversal switches to the hash table | pass | index rounds 1, hash rounds 5, invariant builds 1 |
| ENG-4 configured θ near the faster fixed strategy (≤ 1.5x + 5 ms) | pass | local 0.9 vs hash 1.7 / index 0.8 ms; reach from 0: 15.9 vs 11.7 / 104.1 ms; 64 sources: 860.4 vs 794.8 / 4703.3 ms |
| ENG-1 invariant builds independent of rounds | pass | 1 build for 1,000 and 4,000 rounds, wall ratio 3.79 (linear) |
| ENG-3 per-round overhead | pass | 100,000 rounds in 0.83 s, 8.3 µs/round (gates < 5 s, ≤ 20 µs) |

Before the ENG-4 refinement the same run measured W1 153.3 ms (5 index rounds), W3 107.9 ms and W12 256.6 ms, and the configured-θ gate failed on the hub traversal (118.8 ms vs 12.5 ms hashing).

## Verification environment

Local ext4 for builds and databases (`TMPDIR=/var/tmp/fdb-g5`, `CARGO_TARGET_DIR=/var/tmp/fdb-g5-target`), four build jobs, dev debuginfo disabled. No new dependencies; `Cargo.lock` unchanged. `cargo fmt` also normalized formatting left in the G5.1–G5.3 commits (`binder/query.rs`, `ir/lower.rs`, `ir/lower/work.rs`, `ir/inline.rs`, `dbsp/circuit/lower.rs`), and `BoundCte::NonRecursive` now boxes its query to clear the `large_enum_variant` lint noted in G5.3.

## Checks

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `git diff --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo test --locked --test docs_tests` | 1 passed |
| `cargo test --locked --release --test concurrency_tests` | 18 passed |
| `cargo test --locked --all-targets --no-fail-fast -- --test-threads=4` | 1,212 passed (806 unit, 406 integration), 0 failed, 6 ignored (existing release latency and stress gates). Graph tests: 20 passed, 1 ignored. |
| `cargo run --release --bin graph-bench -- --scale 12` | All 5 gates passed (see [Benchmark baseline](#benchmark-baseline)) |

An earlier full run, before the ENG-4 refinement and the spill fixture update, failed only `spill_tests::grace_hash_join_all_kinds_chained_streaming_and_nlj_match_in_memory{,_at_256_kib}` because of the NDV-driven join order described in the G5.4 notes. After the last code change, the full suite, strict Clippy, formatting and the benchmark were all rerun. The final `SQL.md` sentence was checked by rerunning `docs_tests`.
