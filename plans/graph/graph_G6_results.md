# Phase G6 results

Tracking [phase G6](graph_plan.md#phase-g6-worst-case-optimal-cyclic-joins-bitsets--sideways-information-passing) against the [graph requirements](../../specs/graph_reqs.md).

## Progress

| Step | Requirement | Status | Evidence |
| --- | --- | --- | --- |
| G6.1 | FN-4, AGG-4 | Done | Operators, `bit_count` and aggregates covered by `vec_expr::tests::differential::bitwise_operators_match_across_integer_types_and_shift_amounts`, `sql_query_tests::g6_bitwise_operators_and_boolean_bitwise_aggregates`. |
| G6.2 | ENG-8 | Done | `RelNode::MultiwayJoin`, `opt::wcoj` (Phase 3c), `SourceDesc::MultiwayJoin`, `exec::pipeline::multiway_join`, `multiway_join` setting. |
| G6.3 | ENG-9 | Done | `join::sip::ScanPushdownFilter` and two recursive driver tests for indexed state and round-local hash builds. |
| Workloads | W9 (WCOJ), X6, X7 | Done | `graph_sql_tests::{w9_rmat_triangles_plan_worst_case_optimal_multiway_join, x7_four_cycles_and_four_cliques_with_multiway_join, x6_multi_source_bfs_with_uint64_bitsets}`. Existing W9 tests now plan `MultiwayJoin`. |
| Benchmark | ENG-8 | Passed | Default-scale RMAT W9 chose and ran one multiway join. The peak was 15,638,764 bindings against a bound of 33,374,680. |
| Documentation | SQL, internals, execution | Updated | [SQL](../../docs/SQL.md), [planning](../../docs/SQL_INTERNALS.md), [execution](../../docs/EXECUTION.md) and [session settings](../../docs/CONFIGURATION.md). |
| Verification | Repository gates | Passed | All targets passed with 1,225 tests and six ignored. Graph SQL contributed 23 passes and one ignored latency gate. Release concurrency passed all 18 tests. |

## Bitsets and aggregates (G6.1)

`INT`, `BIGINT` and `UINT64` have checked shift counts, signed or unsigned right shift and width-aware `bit_count`. Boolean AND and OR reuse Boolean minimum and maximum. The integer folds use a 64-bit pattern and a presence flag per group. Spilled partials are nullable values of the original type. Only XOR needs to retain distinct arguments.

## Cyclic joins (G6.2)

[Phase 3c](../../src/sql/opt/wcoj.rs) follows binary join ordering. Union-find groups equal columns into variables. GYO reduction removes acyclic inputs. Eligible cores have 3–12 distinct non-recursive inputs and 2–16 variables. The optimizer replaces the chosen core with one `MultiwayJoin` and orders the remaining inputs around it.

- In `auto` mode, both costs include the sum of input sizes. The multiway cost adds the best AGM bound among integral edge covers and the uniform fractional cover. The binary cost adds estimates for every non-final join in the selected tree. Each key's degree estimate comes from `max_freq × rows` or the whole input size when statistics are missing, as for W9's `DISTINCT` CTE. A strictly lower multiway cost wins. The `on` and `off` settings force or disable eligible rewrites. A setting change invalidates prepared plans. Incremental views always use binary joins.
- Variable order minimizes the estimated prefix bound greedily, breaking ties by coverage and then by applicable predicates. Ordered integer comparisons such as `a < b` prune candidates as the variables bind. Other conditions remain residual filters.
- [The operator](../../src/exec/pipeline/multiway_join.rs) reuses spools across pure renames, so the three aliases of `ue` in W9 read one spool. Signed integer keys have their sign bit flipped after widening. Unsigned keys keep their bits. Other keys use interned canonical bytes. Rows sort by variable order and each trie node is a row range. The smallest range proposes candidates. Other inputs use binary search or a lazy per-worker child hash map for nodes with at least 64 rows. A complete binding emits all combinations of matching rows through Arrow `take`. Workers share the in-memory inputs and claim chunks of first-variable runs.
- **Spill differs from the original plan.** Partitioning on just the first variable would broadcast a whole input into every triangle partition. HyperCube partitioning chooses up to three grid variables to cover the inputs. Each covered input splits on one of its variables using `RadixPartitionWriter`. A worker filters the stripe on the other grid coordinates it holds. Inputs outside the cover load once and are shared. Every complete binding belongs to exactly one cell. The grid targets a third of free memory per worker for a cell, subject to a cap on resident readers.
- `ExecutionStats` exposes `multiway_joins`, `multiway_partitions` and `multiway_peak_rows`. The peak is the largest count of partial bindings at any variable depth across workers and cells. `EXPLAIN ANALYZE` reports it as `peak_intermediate_rows`.

## Sideways information passing (G6.3)

The runtime recognizes a PAX scan or a captured spool feeding an inner or semi join on one integer column, including through plain column projections. The scan filter runs on batches before join probes, including within inline step pipelines. It skips rows, sometimes whole batches, after reading the source. It does not prune physical PAX pages. An optional `BlockedBloomFilter` uses the smaller of 32 KiB and 1/128 of available memory per summary. The range works independently of Bloom admission. A scan unable to fund its selection passes the input to the exact join.

- Each round-local fixed-key RAM hash build supplies its actual keys. Hoisted builds and Grace joins are unchanged.
- For `KeyedStateLookupJoin`, filtering an accumulated index with just the current delta would lose valid matches. The coordinator extends summaries when installing each frontier, including after index spill. Mode I tracks all state keys. Mode F tracks previous deltas for old lookups and all deltas through the current round for new lookups.
- `sip_uses_the_current_hash_build_each_round` skips 13 of 16 rows over four rounds. `sip_prunes_invariant_edges_without_losing_earlier_frontiers` compares Mode I and Mode F results with the unfiltered reference, checks `sip_rows_skipped > 0` and verifies resource release. The counter belongs to the test profiler.

## Verification

- The final `cargo test --locked --all-targets` run passed 1,225 tests across 33 targets with no failures and six ignored tests. This includes both SIP regressions and the X7 matrix at 64 KiB with one and four workers.
- `graph-bench --queries w9` on default RMAT (65,536 vertices, 1,048,576 edges, four workers) returned 15,638,764 triangles. The gate checks both `EXPLAIN` and execution, using the triangle count as the join output cardinality. The bound is twice the triangle count plus twice the generated edge count. The SQL tests separately use the sum of input sizes over aliases, including both directions for each four-cycle input.
- The initial 64 KiB X7 run reproduced a memory error on the 1,280-edge RMAT four-cycle fixture. The partitioner now budgets for resident stripe readers, releases empty cells and lazy maps before loading the next cell, and can retry a skewed cell with finer hash buckets from the same files. A retry happens before the first output and partitions the parent cell into disjoint children. Five extra bits per dimension bound the retry depth for unsplittable keys. The regression now uses 64 KiB.
- The W9 gate also passed with `--scale 9 --edge-factor 12`, both in memory and with `--mem-mb 1` (191 KiB spilled). Both runs reported 18,489 triangles and peak rows against a limit of 49,266.
- Five consecutive runs of the RMAT W9 and X7 tests passed with the tighter X7 limit. `cargo fmt --all -- --check`, `cargo clippy --locked --all-targets -- -D warnings`, `git diff --check` and `cargo test --locked --test docs_tests` passed.
- `cargo test --locked --release --test concurrency_tests` passed all 18 tests. The final release concurrency and default-scale benchmark runs used `CARGO_PROFILE_RELEASE_LTO=off` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=8` to shorten compilation. These were environment overrides only. Database and spill files were on local ext4 under `/var/tmp`.
