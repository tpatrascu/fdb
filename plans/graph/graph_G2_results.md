# Graph G2 results

Tracking [phase G2](graph_plan.md#phase-g2-recursion-core-keyed-iteration--loop-invariant-execution).

| Step | Scope | Progress |
| --- | --- | --- |
| G2.1 | CTE syntax, branch binding, limits | Implemented |
| G2.2 | IR, optimizer, view validation | Implemented, including correlated lower-stratum queries |
| G2.3 | Invariant builds | Passed both 100k release profiles |
| G2.4 | Keyed state, lookup joins | Snapshot replacement and cancellation passed under 256 KiB |
| G2.5 | Round reuse, frontier and resource accounting | Passed the release latency gates |
| Verification | W1–W8, W11, W12, repository checks and docs | Passed, including the forced-spill matrix |

Builds and database tests use local ext4 under `/var/tmp`. Cargo uses four jobs, no debug symbols for the dev profile, and release overrides `CARGO_PROFILE_RELEASE_LTO=false` and `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16` to bound compiler resource use.

## Implementation notes

- The parser uses the CTE alias token location to identify each nested WITH member. Binding probes branches in their lexical scopes before freezing the unified anchor types.
- Fresh SSA leaves identify working and state reads. The optimizer discounts invariant builds across 16 rounds. The driver keeps a dependency mask on one validated plan and retains invariant producer handles across rounds, including reusable Grace readers.
- The keyed store uses Arrow batches indexed by canonical ordered keys and promotes to a query-accounted sort-prefix spine. A separate per-round key index checks collisions across batches. Working rows are installed after the step readers finish. The next frontier contains changed rows by default, or all candidates with `KEEP UNCHANGED`. A duplicate fails the entire query, even if the second copy is unchanged or in a different batch.
- A fused sink handles full-row UNION discoveries. Thin RAM pipelines reuse compiled operators and worker locals. Singleton grouped column MIN/MAX avoids building aggregate tables, with a fallback to ordinary aggregation on a second row. Stateful and spilling operators get fresh per-round state.
- All ten G2 workloads passed on the eight standard graphs with one and four workers and with two workers under a 256 KiB statement cap. Recursive matrix fixtures use a 0.025 spill trigger ratio to exercise disk paths even for tiny graphs. A separate 768-row rotation test confirmed physical spill, snapshot semantics, cleanup and cancellation.

## Coverage

| Area | Verification |
| --- | --- |
| Graph oracles | W1 BFS, W2 directed and undirected reachability, W3 weighted paths with parent ties, W4 weak components, W5 PageRank, W6 personalized rank, W7 core peeling, W8 DAG levels, W11 label propagation, W12 single- and multi-source Brandes |
| Execution matrix | Path, cycle, star, grid, clique, disconnected, random and RMAT graphs. The constrained runs assert that each recursive query wrote spill data. All modes check memory and spill-file cleanup. |
| Numeric comparisons | Integer and tuple results use exact multiset equality. PageRank and Brandes use absolute tolerance 1e-9 against independent floating-point oracles and exact canonical multiset equality between engine configurations. |
| Semantics | Multi-branch and nested CTEs, preserved-side joins, correlated lower-stratum queries, null and null-safe lookups, duplicate anchors and steps, cross-batch collisions, default and KEEP termination, both limits, cancellation and incremental view rejection |
| CLI checks | Verified keyed semi-join selection for IN, the recurring scan warning, windowed iteration, variable-width payload replacement, reversed composite-key joins and residual left joins. |

## Design choices

The driver partitions stages using a dependency mask instead of copying two plans. It always favors building the invariant side of a mixed join. Full-key probes require compatible physical types. Expressions outside the recognized projection and filter shapes use ordinary joins over a snapshot. General state scans cost `O(|S|)` per round. In-memory frontiers still use a sealed spool handle for sharing among readers. General LATERAL syntax and planning remain in G3. No persisted layout changed.

## Verification

| Command | Result |
| --- | --- |
| `cargo test --locked --all-targets --no-fail-fast` | 1,153 passed, 0 failed, 6 ignored. Includes 780 library tests, the documentation gate and all nine regular graph tests. The ignored graph timing test was run separately in release mode. |
| `cargo test --locked --release --test concurrency_tests` | 17 passed |
| `cargo clippy --locked --all-targets -- -D warnings` | Passed |
| `cargo fmt --all -- --check` and `git diff --check` | Passed |
| `cargo test --locked --release --lib recursive_path_builds` | Passed for both UNION reachability and keyed BFS. Each built the invariant hash table once, with 99,999 build rows and 100,000 probe rows. |
| `cargo test --locked --release --test graph_sql_tests g2_path_latency -- --ignored --nocapture` | Passed both timing gates. |

### Release path measurements

The final run used one worker after the other builds and test suites finished. Timing covers SQL execution through result collection on a preloaded directed path with 100,000 vertices.

| Query | Elapsed | Mean per round | Gate |
| --- | ---: | ---: | --- |
| UNION reachability | 0.794 s | 7.94 µs | ≤ 20 µs per round |
| Keyed BFS with grouped MIN and NOT EXISTS | 1.572 s | 15.72 µs | < 5 s total |

The test enforces the mean round budget on reachability and the total time budget on BFS. Under simultaneous compilation and testing, the same queries took 1.292 s and 2.734 s respectively. The release measurements are specific to this machine and build configuration.
