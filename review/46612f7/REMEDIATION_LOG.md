# Component 1 remediation log

## Baseline

- Work started on clean `main` at `9e1cc9d4e2c319f7170d03695ef8b3c029bd0066`. Audit target was `46612f7`. Rust and Cargo were 1.95.0.
- `cargo test --locked --all-targets` and `cargo test --locked --release --all-targets` each passed 281 tests across 22 binaries. `cargo test --locked --doc` passed two doctests.
- `cargo build --locked --all-targets`, `cargo check --locked --all-targets` and `cargo clippy --locked --all-targets` passed. Clippy emitted the existing lint warnings.
- `cargo fmt --all -- --check` exited 1 with 123 diff blocks. Formatting scope follows the Phase 3 plan and repository instructions.
- Raw local validation logs are under `/tmp/fdb-remediation-46612f7/`. These results are for the remediation baseline. The original audit logs are preserved separately in this directory.

## Scope decisions

The 19 IDs in the audit report govern inventory. The README's report link describes 18 findings, while its verdict and the report itself count 19. The Phase 3 plan governs the scoped requirements. Earlier review directories relate to other audited commits. The original probe suite and mutations were used as historical evidence. Defensive tests will exercise the corrected contracts with local fixtures.

## Baseline follow-up

The existing batch unit group (six tests) passed 20 consecutive invocations of the baseline debug binary. The historical artifact-related flake described in REPORT.md §10 did not recur. Rust toolchain baseline Clippy reported 10 non-summary warnings.

## Batch A — batch contracts

- The batch-contract agent's patch was inspected in the shared checkout. The coalescer checks schemas and explicit weight invariants before accepting input, rejects pushes after successful finish, and assembles each general-path chunk before committing queue changes. A validated input can be followed by a rejected input and still finish normally. An internal assembly error remains visible on finish because Arrow's column assembly can mutate before returning an error.
- Arrow 60.2 provides a checked `take_record_batch` that builds zero-column results with an explicit row count. The patch reuses it and validates weighted inputs. For C1-N01, slice now checks the length against rows remaining at the offset before calling Arrow.
- 13 batch units and 8 vectorized SQL/scan integration tests passed. `cargo check --locked --all-targets`, `cargo clippy --locked --all-targets` (same 10 baseline warnings), scoped rustfmt and `git diff --check` passed. The first unit build exposed a type inference error in two test metadata fixtures. The agent corrected those fixtures, and the final gate passed.

## Compatibility fixture

The baseline release CLI created and checkpointed an indexed database containing an inline string, an out-of-line string and a NULL. The expected ordered scan, zero-column count, and indexed lookup results are captured in `/tmp/fdb-remediation-46612f7/compat-baseline-queries.log` for comparison with the final build.

## Batch B — view ownership

- The buffer-ownership agent's changes were inspected against Arrow 60.2. Concat and the coalescer compact disproportionate view allocations. The fast path separates a buffered tail when Arrow would otherwise assess the entire source. The general path compacts a final remainder once. Inline descriptors and validity buffers can also be detached when their allocation is disproportionate.
- Counts that sum capacities can count aliases to the same allocation. The independent-source regression verifies distinct backing pointers before concat and checks retained capacity after it. Zero-copy selection remains available for streaming. The next batch applies the owning helper where the engine retains work.
- Restored the no-view move-through branch in PAX selection and preserved the mandatory mode that detaches view payloads from pages.
- 15 batch unit tests and 8 vectorized integrations passed. Locked type-check and Clippy passed with the baseline warning set. Scoped format and diff checks passed.

## Batch C — scan and pipeline integration

- Both storage cursors now reuse the coalescer with the schema produced by the table projection. Their per-leaf path, failure flags and scan-lock lifetime are preserved. Storage `_weight` projection continues to use its existing Arrow column.
- Zero-weight filtering is in the scheduler before sink consumption. A mixed-weight CTE test exercises both inline and parallel execution. It also checks retained view capacity and confirms that an all-zero batch never reaches the spool.
- Selective materialization in CTE/result buffers, join builds, sort/TopK, window input, and view-scan pending queues compacts disproportionate view allocations. TopK compacts gathered survivors, including after periodic pruning. Full sort outputs can share dense input where all rows are retained.
- 15 pipeline unit tests and 15 vectorized scan, SQL and DBSP integration tests passed. Type-check and Clippy passed with the baseline warning set. Formatting comparison matched the original 123 blocks and the diff check passed.

## Batch D — execution config and telemetry

- Database open already validated execution settings before filesystem work. The patch extends that validation to worker count and both scan sizing fields. The standalone low-level adapter still clamps its sizes.
- The stored spill directory default is `None` with a database-local effective path specified for future spilling. Stats docs explain the zero readings for features scheduled in later phases and the independence of live atomic samples. The scheduler's existing post-join count publication is sufficient for stable totals.
- Two config unit tests and four vectorized SQL integration tests passed. The open test covers each zero size independently, including an untouched filesystem path. Locked type-check and Clippy passed with the baseline warning set. A documentation search found only current execution-field names. The format comparison and diff check passed.

## Batch E — conversions and formatting

- Empty input still produces a typed empty batch for supported schemas. Row widths are checked even for zero columns, and field types are checked even for zero rows.
- A shared Arrow-to-fdb discriminator and SQL `ColumnReader` handle type resolution and scalar materialization. Cast, aggregate and window loops reuse their prepared readers. The existing public scalar accessor preserves its checked bounds and NULL semantics.
- 43 execution units and 24 vectorized SQL, SQL query and numeric integration tests passed. Type-check and Clippy passed with the baseline warning set. The global rustfmt output lost exactly two blocks, matching C1-F19. No new formatting diffs appeared.

## System-wide integration so far

Debug passed 296 tests across 22 binaries. Both doctests passed. All-target build, type-check and Clippy passed. Clippy exactly matched the 10 baseline warnings. The formatter emitted the 121 inherited diffs after the two scoped fixes. The final CLI reproduced the baseline database's exact query text output after reopen. The inspected fixture's page CRCs, table and secondary index trees, WAL and index ownership all passed. All 18 batch units passed in 20 consecutive executions of the final debug binary.

## Re-running targeted batches

| Batch | Unit command | Integration command |
|---|---|---|
| A and B | `cargo test --locked --lib exec::batch` | `cargo test --locked --test vectorized_exec_tests --test vectorized_scan_tests` |
| C | `cargo test --locked --lib exec::pipeline` | `cargo test --locked --test vectorized_exec_tests --test vectorized_scan_tests --test dbsp_tests` |
| D | `cargo test --locked --lib execution_config` | `cargo test --locked --test vectorized_exec_tests` |
| E | `cargo test --locked --lib exec::` | `cargo test --locked --test vectorized_exec_tests --test sql_numeric_tests --test sql_query_tests` |

Each batch also ran locked all-target type-check and Clippy. The format gate compares actual diff text by path with source locations normalized, and the lint gate compares each warning with its file location normalized.

While Cargo linked the release integration targets, a direct run of the freshly built release library test binary passed all 147 library tests, including C1-N01. The full release command remains the authoritative all-target gate.

## Final integration result

The repository's thin-LTO release build completed. The locked release all-target suite passed 296 tests in 22 binaries. The separate release concurrency invocation passed all eight tests. C1-N01's checked slice regression passed in both profiles. All five batches and the repository integration gate are verified. The final formatting status is the 121 inherited blocks documented in the report.
