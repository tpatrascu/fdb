# Component 1 remediation report

Review target is `46612f7` (Phase 3 Component 1). The integration baseline is `9e1cc9d4e2c319f7170d03695ef8b3c029bd0066`. See the [original audit](REPORT.md), [plan](REMEDIATION_PLAN.md), [progress ledger](REMEDIATION_PROGRESS.md), [decision and validation log](REMEDIATION_LOG.md), and [verification matrix](VERIFICATION_MATRIX.md).

## Executive summary and disposition

The five implementation batches passed their targeted verification gates. The changes address row loss at coalescer boundaries, inconsistent schema and bounds checks, excess Arrow backing-buffer retention, execution config validation, conversion consistency, and audit-specific coverage and formatting gaps. Repository-wide debug and release validation and the baseline database reopen passed.

| Inventory | Count and disposition |
|---|---|
| Original findings | 19 total. Four High, eight Medium and seven Low. |
| Verified original resolutions | 19, with finding-level evidence in the verification matrix. |
| Invalid or already resolved | 0. Findings F14 and F15 were resolved by documenting the current telemetry contract. |
| Blocked or deferred original findings | 0. Future out-of-core producers belong to their planned phases. |
| Newly discovered and resolved | C1-N01, overflow-safe slice ranges. |
| Additional coverage gaps | C1-G01–G03 closed. |

## Requirements and architecture

| Plan area | Integrated behavior |
|---|---|
| Execution config, A1–A19 | Existing fields, defaults and re-exports are retained. Database open validates worker, batch and chunk sizing. The PAX adapter retains its standalone size clamps. The guides and rustdoc describe the effective spill location. |
| Execution stats, B1–B13 | Existing counters and feeds are available to SQL and batch streams. The docs describe independent live samples and stable totals after the workers join. Phase 4 and 5 counter consumers follow the original rollout order. Database-wide aggregation sits outside the Component 1 plan. |
| ExecBatch and zero-column support, C1–C6, D1–D19, G1–G6 | Bounds, row counts, schemas, signed weights and nulls are checked where relevant. Zero-copy selection can be compacted before retention. The scheduler removes zero-weight rows at sink ingress. |
| Coalescer, E1–E10 | Ingress preflights schema and weights. Completed chunks retain order, target sizing and weight semantics. Queue updates follow successful assembly. An internal error ends the stream and remains visible on finish. |
| Conversions, F1–F10 | Empty shapes still validate their type and width. A shared column reader handles the nine types. The original plan's row-conversion behavior is provided by the existing `ExecBatch::append_rows` interface and SQL decoder. |
| Coverage and verification, H1–H10, I1–I5 | Coverage exercises retained capacity, exact chunk boundaries, input and assembly errors, zero-column gathers, config open and conversion errors. Scoped formatting addresses the two audited blocks. |

Both PAX cursor forms use the shared coalescer. Arrow view compaction uses retained capacity relative to selected bytes and also trims disproportionate descriptors and null buffers. Long-lived materialization paths use the owning helper. For page extraction, fixed-width batches move through and mandatory view payload detachment is preserved. The typed reader is prepared once per relevant array in casts, group keys and window defaults.

## Regression tests

The patch adds 15 tests and extends existing tests for compaction, cursor projection, statistics and scalar conversions.

- Batch tests cover finish idempotence, invalid ingress, internal assembly errors, exact chunk thresholds, bounds and weight invariants, independent view backing allocations, full and partial coalescer output, row conversion, scalar extraction and metadata.
- Scheduler coverage exercises zero-weight filtering and retained view capacity with inline and parallel execution. Cursor coverage checks the exact chunking of a zero-column projection.
- Config tests cover open-time rejection and the absence of filesystem side effects, along with standalone size clamping.

## Changed files and deployment

- Batch and PAX APIs and docs are in `src/exec/batch.rs`, `src/exec/mod.rs` and `src/lib.rs`.
- Integration touches `src/exec/pipeline/{agg,join,mod,scan,scheduler,sort,spool,window}.rs`, `src/exec/vec_expr.rs`, `src/sql/types.rs`, and `src/types.rs`.
- Regression and API reference changes are in `tests/{dbsp,vectorized_exec,vectorized_scan}_tests.rs`, `docs/ARCHITECTURE.md` and `docs/DBSP_ZSETS.md`.
- The original audit is preserved. The five remediation artifacts hold the implementation record.

Page, WAL and catalog layouts use the baseline format. Deployment requires no database migration or dependency upgrade. Callers must supply positive execution sizes when opening a database. Direct callers of concat or coalescing must use the declared schema and honor the terminal finish and error states.

## System-wide integration scope

Integration review followed configuration through open, scan projection through cursor and scheduler, and data flowing into joins, CTEs, sort, windows and result materialization. It checked the embedded engine's transaction and snapshot lifecycle, cancellation and retention, prepared plan reuse and storage compatibility using the existing suites. Authentication and authorization belong to the embedding application.

## Validation and readiness

| Check | Result |
|---|---|
| `cargo test --locked --all-targets` | 296 tests across 22 binaries passed. |
| `cargo test --locked --release --all-targets` | 296 tests across 22 binaries passed. |
| `cargo test --locked --release --test concurrency_tests` | Eight concurrency tests passed. |
| `cargo test --locked --doc` | Two doctests passed. |
| `cargo build --locked --all-targets` | Passed. |
| `cargo check --locked --all-targets` | Passed. |
| `cargo clippy --locked --all-targets` | Passed. Ten baseline warnings, with an exact warning-set match. |
| `cargo fmt --all -- --check` | Exit 1. The baseline had 123 diff blocks. The current 121 are identical to the baseline remainder after removing the two audited blocks. |
| `git diff --check` and original audit diff | Passed. |
| CLI compatibility fixture | Final CLI reopened the checkpointed baseline database. Ordered rows, zero-column count and indexed lookup matched the baseline byte-for-byte. |
| `pax-inspect verify` on the fixture | Passed page CRCs, table and index trees, free list, WAL checks and index-page ownership. |
| Repeat batch tests | All 18 batch tests passed across 20 consecutive final debug invocations. |

## Remaining risks

The component still relies on in-memory execution. Global enforcement of memory and spill budgets and Spine telemetry belong to the scheduled later phases. The capacity tests verify sparse-view retention and dense-buffer reuse. Workload throughput and whole-process memory under sustained load require separate measurement. The scoped formatting gate is satisfied while global formatting retains inherited failures.

## Production readiness

**Ready for integration as the Phase 3 in-memory execution component.** All 19 original findings and C1-N01 are verified. The release suite and compatibility fixture support deploying against existing data. The operator-facing configuration change is that database open now requires positive worker, batch and chunk sizes. Global formatting retains 121 inherited diff blocks, and memory-budget enforcement remains in the planned out-of-core phases.
