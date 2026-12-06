# High-severity remediation report

## Executive summary and scope

The initial audit identified 22 findings. The user set the delivery cutoff to High severity. The six original High findings and one newly confirmed High finding were fixed and passed their incremental gates. The 16 original Medium and Low findings are deferred, with partial work recorded where it came from a High fix. Final cumulative validation is running on the same source tree.

- Baseline HEAD is `8d8f96da1aaa72e08c84d40927f57ee19ab4bbd5`. The branch and working tree were clean at kickoff. The original audit documents match HEAD.
- Final candidate SHA-256 for `git diff --binary HEAD -- src tests` is `bdcc0920a63414ac32fb3ff51aa5b401a1f2ca3a9b11e998d2e1dd5a7e940c2a`.
- The original audit includes six High, thirteen Medium, and three Low findings. The original verified count is six. Zero original findings were classified invalid or already resolved. The new verified finding is F-023.

## Findings and requirements

| Finding | Original severity | Requirements | Verified change |
| --- | --- | --- | --- |
| F-001 | High | R05 | Resume index scans with bounded key copies and release index locks before callbacks and projected heap reads. |
| F-002 | High | R04 | Reuse the balanced SQL conjunction builder for pushed PAX predicates. |
| F-003 | High | R05 | Yield index batches on demand and compact reduced Arrow byte views. |
| F-004 | High | R04, R11, R12 | Compact sparse view buffers after PAX row reduction, partial filtering, and limit slicing. |
| F-005 | High | R12 | Skip source work for zero-limit stages, keep required shared producers, validate the active offset, and finalize required empty sinks. |
| F-006 | High | R02, R04 | Return an incompatible comparison error for nonnumeric Row ID bounds and preserve numeric ranges. |
| F-023 | High (new) | R05 | Match a copied physical index key to the transaction's visible heap key before returning the row, including when a library caller provides no SQL recheck filter. |

The [verification matrix](VERIFICATION_MATRIX.md) maps all R01–R14 requirements. The [progress register](REMEDIATION_PROGRESS.md) records each of the 22 original findings and F-023. Medium findings F-007–F-019 and Low findings F-020–F-022 remain deferred. F-015, F-016, F-018 and F-019 retain evidence for related index portions that shipped with the High batches. F-010 records partial coverage from validating sibling Row ID bounds.

## Architectural changes and affected components

- `src/index/mod.rs` adds physical key continuation and bounds each structure-lock acquisition to at most one leaf and 256 copied entries. `src/db.rs` uses transaction-bound projected heap reads to recheck exact keys. `src/exec/pipeline/scan.rs` emits a bounded batch at a time and counts snapshot-visible key matches before residual filtering.
- `src/sql/expr.rs` shares the balanced predicate fold with PAX. `src/exec/pipeline/{scan,spool}.rs` compacts sparse byte views at emission boundaries while preserving row order and signed weights.
- `src/exec/pipeline/{mod,plan,scheduler,spool}.rs` resolves zero input demand before initializing sources and walks producer dependencies backwards before executing required stages in topological order. `src/sql/opt/rewrite.rs` preserves clauses whose LIMIT/OFFSET expressions still require validation.
- `src/exec/pipeline/scan.rs` validates Row ID bounds before deriving the half-open range. An incompatible upper expression is now observable when a lower expression has already made the range empty. The query runtime validates downstream limit clauses first, so that ordering can determine which error surfaces when several clauses are invalid. Plan compilation also observes pre-existing cancellation before opening a plan stream.
- `tests/sql_numeric_tests.rs` and `tests/vectorized_exec_tests.rs` contain SQL-level regressions. Other regressions live alongside the scan, spool, and scheduler code.

## Regression coverage and integration

Fourteen new tests exercise lazy index pulls across a writer and vacuum, current versus older snapshots, compact index output, terminal source errors, balanced PAX conjunctions, sparse UTF-8 and binary buffers, exact weighted rows, zero-demand scheduling, SQL zero limits and invalid offsets, shared CTE producers, empty aggregates, and Row ID errors and numeric boundaries. Existing index and scheduler regressions were also strengthened. The [remediation log](REMEDIATION_LOG.md) preserves the before-fix failures, exact cumulative fingerprints, and independently reported results for every incremental gate.

The secondary-index milestone passed targeted tests, 32 affected integration tests, and all 8 release concurrency tests on its integrated tree. The later gates rechecked index/PAX source tests alongside streaming and SQL behavior. Final system review traced lock release, transaction visibility, resume ordering, source and buffer lifetime, early cancellation, and required producer/sink execution on the cumulative candidate.

## Final cumulative validation

The exact-tree F-006 gate passed two bound unit tests and all nine SQL numeric tests. The system gate uses the same workspace and source fingerprint. The verifier ran Rust and Cargo 1.95.0 on Linux x86_64.

| Exact command | Exit | Result |
| --- | --- | --- |
| `cargo build --locked` | 0 | Build passed. |
| `cargo check --locked --all-targets` | 0 | Type checking passed. |
| `cargo test --locked --all-targets` | 0 | 357 passed in 22 suites, 0 failed or ignored. Up from 343 passing baseline tests. |
| `cargo test --locked --doc` | 0 | 2 passed, 0 failed or ignored. |
| `cargo clippy --locked --all-targets` | 0 | Five library and five bin/test warnings match the baseline. |
| `cargo fmt --all -- --check` | 1 | Same 120 pre-existing format hunks, with the same removed and added formatting lines. |
| `git diff --check` | 0 | Patch whitespace check passed. |
| `cargo test --locked --release --all-targets` | Running | Final release gate. |
| `cargo test --locked --release --test concurrency_tests` | Queued | Exact-tree concurrency rerun. |

Raw logs are preserved under `/tmp/fdb-audit-9e88e40-high-final-*.log`. The [remediation log](REMEDIATION_LOG.md) records the clean-baseline commands and logs.

## Remaining risks and production readiness

The current database and WAL formats apply. The patch can ship through the normal binary build and needs no data conversion. The High fixes have individual verification evidence. Full-audit production readiness remains open because the requested cutoff leaves the broader audit unresolved. Deferred risks include live-head DBSP view reads inside explicit transactions, optimizer error parity on other access paths, limit and size arithmetic, and validation gaps in public APIs outside the repaired scan path. The optional OFFSET limit hint is separate from index scan correctness and lazy delivery. Sustained throughput was not benchmarked in this remediation.

## Model routing

The repository host configuration requests GPT-6.2 Sol with high reasoning. The active root session provided no independent model or effort readout. Remediation used the runtime's GPT-6.2 Sol High specialist role. Baseline, before-fix, incremental, and final execution used the GPT-6 Luna High verifier role. The root reviewed the code, failures, integration contracts, and acceptance evidence. The [remediation log](REMEDIATION_LOG.md) records the specialist handles and tested tree identities.
