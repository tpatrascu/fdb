# Group commit remediation progress

Baseline `73b3030` on `main`. Build and 139 debug tests passed. Clippy exited 0 with ten existing warning sites. Rustfmt exited 1 with 133 existing diff hunks. The user requested serial remediation.

| ID | Severity | Status | Workstream | Dependencies | Changed files and evidence |
| --- | --- | --- | --- | --- | --- |
| GC-01 | Medium | VERIFIED | Commit pipeline | — | `src/db.rs`; injected view panic passed in both commit modes, group commit 6/6, Clippy sites and formatting baseline unchanged. |
| GC-02 | Medium | VERIFIED | WAL | — | `src/wal/manager.rs`; sole committer skips delay, controlled early exit at four waiters; WAL unit 8/8 and group commit 6/6. |
| GC-03 | Medium | VERIFIED | WAL | — | `src/wal/manager.rs`; late follower, retained error and retry test, WAL unit 6/6. |
| GC-04 | Medium | VERIFIED | Failure handling | GC-01, GC-03, GC-15 | `src/db.rs`, `src/dbsp/view.rs`, `src/wal/manager.rs`; actual Stage 1/2 failure and leader write/sync unwind, WAL unit 7/7 and group commit 6/6. |
| GC-05 | Low | VERIFIED | MVCC | — | `src/mvcc/txn.rs`; out-of-order rejection and aborted frontier tests passed, MVCC unit 7/7 and group commit 6/6. |
| GC-06 | Low | VERIFIED | MVCC | GC-05 | `src/db.rs`, `src/mvcc/txn.rs`; direct routing guard and next real commit verified; MVCC 7/7 and type check passed. |
| GC-07 | Low | VERIFIED | WAL | — | `src/wal/manager.rs`; scripted concurrent write-only spill tested byte order and distinct written/durable watermarks. |
| GC-08 | Low | VERIFIED | DBSP | — | `src/db.rs`, `tests/group_commit_tests.rs`; malformed input rejected before mutation and a view seeded from the valid committed row. |
| GC-09 | Low | VERIFIED | WAL | GC-13 | `src/wal/manager.rs`; exactly two replacement frames plus exact file size counted even across a directory retry. |
| GC-10 | Low | VERIFIED | WAL | — | `src/wal/manager.rs`; capped capacity retained and reused on next swap, WAL unit 10/10. |
| GC-11 | Low | VERIFIED | Repository | — | `.gitignore` and index-only removal; local settings file still exists and Git ignores it. |
| GC-12 | Low | VERIFIED | Tests | GC-02, GC-03 | `src/wal/manager.rs`, `tests/group_commit_tests.rs`; scripted two epochs and exact telemetry; single-CPU WAL 8/8 and integration 6/6. |
| GC-13 | Low | VERIFIED | WAL | — | `src/wal/manager.rs`; old LSN barrier retry passed in both sync modes; recovery 13/13. |
| GC-14 | Low | VERIFIED | DBSP | — | `src/dbsp/view.rs`, `src/db.rs`, architecture docs; exact-path reader progressed during blocked sync; group commit 7/7. |
| GC-15 | Low | VERIFIED | Recovery | GC-03 | `src/db.rs`, `src/mvcc/txn.rs`, `src/wal/manager.rs`, `src/error.rs`, architecture docs; injected I/O fault, commit/abort replay and unknown outcome regression, recovery 13/13. |
| GC-T05 | Low | VERIFIED | DBSP tests | — | `tests/group_commit_tests.rs`; weighted COUNT upper and SUM lower limits, absent commit marker and rejected rows after reopen. |
| GC-T06 | Low | VERIFIED | WAL tests | GC-12 | `src/wal/manager.rs`, `tests/group_commit_tests.rs`; scripted two epochs and exact telemetry; single-CPU WAL 8/8 and integration 6/6. |
| GC-T07 | Low | VERIFIED | Recovery tests | GC-13 | `tests/group_commit_tests.rs`; actual two-frame replacement between two concurrent writer waves, all rows recovered. |
| GC-T10 | Low | BLOCKED | Durability testing | Privileged fault-injection environment | `dmsetup version` cannot open `/dev/mapper/control`; the session lacks CAP_SYS_ADMIN and has no installed guest runner. |
| GC-N01 | Low | VERIFIED | MVCC | GC-05 | `src/mvcc/txn.rs`, `src/db.rs`; aborted tail reopen regression and recovery 13/13 passed. |
| GC-N02 | Medium | VERIFIED | DBSP | GC-01 | `src/dbsp/operator.rs`, `src/dbsp/view.rs`, group commit test; wide intra- and inter-commit accumulation, reopen and retractions verified. |
| GC-N03 | Medium | VERIFIED | WAL | GC-04 | File offset captured before drain, failed rollback retained for retry, contiguous stream tested after write error and unwind. |
| GC-N04 | Medium | VERIFIED | DBSP | GC-N02, GC-14 | Products checked before WAL, wide cancellation verified, split-page seeding regression passed; independent inspection, group commit 12/12, DBSP and SQL 20/20. |
| GC-N05 | Medium | VERIFIED | Commit pipeline | GC-04, GC-15 | `src/db.rs`; both commit modes resume after durable cancellation and preserve later view writes and reopen. |

GC-T10 remains blocked. The independent DBSP and MVCC inspections used clean detached worktrees. Both temporary checkouts were removed after review. The active branch holds the remediation patch, with the local settings removal staged and the local copy preserved.

| Adjacent observation | Severity | Status | Scope and evidence |
| --- | --- | --- | --- |
| GC-X01 | Medium | DEFERRED | Native row-weight update and retraction arithmetic predates this audit. `btree::add_weight` can overflow a signed stored weight, and row retraction can negate `i64::MIN` before reaching view preparation. |

## Final integration

The debug suite passed 160 tests and the release suites passed 79. Both original audit probes passed. On one CPU, the WAL suite passed 10 tests and group commit passed 12. Clippy sites and formatting hunks match the baseline. The durable benchmark reached 3.79× throughput with 81 grouped sync epochs for 320 transactions. [Final remediation report](../REMEDIATION_REPORT.md#group-commit-remediation-report)
