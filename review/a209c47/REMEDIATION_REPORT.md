# Completed remediation of the secondary-index review

Reviewed commit: `a209c47e445cc17341d217e07a3da15fa9447e10`.
Remediation baseline: `6424f754db9a473d7b8cf299d9e8ba6ec0c23f77` on `main`.
Final continuation: 2026-12-03. See [the original audit](REPORT.md),
[the detailed progress ledger](REMEDIATION_PROGRESS.md),
[the decision log](REMEDIATION_LOG.md), and [the verification matrix](VERIFICATION_MATRIX.md).

## Result

The six canonical findings F1–F6 and SQL-01 are fixed. The previous agent's independent
review fixes were preserved and checked. The unfinished hint-sweeper failure was diagnosed
and fixed, and two additional defects in the remediation were corrected. The named coverage
gaps T1–T9 now have permanent tests, including deterministic storage failure injection.

This report supersedes the earlier draft's 116-test counts and its deferrals of N1, N5 and
fault injection. Historical measurements and decisions remain in REMEDIATION_LOG.md.

## Original findings

| Finding | Final behavior and evidence |
| --- | --- |
| F1: vacuum removes a revived live key | Indexed insert/update holds a shared maintenance lock across base and index mutation. Vacuum surveys without excluding writers, then rechecks and prunes each batch of at most 256 candidates under the exclusive lock. A deterministic revived-key regression and concurrent indexed-vacuum stress verify candidate completeness and UNIQUE enforcement, including after reopen. |
| F2: index ID reuse redirects recovered roots | IDs are reserved before building and never reused. `IndexBuildBegin` records ownership before the root image is logged. Recovery advances identity watermarks from index WAL and keys root replay by table and index, checking page ownership. Failed-backfill retries and DROP TABLE/reopen/recreate histories pass. |
| F3: float key order disagrees with comparisons | Key encoding preserves IEEE total order, including distinct signed zeros and signed NaNs, matching scalar, Arrow and DBSP comparisons. Comparator-parity units and indexed/unindexed SQL differential tests cover bounds, cross-type parameters, composite keys, mutations, UNIQUE and reopen. |
| F4: catalog-full DDL publishes phantom objects | CREATE TABLE, CREATE TABLE WITH INDEXES, CREATE INDEX and ALTER ADD COLUMN validate a prospective catalog before publication. Capacity failures preserve live metadata, constraints and checkpointability. Queued catalog records retain their publication and pages on uncertain I/O failures; see N7. |
| F5: false compatibility/downgrade instructions | Storage documentation states exact format-version equality, no in-place migration/downgrade, and export/reload as the migration path. Foreign-version opens give an actionable error. Fixtures test both older and newer versions without modifying rejected files. |
| F6: interrupted builds leak index pages | Recovery traces root images, split images and index mutations and retires unpublished builds, preserving later page owners and drop retirements. Crash-prefix tests include an empty root after its image, splits, pre-publication and repeated interruptions. `pax-inspect verify` detects checkpointed orphan index pages and index-tree cycles. |
| SQL-01: unsupported options silently accepted | Deferred/unenforced constraints, unsupported index methods in every parser field, INCLUDE and CONCURRENTLY are rejected. Every trailing USING option is checked, so BTREE cannot conceal a later HASH. Supported immediate/BTREE forms remain accepted. |

## Additional defects and review follow-ups

| Item | Disposition |
| --- | --- |
| N1: transient directory-lock failures during fork/exec | Fixed with a bounded retry for WouldBlock. Concurrent subprocess/reopen regression passes; a genuinely live competing database handle is still rejected. |
| N2: meta-page diagnosis hidden by fallback error | Fixed: preserve the original error when no checkpoint backup exists. Valid checkpoint-image recovery remains covered. |
| N3: build-root allocation watermark | Retained as defensive hardening. No reachable standalone failure was constructed, so this is not counted as a reproduced defect. |
| N4: failed ALTER leaves an undurable schema | Fixed by validating the replacement catalog entry before changing the live schema. Regression checks schema shape/version, checkpoint, later writes and reopen. |
| N5: flaky hint-sweeper overcount | Fixed at the split snapshot/install race. Source and next-sibling leaf latches now span staging through installation, preserving hint stamps. A deterministic unit fails unfixed with 401 stamps for 201 rows and passes fixed, including reopen. The formerly flaky background regression passed 50 consecutive debug runs. |
| N6: REAL display gains extra digits | Fixed by preserving float width during formatting while retaining negative-NaN text. The SQL CAST regression fails unfixed (`0.10000000149011612` instead of `0.1`) and passes fixed. |
| N7: failed WAL spill later publishes freed index pages | Fixed: catalog records use an infallible buffered append, followed by publication, installation and explicit flush. Ordinary append could return an I/O error after queuing the record, which made the prior cleanup unsafe. Injected WAL write and sync failures now retain the index and its pages; later commit/reopen preserves indexed lookup and uniqueness. |
| Prior independent reviewer findings | Root-image attribution, dropped-build reclamation, diagnostic false positives, reported format version, lock-order documentation, bounded vacuum exclusion, test-hook gating, parser-option coverage and float-bound tests are retained. The final implementation was inspected and validated without launching additional agents. |
| Post-append creation error | Explicit uncertain outcome, covered by N7 regressions. A failure after queuing the catalog can still recover as a successful creation, so the object and its pages remain published. Rolling them back would be unsafe. |

## Coverage and validation

The suite grew from 101 baseline tests to **123**. The four tests added in this continuation are:

- `db::tests::leaf_split_preserves_hints_stamped_during_its_snapshot_window`
- `db::tests::failed_catalog_wal_write_keeps_its_published_index_pages`
- `db::tests::failed_checkpoint_io_preserves_committed_indexed_rows_on_reopen`
- `float_text_preserves_width_and_nan_sign`

The existing SQL-01 regression also gained repeated-USING cases. Existing tests retain deep-tree
height assertions, prepared-plan invalidation for each index consumer, multi-constraint/nullable/
primary-key-changing upserts, catalog-full failures, crash prefixes and concurrent maintenance.

| Check | Result |
| --- | --- |
| `cargo build --locked` | Passed |
| `cargo test --locked --all-targets` | 123 passed, 0 failed |
| `cargo test --locked --release --all-targets --jobs 2` | 123 passed, 0 failed |
| `cargo test --locked --release --test concurrency_tests` | 6 passed, 0 failed |
| Formerly flaky background-hint test | 50/50 consecutive debug runs passed |
| `cargo clippy --locked --all-targets` | Passed; same 10 existing warnings |
| `cargo fmt --all -- --check` | Existing failure only: 133 sections, identical per-file counts to a fresh archive of baseline HEAD; no added sections |
| `git diff --cached --check -- docs src tests` | Passed; raw audit logs and Markdown hard breaks preserved verbatim |
| CLI creation, indexes, indexed reads, VACUUM, CHECKPOINT, reopen | Passed |
| `pax-inspect verify` and `summary` on the checkpointed CLI fixture | Passed; no orphan index pages; format version 3 reported |
| New defect regressions with fixes temporarily removed | Hint race, float widening and catalog-spill regression each failed as expected; original source bytes restored before final validation |

The first overlapping release build hit a temporary linker-object collision. The serial retry
passed all tests, but Cargo replayed the old diagnostic from its fingerprint cache. Removing only
that stale generated diagnostic yielded a clean command exit and 123/123 passing tests. Initial
and final logs are retained in [final-validation/](final-validation/). No source changed during
these retries.

## Compatibility and remaining limits

**The on-disk format changes from version 2 to version 3.** Existing version-2 databases must be
exported with a compatible build and reloaded into a new database; this build refuses them.
Checkpointing does not migrate or downgrade a file. No dependencies changed.

Test-only failure hooks are compiled out of normal builds and add no public runtime API.
The changes add the documented maintenance lock, build-begin WAL record, ownership helper and
format-version error; `index::init_empty_index_root` is replaced by `index::begin_index_build`.

Deterministic write/sync failures and selected crash prefixes are covered; exhaustive partial
writes, real power loss, malformed-file validation everywhere and performance claims are not
established. Old orphan pages whose build records have already been truncated are diagnosed,
not retroactively repaired. The inherited interrupted table-only root-allocation leak remains
outside this secondary-index audit. These are stated limits, not unfinished canonical findings.

## Integration

All application, regression-test, documentation and review-artifact changes are integrated
in the local `main` commit containing this report. No remote push was requested.
