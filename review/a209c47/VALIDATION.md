# Validation at the reviewed commit

Target `a209c47e445cc17341d217e07a3da15fa9447e10`; parent `5b3fa67`. Application source remains unchanged in both detached audit worktrees.

## Build

`cargo build --locked` passed. Cargo.toml and Cargo.lock are unchanged by this commit; no new dependencies.

## All target tests

`cargo test --locked --all-targets` passed **81 tests**, zero failures. Counts: 11 library units; 5 concurrency; 6 DBSP; 5 index; 5 MVCC; 3 PAX page; 8 recovery; 4 SQL index; 7 SQL numeric; 10 SQL query; 7 SQL base; 7 SQL transaction; 3 vectorized scans. Binary unit targets contain zero tests. The command compiled the exact target in the isolated worktree.

## Release concurrency

`cargo test --locked --release --test concurrency_tests` passed **5 tests**, zero failures. Passing tests omit the indexed-key update plus concurrent vacuum schedule reproduced by F1.

## Static analysis

`cargo clippy --locked --all-targets` passed with warnings. Complete retained output: [clippy.log](clippy.log). Warnings include is_multiple_of, type complexity, map entry and loop/style suggestions; they were not treated as correctness evidence.

## Formatting

`cargo fmt --all -- --check` failed. Target output contains 130 diff sections; the immediate parent also fails with 106 sections. New changed sections include index-aware database/SQL/diagnostics code; the failure is not wholly introduced here. No formatter was applied. Logs: [format.log](format.log), [parent-format.log](parent-format.log).

## Independent behavioral probes

| Probe | Result | Evidence |
| --- | --- | --- |
| Indexed-key update versus concurrent vacuum | Live key lost, remains missing after checkpoint/reopen | vacuum_race.rs; vacuum_unique_race.rs and log |
| UNIQUE enforcement after vacuum race | Duplicate accepted as RowId 2 | vacuum_unique_race.log |
| Failed-build ID reuse, same-name retry, drop-table/reopen/recreate | New index lookup changes from valid result to CorruptPage on reopen | repro_storage/*.rs and *.log |
| Numeric comparison matrix | 1,000 indexed comparisons against scalar projection; 14 mismatches, all signed-zero ranges | numeric_matrix_probe.rs and log |
| Before/after adding float index | REAL and DOUBLE each omit signed-zero row in exclusive range | numeric_probe.rs and log |
| Float uniqueness contract | Scalar signed-zero equality false; UNIQUE treats values as duplicate | numeric_unique_probe.rs and log |
| Catalog-full CREATE INDEX | Error leaves live index; index absent on reopen | failed_ddl.rs and log; separate reviewer reproduction |
| Actual parent/target format compatibility | v1 rejected by v2; checkpointed v2 rejected by v1 | compatibility_probe.rs and log |
| Interrupted index build | 74 orphan pages / 606,208 bytes remain after maintenance | interrupted_build_probe.rs and log |
| Deep tree with wide randomized keys | Root level 3; 1,000 raw and SQL lookups, ranges, delete/vacuum and reopens pass | deep_index_probe.rs and log |
| Indexed versus expression join | Reviewer ran 128 INNER/LEFT query pairs; all matched | sql_correctness.md |

All six canonical findings were independently inspected and reproduced by the primary reviewer. Positive deep-tree and differential-join experiments were run by specialist reviewers and their source/method reviewed by the primary reviewer. The compatibility probe linked the actual parent sources compiled against the same locked dependency artifacts, not a fabricated old-format file. The interrupted-build probe used an actual checkpoint disk image plus a complete-frame WAL prefix; it models a crash boundary, not a hardware power failure.

## Reproduction instructions

Use the detached target worktree `/tmp/fdb-audit-a209c47` or create a fresh checkout of the exact hash. Run `cargo build --locked`, then compile any standalone probe with `rustc --edition=2024 probe.rs -L dependency=TARGET/debug/deps --extern fdb=TARGET/debug/deps/libfdb-HASH.rlib -o /tmp/probe` and run the resulting executable. Substitute the absolute probe path and actual target/dependency paths. Review probes create uniquely named temporary database directories; none alters repository application files. Compatibility probes additionally require the parent library. Concurrent race iteration counts depend on scheduling; deterministic orchestration is recommended for permanent regression tests.

No hardware fault injection, sanitizer/Miri, measured performance benchmark, cross-platform run or systematic exhaustive concurrency model checking was performed.
