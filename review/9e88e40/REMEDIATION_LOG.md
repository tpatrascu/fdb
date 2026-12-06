# Remediation log

## Baseline and routing

- Baseline is `8d8f96da1aaa72e08c84d40927f57ee19ab4bbd5` on `main`, synchronized with `origin/main` when inspected. Git porcelain showed no staged, unstaged or untracked user changes. The diff from audit inspection revision `50c29c6` contains only the four original audit reports.
- Workspace is `/home/gigid/dev/fdb`. Rust and Cargo are 1.95.0, host `x86_64-unknown-linux-gnu`. Baseline execution assigned to `baseline` using the host's Luna verifier role.
- Repository host config already requests GPT-6.2 Sol with high reasoning. The active root session provides no independent model/effort readout or runtime switch. Root routing relies on the existing host configuration. Specialist roles have runtime-defined GPT-6.2 Sol high and GPT-6 Luna high routing.
- All 22 audit IDs remain tracked at kickoff. Prior improvements identified by the original audit, such as the shared PAX cursor core and ordered spools, are part of the baseline. Exploit-like reports use static confirmation and bounded defensive tests.

### Baseline validation

Luna verifier `baseline` checked the requested clean revision on Linux 6.18.65, x86_64, Rust/Cargo 1.95.0. Exact command output and codes are under `/tmp/fdb-audit-9e88e40-baseline/`.

| Command | Exit | Evidence |
| --- | --- | --- |
| `cargo fmt --all -- --check` | 1 | Baseline failure, 120 diff sections across existing files. First is `src/bin/pax-bench.rs:34`. |
| `cargo build --locked` | 0 | Build passed. |
| `cargo test --locked --all-targets` | 0 | 343 passed across 22 suites, 0 failed or ignored. Includes 193 library tests and 8 concurrency tests. |
| `cargo clippy --locked --all-targets` | 0 | Five baseline library warnings and additional target-specific warnings. |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 passed, 0 failed or ignored. |

## Secondary-index cursor before-fix verification

- The Sol High `index_scan` specialist added two bounded fixtures. Luna `index_before` confirmed a test-only source diff. At baseline HEAD with source/test diff SHA-256 `48bb848ae1ed25158c4e435d8f9ed3015e164ea0b9bcaddaafdbdfc34c597025`, `cargo test --locked --lib index_scan_source_` exited 101, 2 failed and 192 filtered.
- `index_scan_source_pulls_incrementally_across_splits_and_vacuum` observed 16 scanned rows on the first pull, expected 3. This establishes eager work in F-003 with ordinary data.
- `index_scan_source_prefix_range_mvcc_recheck_and_limit` returned a row at price 21 whose current key lay outside the requested index prefix. Expected the next valid row at price 30. This newly confirmed direct scan correctness defect is F-023 and shares the F-001/F-003 cursor change. The old implementation relied on optional recheck predicates and tracked only RowId identity.
- Raw evidence is in `/tmp/fdb-audit-9e88e40-index-prefx.log`. Cursor stats will count snapshot-visible physical-key matches passed to the residual filters. Stale-only entries may require heap probes but do not count as eligible rows scanned.

### Index cursor implementation review

The integrated implementation in `src/index/mod.rs` limits each structure-lock acquisition to one leaf and 256 copied entries. Continuation uses an exclusive physical key inside a leaf and an inclusive high fence between leaves. The root is re-resolved for each chunk. Physical keys remain unique within an index. The vacuum horizon keeps entries needed by the active reader's snapshot.

`src/db.rs` binds a checked projected cursor to one database transaction and matches each physical key to the canonical encoding of the visible heap version. `src/exec/pipeline/scan.rs` retains one chunk of visible rows, emits its first nonempty filtered batch immediately, compacts byte views and terminates the local cursor after error or cancellation. The public candidate callback also now runs without index locks. The cursor uses the existing page, key and WAL formats.

Luna `index_after` ran `cargo test --locked --lib index_scan_source_` on source/test diff SHA-256 `5ff176afbe9f3e8515fbbc48a2edd1fa5299206f04277b75bc7b4572b31e0be2`. Exit 0, 4 passed, 192 filtered. In addition to older/current snapshots, tests exercised first-pull work, a writer and vacuum during the pause, correct finish after resume, mid-stream cancellation, byte-view retention, repeated projection, no-column output, and terminal error behavior. Raw log `/tmp/fdb-audit-9e88e40-index-after-targeted.log`. Milestone verification remains in progress.

The first integrated source diff also passed 32 index, SQL index, vectorized execution, and concurrency integration tests, 8 release concurrency tests, and all-target Clippy with baseline warnings. The formatter found new differences in the patch. The Sol specialist applied rustfmt only to those lines. Final-tree validation uses source/test diff SHA-256 `6af318bd20f3ab1f9bd2025f4540870ba6120ec85602207b4b7d5f8c0124559c`. Both versions of `cargo fmt --all -- --check` (clean baseline and final formatted tree) emit the same 120 formatting edit sections once line numbers and unchanged context are omitted. The 120 baseline edits account for all current formatting diagnostics.

### Accepted secondary-index milestone

Luna `index_final` verified baseline HEAD plus final diff SHA-256 `6af318bd20f3ab1f9bd2025f4540870ba6120ec85602207b4b7d5f8c0124559c`. The specialist used the host GPT-6 Luna High verifier role. Exit codes and raw logs follow.

| Command | Exit | Evidence |
| --- | --- | --- |
| `cargo test --locked --lib index_scan_source_` | 0 | 4 passed, 192 filtered. `/tmp/fdb-audit-9e88e40-index-final-targeted.log`. |
| `cargo test --locked --test index_tests --test sql_index_tests --test vectorized_exec_tests --test concurrency_tests` | 0 | 32 passed across 4 suites. `/tmp/fdb-audit-9e88e40-index-final-integration.log`. |
| `cargo test --locked --release --test concurrency_tests` | 0 | 8 passed. `/tmp/fdb-audit-9e88e40-index-final-release.log`. |
| `cargo clippy --locked --all-targets` | 0 | Baseline-equivalent warnings and no warnings in the patch. `/tmp/fdb-audit-9e88e40-index-final-clippy.log`. |
| `cargo fmt --all -- --check` | 1 | Same 120 baseline edit hunks and no new formatting differences. `/tmp/fdb-audit-9e88e40-index-final-fmt.log`. |

Accepted F-001, F-003 and F-023. Index-side validation and terminal-error coverage contribute to F-015, F-018 and F-019. F-016 gains reused handles and a projection allocation fast path. Other parts of those findings remain open. The cursor may visit several small chunks while searching for its first qualifying rows. The primary cursor, index join and other streaming sources are separate gates.

## Balanced PAX predicates

F-002 inspection confirmed a left fold in `PaxMorselSource::new`, feeding recursive `ColumnPredicate` evaluation and boxed destruction. The Sol specialist reused the existing SQL balanced fold for the pushed predicates. The source continues to collect residual expressions separately. The test `pax_morsel_source_balances_pushed_predicates_in_input_order` uses 24 in-memory comparisons, checks depth 5 and exact leaf order, and checks results on four rows with a null. A left fold has depth 23 for this fixture. This is a bounded structural check and ordinary Arrow filter test. No crash test was used.

Accepted F-002 after reviewing leaf ordering, residual mappings, batch outputs and existing index-source paths on the cumulative tree. Luna `pax_predicate_check` confirmed source/test diff SHA-256 `523e89295a33f257ad9d2d54a700744f624e6b10c9a7d76248254754fb8a379c`. `cargo test --locked --lib exec::pipeline::scan::tests` exited 0 with 8 passed, 189 filtered. `cargo test --locked --test vectorized_scan_tests --test sql_optimizer_tests` exited 0 with 26 passed. `cargo clippy --locked --lib` exited 0 with the same five baseline warnings. `cargo fmt --all -- --check` exited 1 with the same 120 baseline edit hunks. Logs are under `/tmp/fdb-audit-9e88e40-pax-*.log`. The PAX/runtime milestone continues with sparse output and limit behavior.

## Scope update

The user set the stopping condition to completion of High findings. F-001, F-002, F-003 and new F-023 are verified. Continue F-004, F-005 and F-006, plus any tightly coupled integration prerequisites. Preserve later findings and partial evidence in the progress and verification files. Run the broader final validation for the High-severity delivery and report the remaining audit scope explicitly.

## Sparse views before-fix verification

Luna `sparse_before` confirmed an exact test-only F-004 diff on SHA-256 `515d68f323a2b7b0d1a01888ed357f81ac1cf7df8f5efc30eb5fef9241f72023`. `cargo test --locked --lib compacts_views` exited 101 with 3 failed and 197 filtered. The standalone weighted FilterOp and LimitOffsetOp tests each detected 16,384 retained bytes. The PAX pushed-filter test detected 3,072 retained bytes after returning one 256-byte value. The fixtures use at most 16 ordinary rows. Evidence is in `/tmp/fdb-audit-9e88e40-sparse-prefx.log`.

The implementation compacts PAX output once after all pushed/residual filtering and limit trimming. FilterOp compacts after a partial mask and LimitOffsetOp compacts only sliced batches. The weighted tests validate the exact surviving rows and signed weights alongside both string and binary buffer capacities. The PAX test verifies pushed predicates, residual expressions and limit slicing independently. On diff SHA `a11f93badcd307c73d06a7befa24c5002f9eef1fbe69ec90638968c1f9685e29`, Luna `sparse_after` found 33 passing pipeline unit tests and 22 passing integration tests. A new line-wrap violation in a test helper requires a scoped format correction.

Accepted F-004 on formatted source/test diff SHA-256 `8b4eda7074bbf82891c02643a97933ca89b0f43f023709b084f053610f2b868a`. The specialist corrected only the test helper line wrap. Luna `sparse_final` ran `cargo test --locked --lib compacts_views` (exit 0, 3 passed, 197 filtered), `cargo fmt --all -- --check` (exit 1, same 120 baseline edit hunks), and `git diff --check` (exit 0). Exact-tree logs are at `/tmp/fdb-audit-9e88e40-sparse-final-{tests,fmt}.log`. The 33-unit and 22-integration gates on the preceding diff had identical production source. Those logs and the baseline-equivalent Clippy output are under `/tmp/fdb-audit-9e88e40-sparse-after-*.log`. The broader High-scope gate will rerun this coverage.

## Zero-limit before-fix verification

Luna `zero_before` checked test-only F-005 diff SHA-256 `b86d20415bea14f8c1b86043a0adc7a9f3cc342b7a52b4a9d557136ded0dc2a4`. `cargo test --locked --lib zero_limit_skips_fallible_source_and_finalizes_empty_sink` exited 101 with 1 failed, 200 filtered and the sentinel error `unexpected source initialization`. This confirms that the direct pipeline initialized a source even with zero demand. The integration command `cargo test --locked --test vectorized_exec_tests zero_limit` exited 101 before executing tests because the new fixture misread the stream's `Option<Result<ExecBatch>>` return shape. The specialist will correct the fixture as part of the batch. Logs are at `/tmp/fdb-audit-9e88e40-zero-limit-before-{unit,integration}.log`.

### Accepted zero-limit execution gate

F-005 now exposes static demand through the operator trait. Both scheduler startup paths skip source and operator work for a zero-row stage. Push pipelines still initialize, combine and finalize their sink. The SQL plan resolver discovers needed spool and join producers backwards, then runs the required subset in original topological order. A zero TopK still seals its spool. An outer zero limit can prune work in upstream breakers, including nested branches. An unrelated live branch retains its dependency on any shared producer. Bounds for the active limit/offset clause are validated before stopping, and the optimizer retains clauses with OFFSET rather than folding them away.

Luna `zero_after` verified cumulative source/test SHA-256 `8164aa747b85569caeef69ee840386bdc13076bd130f23acbb8959906000ab6c`. `cargo test --locked --test vectorized_exec_tests` passed 8, including all 3 zero-limit SQL regressions. `cargo test --locked --lib exec::pipeline` passed 34, including the direct no-initialization test. `cargo test --locked --lib sql::opt::rewrite` passed 11. `cargo test --locked --test sql_optimizer_tests --test sql_query_tests --test sql_transaction_tests` passed 40. All test commands exited 0. Library Clippy exited 0 with baseline warnings. Whole-repo rustfmt exited 1 with all 120 baseline edit hunks and no new ones. `git diff --check` exited 0. Raw logs are under `/tmp/fdb-audit-9e88e40-zero-after-*.log`. The user deferred general limit coercion and optimizer error-parity work beyond this High fix.

## Row ID bound type errors

The current bound evaluator ignores a failed numeric pivot, then a different bound can empty the range. On test-only diff SHA-256 `d3bbd92fa05762ffb44ba8b327f134a5fe9ae0ffb5434b0d983ab57129059107`, Luna `rowid_before` confirmed both baseline failures. `cargo test --locked --lib exec::pipeline::scan::tests::eval_row_id_range_rejects_nonnumeric_bounds -- --exact` exited 101 with 1 failed, 202 filtered. It returned `Ok(None)` for a VARCHAR lower bound and incompatible range. `cargo test --locked --test sql_numeric_tests row_id_range_reports_incompatible_bound -- --exact` exited 101 with 1 failed, 8 filtered. The query returned success with zero rows instead of the SQL type error. Logs are at `/tmp/fdb-audit-9e88e40-rowid-before-{unit,sql}.log`.

## Cumulative High-scope review

The final candidate diff SHA-256 is `bdcc0920a63414ac32fb3ff51aa5b401a1f2ca3a9b11e998d2e1dd5a7e940c2a` with baseline HEAD `8d8f96da1aaa72e08c84d40927f57ee19ab4bbd5`. For F-006, the range converter now reports unsupported input with the same UINT64 comparison error as the point-read path. Both supplied bounds are individually checked, even if a NULL or overflowed lower bound already makes the range unsatisfiable. Existing numeric pivots and the exclusive `u64::MAX` scan sentinel are preserved.

The cross-module review checked secondary-index continuation through the existing root and leaf fences, recheck under one active transaction, release of index locks before base-row reads, exact output projection and row order, early exits and scheduler cancellation, lifetime of sparse Arrow buffers, and preservation of empty sink results and required shared producers. The index and heap storage formats and the WAL remain compatible. The cumulative source diff uses the existing dependencies and safe Rust. Final checks run against the same candidate diff through Luna `high_final`.

Accepted F-006 on diff SHA-256 `bdcc0920a63414ac32fb3ff51aa5b401a1f2ca3a9b11e998d2e1dd5a7e940c2a` after Luna `high_final` ran `cargo test --locked --lib exec::pipeline::scan::tests::eval_row_id_range_` (exit 0, 2 passed, 201 filtered) and `cargo test --locked --test sql_numeric_tests` (exit 0, 9 passed). Type checks cover VARCHAR, BOOL, VARBYTES and TIMESTAMP, along with a NULL or overflowed sibling. Numeric cases cover fractional, signed and unsigned boundaries and the exclusive sentinel. The existing PointGet conversion supplies the error contract. Broader optimizer error parity remains deferred under F-010. This completes incremental acceptance for the High findings. Final cumulative tests continue on the same diff.

On the exact final source/test fingerprint, Luna reported exit 0 from `git diff --check`, `cargo build --locked`, `cargo check --locked --all-targets`, `cargo test --locked --all-targets`, `cargo test --locked --doc` and `cargo clippy --locked --all-targets`. The debug corpus contains 357 passing tests across 22 suites and the doctest corpus contains 2 passing tests. Fmt exits 1 with the same 120 baseline hunks, and Clippy reports the same five library plus five bin/test warnings. Raw logs are under `/tmp/fdb-audit-9e88e40-high-final-*.log`. Full release is in progress.
