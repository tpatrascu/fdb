# Remediation log

## Baseline

- Main HEAD `a5dea2de618fd5c1369a33ed202fe15f912cdf54`, no tracked changes. The seven audit files were untracked. SHA-256 manifest captured before adding tracking files.
- `cargo test --locked --all-targets` passed 33 tests. `cargo build --locked` and `cargo check --locked --all-targets` passed.
- `cargo clippy --locked --all-targets` completed with existing warnings, including storage/public APIs and tools. Baseline output is in `/tmp/fdb-remediation-baseline-clippy.log`.
- `cargo fmt --all -- --check` exited 1 with pre-existing differences across 21 files. Compare touched hunks and avoid unrelated formatting churn. Baseline output is in `/tmp/fdb-remediation-baseline-fmt.log`.

## Source verification and decisions

- Reviewed the seven source audit documents and mapped their 13 original IDs to the existing implementation plan and SQL specification. The only overlap that was also called out as a secondary binder note is 12.
- The storage and numeric source traces identified NEW-01 through NEW-03. RowId shortcut and nullable Arrow predicate composition are part of the numeric verification. Drop recovery is part of the storage protocol.
- Reuse the MVCC abort-only mechanism for explicit DML that has already mutated rows. A pre-mutation write conflict must still allow the current snapshot to be read, as required by the existing integration test.
- For prepared views, validate registration identity at the point that the executor obtains the concrete view handle, so a by-name lookup cannot switch to a replacement after validation.

## Transactions and prepared plans

- Ran `cargo test --locked --test sql_transaction_tests` against the archived baseline and the implementation. The baseline failed on partial-commit protection and prepared view invalidation, with the no-mutation compatibility case passing. The implementation passed all three initial regressions. Logs are `core-before.log` and `core-after.log` under the workstream directory.
- The storage state already marks a partially failed row operation abort-only. The SQL executor now uses the pending change count to detect writes that succeeded earlier in the same statement, including writes to a RowId touched by a previous statement. Cleanup remains in the MVCC rollback path.
- View identity is bound once and checked again at lookup for each view scan. New instances receive new identities even when a replacement has the same name and schema. Live row changes do not update registration identity.
- Source schema evolution exposed NEW-05. A raw full-width delta taken after ALTER did not retract the pre-ALTER key. Registered views now use their original source projection and publish column names with the same view handle. Prepared CREATE MATERIALIZED VIEW now stamps its base relations.
- Integration tracing found NEW-04 and NEW-06 through NEW-08. They affect the documented live view aggregates and joins. The native DBSP API continues to use its existing matching semantics.

## Integrated numeric, query, and prepared-plan checks

- The seven numeric regressions failed on the baseline and passed after the numeric patch. Scoped type check and Clippy passed with baseline warnings. The common numeric identity preserves exact represented values across signed, unsigned, and floating operands. Writes retain checked truncating conversion.
- Query regressions reproduced baseline AVG, grouped ORDER BY, LEFT JOIN metadata, and comment parsing failures. The isolated query batch passed its checks. The audit's AVG example overflows the ordinary SUM contract, so the precision regression uses cancellation around the f64 integer precision boundary.
- After integrating both patches, `cargo test --locked --test sql_transaction_tests --test sql_query_tests --test sql_numeric_tests --test sql_tests --test dbsp_tests --test vectorized_scan_tests` passed 36 tests. Output is `integration-sql.log` under the workstream directory.
- SQL materialized joins use the ordinary numeric comparison identity, exclude NULL keys, and require the documented full source projection. Registered native DBSP joins continue to use their native key identity.
- A session-prepared plan now carries the identity of its database handle. The same Arc can be shared across sessions without retaining the database after all sessions close.

## Sequential integration

- The workspace contains the numeric, query, prepared-plan, and base storage changes. The remaining review and validation proceed with one active batch at a time.
- The storage merge retains the lock order of checkpoint gate, commit-order lock, then catalog or view operations. All view seed paths call the internal snapshot helper after taking the shared checkpoint gate. The exclusive drop gate excludes transaction admission, checkpoint, nontransactional scans, and vacuum through reclamation.
- The first integrated storage run passed all 45 targeted debug tests. An earlier isolated-worktree run encountered a transient linker or executable collision while multiple Cargo invocations shared one target directory. The integrated run used the primary worktree by itself.
- Targeted storage review confirmed that a second crash could interrupt relinking of old checkpointed free pages. The tracked NEW-03 work includes making relinking replayable with existing WAL page images.

## Worktree integration

- Integrated the final numeric, query, storage, and recovery relinking changes into the main working tree. Shared database methods retain transaction/view handling and the shared checkpoint gate around seed and registration. The patches remain uncommitted.
- A fresh integration agent compared all final worktrees and patch files with the primary working tree. It found every workstream change present and no unresolved conflict markers. This check covered integration completeness and shared-contract preservation.
- The second-crash free-list regression failed before the repair with CRC32C mismatch on page 3. It passes with durable PageImage records guarding changed checkpointed free-page links. Recovery returns the actual post-repair LSN watermark.
- `cargo test --locked --all-targets` passed 64 tests, compared with 33 baseline tests. No tests failed or were ignored.
- `cargo build --locked` and `cargo check --locked --all-targets` passed. `cargo clippy --locked --all-targets` completed with the same baseline warning classes and locations.
- `cargo fmt --all -- --check` still reports the pre-existing formatting differences. Scoped rustfmt for SQL modules, the SQL CLI, and new SQL integration tests passed. `git diff --check` passed.
- Rechecked SHA-256 for all seven original audit documents. Every checksum matched the captured baseline.

- Integrated release gate completed. `cargo test --locked --release --test concurrency_tests` passed all four tests, with zero failures or ignored tests.

## Sequential independent final review

- Resumed after integration with one component under review at a time. A fresh reviewer is examining the integrated storage and recovery changes against findings 1, 2 and NEW-03, the original plan and storage specification. Original audit documents remain read-only.
- Fresh storage review completed with no confirmed remaining defect in 1, 2 or NEW-03. It inspected pin preflight, admission gates, retirement WAL, newer-owner preservation, repair durability and the relevant regression assertions. No source changes or redundant Cargo run were needed. Exhaustive I/O fault injection remains unverified.
- The next single review task covers numeric comparison, expression conversion and optimized filtering/join consistency.
- Fresh numeric review completed with no confirmed remaining defect in 3, 5, 8, 9, 11 or NEW-01/02. It checked exact predicate boundaries against scalar ordering, runtime join keys, RowId reads/mutations, overflow casts, calendar conversion, signed substring windows and Kleene NULL composition. The review found the existing assertions meaningful and made no changes.
- The next single review task covers binding, prepared identities, explicit transaction error state and CLI statement boundaries.
- Fresh SQL contract review found NEW-10. Prepared ALTER TABLE had no schema stamp and executed after an intervening ALTER. The reviewer otherwise found no confirmed remaining defect in 4, 6, 7, 12, 13, NEW-05 or NEW-09.
- Added `prepared_alter_rejects_changed_or_dropped_table`. It failed on the integrated code before the fix. Bound ALTER now carries the target schema version into the existing planner stamp validation, covering altered and dropped relation identities through the normal SqlSession entry point.
- NEW-10 targeted gate passed all 24 SQL tests across sql_transaction_tests, sql_tests and sql_query_tests. Type check and Clippy passed with baseline warnings. The original reviewer independently confirmed the fix and its changed/dropped/repeated-execution assertions. No dependent change remains in this batch.
- The next single review task covers live aggregate arithmetic, incremental updates and publication before/after durable transaction commit.
- Fresh live aggregate/view review completed with no confirmed remaining defect in 10, NEW-04, NEW-06, NEW-07 or NEW-08. It inspected exact weighted AVG including UInt64, nullable COUNT, consolidated seed/retraction updates, SQL join keys and NULL exclusion, fixed source projections, and checked publication under held guards. The existing regressions meaningfully cover overflow rollback, unchanged sibling views and state after reopen.
- Independent final review is complete for the integrated remediation components. One confirmed issue, NEW-10, was fixed and inspected by its independent reviewer. The final validation gate now runs sequentially against that source state.
- The final source state passed all 65 debug tests, the build, all-targets type checking, Clippy with baseline warnings, scoped SQL/CLI/test formatting, and the diff check. Original audit SHA-256 checks all matched. Final release concurrency build remains in progress.

- Final release gate passed all four concurrency tests. The final tree has 65 passing debug tests, four passing release concurrency tests, passing build/type-check/Clippy/scoped-format/diff gates, and preserved original audit checksums. Independent component review is complete and NEW-10 was verified after its fix.
