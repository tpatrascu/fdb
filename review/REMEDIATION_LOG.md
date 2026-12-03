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

## Group commit baseline

The product baseline is `73b3030` on `main`. It added the original audit during initial inspection, with product source identical to `958d02c`. Build and 139 debug tests passed. Clippy exited 0 with ten existing warning sites. Rustfmt exited 1 with 133 existing diff hunks. Two independent inspections stopped before implementation when the user requested one issue at a time.

### GC-01 — publication unwind

Stage 3 catches view unwind while it owns the slot, marks the base transaction finished at MVCC publication, advances the slot, and resumes the panic after releasing serialization guards. The regression verifies the first transaction's base rows and the next commit before and after reopen in enabled and disabled modes. Group commit 6/6, Clippy exited 0 with baseline sites, rustfmt differences match baseline and `git diff --check` passed. GC-N02 tracks reachable view arithmetic that can trigger the panic.

### GC-05 — contiguous cursor

The manager checks the next timestamp and transaction reservation before resolution. A failed slot advances the cursor alone. The standalone commit entry point serializes assignment and resolution to obey that invariant. Concurrent abort and read-only finish preserve an existing commit reservation. MVCC unit 7/7 and group commit 6/6 passed. The reopen frontier is tracked separately as GC-N01.

### GC-06 — direct commit routing

The public standalone entry point remains available. A database-owned manager rejects the direct path before WAL or timestamp allocation. The audit claim about absent callers was stale at HEAD. The routing regression and MVCC unit suite passed, along with type checking, Clippy and the diff check.

### GC-N01 — recovered cursor

Recovery initializes the resolved cursor from the timestamp allocation watermark and initializes visibility from actual committed outcomes. A trailing aborted slot survives replay as a resolved slot without appearing in live visibility. The targeted reopen regression and recovery 13/13 passed. Clippy and diff checks passed.

### GC-13 — checkpoint replacement barrier

The replacement file is synced before rename. The remaining directory barrier becomes visible to the lock-free sync path before rename, and successful retry clears it only after publishing the durable watermark. The prior redundant sync of the renamed file was removed. Fault injection twice failed the directory sync before succeeding on an old target, in both modes. Recovery 13/13, Clippy and diff checks passed.

### GC-03 — epoch errors

The original plan explicitly reports epoch failures to enrolled waiters, including post-drain arrivals. Each waiter now retains the first failure observed by its enrollment even if a later epoch succeeds. A failure counter and public config documentation expose the behavior. The scripted late-arrival test and WAL unit 6/6 passed. Type checking, Clippy and diff checks passed.

### GC-15 — cancellation and recovery

A failed database commit now syncs its abort marker before returning a definite error. This covers both auto-spill failure with a buffered commit marker and sync failure with a written marker. If cancellation itself fails, the caller receives `CommitOutcomeUnknown` with both errors, the live snapshot omits the row versions, and the versions stay available for recovery. The recovery test checks physical WAL order, both reported outcomes, and visibility after reopening. Recovery 13/13, Clippy and diff checks passed.

### GC-04 — failure and unwind coverage

The library tests inject an auto-spill write error, a Stage 2 sync error, and panics in WAL writes and syncs. They verify released group-by reservations, a stable visibility frontier, follower notification, and successful retry. The write path restores drained frames before unwinding and remembers a failed cursor repair so later writes retry it before touching the stream. This also addresses the discovered write rollback weakness GC-N03. WAL unit 7/7, group commit 6/6, Clippy and diff checks passed.

### GC-02 — optional linger

The leader lingers only if another waiter is queued or a more recent append exists. Tests confirmed a lone sync bypasses the configured delay and a staged four-waiter epoch exits as soon as the threshold is met. WAL unit 8/8, group commit 6/6, Clippy and diff checks passed.

### GC-12 and GC-T06 — deterministic coalescence

A WAL sync hook holds the first epoch open until eight followers enroll. The test verifies two epochs, exactly eight commits in the second, monotonic frames, seven piggybacks, and one deliberate fast-path hit. The end-to-end tests independently verify every successful transaction counted, views and reopen. Both test suites passed on CPU 0 using `taskset`. Clippy and diff checks passed.

### GC-09 — checkpoint accounting

Installed checkpoint frames update record and byte counters at rename. Directory retry cannot double-count them. The regression checks exactly two records and the exact installed file size in both sync modes. Clippy and diff checks passed.

### GC-07 — write-only spill

The append contract now distinguishes buffering and draining. The scripted test buffers a large record during an active sync, observes the spill wait, then verifies a contiguous write-only suffix and an unchanged durable watermark until the next sync. Clippy and diff checks passed.

### GC-10 — reusable WAL capacity

Oversized drained buffers shrink to the cap before returning to the swap pair. The regression checks retained capacity and the next pending buffer swap. WAL unit 10/10, Clippy and diff checks passed.

### GC-11 — local settings

Removed the settings file from the Git index and added a narrow ignore entry. Verified the local file still exists, Git ignores it, and the staged diff contains only the requested removal.

### GC-08 — viewless writes

The audit's malformed row example is excluded by eager row-schema validation. The viewless commit retains the planned fast path. The regression rejects incompatible input, commits a valid row, and checks the exact seeded view. Clippy and diff checks passed.

### GC-14 — exact fallback read availability

Every group-by writer already takes the reservation mutex before touching state. Exact preparation can therefore retain that exclusion while dropping the state lock through Stage 2. Stage 3 reacquires the state write lock to apply the validated step. The regression blocks WAL sync and verifies that a reader obtains the previous view and publication later advances. The registry subscription remains stable through the commit. Group commit 7/7, Clippy and diff checks passed.

### GC-T05 — aggregate boundaries

The new integration test walks a weighted `COUNT` from `i64::MAX` toward overflow and a `SUM` from `i64::MIN` toward underflow. Both are rejected before the failed transaction can append a commit marker. The view and reopened base table preserve their prior values. Clippy and diff checks passed.

### GC-T07 — checkpoint replacement

The WAL replacement runs between two concurrent commit waves, when no transactions are active. The test verifies the exact two replacement frames, successful later appends, and all rows after reopen. Group commit 9/9, Clippy and diff checks passed.

### GC-N02 — weighted DISTINCT

The operator keeps a wider integrated multiplicity and consolidates projected deltas with the same width. Only the membership transition uses the public Z-set weight type. Regression coverage includes an oversized single-transaction delta, a subsequent increment, view reseeding after reopen, and exact retractions. DBSP 6/6, Clippy and diff checks passed. The separate join issue is GC-N04.

### GC-N04 — weighted JOIN

Ordinary joins reserve absolute input weight per side to bound the maximum intermediate and final multiplicity while retaining concurrent WAL sync. If the bound cannot prove safety, exact preparation checks input sums, then computes wide bilinear terms and validates both public output weights and deltas before appending the commit marker. The independent reviewer found and helped close a split-page seed issue. Registration now consolidates an entire side before narrowing weights. Both new regressions passed, alongside group commit 12/12, DBSP and SQL 20/20, Clippy and the diff check.

### GC-N05 — database I/O unwind

A WAL I/O unwind now releases assignment and view preparation, then uses the same durable cancellation routine as a returned I/O error. If cancellation succeeds, the caller unwinds after the database guards have been released. If cancellation fails, the typed unknown outcome prevents physical undo. The regression tested both commit modes, live view updates, and reopened rows. Group commit 12/12, Clippy and diff checks passed.

### GC-T10 — device-level fault testing

The local workspace is on NFS, while `/tmp` uses ext4 on the guest disk. The shell lacks CAP_SYS_ADMIN and `dmsetup version` returns permission denied for `/dev/mapper/control`. No QEMU or virsh executable was available. Reopen, checkpoint replacement and scripted I/O faults were verified. A physical power cut remains unverified.

### Scope notes

The original findings retain their GC IDs. Prior SQL, secondary-index and hint-sweeper audit records were historical context. Transactional JOIN validation retains the algebraic `ZSet` API. GC-X01 tracks native physical row arithmetic at the extreme signed weight endpoints. The public row-update and delete paths can negate `i64::MIN`, and the B-tree weight update adds signed values in the stored weight type. That behavior predates the audited group commit change and is recorded for a separate storage review.

## Group commit integration results

The final build, type check, debug suite (160/160), release gate (79/79), audit probes (2/2), single-CPU suites, Clippy and diff checks passed. Rustfmt retained the same 133 baseline hunks. The initial benchmark link failed during overlapping release linking on the NFS checkout. The serial retry ran successfully and measured 797 serial versus 3,021 grouped commits/s. No source changes were made to recover the build. The local settings file remains on disk and untracked; the two clean inspection worktrees were removed.

## Hint sweeper supplemental audit

Started from clean `main` at `627418e`. Baseline all-target tests passed
160/160. Clippy completed with 10 pre-existing warning sites and rustfmt reported
133 pre-existing hunks. The input identified the supplemental notes file as
the audit destination, so the new plan is beside the file and links into the
existing shared tracking documents. Original findings remain in the audit files.

Integrated buffer and MVCC patches for S1–S7, plus shutdown and sweep/config
fixes S4/S9. The buffer patch also holds the frame latch across identity
publication, preventing a concurrent flush from using an old page ID with new
bytes. The public `HintStampPlan::exact_max_commit_ts` field is now `Option<u64>`.
Integrated checks passed 168 debug tests, locked build, Clippy and 6 release
concurrency tests. Rustfmt reports 132 inherited hunks, down from 133 at
baseline. N1 remains pending. The compaction agent returned an automatic security
review error and produced no patch.
