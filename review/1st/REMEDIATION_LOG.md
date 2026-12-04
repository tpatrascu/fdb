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

## Phase 1 scan audit at 0c0aaa4

The remediation starts at `0c0aaa433bd40ca9166f7b0d840ca5cbcae34876` with pre-existing edits to `AGENTS.md` and untracked source audit files. Prior audit sections remain historical records. The request names both progress paths, so the detailed ledger lives in the audited directory and the root ledger points to it.

### Baseline checks

| Command | Result |
| --- | --- |
| `cargo build --locked` | Passed |
| `cargo check --locked --all-targets` | Passed |
| `cargo test --locked --all-targets` | Passed, 179 tests in current checkout |
| `cargo clippy --locked --all-targets` | Completed with 10 existing unique warnings |
| `cargo test --locked --release --test concurrency_tests` | Passed, 8 tests |
| `cargo fmt --all -- --check` | Exit 1, repository-wide existing diffs including the audited F-14 signature |

Full baseline logs and source audit checksums are in `/tmp/fdb-remediation-baseline/`. The audit reported 181 tests, while the current baseline output lists 179 passing.

During baseline and plan handoff the branch advanced to `e5f2e9d` with the original audit, plan and initial progress files. Its application sources and tests match `0c0aaa4`. Source audit checksums still match the baseline manifest.

### Stage 1. Selected overflow and historical scans

- The scan's overflow projection now receives the same slot selection that drives Arrow filter/take, including range trimming. Unselected overflow slots need no overflow read. The existing public raw projection still materializes all slots.
- MVCC scans and DBSP differences share fence-key traversal. Transactional readers already contribute to the GC horizon. P1-NEW-01 extends that protection to historical readers with a scoped timestamp registered under the same table structure lock used to choose the reclamation horizon. This preserves existing, unvacuumed history during a read. No public batch retains a leaf or an overflow page pin.
- `cargo test --locked --lib` passed 64 tests. Five targeted debug suites (concurrency, DBSP, MVCC, Arrow scans, recovery) passed 36 tests. All-target type checking and Clippy passed with the baseline warning set. `git diff --check` passed. The new unit regression verifies each historical binary payload before checking that vacuum can reclaim the obsolete chains.
- Formatting comparison found 126 baseline hunks remaining and no new formatting hunk. The full formatting command still exits 1 on the baseline debt.
- Release concurrency passed 8/8. Source-audit checksums matched the baseline.

### Stage 2. Bounded SQL LIMIT delivery

The SQL regression read 101 of 101 leaf snapshots before wiring the execution path. Eligible small limits now consume detached per-leaf Arrow batches within the existing bounded fetch chunks. The consumer stops after both vectorized and residual filters accept enough rows. Large limits and ordinary scans retain the normal coalescer. Reducing the coalescer target to one would eagerly allocate one output batch per input row on selective queries.

The integrated regression bounds prepared LIMIT 1 at four leaf snapshots, expects no leaf snapshots for LIMIT 0, and checks a mixed pushed/residual predicate and result correctness with OFFSET and sorting. The SQL executor and storage streaming implementation have separate owners within this batch. The orchestrator inspected both interfaces and the scoped formatting comparison found no new diff blocks.
- Two executor unit tests and 28 integration tests passed. All-target type checking and Clippy passed with the baseline warnings. The diff check passed.

### Stage 3. Morsel planning admission

The database API now holds the shared checkpoint gate while looking up the table and planning morsels. The gate orders this work against catalog retirement and page reclamation. The test pauses at catalog admission with the hint sweeper disabled, checks exclusive gate exclusion and verifies the clean missing-table result after DROP. Both morsel unit tests, the isolated gate regression, and eight debug concurrency tests passed. Type checking, Clippy and the diff check passed. The integrated workspace will run the release concurrency suite again at the final gate.

### Stage 4. Morsel row estimates

The prior integer EWMA favored split halves and the most recently read leaves. Fixed-point samples use pre-split occupancy and a typical fill adjustment. Completed full scans accumulate local totals and publish one observation when the structure epoch stays stable. Vacuum samples the full post-reclamation tree once, including empty leaves. A cold table uses a layout estimate bounded by its allocated RowId span. Estimates remain approximate between samples, especially on partially overlapping leaves and reopened tables with substantial deletions. The planner still issues zero leaf reads for height two and above.

The three targeted unit tests include sequential and non-sequential insert order, partial scans, the completed full scan, reopen and vacuum. All passed. Eleven concurrency and scan integration tests, all-target check, Clippy, and the diff check passed.

### Stage 5. Cursor error contract

The first cursor error retains its original type. Both read methods return `ScanCursorFailed` on subsequent calls so partial refill or coalescer state cannot become output. The cursor clears pending leaf buffers and releases historical retention on failure. The regression fills a real pool with ordinary pinned reads, verifies the first leaf snapshot succeeded before the second fetch failed, then drops the pins and verifies both cursor read methods reject reuse. Two executor unit tests, three Arrow scan integration tests, all-target check, Clippy and the diff check passed.

### Stage 6. Configured DBSP traversal

`Database::diff_zset` passes the configured leaf chunk size into the shared walker. Direct low-level entry points keep their previous signatures and defaults. Per-leaf DBSP delta batches retain their existing shape. The historical regression measures a one-leaf refill and compares configured diffs to the default wrapper. One targeted unit test, six DBSP tests, six MVCC tests, type checking, Clippy and the diff check passed.

### Stage 7. Fence progression

The fixed cumulative leaf limit is replaced by monotonic, contiguous half-open fence checks. The scan can resume inside a leaf after re-descent and validates exact fence adjacency when following siblings. The older B+ tree leaf collector had the same cap and now uses the same predicate. The first verification run exposed the existing structural-walk contract for a terminal sentinel leaf. Bounded scans exclude it and unbounded hint sweeps still visit it. No test was altered to accommodate that difference.
- Final stage rerun passed all 66 unit tests and 24 concurrency, recovery and Arrow scan integration tests. Type checking, Clippy and the diff check passed.

### Stage 8. Structure epoch ownership

The epoch field and its mutator are private to the B+ tree module. Four bump sites remain in the write-locked structural paths. The public read accessor remains available. Executor unit tests, the concurrent split and morsel regression, type checking, Clippy and the diff check passed.

### Stage 9. Public transaction cursors

Both transaction types provide `pax_cursor`. The cursor borrows the active snapshot and owns a shared table handle. The factory checks projection bounds against the same schema the cursor uses. Modes share the existing traversal, and the documentation specifies one batching method per cursor. The low-level constructor retains its existing interface.

The API regression failed to compile before adding the factory methods, then passed for both transaction types. A normal write commits between cursor reads and both cursors still yield the expected projected snapshot. The compile-fail doctest verifies the transaction cannot commit while the cursor is still in use. Two unit tests, 21 integration tests, the doctest, all-target check, Clippy and the diff check passed. The orchestrator inspected the code and independently compared formatting against baseline.

### Stage 10. Arrow projection type contract

A common type check runs before full-page detach, dense filter, sparse take or DBSP take. Unsupported input fails consistently instead of depending on row visibility. The unit test covers all four selection paths. Three executor unit tests, ten scan and DBSP integration tests, type checking, Clippy and the diff check passed.

### Stage 11. Coalesced cursor naming

The Phase 1 plan explicitly describes coalescing through `PaxRangeCursor` with `BatchCoalescer`. Its detailed notes list `CoalescedPaxCursor` as an alternative. The implemented method meets the behavioral requirement and the public cursor regression confirms the configured target. GAP-02 records the naming observation as already resolved.

### Stage 12. Architecture and operational documentation

The architecture, SQL and DBSP references now describe the actual scan lock scope, MVCC retention, bounded delivery and buffer-pool I/O states. The public cursor lifetime doctest and the SQL page-read regression passed again. The diff check passed.

### Stage 13. DbConfig source compatibility

The config docs explain the `scan` field for callers using exhaustive literals. A compiled example shows struct update syntax with default scan settings. Both doctests, all-target check and the diff check passed.

### Stage 14. Empty morsel range

The public plan documents tree height zero when no tree traversal was needed. The unit test verifies all zero estimates and no page fetches for an empty range. The three morsel unit tests, type checking, Clippy and the diff check passed.

### Stage 15. Scoped formatting

The buffer-pool workstream corrected the audited signature. The orchestrator confirmed the patch only changes wrapping. The full formatting comparison removes the audited hunk and preserves the two existing buffer-pool hunks. Ten buffer-pool unit tests, all-target check, Clippy and the diff check passed.

### Stage 16. Bulk ring assertions

The cache test now permits incidental bootstrap eviction within a 90% hot-hit bound. After bootstrap, it also proves that real evictions reuse the same bounded ring without moving the clock hand. Counter accounting and page identities remain exact. The height-two B+ tree check still asserts its required single root read.

The orchestrator inspected the test-only diff. Ten buffer-pool unit tests, the targeted release concurrency test, all-target check, Clippy, scoped formatting comparison and the diff check passed.

### Stage 17a. Morsel range coverage

The property-style integration test scans every planned morsel through the public cursor and compares the resulting RowIds to the expected rows. It covers seven target counts and three range shapes. All five vectorized scan tests, all-target check, Clippy and the diff check passed.

### Stage 17b. Buffer-pool waiters

The buffer-pool regression starts a loader for a missing page in a local test fixture and places a second read into the actual condition variable wait. Both reads complete with the expected error. The test verifies removal of the loading reservation, zero pins, ring cleanup, and a successful read after writing the page. Synchronization hooks compile only in test builds.

The orchestrator inspected the wait and cleanup ordering. Ten buffer-pool unit tests, eight debug concurrency tests, all-target check, Clippy, scoped formatting and the diff check passed.

### Stage 17c. Zero-column coalescing

The new regression verifies seven zero-column batches of 32 visible rows each after deletes, then verifies SQL COUNT returns the same 224 rows. Twelve SQL query and five vectorized scan tests, all-target check, Clippy and the diff check passed.

### Stage 17d. Concurrent DBSP diffs

The diff integration reads a fixed unvacuumed interval while a worker commits later inserts, grows the tree and vacuums it. Every diff matches separately constructed signed weights. Applying the diff to the first snapshot produces the second snapshot. An initial test compilation used the wrong Z-set method name and was corrected to the existing insertion API. Seven DBSP tests, six MVCC tests, type checking, Clippy and the diff check passed.
