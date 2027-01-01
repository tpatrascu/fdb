# Audit report: `95cd019`

**implement Background & Quiet-Read Hint-Bit Sweeper**

- **Target:** `95cd0195853e3c3f59cb31d629d2f93cc776f63e` (2026-12-02 21:57:37 +0200), range `95cd019^..95cd019`, without uncommitted changes
- **Plan / spec:** `docs/IMPLEMENTATION_PLAN.md` §5, item 1 (background hint-bit sweeper), and the new part of `docs/ARCHITECTURE.md`
- **Method:** read-only audit in two slices by the orchestrator, and probes of the findings at this commit and at `main`. The third finding was added later, after the audit of `958d02c`, which repairs it. Every finding below was checked in the code by the orchestrator
- **Line numbers:** those of `95cd019`. "At HEAD" says whether a finding still applies at `9d1cf28`

## 1. Executive summary and verdict

**Verdict: `Pass`**

The commit marks rows as committed in their page, so that a scan can accept a whole page without looking up every transaction. `VACUUM`, scans and a background thread set these marks. Because many more pages now use this short way, its condition matters most, and it is right: a page is accepted only if it has no deletions, all rows are marked, and its last commit is older than every commit that was still running when the transaction began.

The marks are not logged, but a page is written only after the commits that it refers to are safe on disk. This also holds after a crash. Three small points remain: the worker touches pages that do not concern it (F-001), it slows down small commits a little (F-002), and a compaction that fails forgets this rule (F-003).

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:hints-visibility` | `src/mvcc/txn.rs`, `src/page/mod.rs`, `src/page/pax_leaf.rs`, `src/exec/mod.rs`, `src/btree/mod.rs`, `docs/ARCHITECTURE.md`, `docs/IMPLEMENTATION_PLAN.md`, `tests/hint_sweeper_tests.rs`, `tests/recovery_tests.rs`, `tests/pax_page_tests.rs` | R-01, R-02, R-03, R-07 |
| `sub:hints-worker` | `src/mvcc/hint_sweeper.rs`, `src/mvcc/mod.rs`, `src/storage/buffer_pool.rs`, `src/db.rs`, `src/lib.rs`, `src/bin/pax-bench.rs`, `src/bin/pax-inspect.rs`, `tests/concurrency_tests.rs` | R-04, R-05, R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Marks are set by `VACUUM`, by scans and in the background, only for committed rows | `sub:hints-visibility` | Met | `plan_hint_stamps` asks for the state of each transaction; a mark is removed when its slot is used again | - |
| R-02 | The short way gives the same rows as the full check, for every snapshot | `sub:hints-visibility` | Met | `all_visible_ts` leaves out commits that are still being written; 7,183 scans agreed with a model | - |
| R-03 | A page with marks is not written before the commits it refers to | `sub:hints-visibility` | Partial | `bump_wal_lsn` raises the log position of the page; both ways of writing a page wait for it. Not after a failed compaction | F-003 |
| R-04 | The worker does not disturb `DROP TABLE`, checkpoints and other sessions | `sub:hints-worker` | Partial | it takes `checkpoint_gate` without waiting; freeing long values is not covered | F-001 |
| R-05 | No copies and no waiting for scans | `sub:hints-worker` | Met | pages in use are skipped; the cost of the worker was measured | F-002 |
| R-06 | The worker ends when the database is closed | `sub:hints-worker` | Met | it is the first field to be dropped, and `Drop` waits for the thread | - |
| R-07 | `VACUUM` removes deletion marks of aborted transactions | `sub:hints-visibility` | Met | `classify_vacuum_slots`; the changed page is logged as a whole | - |

## 4. Canonical findings

### F-001: The worker can make a rollback or `VACUUM` fail while it frees a long value

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / concurrency
- **Slice / Req ID:** `sub:hints-worker` / R-04
- **Location:** `src/storage/buffer_pool.rs:283-302` (`sample_resident_pages`), `:250-278` (`try_fetch_write_if_quiet`), `:538-564` (`free_overflow_chain`)
- **Issue and failure scenario:** When nothing else is to do, the worker looks at all pages in memory, not only at leaves. It pins each page for a moment to read its type. Rollback, `VACUUM` and inserts free the pages of long values, and this fails with `PagePinned` if one of them is pinned. They hold the same shared lock as the worker, so nothing keeps them apart. The rollback then ends early: the rows stay invisible, but their pages are not freed, and the caller gets an error.
- **Evidence:** followed in the code. The moment is very short: it did not happen in 13,664 rollbacks with a worker that ran every millisecond.
- **Fix and regression test:** check the type of a page without pinning it, or wait for the pin in `free_overflow_chain`. Test: pin an overflow page, and roll back in another thread.
- **At HEAD:** fixed. The worker looks only at leaves

### F-002: Small commits are slower with the worker

- **Severity / Confidence / Category:** Low / Confirmed (reproduced) / perf
- **Slice / Req ID:** `sub:hints-worker` / R-05
- **Location:** `src/db.rs` (`commit`, `enqueue_pages`), `src/mvcc/hint_sweeper.rs` (`background_sweep_loop`)
- **Issue and failure scenario:** Each commit wakes the worker, which then checks the page that the next commit is about to change. Both need the same page lock and the lock of the transactions. The marks help later scans, but here they are made again for every row.
- **Evidence:** one session with single-row inserts, without syncs, debug build: 24,000 commits/s without the worker, 20,100 with it, and 15% more CPU time.
- **Fix and regression test:** wait a little before a page is marked, so that several commits share the work. Test: a benchmark with and without the worker.
- **At HEAD:** **still present.** 15,600 commits/s without the worker, and 13,400 with it

### F-003: A compaction that fails leaves marks on the page that the log may not support

- **Severity / Confidence / Category:** Low / Confirmed (by reading) / bug
- **Slice / Req ID:** `sub:hints-visibility` / R-03
- **Location:** `src/btree/mod.rs:566-584` (insert), `:1210-1227` (`VACUUM`)
- **Issue and failure scenario:** Both places set the marks in the live page and only then build the compacted copy. If this fails, for example because a new column does not fit, the marks stay, but the log position of the page is not raised as it is for all other marks. With `sync_on_commit: false`, the page can then reach the disk before the commit it refers to. After a power failure, rows of a transaction that was never saved would count as committed.
- **Evidence:** followed in the code. It needs `sync_on_commit: false`, a failed compaction, and a power failure after the page was written.
- **Fix and regression test:** make the changes in a copy, and install it only when everything has worked. Test: let a compaction fail, and compare the page with its state before.
- **At HEAD:** fixed by `958d02c`

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:hints-worker`: The worker can make a rollback or `VACUUM` fail while it frees a long value. At HEAD: fixed
- F-002 (Low), `dom:concurrency-perf`: Small commits are slower with the worker. At HEAD: still present
- F-003 (Low), `sub:hints-visibility`: A compaction that fails leaves marks on the page that the log may not support. At HEAD: fixed by `958d02c`

## 6. High-leverage adversarial and differential tests to add

- Several sessions with open transactions, a worker that runs every millisecond, `VACUUM` and checkpoints, compared with a model of each snapshot. Then crash and compare again.
- Roll back and vacuum long values while the worker looks at all pages.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --workspace` at `95cd019`, debug build | 91 passed, 0 failed, 0 ignored |
| Four sessions with random changes, 7,183 scans compared with a model | no errors |
| 445 simulated crashes of this workload, with marks and `VACUUM` after each start | no errors |
| Marks that were only half written | the file stayed readable. All changed bytes were in the first 2 KiB of the page |
| `clippy`, `fmt`, release build | Not run |

**Not verified**

- Times are from debug builds.
- A half-written page with marks was tried only with pages of 8 KiB and steps of 2 KiB.
