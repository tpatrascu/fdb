# Audit report: `2d89378`

**Bound synchronous LIMIT inputs and reseed exhausted replay prefixes (P1)**

- **Target:** `2d8937856ad5b51cbce6a8a6c4351923166534ec` (2026-12-28 15:16:04 +0200), range `2d89378^..2d89378`, without uncommitted changes
- **Plan / spec:** `plans/frt_improvements_8_plan.md` section 3 (P1), `specs/frt_improvements_8.md` FI-45
- **Method:** read-only audit by one reviewer per slice, and a second one that did not read the first report. Both results are merged here. The second one saw two lines of the first report about F-002 by accident in a search, after writing that finding down. Every finding below was then checked again in the code by the orchestrator, and F-001 and F-002 were reproduced in a copy outside the repository
- **Audited at:** `72bf819`, and again at `d20b9b8` and `718c51b`, where the code of the findings is the same unless stated. Line numbers are those of the target commit

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

A `LIMIT` view now keeps only the first rows of its input. No way was found to get wrong rows: a refill reads the state before the commit, a failed commit changes nothing, and a replay without rows starts anew. But there are two serious defects.

**1. The database can refuse to open.** If a `LIMIT` view has to be filled again while the database is opened, and its subscription had read everything, the files of the subscription are removed while the slot still counts as valid. That opening succeeds. All later ones fail with `CdcCorrupt`, although no data is damaged. This was reproduced at `d20b9b8`.

**2. Large changes can fail.** A refill collects as many additional rows in memory as the commit deletes. **So one large `DELETE` or `UPDATE` can fail because of a stored `LIMIT` view, and fails again each time.** This was reproduced at `72bf819`. The plan asks for that number of rows, so the plan needs the correction too.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 1 | 1 | 3 | 3 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:limit-views` | `crates/fdb-query/src/dbsp/circuit/checkpoint.rs` (+28/-2), `crates/fdb-query/src/dbsp/circuit/linear.rs` (+2/-2), `crates/fdb-query/src/dbsp/circuit/lower.rs` (+18/-1), `crates/fdb-query/src/dbsp/circuit/mod.rs` (+266/-6), `crates/fdb-query/src/dbsp/ops/topk.rs` (+315/-4), `crates/fdb-query/src/error.rs` (+3/-0), `crates/fdb-query/src/exec/spill/spine/checkpoint.rs` (+3/-0), `crates/fdb-query/src/exec/spill/spine/retain.rs` (+7/-1), `plans/frt_improvements_8_results.md` (+11/-0), `src/db/mod.rs` (+6/-0), `src/db/tests.rs` (+33/-0), `src/db/tests/view_checkpoint.rs` (+69/-0), `src/db/txn.rs` (+16/-6), `src/db/view_recovery.rs` (+54/-4), `src/db/view_replication.rs` (+7/-2), `src/db/views.rs` (+122/-0), `src/dbsp/checkpoint.rs` (+22/-4), `src/dbsp/view.rs` (+22/-1), `src/ingest/retry.rs` (+1/-1), `src/rights/errors.rs` (+2/-0), `tests/limit_view_tests.rs` (+59/-0) | R-01 to R-11 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | Only a synchronous view over one scan with filters and projections is bounded, and `EXPLAIN DBSP` says so | `sub:limit-views` | Met | `crates/fdb-query/src/dbsp/circuit/lower.rs:867-874`, `circuit/mod.rs:1328`. Not tested | F-005 |
| R-02 | After each step the input is complete or has at least `offset + limit` rows; later changes are dropped; too many rows are cut | `sub:limit-views` | Met | `crates/fdb-query/src/dbsp/ops/topk.rs:201-242,263-311` | F-004 |
| R-03 | A refill reads the state before the commit, with a snapshot that `VACUUM` respects | `sub:limit-views` | Met | `src/db/views.rs:2037-2046,2102-2116`, under the `fallback_lock` of the view. The number of rows follows the plan | F-002 |
| R-04 | Nothing changes before `apply_prepared` | `sub:limit-views` | Met | The new spine and boundary are part of `PreparedTopKStep` | F-007 |
| R-05 | The collector orders rows like the spine, adds up copies and charges its memory | `sub:limit-views` | Met | `topk.rs:67-140`. It cannot move rows to disk | F-002 |
| R-06 | The first fill leaves out scans that only feed a bounded `TopK` | `sub:limit-views` | Met | `circuit/mod.rs:981-1012`. A scan with two consumers is not tested | F-005 |
| R-07 | A second attempt of a commit does not read again | `sub:limit-views` | Partial | One cache for each view and commit, `src/dbsp/view.rs:4691-4699`, but only for a read that succeeded | F-005, F-006 |
| R-08 | Replays without rows start anew, and stored changes of the output expire | `sub:limit-views` | Broken | `src/db/views.rs:908,1053` is right. `src/db/view_recovery.rs:1117-1145` makes a subscription unusable, and discards more than necessary | F-001, F-003 |
| R-09 | Checkpoints store whether all rows are there | `sub:limit-views` | Met | `src/dbsp/checkpoint.rs:88,181-187`, `topk.rs:172-198` | - |
| R-10 | `ViewSeedStats` counts refills | `sub:limit-views` | Met | `src/db/mod.rs:179-181`. Refills after commits come with P2 | - |
| R-11 | The tests of P1 | `sub:limit-views` | Partial | Several are missing | F-005 |

## 4. Canonical findings

### F-001: After a `LIMIT` view was filled again during opening, the database does not open anymore if a subscription had read everything

- **Severity / Confidence / Category:** Critical / Confirmed, reproduced at `d20b9b8` / bug
- **Slice / Req ID:** `sub:limit-views` / R-08
- **Location:** `src/db/view_recovery.rs:1133-1136`
- **Issue and failure scenario:** A stored `LIMIT` view, or a synchronous view on top of it, has a durable CDC slot.
  1. Since the last checkpoint of the view, commits have deleted more of its first rows than it keeps in reserve (1,000 by default).
  2. The subscriber has read and acknowledged everything. That is the normal state of a healthy subscriber.
  3. The database is closed or crashes before the next checkpoint of the view.
  4. The first opening succeeds, and the view is right. But the slot is unusable (`stale CDC slot generation`), and it is not marked as expired.
  5. **Every later opening fails with `CdcCorrupt`.** The host cannot get at any of its tables, although no row is damaged.

  Dropping the slot while the database is open that one time should avoid it, but nothing tells the host to do so.
- **Evidence:** 
  1. The loop calls `epoch.expire(head)` without asking whether the output is behind (`:1134`).
  2. `expire` marks slots and then always removes the files of the epoch, `manifest.current` included (`src/cdc/view_log/writer.rs:503-530`).
  3. A slot only expires if `acked_commit_ts + 1 < floor`, where `floor` is `head + 1` (`src/cdc/log.rs:2063-2071`). If everything was acknowledged, that is false.
  4. The next opening finds a slot that has not expired, and loads its epoch (`src/db/view_recovery.rs:713-719`). The missing file becomes `CdcCorrupt` (`src/cdc/view_log/manifest.rs:307`) and ends the opening.
  5. The older call at `:728-737` only expires if `epoch.durable() < head`. Then every slot is behind and is marked. This commit added the call without that condition.

  **Reproduction** at `d20b9b8`, debug build, a view `ORDER BY v LIMIT 2` and 3,000 deleted rows:

  | Case | Opening 1 | Opening 2 | Opening 3 |
  | --- | --- | --- | --- |
  | Enough rows left, slot has read everything | Opens, slot works | Opens, slot works | Opens, slot works |
  | View is filled again, slot is behind | Opens, slot expired | Opens, slot expired | Opens, slot expired |
  | View is filled again, slot has read everything | Opens, slot unusable but not expired | **Fails** | **Fails** |

  The result is the same with the default of 1,000 spare rows and with 0. The test switched off checkpoints that depend on the amount of changes. By default, one comes after 64 MiB of them, which a small table does not reach either.
- **Fix and regression test:** expire only if `epoch.durable() < head`, as the older call does, and otherwise keep the epoch. Also make `Epoch::expire` safe by itself: do not remove files while a slot that has not expired refers to them. Since databases in this state may exist, opening could treat a missing epoch as an expired slot instead of damage. Test: the table above, also for a view on top of the `LIMIT` view, with at least two openings. Then both slots deliver the next commit. At HEAD (`718c51b`): applies, same lines.

### F-002: A refill keeps as many rows in memory as the commit deletes, so a large `DELETE` or `UPDATE` fails

- **Severity / Confidence / Category:** High / Confirmed, reproduced at `72bf819` / bug
- **Slice / Req ID:** `sub:limit-views` / R-03, R-05
- **Location:** `crates/fdb-query/src/dbsp/ops/topk.rs:280`, charged at `:99` and `:132`
- **Issue and failure scenario:** There is a stored view such as `SELECT id, votes, title FROM tasks ORDER BY votes, id LIMIT 20`. One statement deletes most of the table, or moves the sort values of all rows beyond the end of the window. The view needs 20 rows, but the commit fails with `MemoryLimitExceeded`. A stored view is not evicted, so the statement fails each time until the view is dropped, the limit is raised or the work is divided.
  - With the default of 512 MiB, that begins at about 1.5 to 1.8 million deleted rows with three small columns. This was calculated from the charges and not measured. Large rows need fewer.
  - The same limit applies when a stored view with a very large `LIMIT` or `OFFSET` is created, and when a window that has grown to twice its target is cut (`:290-306`). Before, such views could use the disk.
  - A small shift such as `votes = votes + 1` causes no refill, because enough rows stay below the old end.
- **Evidence:** `read(self.target().saturating_add(deletes))` asks for `offset + limit + 1000` rows plus all deleted ones. `FirstRowsCollector` keeps that many in a `BTreeMap`, with 128 bytes plus key and row for each, and `finish` charges the batch in addition. Neither can use the disk. A full spine could.

  **Reproduction:** 40,000 rows and `memory_limit_bytes` of 8 MiB, debug build:

  | Statement | No view | `LIMIT` view over a join, which keeps all rows | Bounded view |
  | --- | --- | --- | --- |
  | `DELETE FROM tasks WHERE id < 39000` | Succeeds | Succeeds | `MemoryLimitExceeded`, `commit_refills` = 1 |
  | `UPDATE tasks SET votes = votes + 1000000` | Succeeds | Succeeds | `MemoryLimitExceeded`, `commit_refills` = 1 |
- **Fix and regression test:** leave out the rows that the commit deletes while reading, by looking them up in the sorted changes. Then `offset + limit + 1000` rows are enough. Correct the plan as well. Test: both statements above with little memory. They commit, and the view equals its query. At HEAD: `topk.rs:328`.

### F-003: Recovery fills `ASYNC` views again without need, and expires outputs that are complete

- **Severity / Confidence / Category:** Medium / Confirmed by code trace / bug
- **Slice / Req ID:** `sub:limit-views` / R-08
- **Location:** `src/db/view_recovery.rs:1119-1137`
- **Issue and failure scenario:** The database is opened after a crash, and a `LIMIT` view has too few rows to replay its commits.
  - **`ASYNC` views that read it** are filled again too, although they read the tables themselves and do not need its state.
  - **Outputs that already reach the last commit** expire as well, if a slot has not acknowledged all of it. Its subscriber starts over with a full copy, although no change is missing. If it has acknowledged everything, F-001 follows.

  No rows are wrong.
- **Evidence:** The loop marks each view whose `source_view_ids` contain the `LIMIT` view, without `is_sync()`. `choose_reseeds` checks that for the same decision (`:1020`). It also calls `epoch.expire(head)` always, while the earlier code only does so if `epoch.durable() < head` (`:726-738`).
- **Fix and regression test:** add both conditions. Test: open again after the window was used up, with a synchronous and an `ASYNC` view on it and a stored subscription to each. At HEAD: `:1120-1140`.

### F-004: A commit that does not concern the view can read its whole window again

- **Severity / Confidence / Category:** Medium / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:limit-views` / R-02
- **Location:** `crates/fdb-query/src/dbsp/ops/topk.rs:263-311`
- **Issue and failure scenario:** `WHERE n < 3 ORDER BY s LIMIT 10000` has 9,000 rows. A commit that only changes rows with other values of `n` still reads and compares the old and the new window, 18,000 rows, while it holds the lock of the view. Only conditions `column = constant` leave out a view earlier.

  Also, if one row has more than twice the target of copies, its rows cannot be cut. Then each step replaces the whole state.
- **Evidence:** `prepare_step` returns at once for an empty change (`:461`), `prepare_prefix` does not. While the window is not full, `window_end` is `None`, so `is_after_window` returns false. For copies, `boundary.rows` stays above `2 * target` after the cut.
- **Fix and regression test:** return the empty step if `!seed` and the change is empty. Only cut if something can be dropped. Test: an empty change with a window that is not full scans no rows, and a second step over 5,000 copies replaces nothing. At HEAD: `topk.rs:310-353`.

### F-005: Tests that P1 asks for are missing, among them the one for a wrong timestamp

- **Severity / Confidence / Category:** Medium / Confirmed by reading the tests / test-gap
- **Slice / Req ID:** `sub:limit-views` / R-01, R-06, R-07, R-08, R-11
- **Location:** `tests/limit_view_tests.rs`, `src/db/tests/view_checkpoint.rs:688-755`
- **Issue and failure scenario:** The results only name the tests that passed. Missing are:
  - a commit that is stopped after it changed the view and before `advance_published_frontier`, while the next one refills. Only this shows a wrong timestamp;
  - writers in parallel with `VACUUM`;
  - a commit that evicts other views and must read the table once;
  - an exhausted window with a subscription, opened twice, which would have shown F-001 and F-003. The plan asks for it (`plans/frt_improvements_8_plan.md:131`);
  - the views that must not be bounded, and their `EXPLAIN DBSP`.

  `NaN` and `-0.0` are only tested with deletions, only by `id`, and without opening again. The random test sets the spare rows after `Database::open` (`tests/limit_view_tests.rs:234`). Stored views were created with 1,000 by then, so with at most about 300 rows they never run out after the first opening.
- **Evidence:** Compared the list in the plan with the tests of the commit.
- **Fix and regression test:** add them, first the one for the timestamp. At HEAD: `24d26c0` added a test for the early refill only.

### F-006: A refill that runs out of memory reads the table again at each attempt

- **Severity / Confidence / Category:** Low / Confirmed by code trace / perf
- **Slice / Req ID:** `sub:limit-views` / R-07
- **Location:** `crates/fdb-query/src/dbsp/circuit/mod.rs:1403-1409`
- **Issue and failure scenario:** A view in memory has to refill, and the collector finds no memory after it has read the table. The commit then tries again after merging, and after each of up to 8 evictions of other views (`src/dbsp/view.rs:2741,4653`). Each attempt reads the table from the beginning.
- **Evidence:** `FirstRowsCache::get` only keeps a result if `read()` succeeds. An error leaves with `?`.
- **Fix and regression test:** keep the failure too, and read again only after memory was freed. Test: count the reads with a pool that is too small. At HEAD: `circuit/mod.rs:1416`.

### F-007: The new entry for commits does not check that the circuit was filled

- **Severity / Confidence / Category:** Low / **Unverified risk** / architecture
- **Slice / Req ID:** `sub:limit-views` / R-04
- **Location:** `crates/fdb-query/src/dbsp/circuit/mod.rs:535-552`
- **Issue and failure scenario:** If a view that was never filled got a commit, a bounded `TopK` would treat its empty state as complete. No path that does this was found.
- **Evidence:** `prepare_step_from` returns an error if `bootstrapped` is false (`:569`), `prepare_with_rows` does not. The documentation of `prepare_step` is now above `prepare_with_rows`.
- **Fix and regression test:** use the same check in both, and move the comment back. Test: both refuse an empty circuit. At HEAD: `:541`.

### F-008: A checkpoint with an inconsistent `LIMIT` state does not name the view

- **Severity / Confidence / Category:** Low / **Unverified risk** / integration
- **Slice / Req ID:** `sub:limit-views` / R-09
- **Location:** `crates/fdb-query/src/dbsp/ops/topk.rs:186,193`
- **Issue and failure scenario:** If a checkpoint says that rows were left out but has too few, the opening fails with `InvalidSchema`, and the host does not learn which view it is. No code was found that writes such a checkpoint.
- **Evidence:** `restore_error` (`src/db/view_recovery.rs:176-185`) only turns `SpillCorrupt` into `ViewCheckpointCorrupt`.
- **Fix and regression test:** return an error for damage with its path. Test: a checkpoint with the flag and too few rows.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (Critical), `sub:limit-views`
- F-002 (High), `sub:limit-views`

**Tier 2: optional or polish (Medium, Low)**

- F-003 (Medium), `sub:limit-views`
- F-004 (Medium), `sub:limit-views`
- F-005 (Medium), `sub:limit-views`
- F-006 (Low), `sub:limit-views`
- F-007 (Low), `sub:limit-views`
- F-008 (Low), `sub:limit-views`

## 6. High-leverage adversarial and differential tests to add

- Slots that have read everything, and slots that have not, on a `LIMIT` view and on a view above it. Use up the window after the checkpoint, and open the database at least twice (F-001).
- Stop commit A after it changed the view and before the frontier moves on. Commit B deletes enough rows for a refill. Compare with the query.
- Statements that empty the window, with little memory, for stored views and views in memory (F-002).
- Open again after the window was used up, with a synchronous and an `ASYNC` view on it and subscriptions to each. Compare the contents, which views were filled again and which subscriptions expired (F-003).
- The same random changes from several threads, with `VACUUM`, for a bounded view and an `ASYNC` view with the same `LIMIT`. Compare whenever all is quiet.
- A table of queries with whether each is bounded, compared with `EXPLAIN DBSP`.

## 7. Validation results and unverified areas

Checks at `72bf819`, in a copy outside the repository, on a machine that was busy with other builds:

| Check | Result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked --all-targets -- -D warnings` and without `--all-targets` | Passed |
| `cargo build --locked --bin fdb-udf-worker`, `cargo test --locked --all-targets --no-run` | Passed |
| All 90 test programs, debug build | 2,167 passed, 0 failed, 14 ignored |

- The unit tests of `fdb` ran in two parts, because the first run ended at a time limit of the audit (25 minutes) after 350 tests. The other 211 ran after it.
- The ignored tests are marked so in the code. They measure time, take very long, or are started by other tests.
- **Not run:** `concurrency_tests` in release mode, and the benchmarks.

**Not verified**

- The number of rows at which F-002 begins with the default limit was calculated, not measured.
- The goals of P1: 10 million rows with less than 1 MiB, and that today's cases are not slower.
- That a scan of the spine never divides the copies of one key between two batches. The cut relies on it (`topk.rs:293-305`).
- A refill while the buffer pool is full of pages of the same commit.
