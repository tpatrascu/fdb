# Audit report: `3a5f176`

**vectorized_optimizer_dbsp_spine/phase_6a implementation**

- **Target:** `3a5f1761e45ebd89337c1066fd3175584407a1a4` (2026-12-19 00:02:30 +0200), range `3a5f176^..3a5f176`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/phase6a_plan.md`, steps P6A.1 to P6A.6. Results of the author in `phase6a_results.md`
- **Method:** One auditor read the slots, filters, snapshot, reader, log recovery and manifest. A new random test ran replicas of filtered slots next to concurrent writers, schema changes and checkpoints, and killed the process at random times. 572 random filters were compared with the same `WHERE` clause. The usual random tests were compared with `3f48105`, the code before this commit
- **Line numbers:** those of `3a5f176`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Pass`**

A change stream can now be limited to some tables and rows, starts from a consistent snapshot, and lets a consumer confirm progress even if nothing matched. This works. In 1,040 comparisons, each replica held exactly the rows that the filtered query returns, also after 200 killed processes, schema changes and low memory. No slot was lost, and commits cost no more than before.

One gap: if the filter can't be evaluated for a single later row, the slot stops for good, and neither the error nor the documents say what to do.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 0 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:slots` | `src/cdc/{subscription,manifest,log,mod}.rs`, `src/db/cdc.rs`, `src/error.rs` | R-01, R-04 |
| `sub:filter` | `src/cdc/{subscription,reader}.rs`, `src/sql/binder/preprocess.rs`, `src/sql/expr.rs` | R-02, R-03 |
| `sub:recovery` | `src/cdc/{log,segment}.rs`, `src/db/{mod,checkpoint}.rs`, `src/mvcc/txn.rs`, `src/page/meta.rs`, `src/wal/*` | R-05 |
| `sub:tests` | `tests/*`, `src/db/tests.rs`, `docs/*` | R-06 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | P6A.1: durable slots with numbered generations that are never reused | `sub:slots` | Met | read; unit tests for failed writes, lost manifest and exhaustion pass | – |
| R-02 | P6A.2: filters follow the rules of SQL `WHERE` | `sub:filter` | Met | 834 comparisons equal | F-001 |
| R-03 | P6A.3: filter whole transactions on reading, with the right signs | `sub:filter` | Met | random replicas equal the query | – |
| R-04 | P6A.4: snapshot and following changes join without a gap | `sub:slots` | Met | as above, with writers during the snapshot | – |
| R-05 | P6A.5: confirmed progress, kept history, recovery after a crash | `sub:recovery` | Met | 200 killed processes, no lost slot or change | – |
| R-06 | P6A.6: tests, timing, documents | `sub:tests` | Met | suite passes. The author lists the missing tests that pause at a fixed point | – |

## 4. Canonical findings

### F-001: One row that the filter can't evaluate stops the slot for good

- **Severity / Confidence / Category:** Low / Confirmed by running / error handling, documentation
- **Slice / Req ID:** `sub:filter` / R-02
- **Location:** `src/cdc/reader.rs:655`, `poll`, and `:714`, `read_one`; `docs/CDC.md`, "Scope and durable events"
- **Issue and failure scenario:** A slot has the filter `x / k > 3`. Later someone inserts a row with `k = 0`. From then on every read fails with "division by zero". Stopping is what the plan asks for, as skipping the change would lose data. But the slot can't get past that commit, even if the row is deleted at once or the database is opened again. Meanwhile it keeps all later history on disk, up to the retention limit. The message names neither the slot, the table nor the commit. The documents don't mention the case or the way out, which is to drop the slot and create a new one.
- **Evidence:** two rows inserted, then one with `k = 0`, which was deleted again, then 3,000 more commits:

  | Step | Result |
  | --- | --- |
  | Read the first change | delivered |
  | Every later read, also after reopening | "SQL execution error: division by zero" |
  | Log segments kept on disk | 1, then 18 |
  | Drop the slot, create it again with the same filter | works |

- **Fix and regression test:** wrap the error with the slot name, table and commit. Describe the case and the way out in `docs/CDC.md` and `docs/ERRORS.md`. Recommend filters that can't fail, such as `k <> 0 AND x / k > 3`. Test the message.
- **At HEAD:** open. The code path is the same (read, not run).

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

Nothing.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Low), `sub:filter`: One row that the filter can't evaluate stops the slot for good. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- Replicas of filtered slots next to writers and schema changes, with the process killed at random times, each compared with the filtered query.
- Random filters from the generator for queries: snapshot and full history of a slot against `SELECT … WHERE`.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `3a5f176`, debug build, programs started four at a time | 1,001 passed, 0 failed, 2 ignored |
| `cargo test --locked --doc` | 2 passed |
| Replicas of slots with random filters: 2 or 3 writers, added columns, dropped tables, checkpoints, memory limits of 600,000 to 268,435,456 bytes | 1,040 comparisons, no difference. 200 processes killed |
| The same test, with one in 20 events dropped on purpose | notices it in 8 of 32 comparisons |
| 572 random filters as snapshot and as full history, compared with `WHERE` | 834 comparisons equal. In four cases only the slot reports a division by zero, as it evaluates `AND` strictly from left to right. 83 filters are refused, as `IN` lists may only hold constants |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 266, 92 and 0, as before |
| Random changes, 30 kinds of views, compared with their queries, four memory settings | 1,821, 1,900, 5,606 and 1,402 comparisons, no wrong rows |
| Change streams of views under concurrent writes | 4,934 snapshots, no difference |
| CPU instructions of queries, updates and inserts, optimized build | within 1 percent of `3f48105` |

**Not verified**

- A real power loss. Killing a process keeps the operating system's file cache.
- The speed of commits while a slot reader follows a database that doesn't sync every commit. The reader now syncs the log before it delivers changes.
- The author's timing table was not repeated.
