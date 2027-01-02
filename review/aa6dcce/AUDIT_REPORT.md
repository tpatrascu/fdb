# Audit report: `aa6dcce`

**vectorized_optimizer_dbsp_spine/architecture_review_plan_fixes.md implementation**

- **Target:** `aa6dccef11e6a1de7f408c403623755ddcf6a911` (2026-12-18 16:12:38 +0200), range `aa6dcce^..aa6dcce`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/architecture_review_plan_fixes.md`, tasks F1 to F10
- **Method:** One auditor read most of the changes outside tests. A program created views while 2 to 48 threads committed changes, and recorded the commits of each second. Random queries, filters, updates and deletes were compared with SQLite. The random view test, the change stream test, memory limits and instruction counts were compared with `92ea91f`, the code before this commit
- **Line numbers:** those of `aa6dcce`. "At HEAD" says whether a finding still applies at `c234c31`

## 1. Executive summary and verdict

**Verdict: `Needs Remediation`**

The commit fixes the view creation that never ended (F-001 of `review/c4676d3`), and no check found a wrong row. The checksum now uses a CPU instruction. That makes creating a view with a join about five times faster. With two writers and little memory, about half as many writes are refused.

But the new end of view creation can block the whole database. If other threads write faster than the view can follow, the remaining changes grow with each round. After two such rounds they are all applied while every commit waits. With default settings, 48 writers and a table of 40,000 rows, no commit succeeded for 62 seconds.

The commit also makes joins keep more memory in reserve. Queries with several joins are now refused at limits where they worked before.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 1 | 1 | 0 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:join` | `src/exec/pipeline/{join,plan,scheduler,spool,sort,pressure}.rs` | R-01, R-02 |
| `sub:spill` | `src/exec/spill/*`, `src/checksum.rs` | R-03, R-06 |
| `sub:seed` | `src/db.rs`, `src/cdc/*` | R-04 |
| `sub:views` | `src/dbsp/view.rs` | R-05 |
| `sub:planner` | `src/sql/*` | R-07 |
| `sub:gate` | `tests/*`, `read_sweep_tests.rs`, `architecture_review_plan_fixes_results.md` | R-08 |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| R-01 | F1: a join that was built in memory can always read its first rows | `sub:join` | Met, at a high price | read; refused queries rise at small limits | F-002 |
| R-02 | F2, F3: reading spilled blocks asks other workers for memory; a fixed test for `DISTINCT` | `sub:join` | Met | read; the suite passes | – |
| R-03 | F4: a fixed limit for the index of each spilled run and for open files | `sub:spill` | Met | read; sorts are refused about as often as before | – |
| R-04 | F5, F6: creating a view counts its memory, stops commits only briefly, and waits in order with other schema changes | `sub:seed` | Partial | always ends, but can block all commits for more than a minute | F-001 |
| R-05 | F7: a flush cannot be overtaken forever; dropping a view skips only that view | `sub:views` | Met | read; random view tests find no difference | – |
| R-06 | F9: decide by measurement; hardware checksum | `sub:spill` | Met | commits under four views need 56 percent fewer instructions with 5 MB, and 63 percent fewer with much memory | – |
| R-07 | F10: `UBIGINT`, and ranges with parameters planned again with their values | `sub:planner` | Met | `UBIGINT` works for a table and a `CAST`; the second part was only read | – |
| R-08 | F8: tests for each row of the table of evidence | `sub:gate` | Partial | the results document says the table was not filled in row by row | – |

## 4. Canonical findings

### F-001: Creating a view can block every commit for a minute or longer

- **Severity / Confidence / Category:** High / Confirmed by running / concurrency
- **Slice / Req ID:** `sub:seed` / R-04
- **Location:** `src/db.rs:2287-2330`, `create_materialized_view_from_graph`, and `VIEW_SEED_STALLED_ROUNDS` (line 374)
- **Issue and failure scenario:** A new view first reads the table, then catches up in rounds with the changes committed meanwhile. If a round does not shrink the rest by a quarter twice, the whole rest is applied under the write gate, which every commit needs. The comment explains that this rest "holds only the commits of the last round". But if the view follows four times slower than the writers write, each round is about four times longer than the one before. The last rest is then the largest, and nothing limits its size or the time it takes. Reading the table again under the gate, which the code calls the expensive way, takes a fraction of a second here.
- **Evidence:** The view is `SELECT id, SUM(v) OVER (PARTITION BY k ORDER BY id) …`. Optimized build:

  | Rows, writers | `0903f06`: longest commit | `aa6dcce`: no commits for | HEAD: no commits for |
  | --- | --- | --- | --- |
  | 40,000, 48 writers, durable commits (default) | not run | 62.6 s (`max_gate_time`) | 6.4 s |
  | 10,000, 2 writers, no `fsync` | 18 ms | more than 150 s, then stopped | 2.5 s |
  | 40,000, 2 writers, no `fsync` | not run | did not get that far in 100 s | more than 45 s, then stopped |

  In the first row, the rest was 19,880 commits after one round and 97,620 after the next. In the second row it grew from 29,572 to 396,581. `0903f06`, where creation held the gate from start to end, created the view of the second row in 0.02 s.

  The results document reports 81 ms as the longest commit. It measured a grouped view and a filter, which follow faster than the writers write.
- **Fix and regression test:** limit the work under the gate. From the speed of the last round, estimate how long the rest would take. If that is longer than reading the table, throw the rest away and read the table again under the gate. Slowing the writers down during the last rounds would also work. Test with a step that is made slower than the writers, and require a limit for `max_gate_time`.
- **At HEAD:** open with default settings (`src/db/views.rs:1010-1040`). The view follows faster there, so it needs more rows or more writers, but the rule is the same. Since then a view can have a time limit, which also stops this step; without one, nothing does.

### F-002: Queries with several joins need up to 30 times as much memory

- **Severity / Confidence / Category:** Medium / Confirmed by running / resource use
- **Slice / Req ID:** `sub:join` / R-01
- **Location:** `src/exec/pipeline/plan.rs:763-795` (`mark_required`), `src/exec/pipeline/join.rs` (`HashJoinBuildSink::finalize`)
- **Issue and failure scenario:** Each join that is built in memory now sets memory aside for reading its first rows. The amount follows from the number of columns and the batch size, not from the rows that are there. Each join keeps it until the query ends. A query with several joins pays it several times, and a later join or aggregate then finds no memory. The query fails with "execution memory limit exceeded".
- **Evidence:** Tables with 100 rows and four columns, joined in a chain, one thread. The table shows the largest tested limit at which the query is refused:

  | Joined tables | Batch | `92ea91f` | `aa6dcce` | HEAD |
  | --- | --- | --- | --- | --- |
  | 3 | 4,096 rows | 16,000 bytes | 256,000 | 256,000 |
  | 4 | 4,096 rows | 24,000 bytes | 768,000 | 768,000 |
  | 4 | 1,024 rows | 24,000 bytes | 96,000 | 96,000 |
  | 8 | 1,024 rows | 48,000 bytes | 1,000,000 | 512,000 |

  Of 400 random queries over small tables, with one thread, these are refused:

  | Limit | `92ea91f` | `aa6dcce` | HEAD |
  | --- | --- | --- | --- |
  | 200,000 bytes | 15 | 90 | 95 |
  | 400,000 bytes | 3 | 34 | 43 |
  | 1,000,000 bytes | 0 | 6 | 5 |
  | 2,000,000 bytes | 0 | 0 | 2 |

  Every newly refused query at 400,000 and 1,000,000 bytes has a join or a nested query. The results document counts refusals only for sorts and for a sort joined to one table.
- **Fix and regression test:** use the known number of rows of the build and probe sides for the amount, and give it back when the join has read its input. Alternatively, let joins of one pipeline share one reserve. Add the chain of joins above as a test with a fixed limit.
- **At HEAD:** open.

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

- F-001 (High), `sub:seed`: Creating a view can block every commit for a minute or longer. At HEAD: open

**Tier 2: optional or polish (Medium, Low)**

- F-002 (Medium), `sub:join`: Queries with several joins need up to 30 times as much memory. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- Create each kind of view while writers commit at full speed, and fail if the gate is held longer than a fixed time.
- Run a set of random queries at a few small limits, and fail if more are refused than in the previous version.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| `cargo test --locked --all-targets` at `aa6dcce`, debug build, programs started four at a time | 954 passed, 0 failed, 1 ignored |
| View creation with fast writers, the cases of F-001 in `review/c4676d3` | ends: `GROUP BY` 1.3 to 1.7 s, `JOIN` 3 to 11 s, rows correct |
| Creating and dropping views while two threads write, with pauses | 1,345 comparisons, no difference |
| 400 random queries with 24,000, 200,000 and 100,000,000 bytes, compared with SQLite | no wrong result. Refused: 265, 90 and 0 (before: 227, 15 and 0) |
| 704 random statements over a table with four indexes, 700 random filters | no difference |
| Random changes, 30 kinds of views, compared with their queries: 120,000 bytes, 400,000 bytes with two writing threads, much memory, and long texts with 1,000,000 bytes | 1,835, 1,918, 5,606 and 1,402 comparisons, no wrong rows |
| The same with two writing threads, two more runs | refused writes: 217 and 288 (before: 477 and 514) |
| Change streams under concurrent writes | 4,296 snapshots, no difference |
| CPU instructions of queries, joins and sorts, optimized build, against `92ea91f` | 10 to 23 percent fewer |
| Creating a view with a join, 20,000 rows | 0.9 s (before: 4.1 s) |

In the test with two writing threads, a few asynchronous views did not catch up within the time limit, as before this commit (F-002 of `review/ff190ce`).

**Not verified**

- The choice between index and table for ranges with parameters, which the test programs cannot bind.
- The limit for open files with a pool smaller than the default of 64.
- Processors without the checksum instruction.
- The code of aggregates, windows and sorts in this commit was only partly read.
