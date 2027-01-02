# Audit report: `c955c27`

**vectorized_optimizer_dbsp_spine/phase7_plan.md implementation**

- **Target:** `c955c2723d77fc89c61762e65001ed1ab1b85bbf` (2026-12-20 21:29:11 +0200), range `c955c27^..c955c27`, without uncommitted changes
- **Plan / spec:** `plans/vectorized_optimizer_dbsp_spine/phase7_plan.md`, steps P7.1 to P7.10
- **Method:** One auditor read the binder, the optimizer rules, both recursion operators, the time joins, the window frames and the event-time limits. 750 generated queries ran at two memory limits and were compared with SQLite. Random changes ran against the new kinds of views, with moving event-time limits, reopened databases and copies of the running database. Separate programs measured cost and memory
- **Line numbers:** those of `c955c27`. "At HEAD" says whether a finding still applies at `33e4c11`

## 1. Executive summary and verdict

**Verdict: `Pass with Notes`**

The commit adds fixed intervals, recursive queries, joins by time (band and ASOF), windows over value ranges, and limits that let views forget old rows. All of them also work as materialized views. The results were right everywhere: no difference in 1,500 comparisons with SQLite, 8,983 comparisons of views and 17,833 comparisons of views with moving limits. No late write was let through to a view that had already dropped the rows for it.

The weak point is cost. Three cases work on small data and get slow, or fail, as it grows:

- **ASOF JOIN reads the disk once for every left row.** With 40,000 rows on each side it takes 3 to 10 seconds, the similar band join less than one.
- **ASOF JOIN doesn't keep to a small memory limit.** It fails where the band join on the same tables needs less than half of that memory.
- **Changes to a recursive view are slow if the graph has a long chain.** Deleting an edge near the start of a chain of 4,000 edges takes 39 seconds. Adding 5,000 rows that have nothing to do with a chain of 1,000 edges takes 6 seconds instead of 0.3.

| Critical | High | Medium | Low |
| --- | --- | --- | --- |
| 0 | 0 | 3 | 1 |

## 2. Subsystem slice map

| Slice | Changed files | Assigned requirements |
| --- | --- | --- |
| `sub:sql` | `src/sql/binder/*`, `src/sql/ir/*`, `src/sql/opt/*`, `src/sql/planner.rs`, `src/exec/vec_expr/*` | P7.1, P7.3, P7.6 |
| `sub:batch` | `src/exec/pipeline/{recursive,plan,spool}.rs`, `src/exec/pipeline/join/*`, `src/exec/pipeline/window/*`, `src/exec/spill/*` | P7.2, P7.4, P7.6, P7.8 |
| `sub:views` | `src/dbsp/*` | P7.5, P7.7, P7.8, P7.9 |
| `sub:storage` | `src/db/*`, `src/page/meta.rs` | P7.9, P7.10 |
| `sub:tests` | `tests/*`, `src/**/tests*`, `docs/*` | all |

## 3. Requirement compliance matrix

| Req ID | Requirement | Slice | Status | Evidence | Findings |
| --- | --- | --- | --- | --- | --- |
| P7.1 | Fixed intervals with checked arithmetic | `sub:sql` | Met | 250 queries with time arithmetic equal SQLite | – |
| P7.2 | Lookups by range and by nearest earlier row | `sub:batch` | Met | used by all time joins below | – |
| P7.3 | Bind recursion, reject unsupported forms | `sub:sql` | Met | read; 250 recursive queries equal SQLite | – |
| P7.4 | Run recursive queries round by round | `sub:batch` | Met | same, at 2 and 256 MB; the limit of 10,000 rounds works | – |
| P7.5 | Keep recursive views up to date | `sub:views` | Met | random changes, no difference | F-003, F-004 |
| P7.6 | Time joins in queries: "reuse cursor positions within a batch", "no per-pair row materialization", spill to disk | `sub:batch` | Partial | results right; the ASOF join does none of the three | F-001, F-002 |
| P7.7 | Time joins in views | `sub:views` | Met | random changes, no difference | – |
| P7.8 | Windows over value ranges | `sub:batch`, `sub:views` | Met | 250 queries equal SQLite; views right | – |
| P7.9 | Event-time limits that free old rows | `sub:storage`, `sub:views` | Met | 17,833 comparisons, 229 of the databases opened from a copy of a running one | – |
| P7.10 | Recovery, replication and tests with doubled input | `sub:tests` | Partial | recovery is right; the growing cost of F-001 and F-003 wasn't noticed | F-001, F-003 |

## 4. Canonical findings

### F-001: ASOF JOIN reads and decodes one disk block for every left row

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:batch` / P7.6
- **Location:** `src/exec/pipeline/join/temporal.rs:729`, `process_asof`
- **Issue and failure scenario:** The band join sorts each batch of left rows by key and time before it looks them up (line 616), so neighbours find their rows in the same block. The ASOF join takes the left rows as they come. As soon as the sorted right side has parts on disk, nearly every lookup reads another block, checks it and decodes it, and then keeps one row of it. This starts early: at 40,000 rows, with the default buffer of 32 MB and a limit of 256 MB.
- **Evidence:** tables with 100 keys and a day of random or ascending times, 2 to 4 threads:

  | Rows on each side | ASOF JOIN | Band join |
  | --- | --- | --- |
  | 10,000 | 0.15 s | 0.2 s |
  | 20,000 | 0.14 to 2.4 s | 0.1 to 0.5 s |
  | 40,000 | 2.8 to 10 s | 0.6 to 1.4 s |
  | 80,000 | 16 s | – |

  For two runs with 40,000 left rows each, the ASOF join read 77,804 blocks and the band join 1,506. The profile shows reading, checksums and decoding. The large spread comes from other work on the machine and from how many parts end up on disk.
- **Fix and regression test:** sort the lookups of a batch by key and time as in `process_band`, and put the found rows back in the order of the left rows. Test by counting block reads for 40,000 rows in random order.
- **At HEAD:** open, `crates/fdb-query/src/exec/pipeline/join/temporal.rs:729`. Still one read for each left row (80,006 for two runs), but a read costs less: 40,000 rows take about 1.1 s, 120,000 rows 3.1 to 3.8 s (band join 0.9 s)

### F-002: ASOF JOIN fails with a memory limit that is enough for the band join

- **Severity / Confidence / Category:** Medium / Confirmed by running / resources
- **Slice / Req ID:** `sub:batch` / P7.6
- **Location:** `src/exec/pipeline/join/temporal.rs:910`, `build_asof_chunk`, and the chunks collected in `process_asof`
- **Issue and failure scenario:** The sorted right side stays in memory until the use reaches the spill mark. After that the lookups collect up to 1,024 found rows per thread, each as a batch of its own, and then build the result. If there is no room for it, the query ends with an error. It neither writes the right side to disk nor tries a smaller chunk.
- **Evidence:** the refused request has the label `asof_join_probe`. A row takes about 70 bytes:

  | Rows on each side | Limit | ASOF JOIN | Band join |
  | --- | --- | --- | --- |
  | 20,000 | 2 MB | – | works |
  | 20,000 | 4 MB | error, with 1, 2 and 4 threads | works |
  | 40,000 | 8 MB | error with 4 threads, works with 2 | works |
  | 40,000 | 16 MB | works | – |
  | 80,000 | 16 MB | error | – |

- **Fix and regression test:** when a request is refused, emit the rows found so far, continue with a smaller chunk, and write the right side to disk if that doesn't help. Collect row numbers instead of batches with one row. Test 20,000 rows with 2 MB.
- **At HEAD:** open. 20,000 rows fail at 4 MB with 4 threads (with one thread it works now), 40,000 rows at 8 MB. The refused request is now `merge_rev_block`

### F-003: Changes to a recursive view get slow if the graph has long chains

- **Severity / Confidence / Category:** Medium / Confirmed by running / performance
- **Slice / Req ID:** `sub:views` / P7.5
- **Location:** `src/dbsp/ops/fixed_point.rs:1025`, `advance_distinct_round`
- **Issue and failure scenario:** For `UNION`, each round goes through all rows that changed in any earlier round, because such a row may appear or vanish in this round too. If a delete cuts off a long chain, one more row is lost in every round, and each round reads all of them again.
- **Evidence:** reachable nodes of a chain, synchronous view, first edge deleted:

  | Edges | `DELETE` | Creating the view | Whole query, before | Whole query, after |
  | --- | --- | --- | --- | --- |
  | 500 | 1.0 s | 0.4 s | 0.08 s | 0.004 s |
  | 1,000 | 3.9 s | 0.7 s | 0.2 s | 0.004 s |
  | 2,000 | 10 s | 0.6 s | 0.2 s | 0.004 s |
  | 4,000 | 39 s | 1.8 s | 0.7 s | 0.006 s |

  At the limit of 10,000 rounds this would be about 4 minutes.

  The same happens without a delete. The view starts from the rows of a table `x`, and one commit adds 5,000 rows to `x` that no edge leads to. They change only the first round, but every later round of the chain reads them again. Measured at `7a508be`, where this function is unchanged:

  | Edges in the chain | Commit of 5,000 unrelated rows, including the setup |
  | --- | --- |
  | 1 | 0.3 s |
  | 1,000 | 6.3 s |
  | 2,000 | 11.9 s |

  The result is right, and sessions that write other tables or read the view don't wait (at most 0.03 s). Graphs with few rounds aren't affected.
- **Fix and regression test:** a row that changed earlier only matters in rounds that have a candidate for it. Look those up by row, or go through the smaller of the two sets. As a simpler way out, compute the view anew if the work exceeds a multiple of its size. Test a delete with 1,000 and 2,000 edges and an insert of unrelated rows, and count the visited rows.
- **At HEAD:** open, `crates/fdb-query/src/dbsp/ops/fixed_point.rs:490`. 2.5 s for 1,000 and 9.0 s for 2,000 edges; 5,000 unrelated rows take 0.3, 5.6 and 11.7 s

### F-004: A short-lived cycle stops an async recursive view for good

- **Severity / Confidence / Category:** Low / Confirmed by running / robustness, documentation
- **Slice / Req ID:** `sub:views` / P7.5
- **Location:** `src/dbsp/view.rs:130`, `ViewTerminalErrorKind::RecursionLimitExceeded`
- **Issue and failure scenario:** With `UNION ALL`, an edge that closes a cycle never comes to an end. A synchronous view refuses the commit. An asynchronous view accepts it, fails after 10,000 rounds and stays failed, even when the edge is deleted right away. It has to be dropped and created again. `docs/ERRORS.md` only describes the synchronous case.
- **Evidence:** edge inserted and deleted again: the view still reports "exceeded maximum recursion limit" and keeps its old rows, while the query works.
- **Fix and regression test:** describe the asynchronous case and the way out in `docs/ERRORS.md`. Better: on this error, try again with the combined changes up to the newest commit.
- **At HEAD:** open, `src/dbsp/view.rs:387`, same result

## 5. Prioritized remediation plan

**Tier 1: must fix (Critical, High, missing requirement)**

None. F-001 and F-002 leave a part of P7.6 open and should come first.

**Tier 2: optional or polish (Medium, Low)**

- F-001 (Medium), `sub:batch`: ASOF JOIN reads and decodes one disk block for every left row. At HEAD: open
- F-002 (Medium), `sub:batch`: ASOF JOIN fails with a memory limit that is enough for the band join. At HEAD: open
- F-003 (Medium), `sub:views`: Changes to a recursive view get slow if the graph has long chains. At HEAD: open
- F-004 (Low), `sub:views`: A short-lived cycle stops an async recursive view for good. At HEAD: open

## 6. High-leverage adversarial and differential tests to add

- ASOF JOIN with 20,000 and 40,000 rows in random order: count the blocks read, and repeat with a limit of 2 MB.
- Recursive views over chains, trees and grids: delete an edge at the start, in the middle and at the end, and double the size.
- Generated queries for recursion, time joins and range windows, compared with an independent engine.
- Event-time limits that move at random, next to writes and copies of the running database.

## 7. Validation results and unverified areas

| Check | Result |
| --- | --- |
| Tests for the changed code, debug build: `sql_optimizer_tests`, `sql_numeric_tests`, `dbsp_circuit_tests`, `view_recovery_tests`, and the library tests for the pipeline, spines, views and SQL | 433 passed, 0 failed, 3 ignored. At the user's request, the full suite was not run |
| 750 generated queries (recursion, time joins, range windows), 2 and 256 MB, 4 threads | all rows equal SQLite |
| Recursive, ASOF, band and range views next to random changes, partly with two writers | 8,983 comparisons, no difference |
| Views with moving event-time limits, 6 kinds | 17,833 comparisons, no difference; no write refused without reason |
| The same, 229 times with a copy of the running database | limits kept, views right |
| F-001 of `review/b50b70b` | the database still can't be opened |

**Not verified**

- Times near the smallest and largest possible timestamp. This was only read. The commit's own tests cover it.
- Recursive views in a change stream with a durable slot.
- Power loss while a limit moves. The copies show what a killed process leaves behind.
